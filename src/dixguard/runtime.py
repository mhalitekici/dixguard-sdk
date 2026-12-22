"""Runtime identity and an independent, bounded heartbeat worker."""

import platform
from collections.abc import Callable
from dataclasses import dataclass
from threading import Condition, Thread

from .client import Client, DeliveryError
from .models import TelemetryStats


@dataclass(frozen=True)
class HeartbeatStats:
    acknowledged: int = 0
    failed: int = 0
    last_http_status: int | None = None
    stop_acknowledged: bool = False


class Heartbeats:
    def __init__(
        self,
        client: Client,
        interval: float,
        runtime_id: str,
        started_at: str,
        sdk_version: str,
        app_version: str | None,
        environment: str | None,
        delivery: Callable[[], TelemetryStats] | None = None,
    ) -> None:
        self._client = client
        self._delivery = delivery
        self._interval = interval
        self._metadata = {
            "protocol_version": 2,
            "runtime_id": runtime_id,
            "started_at": started_at,
            "sdk_version": sdk_version,
            "python_version": platform.python_version(),
            "app_version": app_version,
            "environment": environment,
        }
        self._condition = Condition()
        self._agents: set[str] = set()
        self._changed = False
        self._closing = False
        self._stats = HeartbeatStats()
        self._worker = Thread(target=self._run, daemon=True, name="dixguard-heartbeat")
        self._worker.start()

    def register(self, agent_id: str) -> None:
        with self._condition:
            self._agents.add(agent_id)
            self._changed = True
            self._condition.notify_all()

    def stats(self) -> HeartbeatStats:
        with self._condition:
            return self._stats

    def start_shutdown(self) -> None:
        with self._condition:
            self._closing = True
            self._condition.notify_all()

    def wait_closed(self, timeout: float) -> bool:
        self._worker.join(timeout)
        return not self._worker.is_alive()

    def _send(self, ids: list[str], stopped: bool) -> None:
        packet = {**self._metadata, "agent_ids": ids, "stopped": stopped}
        if self._delivery is not None:
            stats = self._delivery()
            packet["delivery"] = {
                "dropped": min(10**12, stats.dropped),
                "undelivered": min(10**12, stats.undelivered),
                "pending": min(10**12, stats.pending),
            }
        try:
            self._client.heartbeat(packet)
        except DeliveryError as error:
            with self._condition:
                self._stats = HeartbeatStats(
                    self._stats.acknowledged, self._stats.failed + 1, error.status
                )
        except Exception:
            with self._condition:
                self._stats = HeartbeatStats(self._stats.acknowledged, self._stats.failed + 1)
        else:
            with self._condition:
                self._stats = HeartbeatStats(
                    self._stats.acknowledged + 1, self._stats.failed, 204, stopped
                )

    def _run(self) -> None:
        try:
            while True:
                with self._condition:
                    agents = sorted(self._agents)
                    stopped = self._closing
                    self._changed = False
                if stopped:
                    # Previously acknowledged membership survives the final stop packet.
                    self._send(agents[:256], True)
                    return
                for offset in range(0, max(1, len(agents)), 256):
                    with self._condition:
                        if self._closing:
                            break
                    self._send(agents[offset : offset + 256], False)
                with self._condition:
                    self._condition.wait_for(lambda: self._changed or self._closing, self._interval)
        finally:
            self._client.close()
