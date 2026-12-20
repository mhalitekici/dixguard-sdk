"""Bounded background batching, delivery, and shutdown."""

import math
import random
from collections import deque
from threading import TIMEOUT_MAX, Condition, Thread
from time import monotonic, sleep

from .client import Client, DeliveryError
from .config import Config
from .models import Event, TelemetryStats


class Telemetry:
    def __init__(self, client: Client, config: Config) -> None:
        self._client = client
        self._config = config
        self._condition = Condition()
        self._queue: deque[tuple[float, Event]] = deque()
        self._accepted = self._delivered = self._undelivered = self._dropped = 0
        self._flush_through = 0
        self._closing = False
        self._worker = Thread(target=self._run, name="dixguard-telemetry", daemon=True)
        self._worker.start()

    def emit(self, event: Event) -> None:
        with self._condition:
            if self._closing or self._accepted - self._settled >= self._config.queue_capacity:
                self._dropped += 1
                return
            self._queue.append((monotonic(), event))
            self._accepted += 1
            self._condition.notify_all()

    @property
    def _settled(self) -> int:
        return self._delivered + self._undelivered

    def stats(self) -> TelemetryStats:
        with self._condition:
            return TelemetryStats(
                self._accepted,
                self._delivered,
                self._dropped,
                self._undelivered,
                self._accepted - self._settled,
            )

    def flush(self, timeout: float) -> bool:
        with self._condition:
            target = self._accepted
            self._flush_through = max(target, self._flush_through)
            self._condition.notify_all()
            return self._condition.wait_for(lambda: self._settled >= target, timeout)

    def start_shutdown(self) -> None:
        with self._condition:
            self._closing = True
            self._condition.notify_all()

    def wait_closed(self, timeout: float) -> bool:
        self._worker.join(timeout)
        return not self._worker.is_alive()

    def _next_batch(self) -> list[Event]:
        with self._condition:
            while True:
                if self._queue:
                    first_at, _ = self._queue[0]
                    remaining = self._config.flush_interval - (monotonic() - first_at)
                    if (
                        self._closing
                        or self._settled < self._flush_through
                        or len(self._queue) >= self._config.batch_size
                        or remaining <= 0
                    ):
                        size = min(len(self._queue), self._config.batch_size)
                        return [self._queue.popleft()[1] for _ in range(size)]
                    self._condition.wait(min(remaining, TIMEOUT_MAX))
                elif self._closing:
                    return []
                else:
                    self._condition.wait()

    def _run(self) -> None:
        try:
            while batch := self._next_batch():
                delivered = self._deliver(batch)
                with self._condition:
                    if delivered:
                        self._delivered += len(batch)
                    else:
                        self._undelivered += len(batch)
                    self._condition.notify_all()
        finally:
            self._client.close()

    def _deliver(self, batch: list[Event]) -> bool:
        delay = min(self._config.retry_backoff, 5.0)
        for attempt in range(1, self._config.max_attempts + 1):
            try:
                self._client.send(batch)
            except DeliveryError as error:
                if not error.retryable or attempt == self._config.max_attempts:
                    return False
            except Exception:
                # An injected transport or a serialization error must not stop the queue.
                return False
            else:
                return True
            sleep(random.uniform(0, delay))
            delay = min(delay * 2, 5.0)
        return False


def wait_timeout(value: float | None, default: float) -> float:
    """Resolve the time budget for a flush or shutdown wait."""
    timeout = default if value is None else value
    if not math.isfinite(timeout) or not 0 <= timeout <= TIMEOUT_MAX:
        raise ValueError(f"timeout must be between zero and {TIMEOUT_MAX} seconds.")
    return timeout
