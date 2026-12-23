"""Bounded background batching, delivery, and shutdown."""

import math
import random
from collections import Counter, deque
from threading import TIMEOUT_MAX, Condition, Thread
from time import monotonic, sleep

from .client import Client, DeliveryError
from .config import Config
from .models import Event, TelemetryDeliveryStats, TelemetryQueueDiagnostics, TelemetryStats
from .tracing import SpanEvent

Item = Event | SpanEvent
_EVENT_KINDS = frozenset(
    {
        "agent.registered",
        "execution.started",
        "execution.completed",
        "execution.failed",
        "execution.cancelled",
    }
)


def _item_kind(item: Item) -> str:
    if isinstance(item, SpanEvent):
        return "span"
    return item.type if item.type in _EVENT_KINDS else "other"


class Telemetry:
    def __init__(self, client: Client, config: Config, *, queue_diagnostics: bool = False) -> None:
        self._client = client
        self._config = config
        self._condition = Condition()
        self._queue: deque[tuple[float, Item]] = deque()
        self._accepted = self._delivered = self._undelivered = self._dropped = 0
        self._unknown = self._reconciled = self._overflow = 0
        self._track_queue = queue_diagnostics
        self._accepted_by_kind: Counter[str] = Counter()
        self._overflow_by_kind: Counter[str] = Counter()
        self._peak_pending = 0
        self._flush_through = 0
        self._closing = False
        self._worker = Thread(target=self._run, name="dixguard-telemetry", daemon=True)
        self._worker.start()

    def drop(self) -> None:
        with self._condition:
            self._dropped += 1

    def emit(self, event: Item) -> None:
        with self._condition:
            if self._closing:
                self._dropped += 1
                return
            pending = self._accepted - self._settled
            if pending >= self._config.queue_capacity:
                self._overflow += 1
                self._dropped += 1
                if self._track_queue:
                    self._overflow_by_kind[_item_kind(event)] += 1
                return
            self._queue.append((monotonic(), event))
            self._accepted += 1
            if self._track_queue:
                self._accepted_by_kind[_item_kind(event)] += 1
                self._peak_pending = max(self._peak_pending, pending + 1)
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

    def delivery_stats(self) -> TelemetryDeliveryStats:
        with self._condition:
            return TelemetryDeliveryStats(
                self._undelivered - self._unknown, self._unknown, self._reconciled, self._overflow
            )

    def queue_diagnostics(self) -> TelemetryQueueDiagnostics | None:
        with self._condition:
            if not self._track_queue:
                return None
            return TelemetryQueueDiagnostics(
                self._config.queue_capacity,
                self._peak_pending,
                dict(self._accepted_by_kind),
                dict(self._overflow_by_kind),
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

    def _next_batch(self) -> list[Item]:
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
                        kind = type(self._queue[0][1])
                        batch: list[Item] = []
                        while len(batch) < size and type(self._queue[0][1]) is kind:
                            batch.append(self._queue.popleft()[1])
                        return batch
                    self._condition.wait(min(remaining, TIMEOUT_MAX))
                elif self._closing:
                    return []
                else:
                    self._condition.wait()

    def _run(self) -> None:
        try:
            while batch := self._next_batch():
                delivered, unknown, reconciled = self._deliver(batch)
                with self._condition:
                    self._delivered += delivered
                    self._undelivered += len(batch) - delivered
                    self._unknown += unknown
                    self._reconciled += reconciled
                    self._condition.notify_all()
        finally:
            self._client.close()

    def _deliver(
        self, batch: list[Item], *, unknown: bool = False, retried: bool = False
    ) -> tuple[int, int, int]:
        # Return acknowledged, unconfirmed, and acknowledged-after-retry item counts.
        delay = min(self._config.retry_backoff, 5.0)
        for attempt in range(1, self._config.max_attempts + 1):
            try:
                self._client.send(batch)
            except DeliveryError as error:
                unknown |= error.possibly_committed
                if error.status == 413 and len(batch) > 1:
                    middle = len(batch) // 2
                    left = self._deliver(batch[:middle], unknown=unknown, retried=retried)
                    right = self._deliver(batch[middle:], unknown=unknown, retried=retried)
                    return left[0] + right[0], left[1] + right[1], left[2] + right[2]
                if not error.retryable or attempt == self._config.max_attempts:
                    return 0, len(batch) if unknown else 0, 0
            except Exception:
                # An injected transport or a serialization error must not stop the queue.
                return 0, len(batch), 0
            else:
                return len(batch), 0, len(batch) if retried else 0
            retried = True
            sleep(random.uniform(delay / 2, delay))
            delay = min(delay * 2, 5.0)
        return 0, len(batch) if unknown else 0, 0


def wait_timeout(value: float | None, default: float) -> float:
    """Resolve the time budget for a flush or shutdown wait."""
    timeout = default if value is None else value
    if not math.isfinite(timeout) or not 0 <= timeout <= TIMEOUT_MAX:
        raise ValueError(f"timeout must be between zero and {TIMEOUT_MAX} seconds.")
    return timeout
