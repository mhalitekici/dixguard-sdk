"""Explicit tracing context and bounded, metadata-only span recording."""

import asyncio
import math
import re
from collections.abc import Callable, Iterator
from concurrent.futures import CancelledError
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import perf_counter_ns
from uuid import uuid4

from .models import timestamp

_LABEL = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_.:/@+ -]{0,127}")
_CREDENTIAL = re.compile(r"dg[rs]?_[A-Za-z0-9_-]{32,}")
_TRACEPARENT = re.compile(r"00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})")


def label(value: str) -> str:
    if not isinstance(value, str) or not _LABEL.fullmatch(value) or _CREDENTIAL.search(value):
        raise ValueError("Expected a bounded telemetry label")
    return value


def error_type(error: BaseException) -> str:
    value = type(error).__name__
    return (
        value
        if re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]{0,127}", value) and not _CREDENTIAL.search(value)
        else "Exception"
    )


_interruptions: ContextVar[tuple[type[BaseException], ...]] = ContextVar(
    "dixguard_framework_interrupts", default=()
)


@contextmanager
def intentional_interrupts(*errors: type[BaseException]) -> Iterator[None]:
    token = _interruptions.set((*_interruptions.get(), *errors))
    try:
        yield
    finally:
        _interruptions.reset(token)


def failure_status(error: BaseException) -> str:
    if isinstance(error, (asyncio.CancelledError, CancelledError)) or isinstance(
        error, _interruptions.get()
    ):
        return "cancelled"
    return "failed"


@dataclass(frozen=True)
class TraceContext:
    """A portable version 00 traceparent value, without application baggage."""

    trace_id: str
    span_id: str
    flags: str = "01"

    def __post_init__(self) -> None:
        match = _TRACEPARENT.fullmatch(self.to_traceparent())
        if not match or not int(self.trace_id, 16) or not int(self.span_id, 16):
            raise ValueError("Invalid traceparent")

    def to_traceparent(self) -> str:
        return f"00-{self.trace_id}-{self.span_id}-{self.flags}"

    @classmethod
    def from_traceparent(cls, value: str) -> "TraceContext":
        match = _TRACEPARENT.fullmatch(value)
        if not match:
            raise ValueError("Invalid traceparent")
        return cls(*match.groups())


@dataclass(frozen=True)
class SpanEvent:
    payload: dict[str, object]

    def to_payload(self) -> dict[str, object]:
        return self.payload


@dataclass
class Span:
    """Record caller-supplied result metadata inside an instrumentation block."""

    _kind: str
    _failure_details: bool = False
    _failure: dict[str, object] | None = field(default=None, init=False)
    _attributes: dict[str, object] = field(default_factory=dict, init=False)
    _error_code: str | None = field(default=None, init=False)
    _cancelled: bool = field(default=False, init=False)

    def mark_cancelled(self) -> None:
        """Mark a deliberately interrupted operation without changing its result or exception."""
        self._cancelled = True

    def set_failure_details(
        self,
        *,
        http_status: int | None = None,
        origin: str | None = None,
        retryable: bool | None = None,
        validation_failed: bool = False,
    ) -> bool:
        """Attach allowlisted evidence if negotiated. Invalid or unsupported hints return False."""
        if (
            not self._failure_details
            or self._kind not in ("llm", "tool")
            or (
                http_status is not None
                and (type(http_status) is not int or not 400 <= http_status <= 599)
            )
            or (
                origin is not None
                and (type(origin) is not str or origin not in ("provider", "tool", "application"))
            )
            or (retryable is not None and type(retryable) is not bool)
            or type(validation_failed) is not bool
        ):
            return False
        self._failure = dict(
            http_status=http_status,
            origin=origin,
            retryable=retryable,
            validation_failed=validation_failed,
        )
        return True

    def set_retry_count(self, count: int) -> bool:
        """Record actual retries on this operation, including zero when known."""
        if (
            not self._failure_details
            or self._kind not in ("llm", "tool")
            or type(count) is not int
            or not 0 <= count <= 32
        ):
            return False
        self._attributes["retry_count"] = count
        return True

    def set_error_code(self, code: str) -> None:
        self._error_code = label(code)

    def set_usage(
        self,
        *,
        input_tokens: int | None = None,
        output_tokens: int | None = None,
        total_tokens: int | None = None,
        finish_reason: str | None = None,
        cost_amount: float | None = None,
        cost_currency: str | None = None,
    ) -> None:
        if self._kind != "llm":
            raise ValueError("Usage belongs to LLM spans")
        usage = dict(
            input_tokens=input_tokens, output_tokens=output_tokens, total_tokens=total_tokens
        )
        if any(
            value is not None and (type(value) is not int or not 0 <= value <= 10**12)
            for value in usage.values()
        ):
            raise ValueError("Token counts must be integers between 0 and 1e12")
        if (
            (cost_amount is None) != (cost_currency is None)
            or (
                cost_amount is not None
                and (
                    type(cost_amount) not in (int, float)
                    or not math.isfinite(cost_amount)
                    or not 0 <= cost_amount <= 1e12
                )
            )
            or (cost_currency is not None and not re.fullmatch(r"[A-Z]{3}", cost_currency))
        ):
            raise ValueError("Cost requires a finite nonnegative amount and a currency code")
        self._attributes.update(
            usage,
            finish_reason=label(finish_reason) if finish_reason else None,
            cost_amount=cost_amount,
            cost_currency=cost_currency,
        )


@dataclass(frozen=True)
class _Active:
    context: TraceContext
    agent_id: str | None = None
    execution_id: str | None = None


class Tracer:
    def __init__(
        self, runtime_id: str, emit: Callable[[SpanEvent], None], *, failure_details: bool = False
    ) -> None:
        self._runtime_id = runtime_id
        self._emit = emit
        self._failure_details = failure_details
        self._active: ContextVar[_Active | None] = ContextVar("dixguard_active_span", default=None)

    @property
    def current(self) -> TraceContext | None:
        active = self._active.get()
        return active.context if active else None

    @contextmanager
    def continue_trace(self, parent: TraceContext) -> Iterator[None]:
        token = self._active.set(_Active(parent))
        try:
            yield
        finally:
            self._active.reset(token)

    @contextmanager
    def span(
        self,
        kind: str,
        workflow_id: str | None,
        fields: dict[str, object],
        *,
        agent_id: str | None = None,
        execution_id: str | None = None,
        root: bool = False,
    ) -> Iterator[Span]:
        parent = None if root else self._active.get()
        context = TraceContext(
            parent.context.trace_id if parent else uuid4().hex,
            uuid4().hex[:16],
            parent.context.flags if parent else "01",
        )
        active = _Active(
            context,
            agent_id or (parent.agent_id if parent else None),
            execution_id or (parent.execution_id if parent else None),
        )
        token = self._active.set(active)
        span = Span(kind, self._failure_details)
        start = perf_counter_ns()
        started_at = timestamp()
        status = "completed"
        failure = None
        try:
            yield span
        except BaseException as error:
            status = failure_status(error)
            failure = error_type(error)
            raise
        finally:
            self._active.reset(token)
            if span._cancelled:
                status = "cancelled"
            if status == "failed" and span._failure is not None:
                span._attributes["failure"] = span._failure
            self._emit(
                SpanEvent(
                    {
                        **fields,
                        **span._attributes,
                        "kind": kind,
                        "trace_id": context.trace_id,
                        "span_id": context.span_id,
                        "parent_span_id": parent.context.span_id if parent else None,
                        "runtime_id": self._runtime_id,
                        "workflow_id": workflow_id,
                        "agent_id": active.agent_id,
                        "execution_id": active.execution_id,
                        "started_at": started_at,
                        "ended_at": timestamp(),
                        "duration_ms": (perf_counter_ns() - start) / 1_000_000,
                        "status": status,
                        "error_type": failure,
                        "error_code": span._error_code if failure else None,
                    }
                )
            )
