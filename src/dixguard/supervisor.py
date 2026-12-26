"""Public client for registering and observing Python agents."""

import math
from collections.abc import Awaitable, Callable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, contextmanager
from dataclasses import replace
from importlib.metadata import version
from re import fullmatch
from threading import Lock
from time import monotonic
from types import TracebackType
from typing import ParamSpec, TypeVar, overload
from uuid import uuid4

import httpx

from .client import Client, SharedTransport
from .config import Config
from .exceptions import ConfigurationError, RegistrationError, SupervisorClosedError
from .execution import ExecutionContext
from .instrumentation import Instrumentation
from .models import (
    AgentSpec,
    JSONValue,
    TelemetryDeliveryStats,
    TelemetryQueueDiagnostics,
    TelemetryStats,
    timestamp,
)
from .recovery import Fallback, Recovery, RecoveryOptions, RecoveryStats
from .registry import Registry
from .runtime import Heartbeats, HeartbeatStats
from .telemetry import Telemetry, wait_timeout
from .tracing import Span, SpanEvent, TraceContext, Tracer, label

P = ParamSpec("P")
R = TypeVar("R")
_DEFAULT_RECOVERY = RecoveryOptions()


class Supervisor:
    """Authenticate and monitor only explicitly registered Python callables.

    Construction and registration make synchronous HTTP requests. The
    optional HTTPX transport is owned and closed by the supervisor.
    """

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str | None = None,
        *,
        timeout: float = 5.0,
        queue_capacity: int = 1024,
        batch_size: int = 32,
        flush_interval: float = 0.5,
        max_attempts: int = 4,
        retry_backoff: float = 0.75,
        shutdown_timeout: float = 5.0,
        transport: httpx.BaseTransport | None = None,
        heartbeat_interval: float | None = 15.0,
        app_version: str | None = None,
        environment: str | None = None,
        recovery_key: str | None = None,
        queue_diagnostics: bool = False,
    ) -> None:
        config = Config.resolve(
            api_key,
            base_url,
            timeout=timeout,
            queue_capacity=queue_capacity,
            batch_size=batch_size,
            flush_interval=flush_interval,
            max_attempts=max_attempts,
            retry_backoff=retry_backoff,
            shutdown_timeout=shutdown_timeout,
        )
        if heartbeat_interval is not None and (
            type(heartbeat_interval) not in (int, float)
            or not math.isfinite(heartbeat_interval)
            or not 1 <= heartbeat_interval <= 86400
        ):
            raise ConfigurationError("Heartbeat interval must be between 1 and 86400 seconds.")
        try:
            if app_version is not None:
                label(app_version)
            if environment is not None:
                label(environment)
        except ValueError:
            raise ConfigurationError(
                "App version and environment must be telemetry labels."
            ) from None
        self._runtime_id = str(uuid4())
        if recovery_key is not None and not fullmatch(r"dgr_[A-Za-z0-9_-]{43}", recovery_key):
            raise ConfigurationError("Supply a separately issued agent recovery credential.")
        self._started_at = timestamp()
        self._control = Lock()
        self._closed = False
        self._shutdown_timeout = config.shutdown_timeout
        self._context = ExecutionContext()
        shared_transport = SharedTransport(transport) if transport is not None else None
        self._client = Client(config, shared_transport)
        heartbeat_client = None
        telemetry = None
        try:
            self._project_id, connection = self._client.connection(
                recovery=recovery_key is not None
            )
            offered = connection.get("capabilities")
            self._capabilities = (
                frozenset(
                    name
                    for name in (
                        "spans",
                        "heartbeat",
                        "failure_details",
                        "recovery_v1",
                        "decision_window_v1",
                        "recovery_approval_v1",
                        "semantic_v1",
                        "handoff_scope_v1",
                        "delivery_counters_v1",
                    )
                    if name in offered
                )
                if connection.get("protocol_version") == 2 and isinstance(offered, list)
                else frozenset()
            )
            stale = connection.get("heartbeat_stale_seconds")
            offline = connection.get("heartbeat_offline_seconds")
            heartbeat_enabled = heartbeat_interval is not None and "heartbeat" in self._capabilities
            if heartbeat_enabled and (
                type(stale) is not int
                or type(offline) is not int
                or heartbeat_interval is None
                or not heartbeat_interval < stale < offline
            ):
                raise ConfigurationError(
                    "Heartbeat interval must precede server stale and offline thresholds."
                )
            batch_limit = connection.get("event_batch_limit")
            if type(batch_limit) is int and batch_limit > 0:
                config = replace(config, batch_size=min(config.batch_size, batch_limit))
            if heartbeat_enabled:
                heartbeat_client = Client(
                    replace(config, timeout=min(config.timeout, 2.0)), shared_transport
                )
            telemetry = Telemetry(self._client, config, queue_diagnostics=queue_diagnostics)
            self._heartbeat = None
            if heartbeat_client is not None and heartbeat_interval is not None:
                self._heartbeat = Heartbeats(
                    heartbeat_client,
                    heartbeat_interval,
                    self._runtime_id,
                    self._started_at,
                    version("dixguard"),
                    app_version,
                    environment,
                    delivery=telemetry.stats
                    if "delivery_counters_v1" in self._capabilities
                    else None,
                )
        except BaseException:
            if telemetry is not None:
                telemetry.start_shutdown()
            else:
                self._client.close()
            if heartbeat_client is not None:
                heartbeat_client.close()
            raise
        self._telemetry = telemetry
        self._recovery = Recovery(
            self._client,
            self._runtime_id,
            recovery_key if "recovery_v1" in self._capabilities else None,
            extended="decision_window_v1" in self._capabilities,
            approval_wait="recovery_approval_v1" in self._capabilities,
        )
        self._tracer = Tracer(
            self._runtime_id,
            self._emit_span,
            failure_details="failure_details" in self._capabilities,
        )
        instrumentation = Instrumentation(
            self._telemetry.emit,
            self._context,
            self._tracer if "spans" in self._capabilities else None,
        )
        self._registry = Registry(
            self._client,
            instrumentation,
            self._telemetry.emit,
            self._heartbeat.register if self._heartbeat else None,
        )

    @property
    def runtime_id(self) -> str:
        """Return the UUID for this Supervisor lifetime. Construct after forking."""
        return self._runtime_id

    @property
    def capabilities(self) -> frozenset[str]:
        """Advanced capabilities negotiated at construction."""
        return self._capabilities

    @property
    def heartbeat_stats(self) -> HeartbeatStats | None:
        """Return heartbeat acknowledgements and failures when monitoring is enabled."""
        return self._heartbeat.stats() if self._heartbeat else None

    @property
    def project_id(self) -> str:
        """Return the project ID reported during connection validation."""
        return self._project_id

    def validate_connection(self) -> str:
        """Revalidate the configured connection and return its current project ID."""
        with self._control:
            self._require_open()
            return self._client.validate_connection()

    def recover(
        self,
        operation: str,
        primary: Callable[[float], R],
        *,
        options: RecoveryOptions = _DEFAULT_RECOVERY,
        fallback: Fallback[R] | None = None,
        reduce_context: Callable[[float], R] | None = None,
        verify: Callable[[R], bool] | None = None,
    ) -> R:
        """Invoke a deadline-aware local callback with optional inline recovery."""
        return self._recovery.invoke(
            self._context.active_execution,
            operation,
            primary,
            options,
            fallback,
            reduce_context,
            verify,
        )

    async def recover_async(
        self,
        operation: str,
        primary: Callable[[float], Awaitable[R]],
        *,
        options: RecoveryOptions = _DEFAULT_RECOVERY,
        fallback: Fallback[Awaitable[R]] | None = None,
        reduce_context: Callable[[float], Awaitable[R]] | None = None,
        verify: Callable[[R], bool] | None = None,
    ) -> R:
        """Invoke an asynchronous operation with cancellable recovery attempts."""
        return await self._recovery.invoke_async(
            self._context.active_execution,
            operation,
            primary,
            options,
            fallback,
            reduce_context,
            verify,
        )

    @property
    def recovery_stats(self) -> RecoveryStats:
        return self._recovery.stats()

    def disable_recovery(self) -> None:
        """Prevent new recovery attempts for this Supervisor lifetime."""
        self._recovery.disable()

    @overload
    def agent(
        self,
        function: Callable[P, R],
        *,
        name: str | None = None,
        framework: str | None = None,
        description: str | None = None,
        metadata: Mapping[str, JSONValue] | None = None,
        dependencies: Sequence[str] = (),
    ) -> Callable[P, R]: ...

    @overload
    def agent(
        self,
        function: None = None,
        *,
        name: str | None = None,
        framework: str | None = None,
        description: str | None = None,
        metadata: Mapping[str, JSONValue] | None = None,
        dependencies: Sequence[str] = (),
    ) -> Callable[[Callable[P, R]], Callable[P, R]]: ...

    def agent(
        self,
        function: Callable[P, R] | None = None,
        *,
        name: str | None = None,
        framework: str | None = None,
        description: str | None = None,
        metadata: Mapping[str, JSONValue] | None = None,
        dependencies: Sequence[str] = (),
    ) -> Callable[P, R] | Callable[[Callable[P, R]], Callable[P, R]]:
        """Register a callable and return its wrapper, or return a decorator."""

        def register(target: Callable[P, R]) -> Callable[P, R]:
            if not callable(target):
                raise RegistrationError("An agent must be a callable.")
            resolved_name = name if name is not None else getattr(target, "__name__", None)
            if resolved_name is None:
                raise RegistrationError("Supply a name for a callable without __name__.")
            spec = AgentSpec.create(resolved_name, framework, description, metadata, dependencies)
            with self._control:
                self._require_open()
                return self._registry.register(target, spec)

        return register if function is None else register(function)

    @contextmanager
    def workflow(self, workflow_id: str, *, new_trace: bool = False) -> Iterator[None]:
        """Attach a workflow ID and open an observed span when supported."""
        with self._context.workflow(workflow_id):
            if "spans" in self._capabilities:
                with self._tracer.span("workflow", workflow_id, {}, root=new_trace):
                    yield
            else:
                yield

    def trace_context(self) -> TraceContext | None:
        """Return the current propagation context."""
        return self._tracer.current

    def continue_trace(self, parent: TraceContext) -> AbstractContextManager[None]:
        """Use an incoming context as the parent for local spans."""
        return self._tracer.continue_trace(parent)

    def llm(self, provider: str, model: str) -> AbstractContextManager[Span]:
        """Measure an explicit call and optionally record caller-supplied usage."""
        return self._tracer.span(
            "llm", self._context.workflow_id, {"provider": label(provider), "model": label(model)}
        )

    def tool(
        self, tool_name: str, *, tool_call_id: str | None = None
    ) -> AbstractContextManager[Span]:
        """Measure an explicit tool call without capturing arguments or results."""
        return self._tracer.span(
            "tool",
            self._context.workflow_id,
            {
                "tool_name": label(tool_name),
                "tool_call_id": str(uuid4()) if tool_call_id is None else label(tool_call_id),
            },
        )

    def _emit_span(self, span: SpanEvent) -> None:
        if "spans" in self._capabilities:
            self._telemetry.emit(span)
        else:
            self._telemetry.drop()

    @property
    def telemetry_stats(self) -> TelemetryStats:
        """Return a thread-safe snapshot of delivery and event loss counters."""
        return self._telemetry.stats()

    @property
    def telemetry_delivery_stats(self) -> TelemetryDeliveryStats:
        """Return local results classified by the available delivery evidence."""
        return self._telemetry.delivery_stats()

    @property
    def telemetry_queue_diagnostics(self) -> TelemetryQueueDiagnostics | None:
        """Return local queue diagnostics when explicitly enabled."""
        return self._telemetry.queue_diagnostics()

    def flush(self, timeout: float | None = None) -> bool:
        """Return whether events accepted so far settled before the deadline."""
        return self._telemetry.flush(wait_timeout(timeout, self._shutdown_timeout))

    def close(self, timeout: float | None = None) -> bool:
        """Return whether local workers stopped before the timeout.

        Check `heartbeat_stats.stop_acknowledged` separately for the server receipt.
        """
        budget = wait_timeout(timeout, self._shutdown_timeout)
        with self._control:
            self._closed = True
            self.disable_recovery()
            if self._heartbeat:
                self._heartbeat.start_shutdown()
            self._telemetry.start_shutdown()
        deadline = monotonic() + budget
        heartbeat_done = self._heartbeat is None or self._heartbeat.wait_closed(budget)
        return self._telemetry.wait_closed(max(0.0, deadline - monotonic())) and heartbeat_done

    def _require_open(self) -> None:
        if self._closed:
            raise SupervisorClosedError("The DixGuard supervisor is closed.")

    def __enter__(self) -> "Supervisor":
        with self._control:
            self._require_open()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()
