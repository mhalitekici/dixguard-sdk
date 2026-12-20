"""Public client for registering and observing Python agents."""

from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from threading import Lock
from types import TracebackType
from typing import ParamSpec, TypeVar, overload

import httpx

from .client import Client
from .config import Config
from .exceptions import RegistrationError, SupervisorClosedError
from .execution import ExecutionContext
from .instrumentation import Instrumentation
from .models import AgentSpec, JSONValue, TelemetryStats
from .registry import Registry
from .telemetry import Telemetry, wait_timeout

P = ParamSpec("P")
R = TypeVar("R")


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
        max_attempts: int = 3,
        retry_backoff: float = 0.1,
        shutdown_timeout: float = 5.0,
        transport: httpx.BaseTransport | None = None,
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
        self._control = Lock()
        self._closed = False
        self._shutdown_timeout = config.shutdown_timeout
        self._context = ExecutionContext()
        self._client = Client(config, transport)
        try:
            self._project_id = self._client.validate_connection()
            self._telemetry = Telemetry(self._client, config)
        except BaseException:
            self._client.close()
            raise
        instrumentation = Instrumentation(self._telemetry.emit, self._context)
        self._registry = Registry(self._client, instrumentation, self._telemetry.emit)

    @property
    def project_id(self) -> str:
        """Return the project ID reported during connection validation."""
        return self._project_id

    def validate_connection(self) -> str:
        """Revalidate the configured connection and return its current project ID."""
        with self._control:
            self._require_open()
            return self._client.validate_connection()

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

    def workflow(self, workflow_id: str) -> AbstractContextManager[None]:
        """Attach a workflow ID to wrapped calls in the current execution context."""
        return self._context.workflow(workflow_id)

    @property
    def telemetry_stats(self) -> TelemetryStats:
        """Return a thread-safe snapshot of delivery and event loss counters."""
        return self._telemetry.stats()

    def flush(self, timeout: float | None = None) -> bool:
        """Return whether events accepted so far settled before the deadline."""
        return self._telemetry.flush(wait_timeout(timeout, self._shutdown_timeout))

    def close(self, timeout: float | None = None) -> bool:
        """Stop accepting events and return whether the worker shut down in time."""
        budget = wait_timeout(timeout, self._shutdown_timeout)
        with self._control:
            self._closed = True
            self._telemetry.start_shutdown()
        return self._telemetry.wait_closed(budget)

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
