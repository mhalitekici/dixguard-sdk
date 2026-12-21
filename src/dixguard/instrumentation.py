"""Wrap Python callables and record their execution lifecycle."""

import inspect
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager, nullcontext
from functools import partial, wraps
from time import perf_counter_ns
from typing import ParamSpec, TypeVar, cast
from uuid import uuid4

from .execution import ExecutionContext
from .models import Event, RegisteredAgent, timestamp
from .tracing import Tracer, error_type, failure_status

P = ParamSpec("P")
R = TypeVar("R")


def _is_async(function: Callable[..., object]) -> bool:
    while isinstance(function, partial):
        function = function.func
    return inspect.iscoroutinefunction(function) or inspect.iscoroutinefunction(
        type(function).__call__
    )


class Instrumentation:
    def __init__(
        self, emit: Callable[[Event], None], context: ExecutionContext, tracer: Tracer | None
    ) -> None:
        self._emit = emit
        self._context = context
        self._tracer = tracer

    def wrap(self, function: Callable[P, R], agent: RegisteredAgent) -> Callable[P, R]:
        if _is_async(function):
            async_function = cast(Callable[P, Awaitable[object]], function)

            @wraps(function)
            async def async_wrapper(*args: P.args, **kwargs: P.kwargs) -> object:
                with self._execution(agent):
                    return await async_function(*args, **kwargs)

            return cast(Callable[P, R], async_wrapper)

        @wraps(function)
        def sync_wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            with self._execution(agent):
                return function(*args, **kwargs)

        return sync_wrapper

    @contextmanager
    def _execution(self, agent: RegisteredAgent) -> Iterator[None]:
        execution_id = str(uuid4())
        fields: dict[str, str | float] = {
            "execution_id": execution_id,
            "started_at": timestamp(),
        }
        workflow_id = self._context.workflow_id
        if workflow_id is not None:
            fields["workflow_id"] = workflow_id
        self._record("execution.started", agent, {**fields, "status": "running"})
        started = perf_counter_ns()
        status = "completed"
        trace = (
            self._tracer.span(
                "agent", workflow_id, {}, agent_id=agent.agent_id, execution_id=execution_id
            )
            if self._tracer
            else nullcontext()
        )
        try:
            with trace, self._context.execution(agent.agent_id, execution_id):
                yield
        except BaseException as error:
            status = failure_status(error)
            fields["exception_type"] = error_type(error)
            raise
        finally:
            fields.update(
                status=status,
                duration_ms=(perf_counter_ns() - started) / 1_000_000,
                ended_at=timestamp(),
            )
            self._record(f"execution.{status}", agent, fields)

    def _record(
        self, event_type: str, agent: RegisteredAgent, fields: dict[str, str | float]
    ) -> None:
        self._emit(Event(str(uuid4()), event_type, agent, fields))
