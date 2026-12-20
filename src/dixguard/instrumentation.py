"""Wrap Python callables and record their execution lifecycle."""

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Iterator
from concurrent.futures import CancelledError
from contextlib import contextmanager
from functools import partial, wraps
from time import perf_counter_ns
from typing import ParamSpec, TypeVar, cast
from uuid import uuid4

from .execution import ExecutionContext
from .models import Event, RegisteredAgent, timestamp

P = ParamSpec("P")
R = TypeVar("R")


def _is_async(function: Callable[..., object]) -> bool:
    while isinstance(function, partial):
        function = function.func
    return inspect.iscoroutinefunction(function) or inspect.iscoroutinefunction(
        type(function).__call__
    )


class Instrumentation:
    def __init__(self, emit: Callable[[Event], None], context: ExecutionContext) -> None:
        self._emit = emit
        self._context = context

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
        fields: dict[str, str | float] = {
            "execution_id": str(uuid4()),
            "started_at": timestamp(),
        }
        workflow_id = self._context.workflow_id
        if workflow_id is not None:
            fields["workflow_id"] = workflow_id
        self._record("execution.started", agent, {**fields, "status": "running"})
        started = perf_counter_ns()
        status = "completed"
        try:
            yield
        except BaseException as error:
            status = (
                "cancelled"
                if isinstance(error, (asyncio.CancelledError, CancelledError))
                else "failed"
            )
            fields["exception_type"] = type(error).__name__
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
