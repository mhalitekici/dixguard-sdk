"""Explicit node wrappers and compiled graph invocation instrumentation."""

import inspect
from collections.abc import Awaitable, Callable
from functools import wraps
from importlib import import_module
from typing import Any, ParamSpec, TypeVar, cast

from dixguard.tracing import intentional_interrupts

from .base import Adapter, graph_paused

P = ParamSpec("P")
R = TypeVar("R")


class LangGraphAdapter(Adapter):
    def node(self, name: str, target: Callable[P, R]) -> Callable[P, R]:
        interrupted = import_module("langgraph.errors").GraphInterrupt
        if inspect.iscoroutinefunction(target):
            operation = cast(Callable[P, Awaitable[object]], target)

            @wraps(target)
            async def async_node(*args: P.args, **kwargs: P.kwargs) -> object:
                with intentional_interrupts(interrupted), self.sdk.tool(name):
                    return await operation(*args, **kwargs)

            return cast(Callable[P, R], async_node)

        @wraps(target)
        def sync_node(*args: P.args, **kwargs: P.kwargs) -> R:
            with intentional_interrupts(interrupted), self.sdk.tool(name):
                return target(*args, **kwargs)

        return sync_node

    def invoke(self, graph: Any, value: Any, *, name: str, **kwargs: Any) -> Any:
        interrupted = import_module("langgraph.errors").GraphInterrupt
        with intentional_interrupts(interrupted), self.sdk.tool(name) as span:
            result = graph.invoke(value, **kwargs)
            if graph_paused(result):
                span.mark_cancelled()
            return result

    async def ainvoke(self, graph: Any, value: Any, *, name: str, **kwargs: Any) -> Any:
        interrupted = import_module("langgraph.errors").GraphInterrupt
        with intentional_interrupts(interrupted), self.sdk.tool(name) as span:
            result = await graph.ainvoke(value, **kwargs)
            if graph_paused(result):
                span.mark_cancelled()
            return result
