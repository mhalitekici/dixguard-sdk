"""LangChain Core invoke/ainvoke instrumentation via native runnables."""

from importlib import import_module
from typing import Any

from .base import Adapter, Kind


class LangChainAdapter(Adapter):
    def wrap(
        self,
        runnable: Any,
        *,
        name: str,
        kind: Kind = "workflow",
        provider: str = "application",
        model: str = "unspecified",
    ) -> Any:
        module = import_module("langchain_core.runnables")

        # RunnableLambda detects config by parameter name and propagates child config.
        def invoke(value: Any, config: Any, **kwargs: Any) -> Any:
            return self.operation(
                name,
                lambda _: runnable.invoke(value, config=config, **kwargs),
                kind=kind,
                provider=provider,
                model=model,
            )

        async def ainvoke(value: Any, config: Any, **kwargs: Any) -> Any:
            return await self.operation_async(
                name,
                lambda _: runnable.ainvoke(value, config=config, **kwargs),
                kind=kind,
                provider=provider,
                model=model,
            )

        return module.RunnableLambda(invoke, afunc=ainvoke, name=name)
