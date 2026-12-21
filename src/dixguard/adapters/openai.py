"""Non-streaming Chat Completions instrumentation for OpenAI Python v1."""

from collections.abc import Awaitable, Callable
from typing import Any

from dixguard import Fallback, RecoveryOptions, Supervisor

from .base import Adapter


class OpenAIAdapter(Adapter):
    def __init__(self, sdk: Supervisor, client: Any, *, provider: str = "openai") -> None:
        super().__init__(sdk)
        self.client = client
        self.provider = provider

    def _client(self, recovery: RecoveryOptions | None, timeout: float, streaming: bool) -> Any:
        if streaming:
            raise ValueError("Use the native provider interface for streaming calls.")
        return self.client.with_options(max_retries=0, timeout=timeout) if recovery else self.client

    def chat(
        self,
        *,
        model: str,
        operation: str = "openai_chat",
        recovery: RecoveryOptions | None = None,
        fallback: Fallback[Any] | None = None,
        reduce_context: Callable[[float], Any] | None = None,
        verify: Callable[[Any], bool] | None = None,
        **request: Any,
    ) -> Any:
        def call(timeout: float) -> Any:
            client = self._client(recovery, timeout, request.get("stream") is True)
            options = {**request, "timeout": timeout} if recovery else request
            return client.chat.completions.create(model=model, **options)

        return self.operation(
            operation,
            call,
            kind="llm",
            provider=self.provider,
            model=model,
            recovery=recovery,
            fallback=fallback,
            reduce_context=reduce_context,
            verify=verify,
        )

    async def achat(
        self,
        *,
        model: str,
        operation: str = "openai_chat",
        recovery: RecoveryOptions | None = None,
        fallback: Fallback[Awaitable[Any]] | None = None,
        reduce_context: Callable[[float], Awaitable[Any]] | None = None,
        verify: Callable[[Any], bool] | None = None,
        **request: Any,
    ) -> Any:
        async def call(timeout: float) -> Any:
            client = self._client(recovery, timeout, request.get("stream") is True)
            options = {**request, "timeout": timeout} if recovery else request
            return await client.chat.completions.create(model=model, **options)

        return await self.operation_async(
            operation,
            call,
            kind="llm",
            provider=self.provider,
            model=model,
            recovery=recovery,
            fallback=fallback,
            reduce_context=reduce_context,
            verify=verify,
        )
