"""Shared span and recovery helpers for framework-owned call paths."""

from collections.abc import Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager
from typing import Any, Literal, TypeVar

import httpx

from dixguard import Fallback, RecoveryFailure, RecoveryOptions, Span, Supervisor
from dixguard.recovery import _failure, _operation_id
from dixguard.semantic import SemanticMonitor
from dixguard.tracing import label

R = TypeVar("R")
Kind = Literal["workflow", "tool", "llm"]


class _ProviderFailure(RecoveryFailure):
    def __init__(self, normalized: RecoveryFailure, original: Exception) -> None:
        super().__init__(normalized.category, retry_after=normalized.retry_after)
        self.original = original


def bounded_label(value: str) -> str:
    try:
        return label(value)
    except ValueError:
        return "unspecified"


def usage(span: Span, value: object) -> None:
    counts = getattr(value, "usage_metadata", None) or getattr(value, "usage", None)
    if counts is None:
        return

    def token(*names: str) -> int | None:
        for name in names:
            count = counts.get(name) if isinstance(counts, Mapping) else getattr(counts, name, None)
            if type(count) is int and 0 <= count <= 10**12:
                return count
        return None

    span.set_usage(
        input_tokens=token("input_tokens", "prompt_tokens"),
        output_tokens=token("output_tokens", "completion_tokens"),
        total_tokens=token("total_tokens"),
    )


def status_failure(error: Exception, span: Span) -> RecoveryFailure | None:
    response = getattr(error, "response", None)
    http_status = response.status_code if isinstance(response, httpx.Response) else None
    if http_status is not None and 400 <= http_status <= 599:
        span.set_failure_details(http_status=http_status, origin="provider")
    code = getattr(error, "code", None)
    if code in ("context_length_exceeded", "token_limit_exceeded"):
        span.set_error_code("context_length_exceeded")
        return RecoveryFailure("TOKEN_LIMIT_EXCEEDED")
    if isinstance(error, httpx.HTTPStatusError):
        classified, retry_ms = _failure(error)
    elif isinstance(response, httpx.Response) and http_status is not None:
        classified, retry_ms = _failure(
            httpx.HTTPStatusError(
                "Provider request failed", request=response.request, response=response
            )
        )
    elif type(error).__name__ == "APITimeoutError":
        span.set_error_code("timeout")
        classified, retry_ms = "TIMEOUT", 0
    else:
        return None
    return RecoveryFailure(classified, retry_after=retry_ms / 1000)


class Adapter:
    def __init__(self, sdk: Supervisor) -> None:
        self.sdk = sdk
        self.semantic = SemanticMonitor(sdk)

    @contextmanager
    def span(
        self,
        name: str,
        kind: Kind,
        provider: str = "application",
        model: str = "unspecified",
    ) -> Iterator[Span | None]:
        if kind == "workflow":
            with self.sdk.workflow(bounded_label(name)):
                yield None
        elif kind == "llm":
            with self.sdk.llm(bounded_label(provider), bounded_label(model)) as observed:
                yield observed
        else:
            with self.sdk.tool(bounded_label(name)) as observed:
                yield observed

    @contextmanager
    def operation_span(
        self,
        name: str,
        kind: Kind,
        provider: str,
        model: str,
        map_for_recovery: bool,
    ) -> Iterator[Span | None]:
        with self.span(name, kind, provider, model) as observed:
            try:
                yield observed
            except Exception as error:
                if observed is not None:
                    normalized = status_failure(error, observed)
                    if normalized is not None and map_for_recovery:
                        raise _ProviderFailure(normalized, error) from None
                raise

    def operation(
        self,
        name: str,
        call: Callable[[float], R],
        *,
        kind: Kind = "tool",
        provider: str = "application",
        model: str = "unspecified",
        recovery: RecoveryOptions | None = None,
        fallback: Fallback[R] | None = None,
        reduce_context: Callable[[float], R] | None = None,
        verify: Callable[[R], bool] | None = None,
        passive_timeout: float = 30,
    ) -> R:
        if kind == "workflow" and recovery is not None:
            raise ValueError("Recovery must be attached to a leaf operation.")

        def observed(timeout: float) -> R:
            with self.operation_span(name, kind, provider, model, recovery is not None) as span:
                result = call(timeout)
                if kind == "llm" and span is not None:
                    usage(span, result)
                return result

        if recovery is None:
            return observed(passive_timeout)
        try:
            return self.sdk.recover(
                _operation_id(name),
                observed,
                options=recovery,
                fallback=fallback,
                reduce_context=reduce_context,
                verify=verify,
            )
        except _ProviderFailure as error:
            raise error.original from None

    async def operation_async(
        self,
        name: str,
        call: Callable[[float], Awaitable[R]],
        *,
        kind: Kind = "tool",
        provider: str = "application",
        model: str = "unspecified",
        recovery: RecoveryOptions | None = None,
        fallback: Fallback[Awaitable[R]] | None = None,
        reduce_context: Callable[[float], Awaitable[R]] | None = None,
        verify: Callable[[R], bool] | None = None,
        passive_timeout: float = 30,
    ) -> R:
        if kind == "workflow" and recovery is not None:
            raise ValueError("Recovery must be attached to a leaf operation.")

        async def observed(timeout: float) -> R:
            with self.operation_span(name, kind, provider, model, recovery is not None) as span:
                result = await call(timeout)
                if kind == "llm" and span is not None:
                    usage(span, result)
                return result

        if recovery is None:
            return await observed(passive_timeout)
        try:
            return await self.sdk.recover_async(
                _operation_id(name),
                observed,
                options=recovery,
                fallback=fallback,
                reduce_context=reduce_context,
                verify=verify,
            )
        except _ProviderFailure as error:
            raise error.original from None


def graph_paused(result: Any) -> bool:
    return isinstance(result, Mapping) and bool(result.get("__interrupt__"))
