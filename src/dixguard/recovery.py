"""Opt-in inline execution of locally registered recovery capabilities."""

import asyncio
import re
from collections import Counter
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from math import ceil, isfinite
from threading import Event, Lock
from time import monotonic
from typing import Any, Generic, Literal, TypeVar
from uuid import uuid4

import httpx

from ._semantic_failure import SemanticFailure
from .client import Client
from .execution import ActiveExecution
from .tracing import failure_status, label

R = TypeVar("R")
FailureCategory = Literal[
    "RATE_LIMIT",
    "TIMEOUT",
    "PROVIDER_UNAVAILABLE",
    "TOKEN_LIMIT_EXCEEDED",
    "AUTHENTICATION_ERROR",
    "AUTHORIZATION_ERROR",
    "UNKNOWN",
]
_STATUSES: dict[int, FailureCategory] = {
    401: "AUTHENTICATION_ERROR",
    403: "AUTHORIZATION_ERROR",
    408: "TIMEOUT",
    429: "RATE_LIMIT",
    500: "PROVIDER_UNAVAILABLE",
    502: "PROVIDER_UNAVAILABLE",
    503: "PROVIDER_UNAVAILABLE",
    504: "TIMEOUT",
}
_MAX_LEASE_SECONDS = 120
_OPERATION_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}")


def _operation_id(value: str) -> str:
    if not isinstance(value, str) or _OPERATION_ID.fullmatch(value) is None:
        raise ValueError("Invalid recovery operation ID.")
    return label(value)


def _server_deadline(payload: dict[str, Any], field: str, sent_at: float, deadline: float) -> float:
    if field not in payload:
        return deadline  # The initial Phase 4 backend did not advertise relative limits.
    remaining = payload[field]
    if type(remaining) is not int or remaining <= 0:
        return sent_at
    return min(deadline, sent_at + min(remaining, (_MAX_LEASE_SECONDS + 300) * 1000) / 1000)


def _observe_completion(task: asyncio.Future[Any]) -> None:
    if not task.cancelled():
        task.exception()


async def _within_timeout(awaitable: Awaitable[R], timeout: float) -> R:
    # Older asyncio.wait_for implementations can consume caller cancellation
    # when the child finishes in the same event-loop turn.
    task = asyncio.ensure_future(awaitable)
    task.add_done_callback(_observe_completion)
    try:
        done, _ = await asyncio.wait((task,), timeout=timeout)
        if done:
            return task.result()
    finally:
        if not task.done():
            task.cancel()
            await asyncio.wait((task,))
    raise asyncio.TimeoutError


class RecoveryFailure(Exception):
    """Report a known provider failure without sending application data."""

    def __init__(self, category: FailureCategory, *, retry_after: float = 0.0) -> None:
        super().__init__(category)
        self.category = category
        self.retry_after = retry_after


def _failure(error: Exception) -> tuple[FailureCategory, int]:
    retry_after = 0.0
    if isinstance(error, RecoveryFailure):
        category, retry_after = error.category, error.retry_after
    elif isinstance(error, httpx.HTTPStatusError):
        category = _STATUSES.get(error.response.status_code, "UNKNOWN")
        raw = error.response.headers.get("Retry-After", "")
        if 0 < len(raw) <= 64:
            try:
                if raw.isascii() and raw.isdecimal():
                    retry_after = float(raw)
                else:
                    retry_after = (
                        parsedate_to_datetime(raw) - datetime.now(timezone.utc)
                    ).total_seconds()
            except (TypeError, ValueError, OverflowError):
                pass
    elif isinstance(error, (httpx.TimeoutException, TimeoutError)):
        category = "TIMEOUT"
    else:
        category = "UNKNOWN"
    if not isfinite(retry_after):
        retry_after = 30.001
    return category, ceil(min(30.001, max(0.0, retry_after)) * 1000)


def _attempt(action: str, number: int, failure: Exception, *, handoff: bool) -> dict[str, object]:
    if handoff and isinstance(failure, SemanticFailure) and (semantic := failure._attempt()):
        return {"id": action, "number": number, "failure": "SEMANTIC_CONTRACT", **semantic}
    category, delay = _failure(failure)
    return {"id": action, "number": number, "failure": category, "retry_after_ms": delay}


@dataclass(frozen=True)
class RecoveryOptions:
    retry_safe: bool = False
    retry: bool = True
    max_attempts: int = 2
    budget_seconds: float = 5.0
    primary_timeout: float = 30.0
    decision_seconds: int = 0

    def __post_init__(self) -> None:
        if (
            type(self.decision_seconds) is not int
            or not 0 <= self.decision_seconds <= 300
            or (self.decision_seconds and self.max_attempts != 1)
        ):
            raise ValueError("Review time is limited to 300 seconds on single attempts.")
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 5:
            raise ValueError("Recovery attempts must be between 1 and 5.")
        if not 0.25 <= self.budget_seconds <= 30 or not 0.01 <= self.primary_timeout <= 115:
            raise ValueError("Recovery and primary deadlines are outside the allowed range.")


@dataclass(frozen=True)
class Fallback(Generic[R]):
    provider: str
    callback: Callable[[float], R]
    cost_units: int

    def __post_init__(self) -> None:
        if len(label(self.provider)) > 64 or not callable(self.callback):
            raise ValueError("Supply a bounded provider ID and a local callback.")
        if type(self.cost_units) is not int or not 0 <= self.cost_units <= 1_000_000:
            raise ValueError("Fallback costs must be bounded integer units.")


@dataclass(frozen=True)
class RecoveryStats:
    attempted: int = 0
    succeeded: int = 0
    failed: int = 0
    rejected: int = 0
    cancelled: int = 0
    unconfirmed: int = 0


class _Callbacks(Generic[R]):
    def __init__(
        self,
        primary: Callable[[float], R],
        options: RecoveryOptions,
        fallback: Fallback[R] | None,
        reduce_context: Callable[[float], R] | None,
        repair: Callable[[float], R] | None,
    ) -> None:
        self.fallback = fallback
        self.callbacks = {}
        if options.retry:
            self.callbacks["RETRY_WITH_BACKOFF"] = primary
        if fallback:
            self.callbacks["SWITCH_PROVIDER"] = fallback.callback
        if reduce_context is not None:
            self.callbacks["REDUCE_CONTEXT"] = reduce_context
        if repair is not None:
            self.callbacks["REPAIR_HANDOFF"] = repair


class Recovery:
    def __init__(
        self,
        client: Client,
        runtime_id: str,
        key: str | None,
        *,
        approval_wait: bool = False,
        extended: bool = False,
    ) -> None:
        self._client = client
        self._runtime_id = runtime_id
        self._key = key
        self._approval_wait = approval_wait
        self._extended = extended
        self._disabled = Event()
        self._counts: Counter[str] = Counter()
        self._lock = Lock()

    def disable(self) -> None:
        self._disabled.set()

    def stats(self) -> RecoveryStats:
        with self._lock:
            return RecoveryStats(**self._counts)

    def _count(self, field: str) -> None:
        with self._lock:
            self._counts[field] += 1

    def _request(
        self, path: str, body: dict[str, object], deadline: float
    ) -> dict[str, Any] | None:
        remaining = min(0.5, deadline - monotonic())
        if self._key is None or remaining <= 0:
            return None
        return self._client.recovery(path, body, self._key, remaining)

    async def _async_request(
        self, path: str, body: dict[str, object], deadline: float
    ) -> dict[str, Any] | None:
        remaining = min(0.5, deadline - monotonic())
        if remaining <= 0:
            return None
        try:
            return await _within_timeout(
                asyncio.to_thread(self._request, path, body, deadline), timeout=remaining
            )
        except asyncio.TimeoutError:
            return None

    def _opening(
        self,
        active: ActiveExecution | None,
        operation: str,
        options: RecoveryOptions,
        callbacks: _Callbacks[R],
    ) -> dict[str, object] | None:
        if (
            active is None
            or not active.active
            or self._key is None
            or self._disabled.is_set()
            or (options.decision_seconds and not self._extended)
            or not callbacks.callbacks
        ):
            return None
        return {
            "id": str(uuid4()),
            "agent_id": active.agent_id,
            "runtime_id": self._runtime_id,
            "execution_id": active.execution_id,
            "operation": _operation_id(operation),
            "retry_safe": options.retry_safe,
            "strategies": list(callbacks.callbacks),
            "provider": callbacks.fallback.provider if callbacks.fallback else None,
            "fallback_cost_units": callbacks.fallback.cost_units if callbacks.fallback else 0,
            "max_attempts": options.max_attempts,
            "budget_ms": int(options.budget_seconds * 1000),
            **({"decision_seconds": options.decision_seconds} if options.decision_seconds else {}),
        }

    def _authorized(
        self,
        action: str,
        proposal: dict[str, Any] | None,
        callbacks: _Callbacks[R],
    ) -> tuple[Callable[[float], R], float] | None:
        if (
            proposal is None
            or proposal.get("status") != "AUTHORIZED"
            or proposal.get("id") != action
            or type(proposal.get("wait_ms")) is not int
            or not 0 <= proposal["wait_ms"] <= 30000
        ):
            self._count("rejected")
            return None
        strategy = proposal.get("strategy")
        if not isinstance(strategy, str) or strategy not in callbacks.callbacks:
            return None
        if strategy == "SWITCH_PROVIDER" and (
            callbacks.fallback is None or proposal.get("provider") != callbacks.fallback.provider
        ):
            return None
        return callbacks.callbacks[strategy], proposal["wait_ms"] / 1000

    def _claim_deadline(
        self,
        claim: dict[str, Any] | None,
        action_id: str,
        proposal: dict[str, Any],
        sent_at: float,
        deadline: float,
    ) -> float | None:
        if (
            self._disabled.is_set()
            or claim is None
            or claim.get("granted") is not True
            or claim.get("id") != action_id
            or claim.get("strategy") != proposal["strategy"]
            or claim.get("provider") != proposal.get("provider")
            or type(claim.get("remaining_ms")) is not int
        ):
            self._count("unconfirmed" if claim is None else "rejected")
            return None
        return min(deadline, sent_at + min(30000, claim["remaining_ms"]) / 1000)

    def _report(self, status: str, confirmed: bool) -> None:
        self._count(
            {"SUCCEEDED": "succeeded", "FAILED": "failed", "CANCELLED": "cancelled"}[status]
        )
        if not confirmed:
            self._count("unconfirmed")

    def _outcome(self, path: str, status: str, evidence: str, deadline: float) -> bool:
        report: dict[str, object] = {"status": status, "verification": evidence}
        return (
            self._request(path, report, deadline) is not None
            or self._request(path, report, deadline) is not None
        )

    async def _outcome_async(self, path: str, status: str, evidence: str, deadline: float) -> bool:
        report: dict[str, object] = {"status": status, "verification": evidence}
        return (
            await self._async_request(path, report, deadline) is not None
            or await self._async_request(path, report, deadline) is not None
        )

    @staticmethod
    def _after_decision(
        proposal: dict[str, Any], reply: dict[str, Any] | None
    ) -> dict[str, Any] | None:
        if reply is None or reply.get("id") != proposal["id"]:
            return None
        if reply.get("status") == "APPROVED":
            return {**proposal, "status": "AUTHORIZED", "wait_ms": reply.get("wait_ms")}
        return proposal if reply.get("status") == "PENDING" else None

    def _wait_for_approval(
        self, active: ActiveExecution, path: str, proposal: dict[str, Any], deadline: float
    ) -> tuple[dict[str, Any] | None, float]:
        interval = 0.1
        missing_reply = False
        while self._approval_wait and active.active and monotonic() + interval < deadline:
            if self._disabled.wait(interval) or not active.active:
                break
            sent_at = monotonic()
            reply = self._request(f"{path}/approval-status", {}, deadline)
            if reply is None and not missing_reply:
                missing_reply = True
                continue
            missing_reply = False
            decided = self._after_decision(proposal, reply)
            if decided is None:
                break
            assert reply is not None
            deadline = _server_deadline(reply, "remaining_ms", sent_at, deadline)
            if decided["status"] == "AUTHORIZED":
                return decided, deadline
            interval = min(0.5, interval * 2)
        return None, deadline

    async def _wait_for_approval_async(
        self, active: ActiveExecution, path: str, proposal: dict[str, Any], deadline: float
    ) -> tuple[dict[str, Any] | None, float]:
        interval = 0.1
        missing_reply = False
        while self._approval_wait and active.active and monotonic() + interval < deadline:
            await asyncio.sleep(interval)
            if self._disabled.is_set() or not active.active:
                break
            sent_at = monotonic()
            reply = await self._async_request(f"{path}/approval-status", {}, deadline)
            if reply is None and not missing_reply:
                missing_reply = True
                continue
            missing_reply = False
            decided = self._after_decision(proposal, reply)
            if decided is None:
                break
            assert reply is not None
            deadline = _server_deadline(reply, "remaining_ms", sent_at, deadline)
            if decided["status"] == "AUTHORIZED":
                return decided, deadline
            interval = min(0.5, interval * 2)
        return None, deadline

    def invoke(
        self,
        active: ActiveExecution | None,
        operation: str,
        primary: Callable[[float], R],
        options: RecoveryOptions,
        fallback: Fallback[R] | None,
        reduce_context: Callable[[float], R] | None,
        verify: Callable[[R], bool] | None,
        *,
        repair: Callable[[float], R] | None = None,
    ) -> R:
        callbacks = _Callbacks(primary, options, fallback, reduce_context, repair)
        opening = self._opening(active, operation, options, callbacks)
        if active is None or opening is None:
            return primary(options.primary_timeout)
        sent_at = monotonic()
        opened = self._request("runs", opening, sent_at + 0.5)
        if opened is None or opened.get("id") != opening["id"]:
            return primary(options.primary_timeout)
        run = f"runs/{opening['id']}"
        lease_deadline = _server_deadline(
            opened, "lease_ms", sent_at, sent_at + _MAX_LEASE_SECONDS + options.decision_seconds
        )
        try:
            try:
                return primary(options.primary_timeout)
            except Exception as original:
                if failure_status(original) == "cancelled":
                    raise
                return self._retry(
                    active, run, original, callbacks, options, verify, lease_deadline
                )
        finally:
            self._request(f"{run}/close", {}, monotonic() + 0.25)

    def _retry(
        self,
        active: ActiveExecution,
        run: str,
        original: Exception,
        callbacks: _Callbacks[R],
        options: RecoveryOptions,
        verify: Callable[[R], bool] | None,
        lease_deadline: float,
    ) -> R:
        deadline = min(lease_deadline, monotonic() + options.budget_seconds)
        failure = original
        for number in range(1, options.max_attempts + 1):
            if not active.active or self._disabled.is_set() or monotonic() >= deadline:
                break
            action = str(uuid4())
            sent_at = monotonic()
            proposal = self._request(
                f"{run}/attempts",
                _attempt(action, number, failure, handoff="REPAIR_HANDOFF" in callbacks.callbacks),
                deadline,
            )
            path = f"{run}/attempts/{action}"
            separate = False
            if proposal is not None and proposal.get("id") == action and options.retry_safe:
                separate = bool(
                    options.decision_seconds and proposal.get("status") == "PENDING_APPROVAL"
                )
                if separate:
                    deadline = min(lease_deadline, sent_at + options.decision_seconds)
                deadline = _server_deadline(proposal, "remaining_ms", sent_at, deadline)
                if proposal.get("status") == "PENDING_APPROVAL":
                    proposal, deadline = self._wait_for_approval(active, path, proposal, deadline)
            approved = self._authorized(action, proposal, callbacks)
            if proposal is None or approved is None or not options.retry_safe:
                break
            callback, delay_seconds = approved
            if monotonic() + delay_seconds >= deadline or self._disabled.wait(delay_seconds):
                break
            sent_at = monotonic()
            granted = self._request(f"{path}/claim", {}, deadline)
            if separate:
                if monotonic() >= deadline:
                    break
                deadline = min(lease_deadline, sent_at + options.budget_seconds)
            claim_deadline = self._claim_deadline(granted, action, proposal, sent_at, deadline)
            if claim_deadline is None or not active.active:
                break
            remaining = claim_deadline - monotonic()
            if remaining <= 0:
                break
            self._count("attempted")
            try:
                value = callback(remaining)
                if verify is not None and not verify(value):
                    raise RecoveryFailure("UNKNOWN")
                if proposal["strategy"] == "REPAIR_HANDOFF" and monotonic() >= claim_deadline:
                    raise RecoveryFailure("TIMEOUT")
            except Exception as error:
                if failure_status(error) == "cancelled":
                    self._outcome(f"{path}/outcome", "CANCELLED", "cancelled", deadline)
                    raise
                failure = error
                status, evidence = "FAILED", "callback_failed"
            except BaseException:
                confirmed = self._outcome(f"{path}/outcome", "CANCELLED", "cancelled", deadline)
                self._report("CANCELLED", confirmed)
                raise
            else:
                status = "SUCCEEDED"
                evidence = "successful_return" if verify is None else "validated_result"
            confirmed = self._outcome(f"{path}/outcome", status, evidence, deadline)
            self._report(status, confirmed)
            if status == "SUCCEEDED":
                return value
            if not confirmed:
                break
        raise original

    async def invoke_async(
        self,
        active: ActiveExecution | None,
        operation: str,
        primary: Callable[[float], Awaitable[R]],
        options: RecoveryOptions,
        fallback: Fallback[Awaitable[R]] | None,
        reduce_context: Callable[[float], Awaitable[R]] | None,
        verify: Callable[[R], bool] | None,
        *,
        repair: Callable[[float], Awaitable[R]] | None = None,
    ) -> R:
        callbacks = _Callbacks(primary, options, fallback, reduce_context, repair)
        opening = self._opening(active, operation, options, callbacks)
        if active is None or opening is None:
            return await primary(options.primary_timeout)
        sent_at = monotonic()
        opened = await self._async_request("runs", opening, sent_at + 0.5)
        if opened is None or opened.get("id") != opening["id"]:
            return await primary(options.primary_timeout)
        run = f"runs/{opening['id']}"
        lease_deadline = _server_deadline(
            opened, "lease_ms", sent_at, sent_at + _MAX_LEASE_SECONDS + options.decision_seconds
        )
        try:
            try:
                return await primary(options.primary_timeout)
            except Exception as original:
                if failure_status(original) == "cancelled":
                    raise
                return await self._retry_async(
                    active, run, original, callbacks, options, verify, lease_deadline
                )
        finally:
            await self._async_request(f"{run}/close", {}, monotonic() + 0.25)

    async def _retry_async(
        self,
        active: ActiveExecution,
        run: str,
        original: Exception,
        callbacks: _Callbacks[Awaitable[R]],
        options: RecoveryOptions,
        verify: Callable[[R], bool] | None,
        lease_deadline: float,
    ) -> R:
        deadline = min(lease_deadline, monotonic() + options.budget_seconds)
        failure = original
        for number in range(1, options.max_attempts + 1):
            if not active.active or self._disabled.is_set() or monotonic() >= deadline:
                break
            action = str(uuid4())
            sent_at = monotonic()
            proposal = await self._async_request(
                f"{run}/attempts",
                _attempt(action, number, failure, handoff="REPAIR_HANDOFF" in callbacks.callbacks),
                deadline,
            )
            path = f"{run}/attempts/{action}"
            separate = False
            if proposal is not None and proposal.get("id") == action and options.retry_safe:
                separate = bool(
                    options.decision_seconds and proposal.get("status") == "PENDING_APPROVAL"
                )
                if separate:
                    deadline = min(lease_deadline, sent_at + options.decision_seconds)
                deadline = _server_deadline(proposal, "remaining_ms", sent_at, deadline)
                if proposal.get("status") == "PENDING_APPROVAL":
                    proposal, deadline = await self._wait_for_approval_async(
                        active, path, proposal, deadline
                    )
            approved = self._authorized(action, proposal, callbacks)
            if proposal is None or approved is None or not options.retry_safe:
                break
            callback, delay_seconds = approved
            if monotonic() + delay_seconds >= deadline:
                break
            await asyncio.sleep(delay_seconds)
            if not active.active or self._disabled.is_set():
                break
            sent_at = monotonic()
            granted = await self._async_request(f"{path}/claim", {}, deadline)
            if separate:
                if monotonic() >= deadline:
                    break
                deadline = min(lease_deadline, sent_at + options.budget_seconds)
            claim_deadline = self._claim_deadline(granted, action, proposal, sent_at, deadline)
            if claim_deadline is None or not active.active:
                break
            remaining = claim_deadline - monotonic()
            if remaining <= 0:
                break
            self._count("attempted")
            try:
                value = await _within_timeout(callback(remaining), timeout=remaining)
                if verify is not None and not verify(value):
                    raise RecoveryFailure("UNKNOWN")
                if proposal["strategy"] == "REPAIR_HANDOFF" and monotonic() >= claim_deadline:
                    raise RecoveryFailure("TIMEOUT")
            except Exception as error:
                if failure_status(error) == "cancelled":
                    await self._outcome_async(f"{path}/outcome", "CANCELLED", "cancelled", deadline)
                    raise
                failure = error
                status, evidence = "FAILED", "callback_failed"
            except asyncio.CancelledError:
                confirmed = await self._outcome_async(
                    f"{path}/outcome", "CANCELLED", "cancelled", deadline
                )
                self._report("CANCELLED", confirmed)
                raise
            else:
                status = "SUCCEEDED"
                evidence = "successful_return" if verify is None else "validated_result"
            confirmed = await self._outcome_async(f"{path}/outcome", status, evidence, deadline)
            self._report(status, confirmed)
            if status == "SUCCEEDED":
                return value
            if not confirmed:
                break
        raise original
