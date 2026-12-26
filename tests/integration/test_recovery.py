import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import httpx
import pytest

from dixguard import Fallback, RecoveryFailure, RecoveryOptions, Supervisor, recovery

KEY = "dgr_" + "a" * 43
SAFE = RecoveryOptions(retry_safe=True)


class Control:
    def __init__(self) -> None:
        self.extended = False
        self.offered = True
        self.strategy = "RETRY_WITH_BACKOFF"
        self.provider: str | None = None
        self.bad_claim = False
        self.lost_claim = False
        self.lost_outcome = False
        self.wait_ms = 0
        self.lease_ms: int | None = None
        self.proposal_ms: int | None = None
        self.on_claim: Callable[[], None] | None = None
        self.invocations: list[dict[str, Any]] = []
        self.proposals: list[dict[str, Any]] = []
        self.outcomes: list[dict[str, Any]] = []
        self.decisions: list[str] | None = None
        self.polls = 0
        self.claims = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        import json

        assert b"sensitive" not in request.content
        path = request.url.path
        if path == "/v1/connection":
            capabilities = (
                ["recovery_v1"]
                if self.offered and request.headers.get("X-DixGuard-Recovery") == "1"
                else []
            )
            if capabilities and self.decisions is not None:
                capabilities.append("recovery_approval_v1")
                if self.extended and request.headers.get("X-DixGuard-Decision") == "1":
                    capabilities.append("decision_window_v1")
            return httpx.Response(
                200,
                json={
                    "project_id": "project",
                    "protocol_version": 2,
                    "capabilities": capabilities,
                },
            )
        if path == "/v1/agents":
            return httpx.Response(200, json={"agent_id": "agent"})
        if path == "/v1/events":
            assert request.headers["Authorization"] != "Bearer " + KEY
            return httpx.Response(204)
        assert request.headers["Authorization"] == "Bearer " + KEY
        body = json.loads(request.content)
        if path == "/v2/recovery/runs":
            self.invocations.append(body)
            lease = {} if self.lease_ms is None else {"lease_ms": self.lease_ms}
            return httpx.Response(201, json={"id": body["id"], **lease})
        if path.endswith("/attempts"):
            self.proposals.append(body)
            budget = {} if self.proposal_ms is None else {"remaining_ms": self.proposal_ms}
            return httpx.Response(
                201,
                json={
                    "status": "PENDING_APPROVAL" if self.decisions is not None else "AUTHORIZED",
                    "id": body["id"],
                    "strategy": self.strategy,
                    "provider": self.provider,
                    "wait_ms": self.wait_ms,
                    **budget,
                },
            )
        if path.endswith("/approval-status"):
            assert self.decisions is not None
            self.polls += 1
            return httpx.Response(
                200,
                json={
                    "status": self.decisions.pop(0) if self.decisions else "PENDING",
                    "id": path.split("/")[-2],
                    "remaining_ms": 2000,
                    "wait_ms": 0,
                },
            )
        if path.endswith("/claim"):
            self.claims += 1
            if self.on_claim is not None:
                self.on_claim()
            if self.lost_claim:
                raise httpx.ReadTimeout("simulated lost claim")
            return httpx.Response(
                200,
                json={
                    "granted": not self.bad_claim,
                    "id": path.split("/")[-2],
                    "strategy": self.strategy,
                    "provider": self.provider,
                    "remaining_ms": 2000,
                },
            )
        if path.endswith("/outcome"):
            self.outcomes.append(body)
            if self.lost_outcome:
                raise httpx.ReadTimeout("simulated lost outcome")
        return httpx.Response(204)

    def supervisor(self) -> Supervisor:
        return Supervisor(
            "telemetry", "http://localhost", recovery_key=KEY, transport=httpx.MockTransport(self)
        )


def test_sync_retry_verifies_and_preserves_input_privacy() -> None:
    control = Control()
    calls = 0

    def provider(timeout: float) -> str:
        assert timeout > 0
        nonlocal calls
        calls += 1
        if calls < 3:
            response = httpx.Response(
                429,
                headers={"Retry-After": "0"},
                request=httpx.Request("POST", "https://provider.invalid"),
            )
            raise httpx.HTTPStatusError(
                "sensitive exception", request=response.request, response=response
            )
        return "sensitive output"

    with control.supervisor() as sdk:

        @sdk.agent
        def worker() -> str:
            return sdk.recover("infer", provider, options=SAFE, verify=lambda value: bool(value))

        assert worker() == "sensitive output"
        assert sdk.recovery_stats.succeeded == 1
        assert sdk.recovery_stats.attempted == 2
    assert [row["failure"] for row in control.proposals] == ["RATE_LIMIT", "RATE_LIMIT"]
    assert [row["verification"] for row in control.outcomes] == [
        "callback_failed",
        "validated_result",
    ]


@pytest.mark.parametrize(
    "reason",
    [
        "legacy",
        "disabled",
        "unsafe",
        "revoked",
        "lost_claim",
        "lost_outcome",
        "budget",
        "exhausted",
    ],
)
def test_stops_without_replaying_original_failure(reason: str) -> None:
    control = Control()
    control.offered = reason != "legacy"
    control.bad_claim = reason == "revoked"
    control.lost_claim = reason == "lost_claim"
    control.lost_outcome = reason == "lost_outcome"
    control.wait_ms = 10000 if reason == "budget" else 0
    calls = 0
    original = TimeoutError("sensitive original")

    def provider(_timeout: float) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise original
        raise RecoveryFailure("TIMEOUT")

    with control.supervisor() as sdk:
        if reason == "disabled":
            sdk.disable_recovery()

        @sdk.agent
        def worker() -> str:
            options = RecoveryOptions(retry_safe=reason != "unsafe")
            return sdk.recover("infer", provider, options=options)

        with pytest.raises(TimeoutError) as error:
            worker()
        assert error.value is original
        assert calls == {"exhausted": 3, "lost_outcome": 2}.get(reason, 1)
        assert sdk.recovery_stats.unconfirmed == int(reason in {"lost_claim", "lost_outcome"})


@pytest.mark.parametrize("mode", ["switch", "reduce", "unapproved", "invalid_result", "cancelled"])
def test_async_recovery(mode: str) -> None:
    control = Control()
    control.strategy = "REDUCE_CONTEXT" if mode == "reduce" else "SWITCH_PROVIDER"
    control.provider = "foreign" if mode == "unapproved" else "backup" if mode != "reduce" else None
    original = RecoveryFailure(
        "TOKEN_LIMIT_EXCEEDED" if mode == "reduce" else "PROVIDER_UNAVAILABLE"
    )

    async def scenario() -> None:
        calls = 0
        started = asyncio.Event()

        async def provider(_timeout: float) -> str:
            raise original

        async def fallback(timeout: float) -> str:
            nonlocal calls
            assert timeout > 0
            calls += 1
            started.set()
            if mode == "cancelled":
                await asyncio.Event().wait()
            return "sensitive output"

        with control.supervisor() as sdk:

            @sdk.agent
            async def worker() -> str:
                alternative: Fallback[Awaitable[str]] = Fallback("backup", fallback, 2)
                return await sdk.recover_async(
                    "infer",
                    provider,
                    options=SAFE,
                    fallback=alternative,
                    reduce_context=fallback,
                    verify=lambda _: mode != "invalid_result",
                )

            if mode == "cancelled":
                task = asyncio.create_task(worker())
                await asyncio.wait_for(started.wait(), timeout=2)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
                assert sdk.recovery_stats.cancelled == 1
            elif mode in {"unapproved", "invalid_result"}:
                with pytest.raises(RecoveryFailure) as error:
                    await worker()
                assert error.value is original
                assert calls == (0 if mode == "unapproved" else 2)
            else:
                assert await worker() == "sensitive output" and calls == 1

    asyncio.run(scenario())


def test_healthy_call_and_invalid_options() -> None:
    control = Control()
    with control.supervisor() as sdk:

        @sdk.agent
        def worker() -> str:
            return sdk.recover("infer", lambda _timeout: "ok", options=SAFE)

        assert worker() == "ok" and not control.proposals
    with pytest.raises(ValueError):
        RecoveryOptions(max_attempts=6)
    with pytest.raises(ValueError):
        Fallback("backup", lambda _: "ok", -1)


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("bound", ["lease", "authorization"])
def test_oversized_claim_cannot_extend_monotonic_deadline(
    monkeypatch: pytest.MonkeyPatch, async_mode: bool, bound: str
) -> None:
    control = Control()
    start = 10.0
    clock = [start]
    monkeypatch.setattr(recovery, "monotonic", lambda: clock[0])
    control.on_claim = lambda: clock.__setitem__(0, start + 0.3)
    if bound == "lease":
        control.lease_ms = 250
    else:
        control.proposal_ms = 250
    error = TimeoutError("original")
    calls = 0

    def primary(_: float) -> str:
        nonlocal calls
        calls += 1
        raise error

    async def async_primary(timeout: float) -> str:
        return primary(timeout)

    with control.supervisor() as sdk:

        @sdk.agent
        def worker() -> str:
            return sdk.recover("infer", primary, options=SAFE)

        @sdk.agent
        async def async_worker() -> str:
            return await sdk.recover_async("infer", async_primary, options=SAFE)

        with pytest.raises(TimeoutError) as found:
            if async_mode:
                asyncio.run(async_worker())
            else:
                worker()
        assert found.value is error
        assert calls == 1 and len(control.proposals) == 1
        assert not control.outcomes and sdk.recovery_stats.attempted == 0


def test_same_label_calls_have_distinct_invocation_ids_in_one_execution() -> None:
    control = Control()

    async def scenario() -> None:
        with control.supervisor() as sdk:

            async def prime(_: float) -> str:
                return "healthy"

            @sdk.agent
            async def worker() -> list[str]:
                return list(
                    await asyncio.gather(
                        sdk.recover_async("infer", prime, options=SAFE),
                        sdk.recover_async("infer", prime, options=SAFE),
                    )
                )

            assert await worker() == ["healthy", "healthy"]

    asyncio.run(scenario())
    assert len(control.invocations) == 2
    assert len({call["execution_id"] for call in control.invocations}) == 1
    assert len({call["id"] for call in control.invocations}) == 2


def test_no_local_strategy_skips_recovery_handshake() -> None:
    control = Control()
    with control.supervisor() as sdk:

        @sdk.agent
        def worker() -> str:
            return sdk.recover("infer", lambda _: "healthy", options=RecoveryOptions(retry=False))

        assert worker() == "healthy"
        assert not control.invocations


@pytest.mark.parametrize("decision", ["APPROVED", "REJECTED", "EXPIRED"])
def test_approval_is_polled_and_only_approved_attempt_is_claimed(decision: str) -> None:
    control = Control()
    control.decisions = ["PENDING", decision]
    original = TimeoutError("original")
    calls = 0

    def provider(_: float) -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise original
        return "ok"

    with control.supervisor() as sdk:

        @sdk.agent
        def worker() -> str:
            return sdk.recover("infer", provider, options=SAFE)

        if decision == "APPROVED":
            assert worker() == "ok"
        else:
            with pytest.raises(TimeoutError) as found:
                worker()
            assert found.value is original
        assert control.polls == 2
        assert control.claims == int(decision == "APPROVED")


def test_cancellation_during_approval_wait_never_claims(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    control = Control()
    control.decisions = ["APPROVED"]
    offload = asyncio.to_thread

    async def scenario() -> None:
        task: asyncio.Task[str]

        async def finish_approval(call: Callable[..., Any], path: str, *args: Any) -> Any:
            if not path.endswith("/approval-status"):
                return await offload(call, path, *args)
            # Deliver the approval and caller cancellation on the same loop turn.
            approved = call(path, *args)
            asyncio.get_running_loop().call_soon(task.cancel)
            return approved

        monkeypatch.setattr(asyncio, "to_thread", finish_approval)

        async def provider(_: float) -> str:
            raise TimeoutError("original")

        with control.supervisor() as sdk:

            @sdk.agent
            async def worker() -> str:
                return await sdk.recover_async("infer", provider, options=SAFE)

            task = asyncio.create_task(worker())
            with pytest.raises(asyncio.CancelledError):
                await task
            assert control.polls == 1 and control.claims == 0
            assert not control.outcomes

    asyncio.run(scenario())


def test_cancellation_racing_callback_completion_records_cancelled() -> None:
    control = Control()

    async def scenario() -> None:
        calls = 0

        async def provider(_: float) -> str:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise TimeoutError("original")
            asyncio.get_running_loop().call_soon(task.cancel)
            return "finished"

        with control.supervisor() as sdk:

            @sdk.agent
            async def worker() -> str:
                return await sdk.recover_async("infer", provider, options=SAFE)

            task = asyncio.create_task(worker())
            with pytest.raises(asyncio.CancelledError):
                await task
            assert sdk.recovery_stats.cancelled == 1
        assert calls == 2 and control.claims == 1
        assert control.outcomes == [{"status": "CANCELLED", "verification": "cancelled"}]

    asyncio.run(scenario())


@pytest.mark.parametrize("extended", [True, False])
def test_review_opt_in_and_local_callback_cap(extended: bool) -> None:
    control = Control()
    control.extended = extended
    control.decisions = ["APPROVED"]
    control.proposal_ms = 180000
    options = RecoveryOptions(
        retry_safe=True, max_attempts=1, budget_seconds=0.25, decision_seconds=180
    )

    def primary(timeout: float) -> str:
        if timeout > 1:
            raise TimeoutError
        assert 0 < timeout <= 0.25
        return "ok"

    with control.supervisor() as sdk:

        @sdk.agent
        def worker() -> str:
            return sdk.recover("infer", primary, options=options)

        if extended:
            assert worker() == "ok"
            assert control.invocations[0]["decision_seconds"] == 180
        else:
            with pytest.raises(TimeoutError):
                worker()
            assert not control.invocations
    with pytest.raises(ValueError):
        RecoveryOptions(decision_seconds=180)


def test_async_decision_window_is_independent_of_callback_cap() -> None:
    control = Control()
    control.extended = True
    control.decisions = ["PENDING", "APPROVED"]
    control.proposal_ms = 180000
    options = RecoveryOptions(
        retry_safe=True, max_attempts=1, budget_seconds=0.25, decision_seconds=180
    )

    async def primary(timeout: float) -> str:
        if timeout > 1:
            raise TimeoutError
        assert 0 < timeout <= 0.25
        return "verified"

    with control.supervisor() as sdk:

        @sdk.agent
        async def worker() -> str:
            return await sdk.recover_async("infer", primary, options=options)

        assert asyncio.run(worker()) == "verified"
        assert control.claims == 1 and control.polls == 2
