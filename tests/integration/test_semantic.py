import asyncio
import json
from typing import Any

import httpx
import pytest

from dixguard import (
    Checkpoint,
    CheckpointProvenance,
    Contract,
    Handoff,
    SemanticFailure,
    SemanticMonitor,
    recovery,
)
from tests.integration.test_recovery import Control

SCHEMA = Contract("fact_input", "2", {"entities": list}, lambda value: bool(value))
ROUTE = Handoff(SCHEMA, "extract", "fact_check")
EXPECTED = CheckpointProvenance("workflow-a", "revision-2")


class SemanticControl(Control):
    def __init__(self, *, negotiated: bool = True) -> None:
        super().__init__()
        self.strategy = "REPAIR_HANDOFF"
        self.negotiated = negotiated
        self.spans: list[dict[str, Any]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        assert b"sensitive" not in request.content
        if path == "/v2/spans":
            self.spans.extend(json.loads(request.content)["spans"])
            return httpx.Response(204)
        reply = super().__call__(request)
        if path == "/v1/connection" and self.negotiated:
            assert request.headers["x-dixguard-semantic"] == "1"
            body = reply.json()
            assert request.headers["x-dixguard-handoff-scope"] == "1"
            body["capabilities"].extend(("spans", "semantic_v1", "handoff_scope_v1"))
            return httpx.Response(200, json=body)
        return reply


@pytest.mark.parametrize("asynchronous", [False, True])
def test_repair_recovers_from_one_lost_poll_and_outcome_without_replaying_callback(
    asynchronous: bool,
) -> None:
    class InterruptedControl(SemanticControl):
        def __call__(self, request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/approval-status") and not self.polls:
                self.polls += 1
                raise httpx.ReadTimeout("fixture poll interrupted")
            if request.url.path.endswith("/outcome") and not self.outcomes:
                super().__call__(request)
                raise httpx.ReadTimeout("fixture outcome acknowledgement interrupted")
            return super().__call__(request)

    control = InterruptedControl()
    control.decisions = ["APPROVED"]
    calls = 0

    def recompute(_: float) -> dict[str, list[str]]:
        nonlocal calls
        calls += 1
        return {"entities": ["verified"]}

    async def arecompute(timeout: float) -> dict[str, list[str]]:
        return recompute(timeout)

    with control.supervisor() as sdk:
        monitor = SemanticMonitor(sdk)
        if asynchronous:

            @sdk.agent
            async def arun() -> dict[str, list[str]]:
                return await monitor.handoff_async(ROUTE, {}, recompute=arecompute, retry_safe=True)

            assert asyncio.run(arun()) == {"entities": ["verified"]}
        else:

            @sdk.agent
            def run() -> dict[str, list[str]]:
                return monitor.handoff(ROUTE, {}, recompute=recompute, retry_safe=True)

            assert run() == {"entities": ["verified"]}
        assert sdk.recovery_stats.unconfirmed == 0
    assert calls == control.claims == 1
    assert control.outcomes == [{"status": "SUCCEEDED", "verification": "validated_result"}] * 2


@pytest.mark.parametrize(
    "case", ["valid", "invalid", "checkpoint", "stale", "foreign", "unsafe", "legacy", "lost_claim"]
)
def test_repair_only_for_authorized_validated_replacement(case: str) -> None:
    control = SemanticControl(negotiated=case != "legacy")
    control.lost_claim = case == "lost_claim"
    calls = 0

    def recompute(timeout: float) -> dict[str, list[str]]:
        nonlocal calls
        assert timeout > 0
        calls += 1
        return {} if case == "invalid" else {"entities": ["sensitive replacement"]}

    def restore(timeout: float) -> Checkpoint[dict[str, list[str]]]:
        nonlocal calls
        calls += 1
        provenance = (
            CheckpointProvenance("workflow-a", "revision-1")
            if case == "stale"
            else CheckpointProvenance("workflow-b", "revision-2")
            if case == "foreign"
            else EXPECTED
        )
        return Checkpoint(
            "fact_input",
            "2",
            "extract",
            "fact_check",
            {
                "entities": ["sensitive checkpoint"],
            },
            provenance,
        )

    with control.supervisor() as sdk:
        monitor = SemanticMonitor(sdk)

        @sdk.agent
        def worker() -> dict[str, list[str]]:
            return monitor.handoff(
                ROUTE,
                {"other": ["sensitive input"]},
                retry_safe=case != "unsafe",
                recompute=None if case in {"checkpoint", "stale", "foreign"} else recompute,
                restore=restore if case in {"checkpoint", "stale", "foreign"} else None,
                checkpoint_provenance=EXPECTED,
            )

        if case in {"valid", "checkpoint"}:
            assert worker()["entities"]
            assert control.outcomes == [{"status": "SUCCEEDED", "verification": "validated_result"}]
        else:
            with pytest.raises(SemanticFailure, match="Semantic contract") as original:
                worker()
            assert original.value.reason == "missing_required"
        assert sdk.flush(3)

    if case in {"legacy", "unsafe", "lost_claim"}:
        assert calls == 0
    else:
        assert calls == 1 and control.claims == 1
        assert control.invocations[0]["strategies"] == ["REPAIR_HANDOFF"]
        proposal = control.proposals[0]
        assert proposal["semantic"]["reason"] == "missing_required"
        assert any(span["span_id"] == proposal["span_id"] for span in control.spans)
    if case in {"stale", "foreign", "invalid"}:
        assert control.outcomes == [{"status": "FAILED", "verification": "callback_failed"}]


def test_semantic_repair_keeps_native_cancellation() -> None:
    control = SemanticControl()

    async def exercise() -> None:
        started = asyncio.Event()
        with control.supervisor() as sdk:
            monitor = SemanticMonitor(sdk)

            async def recompute(_: float) -> dict[str, list[str]]:
                started.set()
                await asyncio.sleep(60)
                return {"entities": []}

            @sdk.agent
            async def worker() -> None:
                data: dict[str, list[str]] = {}
                await monitor.handoff_async(ROUTE, data, recompute=recompute, retry_safe=True)

            task = asyncio.create_task(worker())
            await asyncio.wait_for(started.wait(), 3)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(exercise())
    assert control.claims == 1
    assert control.outcomes == [{"status": "CANCELLED", "verification": "cancelled"}]


def test_checkpoint_restore_without_expected_provenance_stays_local() -> None:
    control = SemanticControl()
    with control.supervisor() as sdk:
        monitor = SemanticMonitor(sdk)

        @sdk.agent
        def worker() -> None:
            data: dict[str, list[str]] = {}
            monitor.handoff(
                ROUTE,
                data,
                retry_safe=True,
                restore=lambda _: Checkpoint(
                    "fact_input", "2", "extract", "fact_check", {"entities": []}
                ),
            )

        with pytest.raises(SemanticFailure):
            worker()
    assert control.claims == 0


@pytest.mark.parametrize("asynchronous", [False, True])
def test_late_repair_completion_never_returns_a_candidate(
    monkeypatch: pytest.MonkeyPatch,
    asynchronous: bool,
) -> None:
    control = SemanticControl()
    now = 100.0
    monkeypatch.setattr(recovery, "monotonic", lambda: now)

    def finish(timeout: float) -> dict[str, list[str]]:
        nonlocal now
        now += timeout + 0.01
        return {"entities": ["local"]}

    with control.supervisor() as sdk:
        monitor = SemanticMonitor(sdk)
        pending: dict[str, list[str]] = {}
        if asynchronous:

            async def finish_async(timeout: float) -> dict[str, list[str]]:
                return finish(timeout)

            @sdk.agent
            async def async_worker() -> None:
                await monitor.handoff_async(ROUTE, pending, retry_safe=True, recompute=finish_async)

            with pytest.raises(SemanticFailure):
                asyncio.run(async_worker())
        else:

            @sdk.agent
            def worker() -> None:
                monitor.handoff(ROUTE, pending, retry_safe=True, recompute=finish)

            with pytest.raises(SemanticFailure):
                worker()
    assert control.claims == 1
    assert all(outcome["status"] != "SUCCEEDED" for outcome in control.outcomes)


def test_version_change_is_an_observation_and_quality_gate_is_distinct() -> None:
    control = SemanticControl()
    with control.supervisor() as sdk:
        monitor = SemanticMonitor(sdk)
        labels = dict(
            prompt_version="p2", baseline_prompt="p1", model_version="m1", baseline_model="m1"
        )
        monitor.quality(SCHEMA, score=8500, baseline_score=8500, minimum_drop=500, **labels)
        with pytest.raises(SemanticFailure):
            monitor.quality(SCHEMA, score=7000, baseline_score=8500, minimum_drop=500, **labels)
        with pytest.raises(SemanticFailure):
            monitor.transition(ROUTE, source="parse", target="fact_check")
        with pytest.raises(SemanticFailure):
            monitor.check(SCHEMA, {"entities": "sensitive"}, stage="output")
        assert sdk.flush(3)
    signals = {span["semantic"]["reason"]: span["status"] for span in control.spans}
    assert signals == {
        "version_change": "completed",
        "quality_regression": "failed",
        "unexpected_transition": "failed",
        "invalid_type": "failed",
    }
    assert control.proposals == []
