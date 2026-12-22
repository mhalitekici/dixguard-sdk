import asyncio
import json
from typing import Any

import httpx
import pytest

from dixguard import Checkpoint, Contract, Handoff, SemanticFailure, SemanticMonitor
from tests.integration.test_recovery import Control

SCHEMA = Contract("fact_input", "2", {"entities": list}, lambda value: bool(value))
ROUTE = Handoff(SCHEMA, "extract", "fact_check")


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
            body["capabilities"].extend(("spans", "semantic_v1", "handoff_repair_v1"))
            return httpx.Response(200, json=body)
        return reply


@pytest.mark.parametrize(
    "case", ["valid", "invalid", "checkpoint", "stale", "unsafe", "legacy", "lost_claim"]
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
        return Checkpoint(
            "fact_input",
            "1" if case == "stale" else "2",
            "extract",
            "fact_check",
            {
                "entities": ["sensitive checkpoint"],
            },
        )

    with control.supervisor() as sdk:
        monitor = SemanticMonitor(sdk)

        @sdk.agent
        def worker() -> dict[str, list[str]]:
            return monitor.handoff(
                ROUTE,
                {"other": ["sensitive input"]},
                retry_safe=case != "unsafe",
                recompute=None if case in {"checkpoint", "stale"} else recompute,
                restore=restore if case in {"checkpoint", "stale"} else None,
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
    if case in {"stale", "invalid"}:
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
