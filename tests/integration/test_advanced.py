import asyncio
import json
from threading import Event, Lock
from typing import Any
from uuid import uuid4

import httpx
import pytest

from dixguard import ConfigurationError, Supervisor, TraceContext


class Backend:
    def __init__(self) -> None:
        self.condition = Lock()
        self.captured: list[tuple[str, dict[str, Any]]] = []
        self.ready = Event()
        self.disconnected = Event()
        self.revoked = Event()
        self.agent_heartbeat = Event()
        self.heartbeat_rejected = Event()
        self.agent_id = str(uuid4())
        self.legacy = False
        self.diagnostics = False
        self.delivery = False
        self.event_status = 204
        self.span_limit = 100

    def request(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content) if request.content else {}
        with self.condition:
            self.captured.append((path, body))
        if path == "/v1/connection":
            assert request.headers["x-dixguard-protocol"] == "2"
            result: dict[str, Any] = {"project_id": "project"}
            if not self.legacy:
                result.update(
                    protocol_version=2,
                    capabilities=["spans", "heartbeat"],
                    heartbeat_stale_seconds=3,
                    heartbeat_offline_seconds=4,
                )
            if self.diagnostics and request.headers.get("x-dixguard-diagnostics") == "1":
                result["capabilities"].append("failure_details")
            if self.delivery and request.headers.get("x-dixguard-delivery") == "1":
                result["capabilities"].append("delivery_counters_v1")
            return httpx.Response(200, json=result)
        if path == "/v1/agents":
            return httpx.Response(200, json={"agent_id": self.agent_id})
        if path == "/v2/heartbeats":
            self.ready.set()
            if self.disconnected.is_set():
                self.heartbeat_rejected.set()
                raise httpx.ConnectError("simulated network interruption")
            if self.revoked.is_set():
                self.heartbeat_rejected.set()
                return httpx.Response(401)
            if body["agent_ids"] == [self.agent_id]:
                self.agent_heartbeat.set()
        if path == "/v2/spans" and len(body["spans"]) > self.span_limit:
            return httpx.Response(413)
        if path == "/v1/events":
            return httpx.Response(self.event_status)
        return httpx.Response(204)

    def supervisor(self, interval: float | None = 1) -> Supervisor:
        return Supervisor(
            "test-key",
            "http://127.0.0.1",
            heartbeat_interval=interval,
            transport=httpx.MockTransport(self.request),
            app_version="sample-2",
        )


def test_heartbeat_recovers_and_confirms_stop() -> None:
    backend = Backend()
    backend.disconnected.set()
    with backend.supervisor() as sdk:
        assert backend.heartbeat_rejected.wait(3)
        backend.disconnected.clear()
        sdk.agent(lambda: None, name="worker")
        assert backend.agent_heartbeat.wait(3)
        with backend.supervisor() as replica:
            assert sdk.runtime_id != replica.runtime_id
            assert replica.capabilities == {"spans", "heartbeat"}
        assert sdk.flush(3)
        assert sdk.telemetry_stats.acknowledged == sdk.telemetry_stats.queued == 1
    stats = sdk.heartbeat_stats
    assert stats and stats.failed >= 1 and stats.acknowledged >= 1 and stats.stop_acknowledged


def test_revoked_heartbeats_do_not_confirm_shutdown() -> None:
    backend = Backend()
    backend.revoked.set()
    sdk = backend.supervisor()
    assert backend.heartbeat_rejected.wait(3)
    assert sdk.close(3)
    stats = sdk.heartbeat_stats
    assert stats and stats.last_http_status == 401 and not stats.stop_acknowledged


@pytest.mark.parametrize("negotiated", [False, True])
def test_delivery_counters_are_reported_only_to_compatible_platforms(negotiated: bool) -> None:
    backend = Backend()
    backend.delivery = negotiated
    backend.event_status = 400
    with backend.supervisor() as sdk:
        sdk.agent(lambda: None, name="worker")()
        assert sdk.flush(3)
        assert sdk.telemetry_stats.undelivered > 0
    final = [body for path, body in backend.captured if path == "/v2/heartbeats"][-1]
    assert final["stopped"]
    if negotiated:
        assert final["delivery"] == {
            "dropped": 0,
            "undelivered": sdk.telemetry_stats.undelivered,
            "pending": 0,
        }
    else:
        assert "delivery" not in final


@pytest.mark.parametrize("interval", [0.0, float("nan"), 3.0])
def test_invalid_heartbeat_intervals(interval: float) -> None:
    with pytest.raises(ConfigurationError):
        Backend().supervisor(interval)


def test_concurrent_spans_propagation_and_privacy() -> None:
    backend = Backend()
    backend.span_limit = 1
    inherited = TraceContext(uuid4().hex, uuid4().hex[:16])
    assert TraceContext.from_traceparent(inherited.to_traceparent()) == inherited
    with backend.supervisor(None) as sdk:

        @sdk.agent
        async def child(fail: bool) -> None:
            with sdk.tool("lookup") as tool:
                await asyncio.sleep(0)
                if fail:
                    tool.set_error_code("TIMEOUT")
                    raise TimeoutError("private message")
            with sdk.llm("simulated", "sample/model") as llm:
                llm.set_usage(
                    input_tokens=0,
                    output_tokens=4,
                    total_tokens=4,
                    cost_amount=0,
                    cost_currency="USD",
                )

        async def run() -> None:
            with sdk.continue_trace(inherited), sdk.workflow("workflow-42"):
                assert sdk.trace_context() is not None
                outcomes = await asyncio.gather(child(False), child(True), return_exceptions=True)
                assert isinstance(outcomes[1], TimeoutError)
                task = asyncio.create_task(child(False))
                await asyncio.sleep(0)
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            assert sdk.trace_context() is None

        asyncio.run(run())
        assert sdk.flush(3)
        assert sdk.telemetry_stats.pending == sdk.telemetry_stats.undelivered == 0
    payloads = {
        span["span_id"]: span
        for path, body in backend.captured
        if path == "/v2/spans"
        for span in body["spans"]
    }
    assert len({span["trace_id"] for span in payloads.values()}) == 1
    workflow = next(span for span in payloads.values() if span["kind"] == "workflow")
    assert workflow["parent_span_id"] == inherited.span_id
    agents = [span for span in payloads.values() if span["kind"] == "agent"]
    assert {span["status"] for span in agents} == {"completed", "failed", "cancelled"}
    assert all(span["parent_span_id"] == workflow["span_id"] for span in agents)
    llm = next(span for span in payloads.values() if span["kind"] == "llm")
    assert llm["input_tokens"] == 0 and llm["cost_amount"] == 0
    assert payloads[llm["parent_span_id"]]["kind"] == "agent"
    assert "private message" not in json.dumps(backend.captured)


def test_legacy_capability_fallback_and_invalid_metadata() -> None:
    backend = Backend()
    backend.legacy = True
    with pytest.raises(ValueError):
        TraceContext.from_traceparent(f"00-{'0' * 32}-{'0' * 16}-01")
    with Supervisor(
        "test", "http://127.0.0.1", transport=httpx.MockTransport(backend.request)
    ) as sdk:
        assert sdk.capabilities == frozenset()
        assert sdk.heartbeat_stats is None
        with sdk.tool("lookup") as span, pytest.raises(ValueError):
            span.set_usage(total_tokens=5)
        with sdk.llm("simulator", "sample") as llm:
            with pytest.raises(ValueError):
                llm.set_usage(total_tokens=-1)
            with pytest.raises(ValueError):
                llm.set_usage(cost_amount=0.1)
        assert sdk.flush(2)
        assert sdk.telemetry_stats.dropped == 2
        assert sdk.telemetry_stats.delivered == 0
