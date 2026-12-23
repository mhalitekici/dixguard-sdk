import json
from threading import Event
from typing import Any

import httpx
import pytest

from dixguard import Supervisor, TelemetryDeliveryStats, TelemetryStats
from dixguard import telemetry as telemetry_module

from ..fixtures.backend import MockBackend

URL = "https://dixguard.example"


def test_deduplicates_after_backend_commits_but_response_is_lost(backend: MockBackend) -> None:
    key = next(iter(backend.keys))
    attempts: list[Any] = []

    def handle(request: httpx.Request) -> httpx.Response:
        response = backend.handle(request)
        if request.url.path == "/v1/events":
            attempts.append(json.loads(request.content))
            if len(attempts) == 1:
                raise httpx.ReadTimeout("response lost", request=request)
        return response

    with Supervisor(key, URL, retry_backoff=0.001, transport=httpx.MockTransport(handle)) as sdk:
        wrapped = sdk.agent(lambda: 42, name="answer")
        assert wrapped() == 42
        assert sdk.flush()
        assert sdk.telemetry_stats == TelemetryStats(3, 3, 0, 0, 0)
        assert sdk.telemetry_delivery_stats == TelemetryDeliveryStats(acknowledged_after_retry=3)
        assert len(backend.events[sdk.project_id]) == 3
    assert len(attempts) == 2
    assert attempts[0] == attempts[1]


@pytest.mark.parametrize(("failure", "count"), [("network", 4), (429, 4), (400, 1), ("bug", 1)])
def test_retry_limit_and_delivery_failure_leave_agent_exception_intact(
    backend: MockBackend, failure: str | int, count: int
) -> None:
    key = next(iter(backend.keys))
    attempts = 0
    original = LookupError("original caller exception")

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        if request.url.path != "/v1/events":
            return backend.handle(request)
        attempts += 1
        if failure == "network":
            raise httpx.ConnectError("unavailable", request=request)
        if failure == "bug":
            raise RuntimeError("broken injected transport")
        assert isinstance(failure, int)
        return httpx.Response(failure)

    with Supervisor(key, URL, retry_backoff=0.001, transport=httpx.MockTransport(handle)) as sdk:

        @sdk.agent()
        def fail() -> None:
            raise original

        with pytest.raises(LookupError) as caught:
            fail()
        assert caught.value is original
        assert sdk.flush()
        assert sdk.telemetry_stats == TelemetryStats(3, 0, 0, 3, 0)
        assert sdk.telemetry_delivery_stats == (
            TelemetryDeliveryStats(unconfirmed=3)
            if failure == "bug"
            else TelemetryDeliveryStats(confirmed_failed=3)
        )
        assert not backend.events[sdk.project_id]
    assert attempts == count


def test_bounded_queue_counts_inflight_and_close_timeout_drains_later(backend: MockBackend) -> None:
    key = next(iter(backend.keys))
    sending, release, closed = Event(), Event(), Event()

    class BlockingTransport(httpx.MockTransport):
        def close(self) -> None:
            closed.set()
            super().close()

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/events":
            sending.set()
            assert release.wait(5)
        return backend.handle(request)

    sdk = Supervisor(
        key,
        URL,
        queue_capacity=2,
        batch_size=1,
        transport=BlockingTransport(handle),
        queue_diagnostics=True,
    )
    try:
        wrapped = sdk.agent(lambda: "normal return", name="busy")
        assert sending.wait(3)
        assert wrapped() == "normal return"
        assert sdk.telemetry_stats == TelemetryStats(2, 0, 1, 0, 2)
        assert not sdk.flush(0)
        assert not sdk.close(0)
        assert not closed.is_set()
        assert wrapped() == "normal return"
        assert sdk.telemetry_stats == TelemetryStats(2, 0, 3, 0, 2)
        assert sdk.telemetry_delivery_stats.overflow == 1
        diagnostics = sdk.telemetry_queue_diagnostics
        assert diagnostics is not None
        assert diagnostics.capacity == diagnostics.peak_pending == 2
        assert diagnostics.accepted == {"agent.registered": 1, "execution.started": 1}
        assert diagnostics.overflow == {"execution.completed": 1}
    finally:
        release.set()
        assert sdk.close(3)
    assert closed.is_set()
    assert sdk.telemetry_stats == TelemetryStats(2, 2, 3, 0, 0)
    assert sdk.telemetry_queue_diagnostics == diagnostics


def test_terminal_rejection_keeps_an_earlier_lost_commit_ack_unconfirmed(
    backend: MockBackend,
) -> None:
    key = next(iter(backend.keys))
    committed = False

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal committed
        if request.url.path != "/v1/events":
            return backend.handle(request)
        if committed:
            return httpx.Response(401)
        response = backend.handle(request)
        assert response.status_code == 204
        committed = True
        raise httpx.ReadTimeout("response lost", request=request)

    with Supervisor(key, URL, retry_backoff=0.001, transport=httpx.MockTransport(handle)) as sdk:
        assert sdk.agent(lambda: 42, name="possibly-committed")() == 42
        assert sdk.flush()
        assert len(backend.events[sdk.project_id]) == 3
        assert sdk.telemetry_stats.undelivered == 3
        assert sdk.telemetry_delivery_stats == TelemetryDeliveryStats(unconfirmed=3)


def test_close_can_resume_during_transient_delivery_backoff(
    backend: MockBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = next(iter(backend.keys))
    sleeping, online = Event(), Event()
    attempts: list[bytes] = []

    def backoff(_: float) -> None:
        sleeping.set()
        assert online.wait(5)

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/events":
            attempts.append(request.content)
            if not online.is_set():
                raise httpx.ConnectError("fixture offline", request=request)
        return backend.handle(request)

    monkeypatch.setattr(telemetry_module, "sleep", backoff)
    sdk = Supervisor(key, URL, flush_interval=60, transport=httpx.MockTransport(handle))
    try:
        assert sdk.agent(lambda: 42, name="transient-outage")() == 42
        assert not sdk.close(0)
        assert sleeping.wait(3)
        assert not sdk.close(0)
        assert sdk.telemetry_stats.pending == 3
    finally:
        online.set()
        assert sdk.close(3)

    assert len(attempts) == 2 and attempts[0] == attempts[1]
    assert sdk.telemetry_delivery_stats == TelemetryDeliveryStats(acknowledged_after_retry=3)
    assert len(backend.events[sdk.project_id]) == 3


def test_background_interval_sends_partial_batch(backend: MockBackend) -> None:
    accepted = Event()
    key = next(iter(backend.keys))

    def handle(request: httpx.Request) -> httpx.Response:
        response = backend.handle(request)
        if request.url.path == "/v1/events":
            accepted.set()
        return response

    with Supervisor(key, URL, flush_interval=0.01, transport=httpx.MockTransport(handle)) as sdk:
        sdk.agent(lambda: None, name="registered-only")
        assert accepted.wait(3)
        assert sdk.flush()
        assert sdk.telemetry_stats.delivered == 1
