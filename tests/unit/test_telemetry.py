import json
from threading import Event
from typing import Any

import httpx
import pytest

from dixguard import Supervisor, TelemetryStats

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
        assert len(backend.events[sdk.project_id]) == 3
    assert len(attempts) == 2
    assert attempts[0] == attempts[1]


@pytest.mark.parametrize(("failure", "count"), [("network", 3), (429, 3), (400, 1), ("bug", 1)])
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

    sdk = Supervisor(key, URL, queue_capacity=2, batch_size=1, transport=BlockingTransport(handle))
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
    finally:
        release.set()
        assert sdk.close(3)
    assert closed.is_set()
    assert sdk.telemetry_stats == TelemetryStats(2, 2, 3, 0, 0)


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
