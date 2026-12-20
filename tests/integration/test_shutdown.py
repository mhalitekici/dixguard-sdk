import json
from collections.abc import Callable
from threading import Event, Thread

import httpx
import pytest

from dixguard import AuthenticationError, Supervisor

from ..fixtures.backend import MockBackend, serve_backend
from .test_advanced import Backend


class CloseSensitiveTransport(httpx.MockTransport):
    def __init__(
        self, handle: Callable[[httpx.Request], httpx.Response], blocked_path: str
    ) -> None:
        super().__init__(handle)
        self.blocked_path = blocked_path
        self.started = Event()
        self.release = Event()
        self.closed = Event()
        self.close_calls = 0

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == self.blocked_path and (
            path != "/v2/heartbeats" or json.loads(request.content)["stopped"]
        ):
            self.started.set()
            assert self.release.wait(10)
        if self.closed.is_set():
            raise httpx.ReadError("Transport was closed during request")
        return super().handle_request(request)

    def close(self) -> None:
        self.close_calls += 1
        self.closed.set()
        super().close()


@pytest.mark.parametrize("blocked_path", ["/v2/heartbeats", "/v1/events"])
def test_shutdown_keeps_transport_open_until_both_workers_finish(blocked_path: str) -> None:
    backend = Backend()
    transport = CloseSensitiveTransport(backend.request, blocked_path)
    sdk = Supervisor(
        "test-key",
        "http://127.0.0.1",
        batch_size=1,
        max_attempts=1,
        heartbeat_interval=1,
        transport=transport,
    )
    try:
        sdk.agent(lambda: None, name="worker")
        assert not sdk.close(0)
        assert transport.started.wait(3)
        assert sdk._heartbeat is not None
        if blocked_path == "/v2/heartbeats":
            assert sdk._telemetry.wait_closed(3)
            assert sdk.heartbeat_stats and not sdk.heartbeat_stats.stop_acknowledged
        else:
            assert sdk._heartbeat.wait_closed(3)
            assert sdk.heartbeat_stats and sdk.heartbeat_stats.stop_acknowledged
        assert not transport.closed.is_set()
        assert not sdk.close(0)
    finally:
        transport.release.set()
        assert sdk.close(3)
    assert sdk.close(0)
    assert transport.close_calls == 1
    assert sdk.heartbeat_stats and sdk.heartbeat_stats.stop_acknowledged
    assert sdk.telemetry_stats.acknowledged == 1


@pytest.mark.parametrize("status", [None, 200, 401])
def test_local_shutdown_without_protocol_acknowledgement(status: int | None) -> None:
    backend = Backend()

    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/heartbeats" and json.loads(request.content)["stopped"]:
            if status is None:
                raise httpx.ReadError("Simulated network interruption")
            return httpx.Response(status)
        return backend.request(request)

    sdk = Supervisor(
        "test-key",
        "http://127.0.0.1",
        heartbeat_interval=1,
        transport=httpx.MockTransport(handle),
    )
    assert sdk.close(3)
    stats = sdk.heartbeat_stats
    assert stats and stats.failed == 1 and stats.last_http_status == status
    assert not stats.stop_acknowledged
    assert sdk.close(0) and sdk.heartbeat_stats == stats


def test_startup_rejection_releases_injected_transport() -> None:
    transport = CloseSensitiveTransport(lambda request: httpx.Response(401), "/v2/heartbeats")
    with pytest.raises(AuthenticationError):
        Supervisor("test-key", "http://127.0.0.1", heartbeat_interval=1, transport=transport)
    assert transport.close_calls == 1


def test_failed_heartbeat_start_releases_both_clients(monkeypatch: pytest.MonkeyPatch) -> None:
    transport = CloseSensitiveTransport(Backend().request, "/v2/heartbeats")
    start = Thread.start

    def fail_heartbeat(thread: Thread) -> None:
        if thread.name == "dixguard-heartbeat":
            raise RuntimeError("Simulated worker startup failure")
        start(thread)

    monkeypatch.setattr(Thread, "start", fail_heartbeat)
    with pytest.raises(RuntimeError, match="Simulated worker startup failure"):
        Supervisor("test-key", "http://127.0.0.1", heartbeat_interval=1, transport=transport)
    assert transport.closed.wait(3)
    assert transport.close_calls == 1


@pytest.mark.parametrize("inject_transport", [False, True])
def test_shutdown_sends_terminal_heartbeat_over_loopback_http(inject_transport: bool) -> None:
    advanced = Backend()

    class HttpBackend(MockBackend):
        def handle(self, request: httpx.Request) -> httpx.Response:
            return advanced.request(request)

    with serve_backend(HttpBackend()) as url:
        transport = httpx.HTTPTransport() if inject_transport else None
        sdk = Supervisor("test-key", url, heartbeat_interval=1, transport=transport)
        try:
            sdk.agent(lambda: None, name="worker")()
            assert sdk.flush(3)
        finally:
            assert sdk.close(3)
        assert sdk.close(0)
    assert sdk.heartbeat_stats and sdk.heartbeat_stats.stop_acknowledged
    terminal_packets = [
        body for path, body in advanced.captured if path == "/v2/heartbeats" and body["stopped"]
    ]
    assert len(terminal_packets) == 1
    assert terminal_packets[0]["agent_ids"] == [advanced.agent_id]
