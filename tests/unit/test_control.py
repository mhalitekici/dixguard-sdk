from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import uuid4

import httpx
import pytest

from dixguard import (
    AgentConflictError,
    AuthenticationError,
    ConfigurationError,
    ConnectionValidationError,
    RegistrationError,
    Supervisor,
    SupervisorClosedError,
)

from ..fixtures.backend import MockBackend

URL = "https://dixguard.example"


def agent() -> None:
    pass


def test_environment_and_explicit_configuration(
    backend: MockBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, second = backend.keys
    monkeypatch.setenv("DIXGUARD_API_KEY", first)
    monkeypatch.setenv("DIXGUARD_BASE_URL", URL)
    with Supervisor(transport=httpx.MockTransport(backend.handle)) as sdk:
        assert sdk.project_id == backend.keys[first]
        assert sdk.validate_connection() == sdk.project_id
    with Supervisor(second, URL, transport=httpx.MockTransport(backend.handle)) as sdk:
        assert sdk.project_id == backend.keys[second]
    with pytest.raises(AuthenticationError, match="Set DIXGUARD_API_KEY"):
        Supervisor("", URL)


def test_missing_and_malformed_credentials(
    backend: MockBackend, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DIXGUARD_API_KEY", raising=False)
    monkeypatch.delenv("DIXGUARD_BASE_URL", raising=False)
    with pytest.raises(AuthenticationError, match="Set DIXGUARD_API_KEY"):
        Supervisor(base_url=URL)
    key = next(iter(backend.keys))
    with pytest.raises(AuthenticationError, match="printable ASCII") as error:
        Supervisor(key + "\n", URL)
    assert key not in str(error.value)
    with pytest.raises(ConfigurationError, match="Set DIXGUARD_BASE_URL"):
        Supervisor(key)
    with pytest.raises(AuthenticationError, match="rejected"):
        Supervisor(uuid4().hex, URL, transport=httpx.MockTransport(backend.handle))


@pytest.mark.parametrize(
    "origin",
    [
        "http://192.0.2.1",
        "https://example.test/api",
        "https://example.test?",
        "https://example.test#",
        "https://user@example.test",
        "https://example.test\\@localhost",
        "https://localhost:bad",
        "https://[::1",
        "https://%65xample.test",
        "https://exam ple.test",
        "file://localhost",
    ],
)
def test_invalid_origins(origin: str) -> None:
    with pytest.raises(ConfigurationError):
        Supervisor(uuid4().hex, origin)


@pytest.mark.parametrize(
    "options",
    [
        {"timeout": 0},
        {"flush_interval": float("inf")},
        {"retry_backoff": float("nan")},
        {"shutdown_timeout": -1},
        {"queue_capacity": False},
        {"batch_size": 0},
        {"max_attempts": 11},
    ],
)
def test_invalid_delivery_settings(options: dict[str, Any]) -> None:
    with pytest.raises(ConfigurationError, match=next(iter(options))):
        Supervisor(uuid4().hex, URL, **options)


@pytest.mark.parametrize("endpoint", ["connection", "agents"])
@pytest.mark.parametrize(
    ("mode", "message"),
    [
        ("timeout", "timed out"),
        ("network", "Could not reach"),
        ("invalid", "invalid .* ID"),
        ("missing", "invalid .* ID"),
        ("unavailable", "HTTP 503"),
        ("redirect", "HTTP 307"),
        ("forbidden", "rejected"),
    ],
)
def test_control_errors_are_sanitized_and_redirects_are_not_followed(
    backend: MockBackend, endpoint: str, mode: str, message: str
) -> None:
    key = next(iter(backend.keys))
    calls: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if request.url.path != f"/v1/{endpoint}":
            return backend.handle(request)
        assert request.extensions["timeout"]["read"] == 0.25
        if mode == "timeout":
            raise httpx.ReadTimeout(key, request=request)
        if mode == "network":
            raise httpx.ConnectError(key, request=request)
        if mode == "invalid":
            return httpx.Response(200, text=key)
        if mode == "missing":
            return httpx.Response(200, json=[key])
        code = {"unavailable": 503, "redirect": 307, "forbidden": 403}[mode]
        return httpx.Response(code, headers={"Location": "https://unrelated.example"}, text=key)

    exception = (
        AuthenticationError
        if mode == "forbidden"
        else ConnectionValidationError
        if endpoint == "connection"
        else RegistrationError
    )
    with pytest.raises(exception, match=message) as error:
        with Supervisor(key, URL, timeout=0.25, transport=httpx.MockTransport(handle)) as sdk:
            sdk.agent(agent)
    assert error.value.__context__ is None
    assert key not in str(error.value)
    assert calls == (
        [f"{URL}/v1/connection"]
        if endpoint == "connection"
        else [f"{URL}/v1/connection", f"{URL}/v1/agents"]
    )


def test_idempotent_concurrent_registration_and_conflicts(backend: MockBackend) -> None:
    key = next(iter(backend.keys))
    with Supervisor(key, URL, transport=httpx.MockTransport(backend.handle)) as sdk:

        def register(_: int) -> object:
            return sdk.agent(agent, name="report", dependencies=["research", "research"])

        with ThreadPoolExecutor(4) as pool:
            registrations = list(pool.map(register, range(16)))
        assert all(wrapped is registrations[0] for wrapped in registrations)
        with pytest.raises(AgentConflictError):
            sdk.agent(agent, name="report", description="new description")
        with pytest.raises(AgentConflictError):
            sdk.agent(lambda: None, name="report")
        assert sdk.flush()
        assert [event["type"] for event in backend.events[sdk.project_id].values()] == [
            "agent.registered"
        ]
    with Supervisor(key, URL, transport=httpx.MockTransport(backend.handle)) as sdk:
        with pytest.raises(AgentConflictError):
            sdk.agent(agent, name="report", framework="Custom")
        sdk.agent(agent, name="report", dependencies=["research"])
        assert backend.agents[sdk.project_id]["report"][1]["dependencies"] == ["research"]
    assert sum(path == "/v1/agents" for _, _, path in backend.requests) == 3


def test_bound_method_registration_is_idempotent(backend: MockBackend) -> None:
    class Worker:
        def run(self) -> int:
            return 7

    key = next(iter(backend.keys))
    with Supervisor(key, URL, transport=httpx.MockTransport(backend.handle)) as sdk:
        worker = Worker()
        wrapped = sdk.agent(worker.run)
        assert sdk.agent(worker.run) is wrapped
        assert wrapped() == 7
        with pytest.raises(AgentConflictError):
            sdk.agent(Worker().run)


@pytest.mark.parametrize(
    "options",
    [
        {"name": " leading"},
        {"dependencies": ["agent"]},
        {"dependencies": "other"},
        {"framework": 123},
        {"metadata": {1: "not a JSON key"}},
        {"metadata": []},
        {"metadata": {"invalid": float("nan")}},
    ],
)
def test_invalid_agent_specifications(backend: MockBackend, options: dict[str, Any]) -> None:
    key = next(iter(backend.keys))
    with Supervisor(key, URL, transport=httpx.MockTransport(backend.handle)) as sdk:
        with pytest.raises(RegistrationError):
            sdk.agent(agent, **options)
        assert sdk.telemetry_stats.accepted == 0
    assert backend.requests == [(backend.keys[key], "GET", "/v1/connection")]


def test_closed_supervisor_and_invalid_wait_timeout(backend: MockBackend) -> None:
    key = next(iter(backend.keys))
    sdk = Supervisor(key, URL, transport=httpx.MockTransport(backend.handle))
    with pytest.raises(ValueError):
        sdk.close(-1)
    assert sdk.validate_connection() == backend.keys[key]
    assert sdk.close()
    assert sdk.close()
    assert sdk.flush()
    with pytest.raises(SupervisorClosedError):
        sdk.agent(agent)
    with pytest.raises(SupervisorClosedError):
        sdk.validate_connection()
    with pytest.raises(SupervisorClosedError):
        with sdk:
            pytest.fail("A closed supervisor cannot reenter its context")
