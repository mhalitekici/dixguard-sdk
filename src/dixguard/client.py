"""Reusable HTTP client and response handling for the DixGuard contract."""

import json
from contextlib import suppress
from threading import Lock
from typing import Any

import httpx

from .auth import BearerAuth
from .config import Config
from .exceptions import (
    AgentConflictError,
    AuthenticationError,
    ConfigurationError,
    ConnectionValidationError,
    RegistrationError,
)
from .models import AgentSpec, Event
from .tracing import SpanEvent

_RETRYABLE_STATUSES = {408, 429, 500, 502, 503, 504}


class DeliveryError(Exception):
    def __init__(
        self, retryable: bool, status: int | None = None, *, possibly_committed: bool = False
    ) -> None:
        super().__init__("The backend did not acknowledge the telemetry batch.")
        self.retryable = retryable
        self.status = status
        self.possibly_committed = possibly_committed


class SharedTransport(httpx.BaseTransport):
    """Keep an injected transport alive until all HTTP clients close."""

    def __init__(self, transport: httpx.BaseTransport) -> None:
        self._transport = transport
        self._lock = Lock()
        self._clients = 0

    def acquire(self) -> "SharedTransport":
        # All clients are acquired during construction, before either worker starts.
        with self._lock:
            self._clients += 1
        return self

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        return self._transport.handle_request(request)

    def close(self) -> None:
        # HTTPX releases its transport once per client. Do not hold the lock
        # while executing a user-supplied close implementation.
        with self._lock:
            self._clients -= 1
            last_client = self._clients == 0
        if last_client:
            self._transport.close()


class Client:
    def __init__(self, config: Config, transport: SharedTransport | None) -> None:
        lease = transport.acquire() if transport is not None else None
        try:
            self._http = httpx.Client(
                base_url=config.base_url,
                auth=BearerAuth(config.api_key),
                timeout=config.timeout,
                follow_redirects=False,
                trust_env=False,
                transport=lease,
            )
        except BaseException as error:
            if lease is not None:
                with suppress(Exception):
                    lease.close()
            if isinstance(error, httpx.InvalidURL):
                raise ConfigurationError("Invalid DixGuard base URL.") from None
            raise

    def validate_connection(self) -> str:
        return self.connection()[0]

    def connection(self, *, recovery: bool = False) -> tuple[str, dict[str, Any]]:
        try:
            headers = {
                "X-DixGuard-Protocol": "2",
                "X-DixGuard-Diagnostics": "1",
                "X-DixGuard-Semantic": "1",
                "X-DixGuard-Handoff-Scope": "1",
                "X-DixGuard-Delivery": "1",
            }
            if recovery:
                headers["X-DixGuard-Recovery"] = "1"
                headers["X-DixGuard-Decision"] = "1"
            response = self._http.get(
                "/v1/connection",
                headers=headers,
            )
        except httpx.TimeoutException:
            message = "DixGuard connection validation timed out."
        except httpx.RequestError:
            message = "Could not reach DixGuard to validate the connection."
        else:
            self._check_auth(response)
            if not response.is_success:
                raise ConnectionValidationError(
                    f"DixGuard connection validation returned HTTP {response.status_code}."
                )
            project_id = self._identifier(response, "project_id")
            if project_id is not None:
                return project_id, dict(response.json())
            message = "DixGuard connection validation returned an invalid project ID."
        raise ConnectionValidationError(message)

    def register(self, spec: AgentSpec) -> str:
        try:
            response = self._post("/v1/agents", spec.to_payload())
        except httpx.TimeoutException:
            message = "DixGuard agent registration timed out."
        except httpx.RequestError:
            message = "Could not reach DixGuard to register the agent."
        else:
            self._check_auth(response)
            if response.status_code == 409:
                raise AgentConflictError("The backend already has a different agent specification.")
            if not response.is_success:
                raise RegistrationError(
                    f"DixGuard agent registration returned HTTP {response.status_code}."
                )
            agent_id = self._identifier(response, "agent_id")
            if agent_id is not None:
                return agent_id
            message = "DixGuard agent registration returned an invalid agent ID."
        raise RegistrationError(message)

    def send(self, events: list[Event | SpanEvent]) -> None:
        payload = [event.to_payload() for event in events]
        if isinstance(events[0], SpanEvent):
            self._send("/v2/spans", {"protocol_version": 2, "spans": payload})
        else:
            self._send("/v1/events", {"events": payload})

    def heartbeat(self, data: dict[str, object]) -> None:
        self._send("/v2/heartbeats", data, expected_status=204)

    def recovery(
        self, path: str, data: dict[str, object], key: str, timeout: float
    ) -> dict[str, Any] | None:
        try:
            response = self._http.post(
                f"/v2/recovery/{path}", json=data, auth=BearerAuth(key), timeout=timeout
            )
            if not response.is_success:
                return None
            if response.status_code == 204:
                return {}
            body: Any = response.json()
            return dict(body) if isinstance(body, dict) else None
        except (httpx.HTTPError, ValueError, RuntimeError, RecursionError):
            return None

    def _send(
        self, path: str, data: dict[str, object], *, expected_status: int | None = None
    ) -> None:
        try:
            response = self._post(path, data)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            raise DeliveryError(True) from None
        except httpx.TransportError:
            raise DeliveryError(True, possibly_committed=True) from None
        except httpx.RequestError:
            raise DeliveryError(False, possibly_committed=True) from None
        status = response.status_code
        if response.is_success and (expected_status is None or status == expected_status):
            return
        raise DeliveryError(
            status in _RETRYABLE_STATUSES,
            status,
            possibly_committed=response.is_success or status == 408 or status >= 500,
        )

    def _post(self, path: str, payload: dict[str, object]) -> httpx.Response:
        return self._http.post(
            path,
            content=json.dumps(payload, ensure_ascii=True, separators=(",", ":"), allow_nan=False),
            headers={"Content-Type": "application/json"},
        )

    @staticmethod
    def _check_auth(response: httpx.Response) -> None:
        if response.status_code in {401, 403}:
            raise AuthenticationError("DixGuard rejected the API key or its permissions.")

    @staticmethod
    def _identifier(response: httpx.Response, field: str) -> str | None:
        try:
            body: Any = response.json()
        except (ValueError, RecursionError):
            return None
        value = body.get(field) if isinstance(body, dict) else None
        return value if isinstance(value, str) and value.strip() else None

    def close(self) -> None:
        with suppress(Exception):
            self._http.close()
