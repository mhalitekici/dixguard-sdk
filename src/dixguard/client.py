"""Reusable HTTP client and response handling for the DixGuard contract."""

import json
from contextlib import suppress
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

_RETRYABLE_STATUSES = {408, 429, 500, 502, 503, 504}


class DeliveryError(Exception):
    def __init__(self, retryable: bool) -> None:
        super().__init__("The backend did not acknowledge the telemetry batch.")
        self.retryable = retryable


class Client:
    def __init__(self, config: Config, transport: httpx.BaseTransport | None) -> None:
        try:
            self._http = httpx.Client(
                base_url=config.base_url,
                auth=BearerAuth(config.api_key),
                timeout=config.timeout,
                follow_redirects=False,
                trust_env=False,
                transport=transport,
            )
        except httpx.InvalidURL:
            pass
        else:
            return
        raise ConfigurationError("Invalid DixGuard base URL.")

    def validate_connection(self) -> str:
        try:
            response = self._http.get("/v1/connection")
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
                return project_id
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

    def send(self, events: list[Event]) -> None:
        try:
            response = self._post("/v1/events", {"events": [e.to_payload() for e in events]})
        except httpx.TransportError:
            retryable = True
        except httpx.RequestError:
            retryable = False
        else:
            if response.is_success:
                return
            retryable = response.status_code in _RETRYABLE_STATUSES
        raise DeliveryError(retryable)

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
