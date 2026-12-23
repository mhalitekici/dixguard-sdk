"""Agent specifications and telemetry payloads."""

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TypeAlias

from .exceptions import RegistrationError

JSONValue: TypeAlias = (
    "str | int | float | bool | None | Sequence[JSONValue] | Mapping[str, JSONValue]"
)


def _json_value(value: JSONValue) -> object:
    if isinstance(value, Mapping):
        if any(not isinstance(key, str) for key in value):
            raise ValueError("JSON object keys must be strings")
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [_json_value(item) for item in value]
    return value


@dataclass(frozen=True)
class AgentSpec:
    name: str
    framework: str | None
    description: str | None
    metadata_json: str
    dependencies: tuple[str, ...]

    @classmethod
    def create(
        cls,
        name: str,
        framework: str | None,
        description: str | None,
        metadata: Mapping[str, JSONValue] | None,
        dependencies: Sequence[str],
    ) -> "AgentSpec":
        if not isinstance(name, str) or not name.strip() or name.strip() != name:
            raise RegistrationError(
                "An agent name must be nonempty and have no surrounding spaces."
            )
        if any(
            value is not None and not isinstance(value, str) for value in (framework, description)
        ):
            raise RegistrationError("Agent framework and description must be strings.")
        if isinstance(dependencies, str) or any(
            not isinstance(item, str) or not item or item.strip() != item or item == name
            for item in dependencies
        ):
            raise RegistrationError("Dependencies must be names of other agents.")
        try:
            if metadata is not None and not isinstance(metadata, Mapping):
                raise TypeError
            snapshot = json.dumps(
                _json_value({} if metadata is None else metadata),
                allow_nan=False,
                sort_keys=True,
                ensure_ascii=True,
            )
        except (ValueError, TypeError, RecursionError):
            pass
        else:
            return cls(name, framework, description, snapshot, tuple(sorted(set(dependencies))))
        raise RegistrationError("Agent metadata must be a JSON object with finite numbers.")

    def to_payload(self) -> dict[str, object]:
        return {
            "name": self.name,
            "framework": self.framework,
            "description": self.description,
            "metadata": json.loads(self.metadata_json),
            "dependencies": self.dependencies,
        }


@dataclass(frozen=True)
class RegisteredAgent:
    agent_id: str
    spec: AgentSpec


@dataclass(frozen=True)
class Event:
    event_id: str
    type: str
    agent: RegisteredAgent
    fields: Mapping[str, str | float]

    def to_payload(self) -> dict[str, object]:
        return {
            "event_id": self.event_id,
            "type": self.type,
            "agent_id": self.agent.agent_id,
            "metadata": json.loads(self.agent.spec.metadata_json),
            **self.fields,
        }


def timestamp() -> str:
    """Return a UTC timestamp for an event."""
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True)
class TelemetryDeliveryStats:
    """Local observations about telemetry delivery, with no payload or record IDs."""

    confirmed_failed: int = 0
    unconfirmed: int = 0
    acknowledged_after_retry: int = 0
    overflow: int = 0


@dataclass(frozen=True)
class TelemetryQueueDiagnostics:
    """Local, bounded counts of queue admission and overflow by telemetry kind."""

    capacity: int
    peak_pending: int
    accepted: dict[str, int]
    overflow: dict[str, int]


@dataclass(frozen=True)
class TelemetryStats:
    """Cumulative delivery counters and the current outstanding event count."""

    accepted: int
    delivered: int
    dropped: int
    undelivered: int
    pending: int

    @property
    def acknowledged(self) -> int:
        """Events with a successful ingestion acknowledgement."""
        return self.delivered

    @property
    def queued(self) -> int:
        """Cumulative events accepted into the delivery queue."""
        return self.accepted
