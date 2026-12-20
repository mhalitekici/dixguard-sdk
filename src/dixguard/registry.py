"""Store registrations for the lifetime of a supervisor."""

import inspect
from collections.abc import Callable
from dataclasses import dataclass
from typing import ParamSpec, TypeVar, cast
from uuid import uuid4

from .client import Client
from .exceptions import AgentConflictError
from .instrumentation import Instrumentation
from .models import AgentSpec, Event, RegisteredAgent, timestamp

P = ParamSpec("P")
R = TypeVar("R")


@dataclass(frozen=True)
class _Registration:
    original: Callable[..., object]
    wrapped: Callable[..., object]
    spec: AgentSpec

    def matches(self, function: Callable[..., object], spec: AgentSpec) -> bool:
        original = self.original
        return self.spec == spec and (
            original is function
            or (
                inspect.ismethod(original)
                and inspect.ismethod(function)
                and original.__self__ is function.__self__
                and original.__func__ is function.__func__
            )
        )


class Registry:
    def __init__(
        self,
        client: Client,
        instrumentation: Instrumentation,
        emit: Callable[[Event], None],
        on_register: Callable[[str], None] | None = None,
    ) -> None:
        self._client = client
        self._instrumentation = instrumentation
        self._emit = emit
        self._on_register = on_register
        self._registrations: dict[str, _Registration] = {}

    def register(self, function: Callable[P, R], spec: AgentSpec) -> Callable[P, R]:
        existing = self._registrations.get(spec.name)
        if existing is not None:
            if existing.matches(function, spec):
                return cast(Callable[P, R], existing.wrapped)
            raise AgentConflictError(
                "This supervisor already uses the name for another registration."
            )
        agent = RegisteredAgent(self._client.register(spec), spec)
        wrapped = self._instrumentation.wrap(function, agent)
        self._registrations[spec.name] = _Registration(function, wrapped, spec)
        self._emit(Event(str(uuid4()), "agent.registered", agent, {"timestamp": timestamp()}))
        if self._on_register is not None:
            self._on_register(agent.agent_id)
        return wrapped
