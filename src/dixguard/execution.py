"""Context-local workflow identifiers for execution events."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass


@dataclass
class ActiveExecution:
    agent_id: str
    execution_id: str
    active: bool = True


class ExecutionContext:
    def __init__(self) -> None:
        self._workflow_id: ContextVar[str | None] = ContextVar("dixguard_workflow_id", default=None)
        self._active: ContextVar[ActiveExecution | None] = ContextVar(
            "dixguard_execution", default=None
        )

    @property
    def active_execution(self) -> ActiveExecution | None:
        return self._active.get()

    @contextmanager
    def execution(self, agent_id: str, execution_id: str) -> Iterator[None]:
        execution = ActiveExecution(agent_id, execution_id)
        token = self._active.set(execution)
        try:
            yield
        finally:
            execution.active = False
            self._active.reset(token)

    @property
    def workflow_id(self) -> str | None:
        return self._workflow_id.get()

    @contextmanager
    def workflow(self, workflow_id: str) -> Iterator[None]:
        if not isinstance(workflow_id, str) or not workflow_id.strip():
            raise ValueError("A workflow ID must be a nonempty string.")
        token = self._workflow_id.set(workflow_id)
        try:
            yield
        finally:
            self._workflow_id.reset(token)
