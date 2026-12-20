"""Context-local workflow identifiers for execution events."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar


class ExecutionContext:
    def __init__(self) -> None:
        self._workflow_id: ContextVar[str | None] = ContextVar("dixguard_workflow_id", default=None)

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
