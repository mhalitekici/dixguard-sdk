from .tracing import TraceContext


class SemanticFailure(Exception):
    """A contract rejection with bounded evidence and no application values."""

    def __init__(self, evidence: dict[str, object], trace: TraceContext | None) -> None:
        super().__init__("Semantic contract rejected the observation.")
        self._evidence = evidence
        self._trace = trace

    @property
    def reason(self) -> object:
        return self._evidence.get("reason")

    def _attempt(self) -> dict[str, object]:
        if self._trace is None:
            return {}
        return {
            "semantic": self._evidence,
            "trace_id": self._trace.trace_id,
            "span_id": self._trace.span_id,
        }
