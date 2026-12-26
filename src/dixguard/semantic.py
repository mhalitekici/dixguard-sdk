"""Application-defined semantic checks and narrow, inline handoff repair."""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Generic, Literal, TypeVar

from ._semantic_failure import SemanticFailure
from .recovery import RecoveryOptions, _operation_id

if TYPE_CHECKING:
    from .supervisor import Supervisor

T = TypeVar("T")
Stage = Literal["input", "output", "handoff", "transition", "quality"]


@dataclass(frozen=True)
class Contract:
    """Use static labels and application-owned field/type and value checks."""

    id: str
    version: str
    required: Mapping[str, type[object]] = field(default_factory=dict)
    validate: Callable[[object], bool] | None = None

    def __post_init__(self) -> None:
        _operation_id(self.id)
        _operation_id(self.version)
        if len(self.required) > 32 or any(
            not isinstance(name, str) or not isinstance(kind, type)
            for name, kind in self.required.items()
        ):
            raise ValueError("Supply up to 32 required field names and Python types.")
        if self.validate is not None and not callable(self.validate):
            raise ValueError("Supply an application validation callback.")
        object.__setattr__(self, "required", MappingProxyType(dict(self.required)))

    def _issue(self, value: object) -> dict[str, object] | None:
        if self.required:
            if not isinstance(value, Mapping):
                return {"reason": "invalid_type", "invalid_count": 1}
            missing = sum(name not in value for name in self.required)
            if missing:
                return {"reason": "missing_required", "missing_count": missing}
            invalid = sum(type(value[name]) is not kind for name, kind in self.required.items())
            if invalid:
                return {"reason": "invalid_type", "invalid_count": invalid}
        if self.validate is not None and self.validate(value) is not True:
            return {"reason": "validation_failed"}
        return None


@dataclass(frozen=True)
class Handoff:
    contract: Contract
    source: str
    target: str

    def __post_init__(self) -> None:
        _operation_id(self.source)
        _operation_id(self.target)


@dataclass(frozen=True)
class CheckpointProvenance:
    """Application-owned workflow and input revision. These labels stay local."""

    workflow: str
    revision: str

    def __post_init__(self) -> None:
        _operation_id(self.workflow)
        _operation_id(self.revision)


@dataclass(frozen=True)
class Checkpoint(Generic[T]):
    """A candidate selected by the application, bound to the expected handoff."""

    contract_id: str
    contract_version: str
    source: str
    target: str
    value: T = field(repr=False)
    provenance: CheckpointProvenance | None = field(default=None, repr=False)


class SemanticMonitor:
    def __init__(self, sdk: "Supervisor") -> None:
        self._sdk = sdk

    def _record(
        self,
        contract: Contract,
        stage: Stage,
        issue: dict[str, object],
        *,
        handoff: Handoff | None = None,
        repair: Literal["recompute", "checkpoint"] | None = None,
        failed: bool = True,
    ) -> None:
        evidence: dict[str, object] = {
            "contract_id": contract.id,
            "contract_version": contract.version,
            "stage": stage,
            **issue,
        }
        if handoff is not None:
            evidence.update(source=handoff.source, target=handoff.target)
        if repair is not None:
            evidence["repair"] = repair
        if "semantic_v1" in self._sdk.capabilities:
            with self._sdk.tool("semantic_contract") as span:
                span._attributes["semantic"] = evidence
                if failed:
                    raise SemanticFailure(evidence, self._sdk.trace_context())
        elif failed:
            raise SemanticFailure(evidence, None)

    def check(self, contract: Contract, value: T, *, stage: Literal["input", "output"]) -> T:
        """Return the same accepted value or raise a sanitized contract failure."""
        if stage not in ("input", "output"):
            raise ValueError("Use an input or output contract stage.")
        if issue := contract._issue(value):
            self._record(contract, stage, issue)
        return value

    def transition(self, expected: Handoff, *, source: str, target: str) -> None:
        if (source, target) != (expected.source, expected.target):
            self._record(
                expected.contract,
                "transition",
                {"reason": "unexpected_transition"},
                handoff=expected,
            )

    def quality(
        self,
        contract: Contract,
        *,
        prompt_version: str,
        baseline_prompt: str,
        model_version: str,
        baseline_model: str,
        score: int,
        baseline_score: int,
        minimum_drop: int,
    ) -> None:
        """Record declared revisions and quality scores on the same 0–10000 scale."""
        versions = (prompt_version, baseline_prompt, model_version, baseline_model)
        for revision in versions:
            _operation_id(revision)
        if (
            any(
                type(n) is not int or not 0 <= n <= 10000
                for n in (score, baseline_score, minimum_drop)
            )
            or minimum_drop == 0
        ):
            raise ValueError("Supply comparable integer scores and a positive drop threshold.")
        regression = baseline_score - score >= minimum_drop
        if regression or prompt_version != baseline_prompt or model_version != baseline_model:
            self._record(
                contract,
                "quality",
                {
                    "reason": "quality_regression" if regression else "version_change",
                    "prompt_version": prompt_version,
                    "baseline_prompt": baseline_prompt,
                    "model_version": model_version,
                    "baseline_model": baseline_model,
                    "score": score,
                    "baseline_score": baseline_score,
                    "minimum_drop": minimum_drop,
                },
                failed=regression,
            )

    def _handoff(
        self,
        handoff: Handoff,
        value: T,
        repair: Literal["recompute", "checkpoint"] | None = None,
    ) -> T:
        if issue := handoff.contract._issue(value):
            self._record(handoff.contract, "handoff", issue, handoff=handoff, repair=repair)
        return value

    def _checkpoint(
        self,
        handoff: Handoff,
        checkpoint: Checkpoint[T] | None,
        expected: CheckpointProvenance | None,
    ) -> T:
        if (
            not isinstance(checkpoint, Checkpoint)
            or (
                checkpoint.contract_id,
                checkpoint.contract_version,
                checkpoint.source,
                checkpoint.target,
            )
            != (handoff.contract.id, handoff.contract.version, handoff.source, handoff.target)
            or (expected is None or checkpoint.provenance != expected)
        ):
            self._record(
                handoff.contract, "handoff", {"reason": "invalid_checkpoint"}, handoff=handoff
            )
            raise ValueError("Invalid checkpoint.")
        return checkpoint.value

    def _repair_mode(
        self,
        recompute: bool,
        restore: bool,
        retry_safe: bool,
        expected: CheckpointProvenance | None,
    ) -> Literal["recompute", "checkpoint"] | None:
        if recompute and restore:
            raise ValueError("Select only one handoff repair.")
        if retry_safe is not True or "handoff_scope_v1" not in self._sdk.capabilities:
            return None
        if recompute:
            return "recompute"
        if restore and isinstance(expected, CheckpointProvenance):
            return "checkpoint"
        return None

    def handoff(
        self,
        contract: Handoff,
        value: T,
        *,
        recompute: Callable[[float], T] | None = None,
        restore: Callable[[float], Checkpoint[T] | None] | None = None,
        checkpoint_provenance: CheckpointProvenance | None = None,
        retry_safe: bool = False,
        budget_seconds: float = 5,
        decision_seconds: int = 0,
    ) -> T:
        """Validate before forwarding. An authorized callback may return a replacement."""
        repair = self._repair_mode(
            recompute is not None,
            restore is not None,
            retry_safe,
            checkpoint_provenance,
        )
        sdk = self._sdk
        if repair is None:
            return self._handoff(contract, value)

        def repair_value(timeout: float) -> T:
            candidate = (
                recompute(timeout)
                if recompute is not None
                else self._checkpoint(
                    contract,
                    restore(timeout) if restore is not None else None,
                    checkpoint_provenance,
                )
            )
            return self._handoff(contract, candidate)

        return sdk._recovery.invoke(
            sdk._context.active_execution,
            contract.contract.id,
            lambda _: self._handoff(contract, value, repair),
            RecoveryOptions(
                retry_safe=True,
                retry=False,
                max_attempts=1,
                budget_seconds=budget_seconds,
                decision_seconds=decision_seconds,
            ),
            None,
            None,
            lambda _: True,
            repair=repair_value,
        )

    async def handoff_async(
        self,
        contract: Handoff,
        value: T,
        *,
        recompute: Callable[[float], Awaitable[T]] | None = None,
        restore: Callable[[float], Awaitable[Checkpoint[T] | None]] | None = None,
        checkpoint_provenance: CheckpointProvenance | None = None,
        retry_safe: bool = False,
        budget_seconds: float = 5,
        decision_seconds: int = 0,
    ) -> T:
        """Validate a handoff and use an optional cancellable repair callback."""
        repair = self._repair_mode(
            recompute is not None,
            restore is not None,
            retry_safe,
            checkpoint_provenance,
        )
        sdk = self._sdk
        if repair is None:
            return self._handoff(contract, value)

        async def primary(_: float) -> T:
            return self._handoff(contract, value, repair)

        async def repair_value(timeout: float) -> T:
            candidate = (
                await recompute(timeout)
                if recompute is not None
                else self._checkpoint(
                    contract,
                    await restore(timeout) if restore is not None else None,
                    checkpoint_provenance,
                )
            )
            return self._handoff(contract, candidate)

        return await sdk._recovery.invoke_async(
            sdk._context.active_execution,
            contract.contract.id,
            primary,
            RecoveryOptions(
                retry_safe=True,
                retry=False,
                max_attempts=1,
                budget_seconds=budget_seconds,
                decision_seconds=decision_seconds,
            ),
            None,
            None,
            lambda _: True,
            repair=repair_value,
        )
