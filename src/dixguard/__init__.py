"""DixGuard's public Python SDK."""

from ._semantic_failure import SemanticFailure
from .exceptions import (
    AgentConflictError,
    AuthenticationError,
    ConfigurationError,
    ConnectionValidationError,
    DixGuardError,
    RegistrationError,
    SupervisorClosedError,
)
from .models import JSONValue, TelemetryDeliveryStats, TelemetryQueueDiagnostics, TelemetryStats
from .recovery import Fallback, RecoveryFailure, RecoveryOptions, RecoveryStats
from .runtime import HeartbeatStats
from .semantic import Checkpoint, CheckpointProvenance, Contract, Handoff, SemanticMonitor
from .supervisor import Supervisor
from .tracing import Span, TraceContext

__all__ = [
    "AgentConflictError",
    "AuthenticationError",
    "Checkpoint",
    "CheckpointProvenance",
    "ConfigurationError",
    "Contract",
    "ConnectionValidationError",
    "DixGuardError",
    "Fallback",
    "HeartbeatStats",
    "Handoff",
    "JSONValue",
    "RecoveryFailure",
    "RecoveryOptions",
    "RecoveryStats",
    "SemanticFailure",
    "SemanticMonitor",
    "Span",
    "TraceContext",
    "RegistrationError",
    "Supervisor",
    "SupervisorClosedError",
    "TelemetryDeliveryStats",
    "TelemetryQueueDiagnostics",
    "TelemetryStats",
]
