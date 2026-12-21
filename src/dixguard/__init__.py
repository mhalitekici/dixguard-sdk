"""DixGuard's public Python SDK."""

from .exceptions import (
    AgentConflictError,
    AuthenticationError,
    ConfigurationError,
    ConnectionValidationError,
    DixGuardError,
    RegistrationError,
    SupervisorClosedError,
)
from .models import JSONValue, TelemetryStats
from .recovery import Fallback, RecoveryFailure, RecoveryOptions, RecoveryStats
from .runtime import HeartbeatStats
from .supervisor import Supervisor
from .tracing import Span, TraceContext

__all__ = [
    "AgentConflictError",
    "AuthenticationError",
    "ConfigurationError",
    "ConnectionValidationError",
    "DixGuardError",
    "Fallback",
    "HeartbeatStats",
    "JSONValue",
    "RecoveryFailure",
    "RecoveryOptions",
    "RecoveryStats",
    "Span",
    "TraceContext",
    "RegistrationError",
    "Supervisor",
    "SupervisorClosedError",
    "TelemetryStats",
]
