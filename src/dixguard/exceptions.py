"""Public exceptions for SDK setup and control requests."""


class DixGuardError(Exception):
    """Base class for SDK errors raised outside instrumented executions."""


class ConfigurationError(DixGuardError):
    """The supervisor received invalid configuration."""


class AuthenticationError(DixGuardError):
    """The API key is missing, malformed, or rejected by the backend."""


class ConnectionValidationError(DixGuardError):
    """The backend connection could not be validated."""


class RegistrationError(DixGuardError):
    """An agent could not be registered."""


class AgentConflictError(RegistrationError):
    """An agent name conflicts with an existing registration."""


class SupervisorClosedError(DixGuardError):
    """An operation requires an open supervisor."""
