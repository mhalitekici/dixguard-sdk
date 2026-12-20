"""Resolve and validate supervisor configuration."""

import math
import os
from dataclasses import dataclass, field
from threading import TIMEOUT_MAX
from urllib.parse import urlsplit

from .exceptions import AuthenticationError, ConfigurationError


def _origin(value: str) -> str:
    try:
        url = urlsplit(value)
        hostname = url.hostname
        _ = url.port  # Validate the port when one is present.
    except ValueError:
        raise ConfigurationError("Invalid DixGuard base URL.") from None
    if (
        not hostname
        or url.scheme not in {"http", "https"}
        or url.username is not None
        or url.password is not None
        or url.path not in {"", "/"}
        or any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in value)
        or any(char in value for char in "?#\\%")
    ):
        raise ConfigurationError("The DixGuard base URL must be an HTTP(S) origin.")
    if url.scheme == "http" and hostname not in {"localhost", "127.0.0.1", "::1"}:
        raise ConfigurationError("HTTPS is required outside localhost and loopback addresses.")
    return f"{url.scheme}://{url.netloc}"


@dataclass(frozen=True)
class Config:
    api_key: str = field(repr=False)
    base_url: str
    timeout: float
    queue_capacity: int
    batch_size: int
    flush_interval: float
    max_attempts: int
    retry_backoff: float
    shutdown_timeout: float

    @classmethod
    def resolve(
        cls,
        api_key: str | None,
        base_url: str | None,
        *,
        timeout: float,
        queue_capacity: int,
        batch_size: int,
        flush_interval: float,
        max_attempts: int,
        retry_backoff: float,
        shutdown_timeout: float,
    ) -> "Config":
        key = api_key if api_key is not None else os.getenv("DIXGUARD_API_KEY")
        if not key:
            raise AuthenticationError("Set DIXGUARD_API_KEY or supply an API key.")
        if not all(33 <= ord(char) <= 126 for char in key):
            raise AuthenticationError(
                "The API key must contain only printable ASCII without spaces."
            )
        url = base_url if base_url is not None else os.getenv("DIXGUARD_BASE_URL")
        if not url:
            raise ConfigurationError("Set DIXGUARD_BASE_URL or supply a base URL.")
        for name, value in (
            ("timeout", timeout),
            ("flush_interval", flush_interval),
            ("retry_backoff", retry_backoff),
            ("shutdown_timeout", shutdown_timeout),
        ):
            if not math.isfinite(value) or value <= 0:
                raise ConfigurationError(f"{name} must be finite and greater than zero.")
        if shutdown_timeout > TIMEOUT_MAX:
            raise ConfigurationError(f"shutdown_timeout must be at most {TIMEOUT_MAX} seconds.")
        for name, count, limit in (
            ("queue_capacity", queue_capacity, None),
            ("batch_size", batch_size, None),
            ("max_attempts", max_attempts, 10),
        ):
            if type(count) is not int or count < 1 or (limit is not None and count > limit):
                maximum = f" and at most {limit}" if limit is not None else ""
                raise ConfigurationError(f"{name} must be an integer of at least one{maximum}.")
        return cls(
            key,
            _origin(url),
            timeout,
            queue_capacity,
            min(batch_size, queue_capacity),
            flush_interval,
            max_attempts,
            retry_backoff,
            shutdown_timeout,
        )
