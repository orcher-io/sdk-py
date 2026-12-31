"""Where a client or worker finds the engine when the code does not say.

A value set in code always wins. An empty one counts as not set, and so does a
variable that is unset or blank. Every Orcher SDK reads the same variables in
the same way.
"""

from __future__ import annotations

import os

SERVER_URL_ENV = "ORCHER_SERVER_URL"
NAMESPACE_ENV = "ORCHER_NAMESPACE"
API_KEY_ENV = "ORCHER_API_KEY"
MAX_LIVE_RUNS_ENV = "ORCHER_MAX_LIVE_RUNS"

DEFAULT_SERVER_URL = "http://localhost:50051"
DEFAULT_NAMESPACE = "default"


def variable(name: str) -> str | None:
    """A variable's value, trimmed, or None when it is unset or blank."""
    return _given(os.environ.get(name))


def server_url(given: str | None) -> str:
    """``given`` unless blank, else ORCHER_SERVER_URL, else the local engine."""
    return _given(given) or variable(SERVER_URL_ENV) or DEFAULT_SERVER_URL


def namespace(given: str | None) -> str:
    """``given`` unless blank, else ORCHER_NAMESPACE, else ``"default"``."""
    return _given(given) or variable(NAMESPACE_ENV) or DEFAULT_NAMESPACE


def api_key(given: str | None, no_api_key: bool = False) -> str | None:
    """``given`` unless blank, else ORCHER_API_KEY, else no key.

    With ``no_api_key`` there is no key, whatever ORCHER_API_KEY holds.

    Raises:
        ValueError: If both a key and ``no_api_key`` are given.
    """
    if no_api_key:
        if _given(given) is not None:
            raise ValueError("give api_key or no_api_key, not both")
        return None
    return _given(given) or variable(API_KEY_ENV)


def max_live_runs() -> int:
    """The number ORCHER_MAX_LIVE_RUNS sets, 0 when it is unset or blank.

    Raises:
        ValueError: If it is not a whole number of at least 0.
    """
    value = variable(MAX_LIVE_RUNS_ENV)
    if value is None:
        return 0
    if not value.isdigit():
        raise ValueError(f"{MAX_LIVE_RUNS_ENV} must be a whole number of at least 0, not {value!r}")
    return int(value)


def _given(value: str | None) -> str | None:
    if value is None:
        return None
    value = value.strip()
    return value or None
