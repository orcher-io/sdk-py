"""SDK logging utilities.

This module provides logging configuration and utilities for the ORCHER SDK.
"""

from __future__ import annotations

import logging
import sys
import threading

from orcher._log_text import log_text

__all__ = [
    "get_logger",
    "configure_logging",
    "SDK_LOGGER_NAME",
    "CORE_LOGGER_NAME",
    "forward_core_logs",
]

SDK_LOGGER_NAME = "orcher"

# Default format for SDK logs
DEFAULT_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"


def get_logger(name: str | None = None) -> logging.Logger:
    """Get a logger for the SDK.

    Args:
        name: Optional sub-logger name. If provided, returns a child logger
            under the SDK namespace (e.g., "orcher.client").

    Returns:
        A configured logger instance.

    Example:
        >>> logger = get_logger("client")
        >>> logger.info("Connected to server")
    """
    if name:
        return logging.getLogger(f"{SDK_LOGGER_NAME}.{name}")
    return logging.getLogger(SDK_LOGGER_NAME)


def configure_logging(
    level: int = logging.INFO,
    format: str = DEFAULT_FORMAT,
    handler: logging.Handler | None = None,
) -> None:
    """Configure SDK logging.

    This sets up logging for all SDK components. Call this early in your
    application if you want to see SDK log messages.

    Args:
        level: The logging level (default: INFO).
        format: The log message format.
        handler: Optional custom handler. If not provided, logs to stderr.

    Example:
        >>> import logging
        >>> from orcher._internal import configure_logging
        >>> configure_logging(level=logging.DEBUG)
    """
    logger = logging.getLogger(SDK_LOGGER_NAME)
    logger.setLevel(level)

    # Remove existing handlers to avoid duplicates
    logger.handlers.clear()

    if handler is None:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter(format))

    logger.addHandler(handler)

    # Don't propagate to root logger
    logger.propagate = False


#: The logger the native core's lines are written to.
CORE_LOGGER_NAME = f"{SDK_LOGGER_NAME}.core"

# Python's level for each of the native side's levels (1 error .. 5 trace).
_PYTHON_LEVELS = {1: logging.ERROR, 2: logging.WARNING, 3: logging.INFO, 4: logging.DEBUG, 5: 5}

_core_forwarding_lock = threading.Lock()
_core_forwarding: threading.Thread | None = None


def forward_core_logs() -> None:
    """Write the native core's log lines to the ``orcher.core`` logger.

    The core logs warnings and errors, and debug lines too when
    ``orcher.core`` is enabled for debug, as Go's and Java's workers decide.
    Called as each worker starts, which also reads the logger's level again.
    """
    global _core_forwarding
    try:
        from orcher import _native
    except ImportError:
        return
    set_level = getattr(_native, "_set_core_log_level", None)
    if set_level is None:
        return
    core = logging.getLogger(CORE_LOGGER_NAME)
    set_level(4 if core.isEnabledFor(logging.DEBUG) else 2)
    with _core_forwarding_lock:
        if _core_forwarding is not None and _core_forwarding.is_alive():
            return
        _core_forwarding = threading.Thread(
            target=_write_core_logs, args=(_native, core), name="orcher-core-logs", daemon=True
        )
        _core_forwarding.start()


def _write_core_logs(native: object, core: logging.Logger) -> None:
    while True:
        try:
            line = native._next_core_log(1.0)  # type: ignore[attr-defined]
        except Exception:  # pragma: no cover - the interpreter is shutting down
            return
        if line is None:
            continue
        level, target, text = line
        try:
            # A line can hold a program's error text or an id, written as it is.
            core.log(
                _PYTHON_LEVELS.get(level, logging.DEBUG), log_text(text), extra={"target": target}
            )
        except Exception:  # noqa: BLE001 - a logger that raises loses its line, not the others
            continue
