"""Every length of time the SDK takes is a ``timedelta``, as in Go, Java and Rust.

A bare number is refused: ``timeout=30`` was 30 seconds in some places and 30
milliseconds in others, and nothing in the number says which.
"""

from __future__ import annotations

from datetime import timedelta


def duration(name: str, value: object) -> timedelta:
    """``value`` if it is a ``timedelta``.

    Raises:
        TypeError: If it is anything else, such as a number.
    """
    if isinstance(value, timedelta):
        return value
    raise TypeError(
        f"{name} takes a timedelta, such as timedelta(seconds=30), "
        f"not {type(value).__name__} {value!r}"
    )


def optional_duration(name: str, value: object) -> timedelta | None:
    """``value`` if it is a ``timedelta`` or None.

    Raises:
        TypeError: If it is anything else, such as a number.
    """
    return None if value is None else duration(name, value)


def millis(value: timedelta) -> int:
    """``value`` in whole milliseconds, as the wire and the native layer take it."""
    return round(value.total_seconds() * 1000)
