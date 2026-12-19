"""Task dispatch priority."""

from __future__ import annotations

__all__ = ["MAX_PRIORITY", "check_priority"]

# The engine carries a task's priority as a uint32.
MAX_PRIORITY = 2**32 - 1


def check_priority(priority: object) -> None:
    """Raise unless ``priority`` is a whole number from 0 to ``MAX_PRIORITY``."""
    if isinstance(priority, bool) or not isinstance(priority, int):
        raise TypeError(f"a task priority is an int, got {type(priority).__name__}")
    if not 0 <= priority <= MAX_PRIORITY:
        raise ValueError(f"a task priority is from 0 to {MAX_PRIORITY}, got {priority}")
