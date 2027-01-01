"""Values as they go into a log line."""

from __future__ import annotations

import re
from typing import Any

_UNSAFE = re.compile("[\x00-\x1f\x7f-\x9f\u2028\u2029]")
_SHORT = {"\n": "\\n", "\r": "\\r", "\t": "\\t"}


def _escape(match: re.Match[str]) -> str:
    char = match.group()
    return _SHORT.get(char) or f"\\u{ord(char):04X}"


def log_text(value: Any) -> str:
    """``value`` as text for a log line.

    Control characters, and the Unicode line and paragraph separators, are
    written as escapes, so that a value cannot end the line or start one that
    looks like the worker's own. ``\\n``, ``\\r`` and ``\\t`` keep their short
    forms; the rest become ``\\uXXXX``. Nothing else changes, backslashes
    included.
    """
    return _UNSAFE.sub(_escape, str(value))
