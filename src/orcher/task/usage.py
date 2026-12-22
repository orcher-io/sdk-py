"""What a task attempt used of a model: tokens, why the model stopped, and
what it cost. ``TaskContext.record_usage`` records it, and the worker sends
it to the engine with the attempt's outcome."""

from __future__ import annotations

import re
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation

__all__ = ["TaskUsage", "UsageRecord"]

_CURRENCY = re.compile(r"[A-Z]{3}")
_MAX_FINISH_REASON_BYTES = 128


def _tokens(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{name} must be a whole number of 0 or more, got {value!r}")
    return value


class TaskUsage:
    """Everything one attempt recorded, added up across its model calls.

    The worker reads it once the task ends."""

    __slots__ = ("cost_micros", "currency", "finish_reason", "input_tokens", "output_tokens")

    def __init__(self) -> None:
        self.input_tokens = 0
        self.output_tokens = 0
        self.finish_reason = ""
        self.cost_micros = 0
        self.currency = ""

    def is_empty(self) -> bool:
        """Nothing was recorded."""
        return not (
            self.input_tokens
            or self.output_tokens
            or self.finish_reason
            or self.cost_micros
            or self.currency
        )


class UsageRecord:
    """One model call's usage, from ``ctx.record_usage``. Its methods add what
    the call also reported, and chain."""

    __slots__ = ("_usage",)

    def __init__(self, usage: TaskUsage) -> None:
        self._usage = usage

    def finish_reason(self, reason: str) -> UsageRecord:
        """Say why the model stopped, as the provider names it, for example
        ``"stop"``, ``"length"`` or ``"tool_calls"``. The last call's reason is
        the attempt's."""
        if not isinstance(reason, str):
            raise TypeError(f"finish_reason must be a string, got {reason!r}")
        if len(reason.encode("utf-8")) > _MAX_FINISH_REASON_BYTES:
            raise ValueError(
                f"finish_reason is at most {_MAX_FINISH_REASON_BYTES} bytes, got {reason!r}"
            )
        self._usage.finish_reason = reason
        return self

    def cost(self, amount: Decimal | int | float | str, currency: str) -> UsageRecord:
        """Say what the call cost, in ``currency``'s main unit: ``0.0041,
        "USD"`` is $0.0041. ``currency`` is an ISO 4217 code. An attempt's
        costs add up, so every call of one attempt gives the same currency.

        The amount is kept exact to a millionth of the unit."""
        if not isinstance(currency, str) or not _CURRENCY.fullmatch(currency):
            raise ValueError(
                f"currency must be an ISO 4217 code of three upper-case letters, got {currency!r}"
            )
        if isinstance(amount, bool):
            raise TypeError(f"cost amount must be a number, got {amount!r}")
        try:
            # A float goes through its shortest text, so 0.0041 is 4100
            # micros, not 4099.
            exact = Decimal(str(amount)) if isinstance(amount, float) else Decimal(amount)
        except (InvalidOperation, TypeError, ValueError):
            raise TypeError(f"cost amount must be a number, got {amount!r}") from None
        if not exact.is_finite() or exact < 0:
            raise ValueError(f"cost amount must be 0 or more, got {amount!r}")
        micros = int((exact * 1_000_000).quantize(Decimal(1), rounding=ROUND_HALF_EVEN))
        usage = self._usage
        if usage.currency and usage.currency != currency:
            raise ValueError(
                f"this attempt's cost is in {usage.currency}; "
                f"record every cost of one attempt in the same currency, not {currency}"
            )
        usage.currency = currency
        usage.cost_micros += micros
        return self
