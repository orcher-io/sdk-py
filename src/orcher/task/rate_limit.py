"""Provider rate limits a task runs under."""

from __future__ import annotations

from dataclasses import dataclass

__all__ = ["RateLimit"]


@dataclass(frozen=True)
class RateLimit:
    """A provider rate limit a task runs under, such as a model provider's
    tokens per minute.

    The engine starts the task only when the limit's ``key`` has ``cost``
    left, as the namespace settings ``rate_limit.<key>.requests_per_minute``,
    ``.tokens_per_minute`` and ``.max_in_flight`` allow. Every task naming the
    same key shares it, across workflows and workers. Once the task runs it can
    correct the cost with ``ctx.record_rate_limit_use()``, and report the
    provider's own refusal by raising a ``RateLimitedError``.

    Example:
        >>> answer = await ctx.execute_task(
        ...     ask_model,
        ...     rate_limit=RateLimit("openai", cost=1200),
        ...     prompt=prompt,
        ... )

    Attributes:
        key: The limit's key, as the namespace settings name it.
        cost: What the task is expected to use: tokens for a tokens-per-minute
            limit. 0 counts as 1.
    """

    key: str
    cost: int = 0

    def __post_init__(self) -> None:
        if not isinstance(self.key, str) or not self.key.strip():
            raise ValueError("A rate limit's key must name the limit")
        if isinstance(self.cost, bool) or not isinstance(self.cost, int) or self.cost < 0:
            raise ValueError(
                f"A rate limit's cost must be a whole number of 0 or more, got {self.cost!r}"
            )
