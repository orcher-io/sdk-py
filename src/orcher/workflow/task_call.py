"""A task call a workflow makes: ``WorkflowContext.execute_task`` returns one,
its options set by chained methods before it is awaited."""

from __future__ import annotations

import json
from collections.abc import Callable, Coroutine, Generator
from dataclasses import dataclass, field, replace
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from orcher.task.rate_limit import RateLimit
from orcher.types import check_retry_policy

if TYPE_CHECKING:
    from orcher.types import RetryPolicy

__all__ = ["TaskCall", "TaskCallOptions"]

T = TypeVar("T")


@dataclass(frozen=True)
class TaskCallOptions:
    """One task call's own options. Each overrides what the task declared on
    ``@task``; ``None`` keeps it."""

    retry_policy: Any = None
    timeout: timedelta | None = None
    heartbeat_timeout: timedelta | None = None
    queue_timeout: timedelta | None = None
    priority: int | None = None
    rate_limit: RateLimit | None = None
    # Each header's name and its value, JSON-encoded; a later one of the
    # same name replaces an earlier one.
    headers: tuple[tuple[str, bytes], ...] = ()
    _set: frozenset[str] = field(default=frozenset(), repr=False)


class TaskCall(Coroutine[Any, Any, T], Generic[T]):
    """A call of a registered task, from ``ctx.execute_task``.

    Await it for the task's result. Before that, its methods set this call's
    options; what they set overrides what the task declared on ``@task``, and
    what they leave unset keeps it.

    Example:
        >>> answer = await (
        ...     ctx.execute_task(ask_model, prompt=question)
        ...     .rate_limit("openai", cost=1200)
        ...     .timeout(timedelta(seconds=60))
        ... )

    It is a coroutine, so ``asyncio.gather`` and ``asyncio.create_task`` take
    it like any other. Nothing is scheduled until it first runs, so its options
    are always set before the task is.
    """

    __slots__ = ("_options", "_running", "_start")

    def __init__(self, start: Callable[[TaskCallOptions], Coroutine[Any, Any, T]]) -> None:
        self._start = start
        self._options = TaskCallOptions()
        self._running: Coroutine[Any, Any, T] | None = None

    def _with(self, **options: Any) -> TaskCall[T]:
        if self._running is not None:
            raise RuntimeError("A task call's options are set before it is awaited")
        self._options = replace(self._options, **options)
        return self

    def rate_limit(self, key: str, cost: int = 0) -> TaskCall[T]:
        """Run the task under a provider rate limit: it starts only when
        ``key`` has ``cost`` left. See ``RateLimit``."""
        return self._with(rate_limit=RateLimit(key, cost))

    def priority(self, priority: int) -> TaskCall[T]:
        """Set the dispatch priority; higher starts first among waiting tasks."""
        return self._with(priority=priority)

    def timeout(self, timeout: timedelta) -> TaskCall[T]:
        """Set the maximum time for one run of the task."""
        return self._with(timeout=timeout)

    def heartbeat_timeout(self, timeout: timedelta) -> TaskCall[T]:
        """Set the maximum time between heartbeats before the run is failed."""
        return self._with(heartbeat_timeout=timeout)

    def queue_timeout(self, timeout: timedelta) -> TaskCall[T]:
        """Set how long the task may wait in its queue before a worker starts it."""
        return self._with(queue_timeout=timeout)

    def header(self, name: str, value: Any) -> TaskCall[T]:
        """Send a header with the task: ``value`` JSON-encoded under ``name``.
        The task reads it, and the engine records it with the step. Setting
        the same name again replaces the value.

        Example:
            >>> await ctx.execute_task(ask_model, prompt=q).header(
            ...     "orcher.llm", {"kind": "llm", "provider": "openai", "model": "gpt-4o"}
            ... )
        """
        if not isinstance(name, str) or not name.strip():
            raise ValueError("a header needs a name")
        try:
            encoded = json.dumps(value).encode("utf-8")
        except (TypeError, ValueError) as error:
            raise TypeError(f"header {name!r} must be JSON-serializable: {error}") from None
        kept = tuple(header for header in self._options.headers if header[0] != name)
        return self._with(headers=(*kept, (name, encoded)))

    def retry_policy(self, retry_policy: RetryPolicy) -> TaskCall[T]:
        """Set how the task is retried on failure."""
        check_retry_policy(retry_policy)
        return self._with(retry_policy=retry_policy)

    # The coroutine protocol, over the call that starts on first use.

    def _coroutine(self) -> Coroutine[Any, Any, T]:
        if self._running is None:
            self._running = self._start(self._options)
        return self._running

    def send(self, value: Any) -> Any:
        return self._coroutine().send(value)

    def throw(self, *args: Any) -> Any:
        return self._coroutine().throw(*args)

    def close(self) -> None:
        if self._running is not None:
            self._running.close()

    def __await__(self) -> Generator[Any, None, T]:
        return self._coroutine().__await__()
