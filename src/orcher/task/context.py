"""Task execution context for ORCHER Python SDK.

This module provides the TaskContext class that is passed to task methods,
providing access to heartbeat, cancellation, and task metadata.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

from orcher.stream import DEFAULT_STREAM, StreamWriter
from orcher.task.cancellation import CancellationToken
from orcher.task.info import TaskInfo
from orcher.task.rate_limit import RateLimit
from orcher.task.usage import TaskUsage, UsageRecord, _tokens

__all__ = ["TaskContext"]



class RateLimitUse:
    """What a task recorded against its rate limit: the worker reads it once
    the task ends. 0 when the task recorded nothing."""

    __slots__ = ("used",)

    def __init__(self) -> None:
        self.used = 0


class TaskContext:
    """Execution context for task code.

    TaskContext is passed as the first argument to task methods. It provides:

    - Task metadata via `info`
    - Heartbeat mechanism for long-running tasks
    - Cancellation handling via `cancellation_token`

    Unlike WorkflowContext, tasks CAN:
    - Make external API calls
    - Access databases
    - Use random/time freely
    - Have side effects

    However, tasks SHOULD:
    - Check for cancellation periodically
    - Be idempotent when possible (for retries)

    The worker heartbeats every task it runs on its own, so a long task needs
    no heartbeat code to stay alive, and one whose worker dies is timed out
    and retried. ``heartbeat`` is for reporting progress.

    Example:
        >>> @task(name="process-order")
        ... async def process_order(self, ctx: TaskContext, order_id: str) -> dict:
        ...     # Access task info
        ...     print(f"Processing order {order_id}, attempt {ctx.info.attempt}")
        ...
        ...     # Long-running operation with heartbeat
        ...     for step in ["validate", "charge", "fulfill"]:
        ...         ctx.cancellation_token.raise_if_cancelled()
        ...         result = await do_step(step, order_id)
        ...         await ctx.heartbeat({"step": step, "status": "done"})
        ...
        ...     return {"order_id": order_id, "status": "completed"}
    """

    def __init__(
        self,
        info: TaskInfo,
        *,
        heartbeat_enabled: bool = True,
        heartbeat_sender: Callable[[bytes | None], bool] | None = None,
        rate_limit: RateLimit | None = None,
        rate_limit_use: RateLimitUse | None = None,
        usage: TaskUsage | None = None,
        stream_append: Callable[[bytes], Awaitable[bytes]] | None = None,
        task_token: bytes = b"",
    ) -> None:
        """Initialize the task context.

        Args:
            info: Task execution information.
            heartbeat_enabled: Whether heartbeat is enabled.
            heartbeat_sender: Hands a heartbeat's serialized details (or
                ``None``) to the worker, which sends them with the next
                heartbeat due; returns whether the task has been asked to stop.
                Absent, ``heartbeat`` sends nothing.
            rate_limit: The provider rate limit the task runs under, as its
                workflow asked.
            rate_limit_use: Where the task records what it used against its
                rate limit, for the worker to read once the task ends.
            usage: Where the task records what it used of a model, for the
                worker to read once the task ends.
            stream_append: Hands an encoded ``StreamAppend`` to the worker
                host and returns its encoded answer. Absent, the task cannot
                write streams.
            task_token: The task attempt's token, naming it as the writer.
        """
        self._info = info
        self._heartbeat_enabled = heartbeat_enabled
        self._heartbeat_sender = heartbeat_sender
        self._cancellation_token = CancellationToken()
        self._logger: logging.LoggerAdapter[logging.Logger] | None = None
        self._rate_limit = rate_limit
        self._rate_limit_use = rate_limit_use
        self._usage = usage if usage is not None else TaskUsage()
        self._stream_append = stream_append
        self._task_token = task_token

    @property
    def info(self) -> TaskInfo:
        """Get task execution information."""
        return self._info

    # Convenience properties for common info fields
    @property
    def task_id(self) -> str:
        """Get the task ID."""
        return self._info.task_id

    @property
    def task_type(self) -> str:
        """Get the task type/name."""
        return self._info.task_type

    @property
    def attempt(self) -> int:
        """Get the current attempt number (1-based)."""
        return self._info.attempt

    @property
    def heartbeat_timeout(self) -> timedelta | None:
        """Maximum time allowed between heartbeats, or ``None`` if unset.

        A task that reports progress needs this to pace itself: a task that
        goes longer than this without a heartbeat is timed out, even if it is
        healthy.
        """
        return self._info.heartbeat_timeout

    @property
    def rate_limit(self) -> RateLimit | None:
        """The provider rate limit this task runs under, as its workflow asked
        with ``ctx.execute_task(...).rate_limit(key, cost)``; ``None``
        without one."""
        return self._rate_limit

    def record_rate_limit_use(self, used: int) -> None:
        """Record what this attempt actually used against its rate limit, such
        as the tokens a model call reported, whatever its result.

        The engine charged the limit's key the cost the workflow expected when
        the task started, and corrects it to this once the task ends. The last
        call wins; without one the expected cost stands. Does nothing for a
        task with no rate limit.

        Example:
            >>> reply = await client.chat.completions.create(**request)
            >>> ctx.record_rate_limit_use(reply.usage.total_tokens)
        """
        if isinstance(used, bool) or not isinstance(used, int) or used < 0:
            raise ValueError(
                f"The rate limit use must be a whole number of 0 or more, got {used!r}"
            )
        if self._rate_limit_use is not None:
            self._rate_limit_use.used = used

    def stream(self, name: str = DEFAULT_STREAM) -> StreamWriter:
        """A stream of the task's workflow run, to write to as the task goes,
        such as a model's tokens. Clients read it with
        ``handle.stream(name)``, live, while the run goes on.

        Example:
            >>> async for token in model.stream(prompt):
            ...     await ctx.stream("tokens").write(token)
        """
        if self._stream_append is None:
            raise RuntimeError("this task context is not run by a worker, so it has no streams")
        return StreamWriter(
            name,
            self._stream_append,
            {"task_token": self._task_token},
            self._cancellation_token.cancel,
        )

    def record_usage(self, input_tokens: int, output_tokens: int) -> UsageRecord:
        """Record what one model call used: the tokens sent and the tokens it
        produced. Chain why it stopped and what it cost onto the record.

        Calls add up: a task that calls a model three times records three
        times, and the engine stores the sum with the attempt's outcome,
        whatever its result.

        Example:
            >>> reply = await client.chat.completions.create(...)
            >>> ctx.record_usage(
            ...     reply.usage.prompt_tokens, reply.usage.completion_tokens
            ... ).finish_reason(reply.choices[0].finish_reason).cost(0.0041, "USD")
        """
        usage = self._usage
        usage.input_tokens += _tokens("input_tokens", input_tokens)
        usage.output_tokens += _tokens("output_tokens", output_tokens)
        return UsageRecord(usage)

    @property
    def start_to_close_timeout(self) -> timedelta | None:
        """Maximum time this attempt may run, or ``None`` if unset."""
        return self._info.start_to_close_timeout

    @property
    def logger(self) -> logging.LoggerAdapter[logging.Logger]:
        """Get a structured logger with task context fields.

        The logger automatically includes ``task_id``, ``task_type``,
        ``workflow_id``, and ``attempt`` in every message.

        Example:
            >>> ctx.logger.info("Processing item %s", item_id)
        """
        if self._logger is None:
            base = logging.getLogger(f"orcher.task.{self._info.task_type}")
            self._logger = logging.LoggerAdapter(
                base,
                {
                    "task_id": self._info.task_id,
                    "task_type": self._info.task_type,
                    "workflow_id": self._info.workflow_id,
                    "attempt": self._info.attempt,
                },
            )
        return self._logger

    @property
    def is_retry(self) -> bool:
        """Check if this task execution is a retry (attempt > 1)."""
        return self._info.attempt > 1

    @property
    def cancellation_token(self) -> CancellationToken:
        """Get the cancellation token.

        Use this to check for and respond to cancellation requests.
        """
        return self._cancellation_token

    def can_heartbeat(self) -> bool:
        """Check if heartbeat is enabled for this task.

        Heartbeat may be disabled if no heartbeat timeout is configured.
        """
        return self._heartbeat_enabled

    async def heartbeat(self, details: Any = None) -> None:
        """Send a heartbeat to indicate the task is still alive.

        The worker already heartbeats the task on its own while it runs; this
        adds one from the task's code, folded into the same stream. It never
        waits, and however often it is called no more heartbeats are sent than
        the worker's timer sends. The latest details go with the next one.

        Args:
            details: Optional details to include with the heartbeat.
                Can be used to report progress.

        Example:
            >>> for i, item in enumerate(items):
            ...     await process(item)
            ...     await ctx.heartbeat({"processed": i + 1, "total": len(items)})
        """
        if not self._heartbeat_enabled or self._heartbeat_sender is None:
            return

        payload = None if details is None else json.dumps(details, default=str).encode()
        if self._heartbeat_sender(payload):
            self._cancellation_token.cancel()

    def __repr__(self) -> str:
        return (
            f"TaskContext("
            f"task_id={self._info.task_id!r}, "
            f"task_type={self._info.task_type!r}, "
            f"attempt={self._info.attempt}"
            f")"
        )
