"""A child workflow call a workflow makes: ``WorkflowContext.execute_child_workflow``
and ``start_child_workflow`` return one, its options set by chained methods
before it is awaited, as for a task call."""

from __future__ import annotations

import warnings
from collections.abc import Callable, Coroutine, Generator
from dataclasses import dataclass, replace
from datetime import timedelta
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from orcher.types import check_retry_policy

if TYPE_CHECKING:
    from orcher.types import RetryPolicy

__all__ = ["ChildWorkflowCall", "ChildWorkflowCallOptions", "OrphanPolicy"]

T = TypeVar("T")


class OrphanPolicy(StrEnum):
    """What happens to a child when its parent ends before it does."""

    TERMINATE = "Terminate"
    """The child is ended at once."""
    CANCEL = "Cancel"
    """The child is asked to cancel (the default)."""
    ABANDON = "Abandon"
    """The child keeps running."""


@dataclass(frozen=True)
class ChildWorkflowCallOptions:
    """One child workflow call's options; ``None`` keeps the default."""

    workflow_id: str | None = None
    task_queue: str | None = None
    execution_timeout: timedelta | None = None
    orphan_policy: OrphanPolicy | None = None
    retry_policy: Any = None


class ChildWorkflowCall(Coroutine[Any, Any, T], Generic[T]):
    """A call of a child workflow, from ``ctx.execute_child_workflow`` (which
    gives the child's result) or ``ctx.start_child_workflow`` (which gives its
    handle).

    Example:
        >>> receipt = await (
        ...     ctx.execute_child_workflow("charge", args=(order,))
        ...     .workflow_id(f"charge-{order.id}")
        ...     .execution_timeout(timedelta(hours=1))
        ... )

    It is a coroutine, so ``asyncio.gather`` and ``asyncio.create_task`` take
    it like any other. Nothing is started until it first runs, so its options
    are always set before the child is.
    """

    __slots__ = ("_options", "_running", "_start")

    def __init__(self, start: Callable[[ChildWorkflowCallOptions], Coroutine[Any, Any, T]]) -> None:
        self._start = start
        self._options = ChildWorkflowCallOptions()
        self._running: Coroutine[Any, Any, T] | None = None

    def _with(self, **options: Any) -> ChildWorkflowCall[T]:
        if self._running is not None:
            raise RuntimeError("A child workflow call's options are set before it is awaited")
        self._options = replace(self._options, **options)
        return self

    def workflow_id(self, workflow_id: str) -> ChildWorkflowCall[T]:
        """Give the child this id. Without one, it is named after its parent
        and where the parent starts it, the same on every replay."""
        return self._with(workflow_id=workflow_id)

    def task_queue(self, task_queue: str) -> ChildWorkflowCall[T]:
        """Run the child on this task queue (default: the parent's)."""
        return self._with(task_queue=task_queue)

    def execution_timeout(self, timeout: timedelta) -> ChildWorkflowCall[T]:
        """Limit how long the child may run, retries included."""
        if not isinstance(timeout, timedelta):
            raise TypeError("execution_timeout takes a timedelta")
        if timeout <= timedelta(0):
            raise ValueError("execution_timeout must be positive")
        return self._with(execution_timeout=timeout)

    def orphan_policy(self, policy: OrphanPolicy) -> ChildWorkflowCall[T]:
        """Say what happens to the child when the parent ends first."""
        return self._with(orphan_policy=OrphanPolicy(policy))

    def retry_policy(self, retry_policy: RetryPolicy) -> ChildWorkflowCall[T]:
        """Set how the child is retried when a run of it fails. Without one, a
        failed child is not retried and its failure reaches the parent."""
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


_LEGACY_CHILD_OPTIONS = ("workflow_id", "task_queue", "retry_policy")


def _child_legacy_options(
    call: ChildWorkflowCall[T], legacy: dict[str, Any], method: str
) -> ChildWorkflowCall[T]:
    """Applies the options a child workflow call was given as keywords, with a
    deprecation warning: they are chained on the call now."""
    if not legacy:
        return call
    unknown = sorted(set(legacy) - set(_LEGACY_CHILD_OPTIONS))
    if unknown:
        raise TypeError(f"{method}() got unexpected keyword arguments: {', '.join(unknown)}")
    warnings.warn(
        f"Passing {', '.join(sorted(legacy))} to {method} as keywords is deprecated: "
        f"chain them on the call instead, e.g. ctx.{method}(...).task_queue('payments')",
        DeprecationWarning,
        stacklevel=3,
    )
    if legacy.get("workflow_id") is not None:
        call = call.workflow_id(legacy["workflow_id"])
    if legacy.get("task_queue") is not None:
        call = call.task_queue(legacy["task_queue"])
    if legacy.get("retry_policy") is not None:
        call = call.retry_policy(legacy["retry_policy"])
    return call
