"""Workflow execution context for the Orcher Python SDK.

This module provides the WorkflowContext class that is passed to workflow
functions, providing access to deterministic operations and task execution.
"""

from __future__ import annotations

import asyncio
import bisect
import dataclasses
import hashlib
import inspect
import json
import math
import warnings
from collections.abc import Awaitable, Callable, Coroutine
from datetime import timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    TypeVar,
    get_args,
    get_origin,
)

from orcher._internal.arguments import pack_arguments
from orcher._internal.priority import check_priority
from orcher.types import RetryPolicy, WorkflowExecution, check_retry_policy
from orcher.workflow.child import ChildWorkflowHandle
from orcher.workflow.child_call import (
    ChildWorkflowCall,
    ChildWorkflowCallOptions,
    OrphanPolicy,
    _child_legacy_options,
)
from orcher.workflow.info import WorkflowInfo
from orcher.workflow.random import WorkflowRandom
from orcher.workflow.sentinels import CHILD_FAILED_SENTINEL, TASK_FAILED_SENTINEL
from orcher.workflow.task_call import TaskCall, TaskCallOptions
from orcher.workflow.time import WorkflowTime

if TYPE_CHECKING:
    from orcher.workflow.session import SessionContext, SessionOptions

__all__ = ["WorkflowContext"]

T = TypeVar("T")


def _retry_policy_to_dict(rp: RetryPolicy) -> dict:
    """Convert a RetryPolicy dataclass to the serde-compatible dict expected by
    sdk-core, keeping the intervals' sub-second precision."""
    return {
        "max_attempts": rp.max_attempts,
        "initial_interval": _duration_parts(rp.initial_interval),
        "max_interval": _duration_parts(rp.max_interval),
        "backoff_coefficient": rp.backoff_coefficient,
        "non_retryable_errors": list(rp.non_retryable_error_types),
    }


def _duration_parts(td: timedelta) -> dict:
    """Encode a duration as the ``{secs, nanos}`` shape sdk-core deserializes.

    Keeps sub-second precision, so a timeout shorter than one second is sent
    as that duration rather than truncated to zero.
    """
    total = td.total_seconds()
    secs = int(total)
    nanos = int(round((total - secs) * 1_000_000_000))
    # Rounding can carry into the next second; keep nanos in range.
    if nanos >= 1_000_000_000:
        secs += 1
        nanos -= 1_000_000_000
    return {"secs": secs, "nanos": nanos}


def _workflow_retry_policy(rp: RetryPolicy | None) -> dict | None:
    """A child's or a restart-fresh's retry policy, as the context's commands
    carry it: every field as given, so ``max_attempts`` counts the first run,
    0 retries without limit, and a policy that leaves it alone sends 3.
    ``None`` sends no policy."""
    if rp is None:
        return None
    if not isinstance(rp, RetryPolicy):
        raise TypeError(f"retry_policy must be a RetryPolicy, not {type(rp).__name__}")
    return _retry_policy_to_dict(rp)


def _normalize_retry_policy(rp: Any) -> dict | None:
    """A task's retry policy in the shape sdk-core expects. ``None`` sends no
    policy, and the engine's default applies."""
    if rp is None:
        return None
    check_retry_policy(rp)
    return _retry_policy_to_dict(rp)


def _random_seed(workflow_id: str, run_id: str) -> int:
    """The seed of a run's ``ctx.random``: the same in every process."""
    digest = hashlib.sha256(f"{workflow_id}\x00{run_id}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


# StepType.STEP_TYPE_CLOSURE on the wire.
_STEP_TYPE_CLOSURE = 2

TInput = TypeVar("TInput")
TOutput = TypeVar("TOutput")


class ReachedStep(tuple[str, str]):
    """A step the workflow code reached: its kind and id, which it is equal
    to and hashes as, and what the code called for there (internal).

    Besides ``task``, ``timer`` and ``child``, the kind is ``value`` for a
    closure's value read back from history, and ``patch`` for a ``patched``
    answer (by its patch id, with ``taken`` and ``sequence``), which is not a
    step but is kept in place among them."""

    work_type: str | None
    duration: timedelta | None
    taken: bool
    sequence: int

    def __new__(
        cls,
        kind: str,
        step_id: str,
        *,
        work_type: str | None = None,
        duration: timedelta | None = None,
        taken: bool = False,
        sequence: int = 0,
    ) -> ReachedStep:
        step = super().__new__(cls, (kind, step_id))
        step.work_type = work_type
        # Anything but a timedelta is refused where the timer is started.
        step.duration = duration if isinstance(duration, timedelta) else None
        step.taken = taken
        step.sequence = sequence
        return step


class WorkflowContext:
    """Execution context for workflow code.

    WorkflowContext is passed as the first argument to workflow functions.
    It provides:

    - Task execution via `execute_task()` - for registered, distributed tasks
    - Inline execution via `execute()` - for one-off deterministic operations
    - Durable timers via `sleep()`
    - Child workflow management
    - Event handling
    - Query handler registration
    - Deterministic random and time

    IMPORTANT: Every operation on WorkflowContext is deterministic and replays
    correctly. Do not use standard library functions for:
    - Random numbers (use `ctx.random`)
    - Current time (use `ctx.time`)
    - I/O operations (use `execute()` or `execute_task()`)

    Example:
        >>> @workflow(name="order-workflow")
        ... async def order_workflow(ctx: WorkflowContext, order_id: str) -> dict:
        ...     # Execute a registered task (distributed)
        ...     charge = await ctx.execute_task(charge_card, amount=100, token="tok_xxx")
        ...
        ...     # Execute an inline operation (deterministic one-off)
        ...     user = await ctx.execute("fetch_user", lambda: fetch_user_from_api(order_id))
        ...
        ...     # Sleep (durable timer)
        ...     await ctx.sleep(timedelta(hours=1))
        ...
        ...     # Use deterministic random
        ...     if ctx.random.random() > 0.5:
        ...         ...
        ...
        ...     return {"order_id": order_id, "charge": charge}
    """

    def __init__(
        self,
        info: WorkflowInfo,
        *,
        replaying: bool = False,
    ) -> None:
        """Initialize the workflow context.

        Args:
            info: Workflow execution information.
            replaying: Whether currently replaying from journal.
        """
        self._info = info
        self._replaying = replaying

        # Seeded from a digest of the run's ids, the same in every process.
        # `hash()` of a str is randomized per process, so a replay on another
        # worker would draw a different sequence.
        self._random = WorkflowRandom(_random_seed(info.workflow_id, info.run_id))

        # Workflow time starts at the execution's start time, not the wall clock.
        self._time = WorkflowTime(info.started_at)

        self._query_handlers: dict[str, Callable[..., Any]] = {}

        self._update_handlers: dict[str, Callable[..., Any]] = {}

        # Key-value state, persisted across replays.
        self._workflow_state: dict[str, Any] = {}

        # Commands produced by this activation, handed to the native bridge.
        self._commands: list[dict[str, Any]] = []

        # The id of every step (task, timer, child workflow) the code reached
        # this activation, in order, whether the journal already held its
        # outcome or its command is issued now. sdk-core checks them against
        # the steps the journal recorded to tell code that no longer replays
        # the run. Each is held with its kind (task, timer or child), which
        # the kernel protocol names a call answered from history by.
        self._reached_steps: list[ReachedStep] = []
        # The patch ids whose markers the run's history holds, and every step
        # it records by the key its outcome is named by; see `patched`.
        self._recorded_patches: frozenset[str] = frozenset()
        self._recorded_steps: tuple[str, ...] = ()
        # The steps the code issued in the run's earlier activations, when
        # the worker holds its code between them (live runs): a `patched`
        # call in a continuation is placed after them too.
        self._issued_before: set[str] = set()
        # The closures the code ran (not read back), and each patch id asked
        # with its first answer.
        self._values_run: set[str] = set()
        self._patch_answers: dict[str, bool] = {}
        # A verify activation (a release check's): the code is replayed against
        # the history and runs nothing it does not record.
        self._verify = False
        # Why a step last asked to wait in this activation, if one did.
        self._wait_requested: str | None = None
        # Set while the worker holds the run between activations (live runs,
        # orcher.worker.live): a call with no outcome yet then awaits one
        # rather than suspending the run.
        self._live: Any = None

        # The one step counter. Task, timer, child, closure and session ids
        # are derived from it, and each step takes exactly one number whether
        # it is issued or read back from the journal, so an id depends only on
        # the step's place in the code. Waits for events are not engine steps
        # and take none.
        self._step_sequence: int = 0

        # The run's history lineage, for a run the engine bound to the
        # kernel's step-id scheme: its calls are named the kernel's way, from
        # a counter starting at 0, and its children without an id from the
        # lineage. None for a run under this SDK's own scheme.
        self._kernel_lineage: str | None = None

        # When the engine journaled each result this activation can hand the
        # workflow, in milliseconds since the epoch, keyed as the results are:
        # a step's id, `timer:{id}`, `child:{workflow id}`. Receiving one
        # moves the workflow's clock there.
        self._resolved_at: dict[str, int] = {}

        # Where each of those results comes in the order the run observes its
        # outcomes (the kernel's resolution sequence), keyed the same way.
        # Which of a result and a cancellation request came first is decided by
        # it, never by times, which tie within a millisecond.
        self._resolved_order: dict[str, int] = {}

        # When each buffered event was journaled, per name, oldest first, and
        # where each comes in the run's order of outcomes.
        self._event_times: dict[str, list[int]] = {}
        self._event_orders: dict[str, list[int]] = {}

        # The outcomes this activation holds for the code to receive (step,
        # child and timer results, and events), by their place in the run's
        # order of outcomes, and the latest place the code has received so
        # far: what `replaying` is decided from.
        self._newest_outcome = 0
        self._first_new_outcome: int | None = None
        self._any_outcome_seen_before = False
        self._received_through = 0

        # A request to cancel the workflow, if the journal holds one, and where
        # it comes in the run's order of outcomes. The code is told once, at the
        # first wait whose result does not come before the request: the same
        # wait on every replay, since the code's order and the history's order
        # are both fixed.
        self._cancel_requested = False
        self._cancel_requested_order: int | None = None
        # How far the code has been handed the outcomes the run holds, as a
        # place in the order the run observes them; None while nothing steps
        # the code, when every outcome is there at once. Stepped, the code is
        # handed one outcome at a time, in that order, and runs as far as it
        # can before it is handed the next, on the first run and on every
        # replay alike. Steps are numbered in the order the code reaches them,
        # so this keeps their numbers: without it, a branch whose result is
        # already in the journal would run on and reach its next step before
        # another branch had reached its first.
        self._released_through: int | None = None
        # Why a call of the code last parked, for what is logged if the code
        # swallows the signal that ends it there.
        self._parked_reason = "waiting"
        # The places of the outcomes the run holds, handed to the code or not.
        self._held_orders: set[int] = set()
        # The held places in order, and the places of steps' outcomes, kept
        # as of the size their sets had: both only grow.
        self._held_sorted: list[int] = []
        self._held_sorted_seen = -1
        self._step_orders: set[int] = set()
        self._step_orders_seen = -1
        self._cancel_delivered = False

        # Updates the engine already answered, oldest first, each with when it
        # was journaled. An update's handler changed the workflow's state, which
        # a replay rebuilds from the start, so each is run again at the same
        # point of the code: the first wait whose result the journal recorded
        # after it. The worker supplies how to run one.
        self._journaled_updates: list[dict[str, Any]] = []
        self._update_replayer: Callable[[dict[str, Any]], Awaitable[None]] | None = None

        # The ids of the children the journal records this run starting. A
        # child started without an id keeps the id the journal holds for it
        # when that is an earlier SDK's default; see _default_child_id.
        self._journaled_children: set[str] = set()

        # Deadline timers of timed event waits, counted per event name.
        self._event_timeout_waits: dict[str, int] = {}

        # Closures started in this activation that have not settled yet.
        self._running_closures: set[asyncio.Future[Any]] = set()
        # Told when a closure finishes, to hand its result over at once
        # (internal): the worker sets it.
        self._on_step_finished: Callable[[WorkflowContext], None] | None = None

        # Cached results from previous execution (for replay)
        self._cached_results: dict[str, Any] = {}

        # Set by SessionContext for a single execute_task call, then cleared.
        self._task_queue_override: str | None = None

    @property
    def info(self) -> WorkflowInfo:
        """Get workflow execution information."""
        return self._info

    @property
    def execution(self) -> WorkflowExecution:
        """Get the workflow execution identifier."""
        return WorkflowExecution(
            workflow_id=self._info.workflow_id,
            run_id=self._info.run_id,
        )

    @property
    def workflow_id(self) -> str:
        """The workflow's id."""
        return self._info.workflow_id

    @property
    def run_id(self) -> str:
        """The id of this run of the workflow."""
        return self._info.run_id

    @property
    def workflow_type(self) -> str:
        """The workflow's type, the name it is registered under."""
        return self._info.workflow_type

    @property
    def task_queue(self) -> str:
        """The task queue the workflow runs on."""
        return self._info.task_queue

    @property
    def namespace(self) -> str:
        """The namespace the workflow runs in."""
        return self._info.namespace

    @property
    def attempt(self) -> int:
        """Which attempt of the workflow this run is, from 1."""
        return self._info.attempt

    @property
    def replaying(self) -> bool:
        """Deprecated since 0.6.0: use :attr:`is_replaying`, the name every SDK uses."""
        warnings.warn(
            "WorkflowContext.replaying is deprecated: use ctx.is_replaying",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.is_replaying

    @property
    def is_replaying(self) -> bool:
        """Whether the code is re-running what an earlier activation of the run
        already ran.

        A run's code runs again from the start each time it is activated,
        receiving the outcomes it waited for from its history. Until it has
        received the newest outcome this activation holds, everything it does
        was done before; from then on it is new. So it is False throughout a
        run's first activation, and in a later one it turns False at the point
        the code reaches work the history has no outcome for.

        Use it to avoid repeating logs or metrics on replay. Do not use it to
        decide whether to perform an effect: run effects as tasks, which the
        engine records, so they happen once whatever the code's replays.

        It is exact when the engine marks which of an activation's outcomes the
        run has already observed. Without those marks the newest outcome is
        taken as the new one, which is off in two cases: an activation with
        several new outcomes (two tasks that finished together) reads True
        until the code has received the newest, and one with no new outcome at
        all (for a query) reads False past the newest outcome.
        """
        if self._any_outcome_seen_before:
            # The activation says which outcomes the run saw before: the code
            # replays until it receives the first that is new, and throughout
            # if there is none.
            first_new = self._first_new_outcome
            return first_new is None or self._received_through < first_new
        if self._newest_outcome > 0:
            # Unmarked: take the newest outcome as what is new.
            return self._received_through < self._newest_outcome
        # No outcome noted: a context built by hand rather than from an
        # activation, which says itself whether it replays.
        return self._replaying

    @property
    def random(self) -> WorkflowRandom:
        """Get the deterministic random number generator.

        Use this instead of Python's `random` module to ensure
        deterministic replay.
        """
        return self._random

    @property
    def time(self) -> WorkflowTime:
        """Get the deterministic time provider.

        Use this instead of `datetime.now()` to ensure deterministic replay.
        """
        return self._time

    def patched(self, patch_id: str) -> bool:
        """Whether this run takes the new path of a change guarded by ``patch_id``.

        Wrap a change in ``if ctx.patched("id"): new else: old`` and runs already
        in flight keep replaying the path they took, while new work takes the
        new one:

        - A run whose history already passed this point on code without the
          patch (history records steps the code has not reached yet) gets
          ``False`` and replays the old path.
        - A run that reaches this point with no recorded step ahead of it (a
          new run, or one that has replayed all its history) gets ``True``. The
          engine records a marker for the patch with the run's next steps and
          labels the run ``orcher.patch.<id>``, so it answers ``True`` here from
          then on.
        - Asked again in the same activation, an id gets its first answer.

        The answer depends only on the run's history and where the code asks.
        It takes no number from the step counter, so adding a ``patched`` call
        never shifts the ids of later steps. Once no run without the label is
        left, drop the old branch.

        Example:
            >>> if ctx.patched("fraud-check"):
            ...     await ctx.execute_task("check_fraud", order)
            >>> await ctx.execute_task("charge", order)

        Raises:
            ValueError: ``patch_id`` is empty.
        """
        if not patch_id:
            raise ValueError("patched() requires a patch id")
        first = self._patch_answers.get(patch_id)
        if first is not None:
            return first
        taken = patch_id in self._recorded_patches
        if not taken:
            issued = {step_id for kind, step_id in self._reached_steps if kind != "patch"}
            issued |= self._values_run
            issued |= self._issued_before
            taken = all(step in issued for step in self._recorded_steps)
        self._patch_answers[patch_id] = taken
        # Sent in its place among the steps: sdk-core holds the answer to the
        # steps issued before it. The number is the one the next step takes.
        sequence = (
            self._step_sequence if self._kernel_lineage is not None else self._step_sequence + 1
        )
        self._reached_steps.append(
            ReachedStep("patch", patch_id, taken=taken, sequence=sequence)
        )
        return taken

    def _set_history_marks(self, patches: list[str], steps: list[str]) -> None:
        """The patch markers the run's history holds and every step it records
        (internal; the worker calls it before the workflow runs)."""
        self._recorded_patches = frozenset(patches)
        self._recorded_steps = tuple(steps)

    def _bind_kernel_scheme(self, lineage: str, seed: bytes) -> None:
        """Run under the kernel's step-id scheme (internal; the worker calls it
        before the workflow runs): steps named the kernel's way, random values
        from the kernel's generator seeded with ``seed``."""
        self._kernel_lineage = lineage
        self._random = WorkflowRandom._from_kernel_seed(seed)

    def _next_sequence(self) -> int:
        """Take the next number from the step counter: from 0 under the
        kernel's step-id scheme, as it numbers calls, and from 1 under this
        SDK's own."""
        if self._kernel_lineage is not None:
            sequence = self._step_sequence
            self._step_sequence += 1
            return sequence
        self._step_sequence += 1
        return self._step_sequence

    def _step_id(self, kind: str, sequence: int, own: str) -> str:
        """The id of a step of ``kind`` (``task``, ``timer``, ``value``,
        ``await``) made by the call numbered ``sequence``: the kernel's,
        ``{kind}-{sequence}``, for a run under its scheme, ``own`` otherwise."""
        if self._kernel_lineage is not None:
            return f"{kind}-{sequence}"
        return own

    def _default_child_id(self, sequence: int) -> str:
        """The id of a child started without one, at step ``sequence``.

        It is derived from the parent's workflow id and the step sequence, so
        it is the same on every replay and differs between parents: children
        of two parents, each started at the same point in its parent's code,
        do not share an id.

        Earlier SDKs used ``child_{sequence}``, which every parent shared.
        A run that started a child under that id keeps it: if the journal
        records ``child_{sequence}``, the child at this sequence is that one,
        so a run that began under the old default replays to the same child
        rather than starting another.
        """
        if self._kernel_lineage is not None:
            return f"{self._kernel_lineage}-child-{sequence}"
        legacy = f"child_{sequence}"
        if legacy in self._journaled_children or f"child:{legacy}" in self._cached_results:
            return legacy
        return f"{self._info.workflow_id}-child-{sequence}"

    def _record_journaled_children(self, workflow_ids: list[str]) -> None:
        """Hold the ids of the children the journal records (internal; the
        worker calls it before the workflow runs)."""
        self._journaled_children = {i for i in workflow_ids if isinstance(i, str) and i}

    def _waiting(self, reason: str) -> BaseException:
        """The signal a step that has to wait raises, noted on the context.

        The note is how the worker knows a step asked to wait even when the
        workflow's code caught the signal (a bare ``except:`` does) and went
        on: a run that returns or fails then is still waiting on that step,
        whose work is already scheduled.
        """
        from orcher.errors import WorkflowSuspendedError

        self._wait_requested = reason
        return WorkflowSuspendedError(reason)

    async def _until_resolved(self, reason: str, key: str, journal_key: str | None = None) -> None:
        """Wait for the outcome held under ``key`` once the call is made.

        A run replayed from the start suspends here (the signal ``_waiting``
        raises) and reads the outcome back on a later activation. A held run
        waits instead, and moves on in the activation that brings the outcome,
        having learnt what a replay would learn at the wait: ``journal_key``
        says where the outcome was journaled, when that is not ``key``.
        """
        if self._live is None:
            raise self._waiting(reason)
        self._parked_reason = reason
        at = journal_key or key
        while key not in self._cached_results or not self._handed(self._resolved_order.get(at)):
            await self._live.park(self._step_order(key, at))
        await self._at_wait(True, self._resolved_at.get(at), self._resolved_order.get(at))

    def _handed(self, order: int | None) -> bool:
        """Whether the code has been handed the outcome at ``order``; see
        ``_released_through``. One with no place is always there."""
        return self._released_through is None or order is None or order <= self._released_through

    async def _turn(self, order: int | None) -> bool:
        """Wait until the code is handed the outcome at ``order``: a branch
        whose outcome the journal holds goes on in its turn, not before the
        branches whose outcomes came first. Says whether it had to wait."""
        waited = False
        while not self._handed(order) and self._live is not None:
            await self._live.park(order if self._is_step_order(order) else None)
            waited = True
        return waited

    def _step_order(self, key: str, journal_key: str) -> int | None:
        """The place in the run's order of the outcome held under ``key``,
        journaled under ``journal_key``, when it is one step's: what its wait
        parks on."""
        if key not in self._cached_results:
            return None
        order = self._resolved_order.get(journal_key)
        return order if self._is_step_order(order) else None

    def _is_step_order(self, order: int | None) -> bool:
        """Whether the outcome at ``order`` is one step's (a task's, a
        timer's, a child's), which wakes only the calls waiting for it."""
        if order is None:
            return False
        if self._step_orders_seen != len(self._resolved_order):
            self._step_orders = set(self._resolved_order.values())
            self._step_orders_seen = len(self._resolved_order)
        return order in self._step_orders

    async def _turn_for(self, key: str, journal_key: str | None = None) -> None:
        """``_turn`` for the outcome held under ``key``, if the journal holds
        one; ``journal_key`` says where it was journaled, when that is not
        ``key``."""
        if key in self._cached_results:
            await self._turn(self._resolved_order.get(journal_key or key))

    def _hand_next(self) -> bool:
        """Hand the code the next outcome the run holds that it has not been
        handed yet (internal; the worker calls it once the code can go no
        further). False once it has been handed them all."""
        if self._released_through is None:
            return False
        if self._held_sorted_seen != len(self._held_orders):
            self._held_sorted = sorted(self._held_orders)
            self._held_sorted_seen = len(self._held_orders)
        at = bisect.bisect_right(self._held_sorted, self._released_through)
        if at == len(self._held_sorted):
            return False
        self._released_through = self._held_sorted[at]
        return True

    async def _until_woken(self, reason: str) -> None:
        """Wait for the run's next outcomes, for a call that looks for its own
        among them (an event wait): suspend the run, or, held, wait until the
        worker wakes it."""
        if self._live is None:
            raise self._waiting(reason)
        self._parked_reason = reason
        await self._live.park()

    def _reach(
        self,
        step_id: str,
        kind: str = "task",
        *,
        work_type: str | None = None,
        duration: timedelta | None = None,
    ) -> None:
        """The code reached the step with this id, a ``task``, ``timer`` or
        ``child``; see ``_take_reached_steps``.

        ``work_type`` (the task type or child workflow type) and ``duration``
        (a timer's) say what the code called for there. When the journal
        already answers the step no command says so, and sdk-core compares
        this with what the journal recorded instead: code that now calls
        other work at a recorded step is not handed that step's outcome.
        """
        self._reached_steps.append(
            ReachedStep(kind, step_id, work_type=work_type, duration=duration)
        )

    def _take_reached_steps(self) -> list[str]:
        """Take the ids of the steps the code reached this activation (internal).

        sdk-core compares them with the steps the journal recorded: a recorded
        step left unreached by an activation that issues new work or ends the
        workflow is reported as non-determinism, and the activation is tried
        again instead of applied.
        """
        return [step_id for _, step_id in self._take_reached()]

    def _take_reached(self) -> list[ReachedStep]:
        """Take the steps the code reached this activation, each as its kind
        and id, in order (internal)."""
        reached, self._reached_steps = self._reached_steps, []
        self._issued_before.update(step_id for kind, step_id in reached if kind != "patch")
        return reached

    def _note_outcome(self, order: int, seen_before: bool) -> None:
        """Note that this activation holds an outcome for the code to receive,
        at ``order`` in the run's order of outcomes, and whether the run already
        observed it in an earlier activation as the activation marks it
        (internal)."""
        self._newest_outcome = max(self._newest_outcome, order)
        self._held_orders.add(order)
        if seen_before:
            self._any_outcome_seen_before = True
        elif self._first_new_outcome is None or order < self._first_new_outcome:
            self._first_new_outcome = order

    def _received_at_order(self, order: int | None) -> None:
        """The code received the outcome at ``order`` in the run's order of
        outcomes."""
        if order is not None and order > self._received_through:
            self._received_through = order

    def _received(self, key: str) -> None:
        """The code received the outcome held under ``key``, without its clock
        moving: a recorded closure result, which the code reads back on replay
        but did not wait for when it first ran."""
        self._received_at_order(self._resolved_order.get(key))

    def _observe(self, key: str) -> None:
        """The workflow received what was journaled under ``key``: its clock
        moves to when that was journaled."""
        self._received(key)
        at_ms = self._resolved_at.get(key)
        if at_ms is not None:
            self._time._advance_to_ms(at_ms)

    def execute_task(self, task_fn: Callable[..., Any], /, **kwargs: Any) -> TaskCall[Any]:
        """Execute a registered task; await the call for its result.

        Schedules the task for execution by a task worker. The task must be
        registered with ``@task`` (or be a method of a ``@tasks`` class). Its
        result is recorded in the execution journal, so on replay the recorded
        result is returned without running the task again.

        Every keyword is the task's input. The call's own options are set by
        chaining methods on it before it is awaited; see ``TaskCall``. Each
        overrides what ``@task`` declared, which overrides the default.

        Args:
            task_fn: The task function (decorated with @task).
            **kwargs: Input arguments to pass to the task.

        Returns:
            A ``TaskCall``; awaited, the task result.

        Raises:
            TaskError: If the task fails after all retries.
            ValueError: If the function is not a registered task.

        Example:
            >>> charge = await ctx.execute_task(charge_card, amount=100, order_id="order_123")
            >>> answer = await ctx.execute_task(ask_model, prompt=q).rate_limit("openai", 1200)
        """
        options: dict[str, Any] = {}
        legacy = [name for name in _LEGACY_TASK_OPTIONS if name in kwargs]
        if legacy:
            # Before options were chained, these keywords were options, not
            # input. They still are, for a task with no parameter of that name.
            parameters = _task_parameters(task_fn)
            for name in legacy:
                if parameters is None or name not in parameters:
                    options[name] = kwargs.pop(name)
            if options:
                warnings.warn(
                    f"Passing {', '.join(sorted(options))} to execute_task as keywords is "
                    "deprecated: set them on the call instead, e.g. "
                    "ctx.execute_task(task, ...).timeout(timedelta(seconds=30))",
                    DeprecationWarning,
                    stacklevel=2,
                )
        call: TaskCall[Any] = TaskCall(
            lambda chained: self._run_task(task_fn, chained, kwargs)
        )
        return call._with(**options) if options else call

    async def _run_task(
        self, task_fn: Callable[..., Any], options: TaskCallOptions, kwargs: dict[str, Any]
    ) -> Any:
        """Schedule a task call, or return its journaled result."""
        retry_policy = options.retry_policy
        timeout = options.timeout
        heartbeat_timeout = options.heartbeat_timeout
        queue_timeout = options.queue_timeout
        priority = options.priority
        rate_limit = options.rate_limit
        headers = options.headers
        # Resolve the task, however it was defined.
        #
        # A function decorated with @task carries its metadata directly. A
        # class-based task arrives as a TaskReference, because @tasks replaces
        # the method with one. A TaskReference has no metadata attribute and
        # no __name__; its metadata, including the declared retry policy and
        # limits, lives in the global registry under the task name.
        task_metadata = getattr(task_fn, "__orcher_task__", None)
        if task_metadata is not None:
            task_name = task_metadata.name
        else:
            task_name = getattr(task_fn, "task_name", None) or getattr(
                task_fn, "__orcher_task_name__", None
            )
            if task_name is None:
                described = getattr(task_fn, "__name__", None) or repr(task_fn)
                raise ValueError(
                    f"'{described}' is not a registered task. "
                    f"Make sure it is decorated with @task(name=...)"
                )
            from orcher.decorators.registry import GlobalRegistry

            task_metadata = GlobalRegistry.get_instance().get_task(task_name)

        # One number from the step counter on every path, cached or not, so
        # the ids of the steps after this one do not depend on whether it had
        # already completed. The task name prefix makes the journal readable.
        sequence = self._next_sequence()
        task_id = self._step_id("task", sequence, f"{task_name}_{sequence}")
        self._reach(task_id, work_type=task_name)

        # A journaled result means the task already ran: return it instead of
        # scheduling the task again.
        cache_key = f"task:{task_id}"
        await self._at_wait(
            cache_key in self._cached_results,
            self._resolved_at.get(task_id),
            self._resolved_order.get(task_id),
        )
        await self._turn_for(cache_key, task_id)

        def received() -> Any:
            self._observe(task_id)
            cached = self._cached_results[cache_key]
            # A terminal failure arrives as a sentinel: raise it.
            _raise_if_task_failed(cached, task_id, task_name, "Task failed")
            return_type = self._get_task_return_type(task_fn)
            if (
                return_type is not None
                and dataclasses.is_dataclass(return_type)
                and isinstance(cached, dict)
            ):
                cached = self._coerce_to_dataclass(cached, return_type)
            return cached

        if cache_key in self._cached_results:
            return received()

        # Task input is sent as JSON bytes inside a Payload.
        input_bytes = json.dumps(kwargs).encode("utf-8") if kwargs else b"{}"
        input_payload = {
            "data": list(input_bytes),  # Vec<u8> as list of ints
            "metadata": {"encoding": list(b"json")},
        }

        # Retry policy: a per-call override wins, otherwise the policy declared
        # with @task(retry_policy=...). With neither, the engine default applies.
        effective_retry_policy: Any = retry_policy
        if effective_retry_policy is None and task_metadata is not None:
            effective_retry_policy = getattr(task_metadata, "retry_policy", None)

        # Same precedence for the limits: this call, then what @task declared,
        # then the default (300s for the timeout, none for the heartbeat).
        # Metadata carries plain seconds; the arguments carry timedeltas.
        effective_timeout = timeout
        if effective_timeout is None and task_metadata is not None:
            declared = getattr(task_metadata, "timeout", None)
            if declared is not None:
                effective_timeout = timedelta(seconds=declared)

        effective_heartbeat_timeout = heartbeat_timeout
        if effective_heartbeat_timeout is None and task_metadata is not None:
            declared_hb = getattr(task_metadata, "heartbeat_timeout", None)
            if declared_hb is not None:
                effective_heartbeat_timeout = timedelta(seconds=declared_hb)

        effective_priority = priority
        if effective_priority is None and task_metadata is not None:
            effective_priority = getattr(task_metadata, "priority", None)
        if effective_priority is None:
            effective_priority = 0
        check_priority(effective_priority)

        # Field names and shape must match sdk-core's ScheduleTaskCommand.
        schedule_cmd = {
            "sequence": sequence,
            "task_id": task_id,
            "task_type": task_name,
            "task_queue": self._task_queue_override or self._info.task_queue,
            "input": [input_payload],  # Vec<Payload>
            "timeout": (
                _duration_parts(effective_timeout)
                if effective_timeout
                else {"secs": 300, "nanos": 0}
            ),
            # The engine enforces the heartbeat timeout. Null means the task is
            # not supervised by heartbeats.
            "heartbeat_timeout": (
                _duration_parts(effective_heartbeat_timeout)
                if effective_heartbeat_timeout
                else None
            ),
            # Independent of `timeout`: this bounds only the wait in the queue.
            "queue_timeout": _duration_parts(queue_timeout) if queue_timeout else None,
            "retry_policy": _normalize_retry_policy(effective_retry_policy),
            "headers": [
                [name, {"data": list(value), "metadata": {"encoding": list(b"json")}}]
                for name, value in headers
            ],
            "priority": effective_priority,
            "rate_limit": (
                {"key": rate_limit.key, "cost": rate_limit.cost} if rate_limit is not None else None
            ),
        }

        self._commands.append({"ScheduleTask": schedule_cmd})

        # The native layer schedules the task. The workflow is replayed once
        # the task completes, or, held, moves on then.
        await self._until_resolved(f"Waiting for task: {task_name}", cache_key, task_id)
        return received()

    async def execute(
        self,
        step_name: str,
        closure: Callable[[], Coroutine[Any, Any, T] | T],
    ) -> T:
        """Run an inline closure once and journal its result.

        The closure runs in the workflow worker and its result is recorded in
        the execution journal. On replay, the recorded result is returned and
        the closure does not run again.

        Use this for:
        - One-off HTTP API calls
        - Database queries
        - External service calls
        - Any side effect whose result must stay the same on replay

        The closure takes no arguments. It is a leaf operation and cannot call
        other workflow operations. Its result must be JSON-serializable: it is
        journaled as JSON, and a replay returns the decoded value.

        The step's id is ``step_name`` and a number from the workflow's step
        counter, so running the same name several times (in a loop, say)
        journals each run separately. A closure still running when another
        step suspends the workflow is waited for, and its result is journaled
        with that activation instead of the closure running again.

        Args:
            step_name: Name for this step (used in the journal key).
            closure: Function to execute, async or not. Takes no arguments.

        Returns:
            The closure result.

        Raises:
            Exception: Any exception raised by the closure. A failed closure
                is not journaled, so a later activation runs it again.

        Example:
            >>> # Execute an inline HTTP call
            >>> user = await ctx.execute("fetch_user", lambda: fetch_user_api(user_id))
            >>>
            >>> # Execute an inline database query
            >>> orders = await ctx.execute("get_orders", lambda: db.query_orders(customer_id))
            >>>
            >>> # Execute an inline calculation
            >>> result = await ctx.execute("calculate_total", lambda: calculate_order_total(items))
        """
        if not step_name:
            raise ValueError("execute() requires a non-empty step name")

        # One number from the step counter on every path, cached or not, like
        # every other step.
        sequence = self._next_sequence()
        step_id = self._step_id("value", sequence, f"{step_name}_{sequence}")

        # A journaled result means the closure already ran. The journal hands
        # closure results back as completed steps, like task results. They do
        # not move the workflow's clock: the closure ran before its result
        # was journaled.
        cache_key = f"task:{step_id}"
        if cache_key in self._cached_results:
            self._received(step_id)
            # Sent in its place, satisfied, so a later `patched` call is
            # placed after it.
            self._reached_steps.append(ReachedStep("value", step_id))
            cached = self._cached_results[cache_key]
            _raise_if_task_failed(cached, step_id, step_name, "Step failed")
            return cached  # type: ignore[no-any-return]

        if self._verify:
            # A release check replays the code and runs nothing: a closure
            # whose value the history does not record waits here instead,
            # issuing nothing.
            raise self._waiting(f"closure '{step_name}' is not run when verifying a release")

        self._values_run.add(step_id)
        # The run is its own asyncio task, held until it settles: a closure
        # beside a step that suspends (in an asyncio.gather, say) is still
        # running when the workflow suspends, and the worker waits for it so
        # its result goes out with this activation.
        work = self._run_closure(step_name, step_id, sequence, closure)
        if self._live is not None:
            # A held run's loop does no I/O: the closure runs on the worker's.
            run = self._live.outer.create_task(work)
            self._running_closures.add(run)
            run.add_done_callback(self._running_closures.discard)
            return await self._live.bridge(run)  # type: ignore[no-any-return]
        run = asyncio.ensure_future(work)
        self._running_closures.add(run)
        run.add_done_callback(self._running_closures.discard)
        return await run

    async def _run_closure(
        self,
        step_name: str,
        step_id: str,
        sequence: int,
        closure: Callable[[], Any],
    ) -> Any:
        result = closure()
        if inspect.isawaitable(result):
            result = await result
        try:
            encoded = json.dumps(result).encode("utf-8")
        except (TypeError, ValueError) as e:
            raise TypeError(
                f"ctx.execute('{step_name}') returned a value that cannot be journaled as JSON: {e}"
            ) from e
        # The shape of sdk-core's RecordStepResultCommand: the result as the
        # bytes of its JSON encoding, the step type as its wire number, and
        # the attempt that produced it.
        self._commands.append(
            {
                "RecordStepResult": {
                    "sequence": sequence,
                    "step_name": step_id,
                    "step_type": _STEP_TYPE_CLOSURE,
                    "result": list(encoded),
                    "failure": None,
                    "execution_attempt": 1,
                }
            }
        )
        self._cached_results[f"task:{step_id}"] = result
        # Its result goes to the engine with the activation's answer, and
        # ahead of it now, where the engine records it at once, so a crash
        # later in the activation does not run the closure again.
        if self._on_step_finished is not None:
            self._on_step_finished(self)
        return result

    async def _closures_settled(self) -> None:
        """Wait until every closure started in this activation has settled, so
        the results of those that succeeded are among the commands taken next."""
        while self._running_closures:
            await asyncio.gather(*list(self._running_closures), return_exceptions=True)

    # ========================================================================
    # Session Management
    # ========================================================================

    async def create_session(
        self,
        options: SessionOptions | None = None,
    ) -> SessionContext:
        """Create a worker session that pins subsequent tasks to a single worker.

        Schedules an internal ``__orcher_create_session`` task on the
        workflow's normal queue. A worker picks it up, acquires a session slot,
        and returns its unique queue name. The returned :class:`SessionContext`
        routes all tasks to that worker-specific queue.

        Replay Safety:
            Task IDs are derived from the step sequence. On replay, the session
            queue name comes from the journal and the session is not recreated.

        Example::

            from orcher.workflow.session import SessionOptions

            session = await ctx.create_session(SessionOptions(
                creation_timeout=timedelta(seconds=30),
                execution_timeout=timedelta(seconds=600),
            ))

            model = await session.execute_task(load_model, name="bert")
            result = await session.execute_task(run_inference, data=input_data)
            session.complete()
        """
        from orcher.workflow.session import (
            SESSION_CREATE_TASK,
            CreateSessionInput,
            SessionContext,
            SessionInfo,
            SessionOptions,
            SessionState,
        )

        if options is None:
            options = SessionOptions()

        # One number from the step counter on every path, like every other step.
        sequence = self._next_sequence()
        session_id = f"session_{sequence}"
        task_id = self._step_id("task", sequence, f"{SESSION_CREATE_TASK}_{sequence}")
        self._reach(task_id, work_type=SESSION_CREATE_TASK)
        cache_key = f"task:{task_id}"
        await self._at_wait(
            cache_key in self._cached_results,
            self._resolved_at.get(task_id),
            self._resolved_order.get(task_id),
        )
        await self._turn_for(cache_key, task_id)

        # On replay, the creation task's journaled result is a serialized SessionInfo.
        def opened() -> SessionContext:
            self._observe(task_id)
            cached = self._cached_results[cache_key]
            # A creation that failed (no worker had a free slot in time, say)
            # arrives as a task failure: raise it rather than open a session
            # with no queue.
            _raise_if_task_failed(cached, task_id, SESSION_CREATE_TASK, "Session creation failed")
            info = SessionInfo(
                session_id=cached.get("session_id", session_id),
                session_queue=cached["session_queue"],
                worker_identity=cached.get("worker_identity", ""),
                state=SessionState.OPEN,
            )
            return SessionContext(self, info)

        if cache_key in self._cached_results:
            return opened()

        # No cached result — schedule the session creation task
        input_data = CreateSessionInput(
            session_id=session_id,
            creation_timeout_ms=int(options.creation_timeout.total_seconds() * 1000),
            execution_timeout_ms=int(options.execution_timeout.total_seconds() * 1000),
        )

        import json as _json

        input_bytes = _json.dumps(
            {
                "session_id": input_data.session_id,
                "creation_timeout_ms": input_data.creation_timeout_ms,
                "execution_timeout_ms": input_data.execution_timeout_ms,
            }
        ).encode("utf-8")

        input_payload = {
            "data": list(input_bytes),
            "metadata": {"encoding": list(b"json")},
        }

        schedule_cmd = {
            "sequence": sequence,
            "task_id": task_id,
            "task_type": SESSION_CREATE_TASK,
            "task_queue": self._info.task_queue,
            "input": [input_payload],
            "timeout": _duration_parts(options.creation_timeout),
            "retry_policy": None,
            "headers": [],
        }

        self._commands.append({"ScheduleTask": schedule_cmd})

        await self._until_resolved(f"Creating session '{session_id}'", cache_key, task_id)
        return opened()

    async def sleep(self, duration: timedelta) -> None:
        """Sleep for the specified duration (durable timer).

        The timer is recorded in the execution journal and survives workflow
        restarts.

        Args:
            duration: How long to sleep, as a ``timedelta``. A bare number is
                not accepted because its unit would be ambiguous.

        Example:
            >>> await ctx.sleep(timedelta(hours=1))
            >>> await ctx.sleep(timedelta(seconds=30))
        """
        # One number from the step counter on every path.
        sequence = self._next_sequence()
        timer_id = self._step_id("timer", sequence, f"timer_{sequence}")
        self._reach(timer_id, "timer", duration=duration)

        # A fired timer is in the journal: the sleep is over.
        cache_key = f"timer:{timer_id}"
        await self._at_wait(
            cache_key in self._cached_results,
            self._resolved_at.get(cache_key),
            self._resolved_order.get(cache_key),
        )
        await self._turn_for(cache_key)
        if cache_key in self._cached_results:
            self._observe(cache_key)
            return

        # Field names and shape must match sdk-core's StartTimerCommand
        # (sequence, timer_id, and duration as {secs, nanos}), or the native
        # bridge rejects the whole command batch.
        total = duration.total_seconds()
        secs = int(total)
        nanos = int(round((total - secs) * 1_000_000_000))
        self._commands.append(
            {
                "StartTimer": {
                    "sequence": sequence,
                    "timer_id": timer_id,
                    "duration": {"secs": secs, "nanos": nanos},
                }
            }
        )

        await self._until_resolved(f"Waiting for timer: {timer_id}", cache_key)
        self._observe(cache_key)

    def execute_child_workflow(
        self,
        workflow_type: str,
        *,
        args: tuple[Any, ...] = (),
        **legacy: Any,
    ) -> ChildWorkflowCall[Any]:
        """Start a child workflow and wait for its result.

        Its options are chained on the call, as for a task:
        ``.workflow_id(..)``, ``.task_queue(..)``, ``.execution_timeout(..)``,
        ``.orphan_policy(..)`` and ``.retry_policy(..)``. Without an id, the
        child is named after its parent's id and where the parent starts it
        (``{parent id}-child-{sequence}``): the same on every replay, and
        different for every parent. Without a retry policy, a failed child is
        not retried and its failure reaches the parent; a policy has the same
        meaning as a workflow start's.

        Args:
            workflow_type: Type/name of the child workflow.
            args: Arguments to pass to the child workflow, one to one onto
                its parameters after the context. A single dict argument is
                spread as keyword arguments.

        Returns:
            A call to await for the value the child returned. The child's
            failure is raised as a ``WorkflowError``. To hold a handle and
            interact with a running child (events, cancel), use
            ``start_child_workflow`` instead.

        Example:
            >>> receipt = await (
            ...     ctx.execute_child_workflow("charge", args=(order,))
            ...     .workflow_id(f"charge-{order_id}")
            ... )
        """
        call: ChildWorkflowCall[Any] = ChildWorkflowCall(
            lambda options: self._run_child(workflow_type, args, options)
        )
        return _child_legacy_options(call, legacy, "execute_child_workflow")

    async def _run_child(
        self, workflow_type: str, args: tuple[Any, ...], options: ChildWorkflowCallOptions
    ) -> Any:
        workflow_id = options.workflow_id
        child_retry_policy = _workflow_retry_policy(options.retry_policy)
        # One number from the step counter on every path. A child given no id
        # is named after its parent and that number, so the id is the same on
        # every replay; the engine echoes it back with the child's outcome.
        sequence = self._next_sequence()
        if workflow_id is None:
            workflow_id = self._default_child_id(sequence)
        self._reach(workflow_id, "child", work_type=workflow_type)

        # On replay the worker has injected the child's outcome under
        # child:{id}: return its result, or raise its failure.
        if f"child:{workflow_id}" in self._cached_results:
            return await self._resolve_child(workflow_id)

        # The child's input is a JSON Payload, as for ScheduleTask, packed as a
        # client start packs its arguments: the child's worker passes them one
        # to one as positional arguments (see pack_arguments).
        child_input: Any = pack_arguments(args)
        input_bytes = json.dumps(child_input).encode("utf-8")
        input_payload = {
            "data": list(input_bytes),
            "metadata": {"encoding": list(b"json")},
        }

        # Field names and shape must match sdk-core's StartChildWorkflowCommand
        # (sequence, workflow_id, workflow_type, task_queue, input, timeout,
        # orphan_policy, retry_policy), or the native bridge rejects the whole
        # command batch.
        self._commands.append(
            {
                "StartChildWorkflow": {
                    "sequence": sequence,
                    "workflow_id": workflow_id,
                    "workflow_type": workflow_type,
                    "task_queue": options.task_queue or self._info.task_queue,
                    "input": [input_payload],
                    "timeout": (
                        _duration_parts(options.execution_timeout)
                        if options.execution_timeout is not None
                        else None
                    ),
                    "orphan_policy": str(options.orphan_policy or OrphanPolicy.CANCEL),
                    "retry_policy": child_retry_policy,
                }
            }
        )

        await self._until_resolved(
            f"Starting child workflow: {workflow_type}", f"child:{workflow_id}"
        )
        return await self._resolve_child(workflow_id, waited=True)

    async def _resolve_child(self, workflow_id: str, *, waited: bool = False) -> Any:
        """A child's result from the journal: returned, raised if the child
        failed or ended without one, or the workflow suspends until it ends.
        ``waited``: a held run already waited for it."""
        cache_key = f"child:{workflow_id}"
        if not waited:
            await self._at_wait(
                cache_key in self._cached_results,
                self._resolved_at.get(cache_key),
                self._resolved_order.get(cache_key),
            )
            await self._turn_for(cache_key)
        if cache_key not in self._cached_results:
            await self._until_resolved(f"Waiting for child workflow: {workflow_id}", cache_key)
        self._observe(cache_key)
        cached = self._cached_results[cache_key]
        if isinstance(cached, dict) and cached.get(CHILD_FAILED_SENTINEL):
            from orcher.errors import WorkflowError

            raise WorkflowError.execution_failed(
                workflow_id=workflow_id,
                message=cached.get("message", "Child workflow failed"),
            )
        return cached

    async def wait_for_event(self, event_name: str) -> Any:
        """Wait indefinitely for an event from an external source.

        For a bounded wait, use :meth:`wait_for_event_with_timeout`. The two
        methods match the Rust and TypeScript SDKs; this one takes no timeout.

        Args:
            event_name: Name of the event to wait for.

        Returns:
            The event payload.
        """
        return await self._wait_for_event(event_name, None)

    async def wait_for_event_with_timeout(
        self,
        event_name: str,
        timeout: timedelta,
    ) -> Any:
        """Wait for an event up to ``timeout``.

        Args:
            event_name: Name of the event to wait for.
            timeout: Maximum time to wait (a ``timedelta``).

        Returns:
            The event payload.

        Raises:
            TimeoutError: If the timeout expires before the event is received.
                The deadline is a durable timer started beside the wait, so it
                holds while no worker is running the workflow. An event that
                arrives after the deadline is left for the next wait.
        """
        if timeout.total_seconds() <= 0:
            raise ValueError("wait_for_event_with_timeout: timeout must be greater than zero")
        return await self._wait_for_event(event_name, timeout)

    async def _wait_for_event(
        self,
        event_name: str,
        timeout: timedelta | None,
    ) -> Any:
        # A wait is not an engine step (events are matched to waits by name),
        # so it takes no number from the step counter on any path. If parking
        # took one and finding the event did not, a step issued beside the
        # wait would get another id once the event had arrived.
        #
        # A timed wait races a durable deadline timer against the event. The
        # timer is named after the event and how many timed waits for it came
        # before, taken on every path, so a replay names it as the live run did.
        #
        # Under the kernel's step-id scheme the wait, and its deadline timer, are
        # durable calls like any other: each takes its number on every path, and
        # the timer is named by its number.
        wait_sequence: int | None = None
        timer_sequence: int | None = None
        if self._kernel_lineage is not None:
            wait_sequence = self._next_sequence()
            if timeout:
                timer_sequence = self._next_sequence()
        if timer_sequence is not None:
            timer_id: str | None = self._step_id("timer", timer_sequence, "")
        else:
            timer_id = self._event_timeout_timer_id(event_name) if timeout else None
        # Reached on every path, whichever of the event and the deadline wins:
        # the journal holds this timer whenever an earlier activation parked.
        if timer_id is not None:
            self._reach(timer_id, "timer", duration=timeout)
        # A held run waits here for its event or deadline, looking again each
        # time it is woken; the wait is issued once.
        issued = False
        while True:
            fired = self._cached_results.get(f"timer:{timer_id}") if timer_id else None
            timer_fired = timer_id is not None and f"timer:{timer_id}" in self._cached_results
            # A fired marker without a journal position is treated as later than
            # any event, so a buffered event still wins.
            fired_at = fired.get("fired_at", math.inf) if isinstance(fired, dict) else math.inf

            # Buffered events from the journal are keyed by event_name, not step_id,
            # and consumed oldest first. Whichever the journal shows first, event or
            # deadline, decides. An event that landed after the deadline stays for
            # the next wait, because an earlier activation already took the timeout
            # branch.
            buffer_key = f"event_buffer:{event_name}"
            positions = self._cached_results.get(f"event_positions:{event_name}") or []
            buffer = self._cached_results.get(buffer_key)
            # This wait's result is the event or the deadline, whichever the journal
            # recorded first; if neither came before a cancellation request, the
            # request is delivered here.
            received_at: list[int | None] = []
            received_order: list[int | None] = []
            if buffer:
                event_times = self._event_times.get(event_name)
                received_at.append(event_times[0] if event_times else None)
                event_orders = self._event_orders.get(event_name)
                received_order.append(event_orders[0] if event_orders else None)
            if timer_fired:
                received_at.append(self._resolved_at.get(f"timer:{timer_id}"))
                received_order.append(self._resolved_order.get(f"timer:{timer_id}"))
            known = [at for at in received_at if at is not None]
            known_order = [order for order in received_order if order is not None]
            await self._at_wait(
                bool(received_at),
                min(known) if known and len(known) == len(received_at) else None,
                (
                    min(known_order)
                    if known_order and len(known_order) == len(received_order)
                    else None
                ),
            )
            # The event or the deadline is this wait's once the code is handed
            # the first of them; look again then, since another wait may have
            # taken the event meanwhile.
            if known_order and await self._turn(min(known_order)):
                continue
            if buffer:
                event_at = positions[0] if positions else -math.inf
                if not timer_fired or event_at < fired_at:
                    data = buffer.pop(0)
                    if positions:
                        positions.pop(0)
                    # The workflow's clock moves to when the event was journaled.
                    times = self._event_times.get(event_name)
                    if times:
                        self._time._advance_to_ms(times.pop(0))
                    orders = self._event_orders.get(event_name)
                    if orders:
                        self._received_at_order(orders.pop(0))
                    if isinstance(data, list):
                        data = bytes(data)
                    if data:
                        try:
                            return json.loads(data)
                        except (json.JSONDecodeError, UnicodeDecodeError):
                            return None
                    return None

            if timer_fired:
                self._observe(f"timer:{timer_id}")
                raise TimeoutError(f"Timed out waiting for event: {event_name}")

            if issued:
                await self._until_woken(f"Waiting for event: {event_name}")
                continue
            issued = True
            self._commands.append(
                {
                    "WaitForEvent": {
                        "sequence": wait_sequence or 0,
                        "step_id": (
                            self._step_id("await", wait_sequence, "")
                            if wait_sequence is not None
                            else f"event_{event_name}"
                        ),
                        "event_name": event_name,
                        "timeout_ms": int(timeout.total_seconds() * 1000) if timeout else None,
                    }
                }
            )
            if timeout:
                # The deadline timer is not cancelled if the event wins. For a
                # finished workflow the engine marks the timer done without
                # journaling it; for an unfinished one it costs a single extra
                # replay.
                total = timeout.total_seconds()
                secs = int(total)
                nanos = int(round((total - secs) * 1_000_000_000))
                # Under this SDK's own scheme the sequence only labels the
                # command; the counter is not advanced (see above).
                self._commands.append(
                    {
                        "StartTimer": {
                            "sequence": (
                                timer_sequence
                                if timer_sequence is not None
                                else self._step_sequence
                            ),
                            "timer_id": timer_id,
                            "duration": {"secs": secs, "nanos": nanos},
                        }
                    }
                )

            await self._until_woken(f"Waiting for event: {event_name}")

    def _event_timeout_timer_id(self, event_name: str) -> str:
        n = self._event_timeout_waits.get(event_name, 0) + 1
        self._event_timeout_waits[event_name] = n
        return f"event_timeout_{event_name}_{n}"

    def register_query_handler(
        self,
        name: str,
        handler: Callable[..., Any],
    ) -> None:
        """Register a query handler.

        Query handlers can be invoked by external clients to inspect
        workflow state without affecting the execution.

        Args:
            name: Name of the query.
            handler: Function to handle the query, called with the workflow
                context and then the query's arguments.

        Example:
            >>> def get_status(ctx) -> str:
            ...     return current_status
            >>> ctx.register_query_handler("get-status", get_status)
        """
        self._query_handlers[name] = handler

    def register_update_handler(
        self,
        name: str,
        handler: Callable[..., Any],
    ) -> None:
        """Register an update handler.

        Update handlers can be invoked by external clients to send
        synchronous mutations to running workflows and receive results.
        The handler runs again on every replay, where the update first came,
        so the state it sets lasts; it should only read and change state.

        Args:
            name: Name of the update.
            handler: Function to handle the update. Can be sync or async.

        Example:
            >>> async def change_address(ctx, new_address: str) -> dict:
            ...     ctx.set_state("address", new_address)
            ...     return {"success": True}
            >>> ctx.register_update_handler("change-address", change_address)
        """
        self._update_handlers[name] = handler

    async def cancel_child(self, workflow_id: str) -> None:
        """Deprecated since 0.6.0: cancel with the child's handle,
        ``await handle.cancel()``, as every SDK does.
        """
        warnings.warn(
            "WorkflowContext.cancel_child is deprecated: use handle.cancel() on the "
            "handle start_child_workflow gives",
            DeprecationWarning,
            stacklevel=2,
        )
        await self._cancel_child(workflow_id)

    async def _cancel_child(self, workflow_id: str) -> None:
        """Cancel a child workflow this workflow started.

        The child is canceled the way a client cancels a workflow, and waiting
        for its result then raises ``WorkflowError``. The request is journaled
        as a step of this workflow, so a replay does not repeat it; canceling
        a child that has already finished does nothing. It does not suspend
        the workflow.

        Args:
            workflow_id: ID of the child workflow to cancel.
        """

        async def request() -> None:
            # The engine identifies the child by the id its parent gave it;
            # the run id is left empty because the child's run changes when it
            # is retried.
            self._commands.append(
                {"CancelChildWorkflow": {"workflow_id": workflow_id, "run_id": ""}}
            )

        await self.execute(f"cancel_child:{workflow_id}", request)

    # ── Workflow State ────────────────────────────────────────────────

    def set_state(self, key: str, value: Any) -> None:
        """Persist a key-value pair in workflow state.

        State is preserved across workflow replays and can be
        inspected via queries.

        Args:
            key: State key.
            value: JSON-serializable value.

        Example:
            >>> ctx.set_state("order_status", "processing")
            >>> ctx.set_state("items_processed", 42)
        """
        self._workflow_state[key] = value

    def get_state(self, key: str, default: Any = None) -> Any:
        """Retrieve a value from workflow state.

        Args:
            key: State key.
            default: Value to return if key is not found.

        Returns:
            The stored value, or *default* if not found.

        Example:
            >>> status = ctx.get_state("order_status", "unknown")
        """
        return self._workflow_state.get(key, default)

    # ── Named Timers ─────────────────────────────────────────────────

    async def sleep_with_id(
        self,
        timer_id: str,
        duration: timedelta,
    ) -> None:
        """Sleep using an explicit timer ID (durable timer).

        Unlike ``sleep()``, which auto-generates an ID, this lets you
        supply a deterministic timer ID for reliable replay and
        cancellation.

        Args:
            timer_id: Explicit timer identifier.
            duration: How long to sleep, as a ``timedelta``.

        Example:
            >>> await ctx.sleep_with_id("payment-timeout", timedelta(minutes=30))
        """
        # One number from the step counter on every path. Under the kernel's
        # step-id scheme the kernel names the timer, not the id given.
        sequence = self._next_sequence()
        timer_id = self._step_id("timer", sequence, timer_id)
        self._reach(timer_id, "timer", duration=duration)

        cache_key = f"timer:{timer_id}"
        await self._at_wait(
            cache_key in self._cached_results,
            self._resolved_at.get(cache_key),
            self._resolved_order.get(cache_key),
        )
        await self._turn_for(cache_key)
        if cache_key in self._cached_results:
            self._observe(cache_key)
            return

        # Shape must match sdk-core's StartTimerCommand; see sleep().
        total = duration.total_seconds()
        secs = int(total)
        nanos = int(round((total - secs) * 1_000_000_000))
        self._commands.append(
            {
                "StartTimer": {
                    "sequence": sequence,
                    "timer_id": timer_id,
                    "duration": {"secs": secs, "nanos": nanos},
                }
            }
        )

        await self._until_resolved(f"Waiting for timer: {timer_id}", cache_key)
        self._observe(cache_key)

    # ── Fire-and-Forget Child Workflows ──────────────────────────────

    def start_child_workflow(
        self,
        workflow_type: str,
        *,
        args: tuple[Any, ...] = (),
        **legacy: Any,
    ) -> ChildWorkflowCall[ChildWorkflowHandle[Any]]:
        """Start a child workflow without waiting for its result.

        Awaiting the call gives a ``ChildWorkflowHandle`` at once. It does NOT
        suspend, so several children can be started before any is awaited:
        start N, then ``await handle.result()`` on each to run them
        concurrently. Use ``execute_child_workflow`` for the common
        start-and-wait case. Options are chained on the call, as for
        ``execute_child_workflow``.

        Args:
            workflow_type: Type/name of the child workflow.
            args: Arguments to pass, as for ``execute_child_workflow``.

        Returns:
            A call to await for a handle to the child (its result, events,
            cancel).

        Example:
            >>> a = await ctx.start_child_workflow("charge", args=(order,))
            >>> b = await ctx.start_child_workflow("reserve", args=(order,))
            >>> charged, reserved = await a.result(), await b.result()
        """
        call: ChildWorkflowCall[ChildWorkflowHandle[Any]] = ChildWorkflowCall(
            lambda options: self._begin_child(workflow_type, args, options)
        )
        return _child_legacy_options(call, legacy, "start_child_workflow")

    async def _begin_child(
        self, workflow_type: str, args: tuple[Any, ...], options: ChildWorkflowCallOptions
    ) -> ChildWorkflowHandle[Any]:
        workflow_id = options.workflow_id
        child_retry_policy = _workflow_retry_policy(options.retry_policy)
        # One number from the step counter on every path; a child given no id
        # is named after its parent and that number (see _default_child_id).
        sequence = self._next_sequence()
        if workflow_id is None:
            workflow_id = self._default_child_id(sequence)
        self._reach(workflow_id, "child", work_type=workflow_type)

        # On replay the child may already have ended — return a handle
        # without re-emitting the command.
        if f"child:{workflow_id}" in self._cached_results:
            return ChildWorkflowHandle(
                workflow_id=workflow_id,
                run_id="",
                workflow_type=workflow_type,
                context=self,
            )

        # Same input encoding and command shape as execute_child_workflow.
        child_input: Any = pack_arguments(args)
        input_bytes = json.dumps(child_input).encode("utf-8")
        input_payload = {
            "data": list(input_bytes),
            "metadata": {"encoding": list(b"json")},
        }

        self._commands.append(
            {
                "StartChildWorkflow": {
                    "sequence": sequence,
                    "workflow_id": workflow_id,
                    "workflow_type": workflow_type,
                    "task_queue": options.task_queue or self._info.task_queue,
                    "input": [input_payload],
                    "timeout": (
                        _duration_parts(options.execution_timeout)
                        if options.execution_timeout is not None
                        else None
                    ),
                    "orphan_policy": str(options.orphan_policy or OrphanPolicy.CANCEL),
                    "retry_policy": child_retry_policy,
                }
            }
        )

        return ChildWorkflowHandle(
            workflow_id=workflow_id,
            run_id="",  # assigned by server
            workflow_type=workflow_type,
            context=self,
        )

    async def send_event(
        self,
        target_workflow_id: str,
        event_name: str,
        data: Any = None,
    ) -> None:
        """Send an event to another workflow (fire-and-forget).

        The send is journaled as a step of this workflow: it reaches the
        engine with the commands of the activation that makes it, and a replay
        does not send it again.

        Args:
            target_workflow_id: ID of the target workflow.
            event_name: Name of the event to send.
            data: Optional event payload (JSON-serializable).

        Example:
            >>> await ctx.send_event("order-456", "payment-received", {"amount": 100})
        """
        payload_bytes = json.dumps(data).encode("utf-8") if data is not None else b"null"
        # The send's own number, which names its step: the number the step
        # recording it is about to take. Each send then has one of its own;
        # given one number, the engine took a second send for the first and
        # dropped it.
        sequence = self._step_sequence

        async def send() -> None:
            self._commands.append(
                {
                    "SendEvent": {
                        "sequence": sequence,
                        "workflow_id": target_workflow_id,
                        "run_id": None,
                        "event_name": event_name,
                        "payload": {
                            "data": list(payload_bytes),
                            "metadata": {},
                        },
                        "headers": [],
                    }
                }
            )

        await self.execute(f"send_event:{target_workflow_id}:{event_name}", send)

    # ── Restart With Fresh History ───────────────────────────────────

    def restart_fresh(
        self,
        input: Any = None,  # noqa: A002
        *,
        workflow_type: str | None = None,
        task_queue: str | None = None,
        timeout: timedelta | None = None,
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        """Restart the workflow with a fresh execution history.

        Use this in long-running workflows to keep history from growing
        without bound. The current execution completes and a new one starts
        with the given input.

        Args:
            input: Input for the new execution.
            workflow_type: Optional different workflow type.
            task_queue: Optional different task queue.
            timeout: Optional execution timeout for the new execution, as a
                ``timedelta``.
            retry_policy: Optional retry policy for the new execution, with
                the same meaning as a workflow start's: ``max_attempts``
                counts the first run, ``0`` retries without limit, and a
                policy that leaves it alone allows 3. When omitted, no policy
                is sent and the new execution keeps the current one.

        Raises:
            TypeError: ``timeout`` is not a ``timedelta``; a bare number's
                unit would be ambiguous. Or ``retry_policy`` is not a
                ``RetryPolicy``.
            WorkflowSuspendedError: Always. The native layer performs the
                restart.

        Example:
            >>> if len(processed_items) > 1000:
            ...     ctx.restart_fresh(
            ...         {"cursor": last_cursor, "batch": batch + 1},
            ...     )
        """
        # Field names and shape must match sdk-core's RestartFreshCommand:
        # workflow_type is a required string ("" means the same type), input is
        # a list of Payloads, and task_queue, timeout and retry_policy are
        # optional.
        if timeout is not None and not isinstance(timeout, timedelta):
            raise TypeError(
                f"restart_fresh timeout must be a timedelta, not {type(timeout).__name__}"
            )
        restart_retry_policy = _workflow_retry_policy(retry_policy)
        input_bytes = json.dumps(input).encode("utf-8") if input is not None else b"null"
        input_payload = {
            "data": list(input_bytes),
            "metadata": {"encoding": list(b"json")},
        }
        self._commands.append(
            {
                "RestartFresh": {
                    "workflow_type": workflow_type or "",
                    "input": [input_payload],
                    "task_queue": task_queue,
                    "timeout": _duration_parts(timeout) if timeout is not None else None,
                    "retry_policy": restart_retry_policy,
                }
            }
        )

        from orcher.errors.workflow import _RestartingFreshError

        raise _RestartingFreshError("Restarting workflow with fresh history")

    # ── Internal helpers ─────────────────────────────────────────────

    def _get_commands(self) -> list[dict[str, Any]]:
        """Get commands generated during execution (internal)."""
        return self._commands

    def _take_commands(self) -> list[dict[str, Any]]:
        """Take the activation's commands, closure results first (internal).

        Closure results go first, in the order the closures finished: the
        other commands include any terminal command, which must come last,
        and a closure can finish after the workflow issued one.
        """
        commands, self._commands = self._commands, []
        results = [c for c in commands if "RecordStepResult" in c]
        return results + [c for c in commands if "RecordStepResult" not in c]

    def _commands_so_far(self) -> list[dict[str, Any]]:
        """The activation's commands so far, in the order ``_take_commands``
        takes them, left in place (internal)."""
        results = [c for c in self._commands if "RecordStepResult" in c]
        return results + [c for c in self._commands if "RecordStepResult" not in c]

    def _reached_so_far(self) -> list[ReachedStep]:
        """The steps the code has reached so far, left in place (internal)."""
        return list(self._reached_steps)

    def is_cancel_requested(self) -> bool:
        """Whether the workflow has been told it is being cancelled.

        True from the wait at which the code learned of the request onwards:
        that wait raised ``WorkflowError`` with code ``WORKFLOW_CANCELED``, and
        everything after it is the workflow's cleanup, which runs normally. A
        long loop that does not wait can check this to stop early. Read from the
        journal, so it answers the same at the same point on every replay.
        """
        return self._cancel_delivered

    def _note_cancel_requested(self, order: int | None) -> None:
        """The journal holds a request to cancel the workflow, at ``order`` in
        the order the run observes its outcomes when known. The first request
        is the one the run is told of; a later one changes nothing."""
        if self._cancel_requested:
            return
        self._cancel_requested = True
        self._cancel_requested_order = order

    async def _at_wait(self, present: bool, at_ms: int | None, order: int | None = None) -> None:
        """What the code learns at a wait before its result: the updates that
        came before that result run, then a cancellation request may be
        delivered. ``present`` says whether the journal holds the wait's result,
        ``at_ms`` when it was journaled and ``order`` where it comes in the
        run's order of outcomes, if known."""
        await self._replay_updates(
            before_ms=at_ms if present else None,
            before_order=order if present else None,
            every=not present,
        )
        self._cancellation(present, order)

    def _record_journaled_updates(
        self,
        updates: list[dict[str, Any]],
        replayer: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        """Hold the updates the engine already answered, oldest first, to run
        again with ``replayer`` as the code reaches them (internal; the worker
        calls it before the workflow runs)."""
        self._journaled_updates = [u for u in updates if isinstance(u, dict)]
        self._update_replayer = replayer

    async def _replay_updates(
        self,
        *,
        before_ms: int | None = None,
        before_order: int | None = None,
        every: bool = False,
    ) -> None:
        """Run again the journaled updates not yet run: every one, or those
        that came before a wait's result, which is at ``before_order`` in the
        run's order of outcomes and was journaled at ``before_ms``.

        At a wait whose result the journal holds, the updates that came before
        that result came while the code waited there, so they run before it
        receives the result. At a wait with no result yet, where the code
        stops, every remaining update came while it waited there. Which came
        first is decided by the order, which never ties; the times, which tie
        within a millisecond, decide only when an order is unknown. An update
        with neither runs only at a wait with no result.
        """
        while self._journaled_updates:
            if not every and not self._came_before(
                self._journaled_updates[0], before_ms, before_order
            ):
                return
            update = self._journaled_updates.pop(0)
            if self._update_replayer is not None:
                await self._update_replayer(update)

    @staticmethod
    def _came_before(
        update: dict[str, Any], before_ms: int | None, before_order: int | None
    ) -> bool:
        """Whether a journaled update came before a wait's result."""
        order = update.get("order")
        if isinstance(order, int) and before_order is not None:
            return order < before_order
        at = update.get("at_ms")
        return before_ms is not None and isinstance(at, int) and at < before_ms

    def _cancellation(self, present: bool, order: int | None) -> None:
        """Raise the cancellation here if this wait is where the code learns of
        the request: one has come, the code has not been told, and this wait's
        result (``present``, at ``order`` in the run's order of outcomes if
        known) does not come before it. A result that comes before the request
        is received; one with no known place is too, since it exists. The
        order decides, never times, which tie within a millisecond."""
        if not self._cancel_requested or self._cancel_delivered:
            return
        if present:
            requested = self._cancel_requested_order
            if order is None or requested is None or order < requested:
                return
        self._cancel_delivered = True
        from orcher.errors import WorkflowError

        raise WorkflowError.cancelled(self.info.workflow_id)

    def _record_journal_times(self, times: dict[str, Any]) -> None:
        """Record when the engine journaled what this activation can hand the
        workflow (internal; the worker calls it before the workflow runs).

        ``times`` is what the activation holds: ``resolved_at`` keyed as the
        results are, and ``events``, each event name's times in journal order;
        ``resolved_order`` and ``event_orders`` the same for where each comes
        in the run's order of outcomes.
        """
        self._held_sorted_seen = self._step_orders_seen = -1
        for key, at_ms in (times.get("resolved_at") or {}).items():
            if isinstance(at_ms, int):
                self._resolved_at[key] = at_ms
        for name, at in (times.get("events") or {}).items():
            self._event_times[name] = [ms for ms in at if isinstance(ms, int)]
        for key, order in (times.get("resolved_order") or {}).items():
            if isinstance(order, int):
                self._resolved_order[key] = order
                self._held_orders.add(order)
        for name, orders in (times.get("event_orders") or {}).items():
            self._event_orders[name] = [o for o in orders if isinstance(o, int)]
            self._held_orders.update(self._event_orders[name])

    def _add_outcomes(
        self, results: dict[str, Any], times: dict[str, Any], children: list[str]
    ) -> None:
        """Add the outcomes of a continuation to those the run already holds
        (internal; the worker calls it for a run it holds). Events join those
        not yet received, after them; an outcome already held keeps where and
        when it was first journaled."""
        self._held_sorted_seen = self._step_orders_seen = -1
        for key, value in results.items():
            held = self._cached_results.get(key)
            if key.startswith(("event_buffer:", "event_positions:")) and isinstance(held, list):
                held.extend(value)
            else:
                self._cached_results[key] = value
        for key, at_ms in (times.get("resolved_at") or {}).items():
            self._resolved_at.setdefault(key, at_ms)
        for key, order in (times.get("resolved_order") or {}).items():
            self._held_orders.add(self._resolved_order.setdefault(key, order))
        for name, at in (times.get("events") or {}).items():
            self._event_times.setdefault(name, []).extend(at)
        for name, orders in (times.get("event_orders") or {}).items():
            self._event_orders.setdefault(name, []).extend(orders)
            self._held_orders.update(o for o in orders if isinstance(o, int))
        self._journaled_children.update(children)

    def _clear_commands(self) -> None:
        """Clear commands (internal)."""
        self._commands.clear()

    def _set_cached_results(self, results: dict[str, Any]) -> None:
        """Set the journaled results of steps that already completed (internal).

        The step counter is not restored: every step takes one number from it
        whether its result is cached or not, so a replay derives the same ids.
        """
        self._cached_results = results

    def _get_task_return_type(self, task_fn: Callable[..., Any]) -> type[Any] | None:
        """Get the return type hint for a task function.

        Args:
            task_fn: The task function (decorated with @task).

        Returns:
            The return type hint, or None if not available.
        """
        task_metadata = getattr(task_fn, "__orcher_task__", None)
        if task_metadata is not None:
            return getattr(task_metadata, "return_type", None)
        return None

    def _coerce_to_dataclass(self, data: dict[str, Any], dc_type: type[Any]) -> Any:
        """Convert a dict to a dataclass instance.

        Rebuilds dataclass results from journaled task results, which are
        serialized as dicts. Nested dataclass fields are converted recursively.

        Args:
            data: The dict to convert.
            dc_type: The target dataclass type.

        Returns:
            A dataclass instance, or the original data if conversion fails.
        """
        if not dataclasses.is_dataclass(dc_type):
            return data

        if not isinstance(dc_type, type):
            # dc_type is a dataclass instance, not a class
            return data

        try:
            fields = {f.name: f.type for f in dataclasses.fields(dc_type)}
            coerced: dict[str, Any] = {}

            for name, val in data.items():
                if name in fields:
                    field_type = fields[name]
                    # For a generic or Union type such as Optional[X], use its
                    # first dataclass argument.
                    origin = get_origin(field_type)
                    if origin is not None:
                        args = get_args(field_type)
                        for arg in args:
                            if arg is not type(None) and dataclasses.is_dataclass(arg):
                                field_type = arg
                                break

                    if (
                        dataclasses.is_dataclass(field_type)
                        and isinstance(field_type, type)
                        and isinstance(val, dict)
                    ):
                        coerced[name] = self._coerce_to_dataclass(val, field_type)
                    else:
                        coerced[name] = val
                else:
                    # Passed through unchanged. An unknown field makes the
                    # constructor raise, which falls back to the plain dict.
                    coerced[name] = val

            return dc_type(**coerced)
        except Exception:
            # Any failure returns the original dict, so a result that no longer
            # fits the declared type is still delivered.
            return data


def _raise_if_task_failed(cached: Any, task_id: str, task_type: str, fallback: str) -> None:
    """Raise the task failure a journaled result holds, if it is one.

    A terminal task failure is journaled as a sentinel dict; anything else is a
    result, and this returns.
    """
    if isinstance(cached, dict) and cached.get(TASK_FAILED_SENTINEL):
        from orcher.errors import FailureCode, TaskError

        raise TaskError.execution_failed(
            task_id=task_id,
            message=cached.get("message") or fallback,
            task_type=task_type,
            attempts=cached.get("attempts", 1),
            error_type=cached.get("error_type") or "",
            failure_code=cached.get("code") or FailureCode.UNSPECIFIED,
        )


#: Keywords ``execute_task`` read as options before options were chained.
_LEGACY_TASK_OPTIONS = ("retry_policy", "timeout", "heartbeat_timeout", "queue_timeout", "priority")


def _task_parameters(task_fn: Any) -> set[str] | None:
    """The names a task takes as input; None when they cannot be read."""
    metadata = getattr(task_fn, "__orcher_task__", None)
    if metadata is None:
        name = getattr(task_fn, "task_name", None) or getattr(task_fn, "__orcher_task_name__", None)
        if name is not None:
            from orcher.decorators.registry import GlobalRegistry

            metadata = GlobalRegistry.get_instance().get_task(name)
    handler = getattr(metadata, "handler", None) if metadata is not None else None
    if handler is None:
        return None
    try:
        return set(inspect.signature(handler).parameters)
    except (TypeError, ValueError):
        return None
