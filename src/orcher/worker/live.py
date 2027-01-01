"""Live runs: a workflow's code kept suspended between activations.

Without live runs, a durable call with no outcome yet raises
``WorkflowSuspendedError``: the code is thrown away and runs again from the
start on the run's next activation, reading back every outcome it already
had. The cost of an activation grows with the run's history.

With live runs, the code of a run this worker holds awaits instead. Each held
run has its own event loop (:class:`RunLoop`), which the worker steps: it runs
the loop's ready callbacks until none are left, and the code has then done
everything it can with what it has been given. The run's next activation is a
continuation carrying only the new outcomes: they are loaded into the run's
context, every parked call is woken to look again, and the loop is stepped.

The engine and sdk-core see what they would of a full replay: sdk-core puts
the calls of earlier activations ahead of each answer (see sdk-core's
``docs/workflow-cache.md``). A run that is not held is sent whole, and runs
from the start as before.
"""

from __future__ import annotations

import asyncio
import collections
import contextvars
import logging
import weakref
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any

from orcher._log_text import log_text

logger = logging.getLogger(__name__)


class RunEvicted(BaseException):
    """Raised into a held run's code when the worker drops the run.

    A ``BaseException``, like ``WorkflowSuspendedError``, so that ``except
    Exception`` around a durable call lets it through. Nothing the code does
    after it is sent: the run's next activation replays it from the start.
    """


class RunLoop(asyncio.AbstractEventLoop):
    """The event loop of one held run's code, stepped by the worker.

    It runs callbacks only, in the order they were scheduled: no I/O and no
    timers, which workflow code must not use (``ctx.sleep`` is the durable
    timer). Work that does I/O, a closure's run through ``ctx.execute``, runs
    on the worker's own loop, and its result is handed to this one.
    """

    def __init__(self) -> None:
        self._ready: collections.deque[asyncio.Handle] = collections.deque()
        self._closed = False
        self._running = False
        # Every task of the run's code, to end them all when it is dropped.
        self._tasks: weakref.WeakSet[asyncio.Task[Any]] = weakref.WeakSet()

    def step(self) -> None:
        """Run ready callbacks until none are left.

        Called from the worker's own loop: this loop is the running one while
        it steps, so ``asyncio.get_running_loop`` and ``asyncio.current_task``
        in the run's code answer for the run, and the worker's is put back
        before returning.
        """
        outer = asyncio.events._get_running_loop()
        # The worker's task steps this loop from inside itself. From Python
        # 3.14 a thread runs one task at a time, whatever its loop, so the
        # worker's task steps aside while the run's tasks run.
        stepping = asyncio.current_task(outer) if outer is not None else None
        if stepping is not None:
            asyncio.tasks._leave_task(outer, stepping)
        asyncio.events._set_running_loop(self)
        self._running = True
        try:
            while self._ready:
                handle = self._ready.popleft()
                if not handle._cancelled:
                    handle._run()
        finally:
            self._running = False
            asyncio.events._set_running_loop(outer)
            if stepping is not None:
                asyncio.tasks._enter_task(outer, stepping)

    def has_ready(self) -> bool:
        return bool(self._ready)

    # -- what asyncio's futures, tasks and primitives need of a loop --------

    def call_soon(  # type: ignore[override]
        self,
        callback: Callable[..., Any],
        *args: Any,
        context: contextvars.Context | None = None,
    ) -> asyncio.Handle:
        self._check_closed()
        handle = asyncio.Handle(callback, args, self, context)
        self._ready.append(handle)
        return handle

    def call_soon_threadsafe(  # type: ignore[override]
        self,
        callback: Callable[..., Any],
        *args: Any,
        context: contextvars.Context | None = None,
    ) -> asyncio.Handle:
        raise RuntimeError("a workflow's code runs on one thread; it cannot be called into")

    def call_later(self, *args: Any, **kwargs: Any) -> asyncio.TimerHandle:  # type: ignore[override]
        raise RuntimeError(
            "workflow code cannot use asyncio's timers (asyncio.sleep with a delay, "
            "asyncio.wait_for, timeouts): use ctx.sleep, the durable timer"
        )

    def call_at(self, *args: Any, **kwargs: Any) -> asyncio.TimerHandle:  # type: ignore[override]
        return self.call_later()

    def time(self) -> float:
        return 0.0

    def create_future(self) -> asyncio.Future[Any]:
        return asyncio.Future(loop=self)

    def create_task(  # type: ignore[override]
        self,
        coro: Coroutine[Any, Any, Any],
        *,
        name: str | None = None,
        context: contextvars.Context | None = None,
    ) -> asyncio.Task[Any]:
        self._check_closed()
        created = asyncio.Task(coro, loop=self, name=name, context=context)
        self._tasks.add(created)
        return created

    def cancel_all(self) -> None:
        """Cancel every task of the run's code that has not finished."""
        for running in list(self._tasks):
            if not running.done():
                running.cancel()

    def get_debug(self) -> bool:
        return False

    def is_running(self) -> bool:
        return self._running

    def is_closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        self._closed = True
        self._ready.clear()

    def call_exception_handler(self, context: dict[str, Any]) -> None:
        if context.get("task") is not None and "destroyed but it is pending" in str(
            context.get("message")
        ):
            # A held run let go without being dropped, when the worker itself
            # goes: its code just stops where it waited.
            return
        logger.error(
            "In a held workflow run: %s",
            context.get("message"),
            exc_info=context.get("exception"),
        )

    def default_exception_handler(self, context: dict[str, Any]) -> None:
        self.call_exception_handler(context)

    def _timer_handle_cancelled(self, handle: asyncio.TimerHandle) -> None:
        pass

    def _check_closed(self) -> None:
        if self._closed:
            raise RuntimeError("the run was dropped")


class LiveWaits:
    """A held run's durable calls that wait, as a workflow context parks them.

    A call with no outcome yet parks; a continuation wakes every parked call,
    in the order they parked, and each looks again for its outcome, parking
    again if it has none. Waking all of them keeps the order in which the
    code moves on the order its calls were made in.

    A call that waits for its turn at a known place in the run's order parks
    on that place: handing the code that place wakes it, and not the calls
    waiting for other places, so handing out the outcomes of a thousand
    parallel branches wakes each branch once.
    """

    def __init__(self, loop: RunLoop, outer: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        # The worker's own loop, where closures run.
        self.outer = outer
        self._parked: list[asyncio.Future[None]] = []
        # The calls parked on a place in the run's order, by that place.
        self._parked_at: dict[int, list[asyncio.Future[None]]] = {}
        self.evicted = False
        self._stop: Callable[[], BaseException] = RunEvicted

    async def park(self, order: int | None = None) -> None:
        """Wait until woken: by any outcome handed, or, given the ``order``
        of the outcome the call waits for, only once that one is handed."""
        if self.evicted:
            raise self._stop()
        parked: asyncio.Future[None] = self.loop.create_future()
        if order is None:
            self._parked.append(parked)
        else:
            self._parked_at.setdefault(order, []).append(parked)
        await parked

    def wake(self) -> None:
        """Wake every parked call."""
        parked, self._parked = self._parked, []
        for waiting in self._parked_at.values():
            parked.extend(waiting)
        self._parked_at = {}
        self._settle(parked)

    def wake_for(self, order: int) -> None:
        """The code was handed the outcome at ``order``: wake the calls
        parked on it, and those not parked on one place."""
        parked, self._parked = self._parked, []
        parked.extend(self._parked_at.pop(order, []))
        self._settle(parked)

    @staticmethod
    def _settle(parked: list[asyncio.Future[None]]) -> None:
        for future in parked:
            if not future.done():
                future.set_result(None)

    def evict(self, stop: Callable[[], BaseException] = RunEvicted) -> None:
        self.evicted = True
        self._stop = stop
        parked, self._parked = self._parked, []
        for waiting in self._parked_at.values():
            parked.extend(waiting)
        self._parked_at = {}
        for future in parked:
            if not future.done():
                future.set_exception(stop())

    def bridge(self, work: asyncio.Future[Any]) -> asyncio.Future[Any]:
        """``work``, running on the worker's loop, as a future of the run's."""
        here: asyncio.Future[Any] = self.loop.create_future()

        def settle(done: asyncio.Future[Any]) -> None:
            if here.done():
                return
            if done.cancelled():
                here.cancel()
            elif (error := done.exception()) is not None:
                here.set_exception(error)
            else:
                here.set_result(done.result())

        work.add_done_callback(settle)
        return here


class HeldRun:
    """A run whose code the worker holds, suspended where it last waited."""

    def __init__(
        self,
        run_id: str,
        ctx: Any,
        waits: LiveWaits,
        start: Callable[[], Awaitable[Any]],
    ) -> None:
        self.run_id = run_id
        self.ctx = ctx
        self.waits = waits
        async def run() -> Any:
            return await start()

        self.task: asyncio.Task[Any] = waits.loop.create_task(run())
        # The `sequence` of the last outcome the code has been given.
        self.last_sequence = 0
        # Set by the worker when it first runs the code: what its interceptors
        # are told of when the run ends.
        self.ictx: Any = None
        self.exec_info: Any = None
        self.started_at: Any = None

    async def advance(self) -> Any:
        """Run the code as far as it goes: the workflow's result once it
        returns, what it raised once it fails, and ``WorkflowSuspendedError``
        while it waits on a durable call. Closures it runs are waited for on
        the worker's loop, and the code moves on with their results."""
        from orcher.errors import WorkflowSuspendedError

        while True:
            self.waits.loop.step()
            if self.task.done():
                return self.task.result()
            running = [c for c in self.ctx._running_closures if not c.done()]
            if running:
                await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
                continue
            if self.waits.loop.has_ready():
                continue
            if self.ctx._hand_next():
                # The code went as far as it could with what it was handed: it
                # is handed the next outcome. The call waiting for that one
                # looks again, and so does every call that waits for no one
                # place; an outcome that is no step's wakes every call.
                handed = self.ctx._released_through
                if self.ctx._is_step_order(handed):
                    self.waits.wake_for(handed)
                else:
                    self.waits.wake()
                continue
            raise WorkflowSuspendedError("waiting, held between activations")

    def evict(self, *, suspended: bool = False) -> None:
        """Drop the run: its code is ended where it waits, and nothing it does
        from there is kept. ``suspended``: the run was never to be held, so
        its code ends as a run replayed from the start does at a wait, with
        ``WorkflowSuspendedError``, which interceptors take for a suspension."""
        from orcher.errors import WorkflowSuspendedError

        if self.task.done():
            # The code already ended, as a run that completes or fails does
            # in its last activation: nothing is left to stop.
            if not self.task.cancelled():
                # Retrieved, so asyncio does not log it as never retrieved.
                self.task.exception()
            self.waits.loop.close()
            return
        reason = str(getattr(self.ctx, "_parked_reason", "waiting"))
        self.waits.evict((lambda: WorkflowSuspendedError(reason)) if suspended else RunEvicted)
        try:
            self.waits.loop.step()
            if not self.task.done():
                self.waits.loop.cancel_all()
                self.waits.loop.step()
        except BaseException as e:  # noqa: BLE001 - the run is being dropped
            logger.debug(f"Dropping held run {self.run_id}: {e!r}")
        if self.task.done() and not self.task.cancelled():
            # Retrieved, so asyncio does not log it as never retrieved.
            returned = self.task.exception() is None
            if returned and suspended:
                workflow_id = log_text(self.ctx.info.workflow_id)
                logger.warning(
                    f"Workflow {workflow_id} returned while a step it started "
                    f"is still waiting ({log_text(reason)}). The run waits for the step and the "
                    "returned value is ignored. Catch `Exception`, not everything, around "
                    "a step, and await every step the workflow starts."
                )
        self.waits.loop.close()


class LiveRuns:
    """The runs this worker holds between activations.

    sdk-core decides which runs are held (``kernel_holds_live_runs``): an
    activation says whether to hold its run once it waits, and names the runs
    to release, whose places sdk-core gave to other runs.
    The worker evicts no run on its own, so a cap below the number of active
    runs keeps the runs it holds rather than trading them away.
    """

    def __init__(self) -> None:
        self._runs: dict[str, HeldRun] = {}

    def __len__(self) -> int:
        return len(self._runs)

    def take(self, run_id: str) -> HeldRun | None:
        """The held run, no longer held: it is held again with ``keep``."""
        return self._runs.pop(run_id, None)

    def keep(self, run: HeldRun) -> None:
        self._runs[run.run_id] = run

    def drop(self, run_id: str) -> None:
        """Drop a run, if held: sdk-core released it, and sends its next
        activation whole."""
        run = self._runs.pop(run_id, None)
        if run is not None:
            run.evict()

    def drop_all(self) -> None:
        for run_id in list(self._runs):
            self.drop(run_id)
