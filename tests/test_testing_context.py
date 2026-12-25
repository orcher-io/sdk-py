"""The testing environment's context covers what ``WorkflowContext`` does.

A workflow that uses children, events, timed waits, queries, updates,
cancellation, closures, sessions, state defaults or a fresh restart runs in
``TestWorkflowEnvironment`` as it would on a worker, without an engine.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
from typing import Any

import pytest

from orcher import GlobalRegistry, WorkflowContext, workflow
from orcher.errors import ErrorCode, WorkflowError
from orcher.testing import (
    ExecutionStatus,
    TestEnvOptions,
    TestWorkflowEnvironment,
    TestWorkflowOptions,
)


@pytest.fixture(autouse=True)
def reset_registry() -> None:
    GlobalRegistry.reset()


def started(workflow_id: str) -> TestWorkflowOptions:
    return TestWorkflowOptions(workflow_id=workflow_id)


# ---- State, identity, randomness and time ----


async def test_get_state_answers_its_default_for_a_missing_key() -> None:
    @workflow(name="stateful")
    async def stateful(ctx: WorkflowContext) -> Any:
        ctx.set_state("seen", 1)
        return (ctx.get_state("seen", 0), ctx.get_state("missing", "none"))

    assert await TestWorkflowEnvironment().execute_workflow(stateful) == (1, "none")


async def test_info_random_and_time_are_the_workflows() -> None:
    start = datetime(2026, 1, 1, 9, 0)

    @workflow(name="introspective", version="2.1")
    async def introspective(ctx: WorkflowContext) -> dict[str, Any]:
        before = ctx.time.now()
        await ctx.sleep(timedelta(minutes=5))
        return {
            "id": ctx.info.workflow_id,
            "type": ctx.info.workflow_type,
            "version": ctx.version,
            "namespace": ctx.info.namespace,
            "run_id": ctx.execution.run_id,
            "replaying": ctx.is_replaying,
            "number": ctx.random.random(),
            "before": before,
            "after": ctx.time.now(),
        }

    env = TestWorkflowEnvironment(TestEnvOptions(namespace="tests", initial_time=start))
    first = await env.execute_workflow(introspective, None, started("intro-1"))
    again = await TestWorkflowEnvironment(TestEnvOptions(initial_time=start)).execute_workflow(
        introspective, None, started("intro-1")
    )

    assert (first["id"], first["type"], first["version"]) == ("intro-1", "introspective", "2.1")
    assert first["namespace"] == "tests"
    assert first["run_id"]
    assert first["replaying"] is False
    assert first["before"] == start
    assert first["after"] == start + timedelta(minutes=5)
    # Seeded from the workflow id: the same numbers every run.
    assert first["number"] == again["number"]


# ---- Closures, timers and sessions ----


async def test_a_closure_runs_and_answers_its_result() -> None:
    @workflow(name="closures")
    async def closures(ctx: WorkflowContext) -> Any:
        async def fetch() -> int:
            return 2

        return await ctx.execute("plain", lambda: 1) + await ctx.execute("async", fetch)

    assert await TestWorkflowEnvironment().execute_workflow(closures) == 3


async def test_timers_are_traced_with_their_ids() -> None:
    @workflow(name="timers")
    async def timers(ctx: WorkflowContext) -> None:
        await ctx.sleep(timedelta(seconds=1))
        await ctx.sleep_with_id("reminder", timedelta(seconds=2))

    env = TestWorkflowEnvironment()
    await env.execute_workflow(timers, None, started("timers-1"))
    trace = env.get_execution_trace("timers-1")
    assert trace is not None
    assert [(t.timer_id, t.duration_ms, t.fired) for t in trace.timers] == [
        ("timer-1", 1000, True),
        ("reminder", 2000, True),
    ]


async def test_a_sessions_tasks_run_through_the_mocks() -> None:
    @workflow(name="with-session")
    async def with_session(ctx: WorkflowContext) -> Any:
        session = await ctx.create_session()
        result = await session.execute_task("load_model", name="bert")
        session.complete()
        return (result, session.is_open)

    env = TestWorkflowEnvironment()
    env.mock_task("load_model").returns("loaded")
    assert await env.execute_workflow(with_session) == ("loaded", False)
    env.assert_task_called_with("load_model", {"name": "bert"})


# ---- Events ----


async def test_an_event_sent_while_the_workflow_waits_is_received() -> None:
    @workflow(name="approval")
    async def approval(ctx: WorkflowContext) -> Any:
        return await ctx.wait_for_event("approved")

    env = TestWorkflowEnvironment()
    running = await env.start_workflow(approval, None, started("approval-1"))
    assert not running.done()
    await env.send_event("approval-1", "approved", {"by": "ops"})
    assert await running == {"by": "ops"}
    trace = env.get_execution_trace("approval-1")
    assert trace is not None
    assert [(e.name, e.data) for e in trace.events_received] == [("approved", {"by": "ops"})]


async def test_an_event_sent_before_the_workflow_starts_is_held_for_it() -> None:
    @workflow(name="early-event")
    async def early_event(ctx: WorkflowContext) -> Any:
        return await ctx.wait_for_event("go")

    env = TestWorkflowEnvironment()
    await env.send_event("early-1", "go", 7)
    assert await env.execute_workflow(early_event, None, started("early-1")) == 7


async def test_a_timed_wait_times_out_when_time_passes_its_deadline() -> None:
    @workflow(name="timed-wait")
    async def timed_wait(ctx: WorkflowContext) -> str:
        try:
            await ctx.wait_for_event_with_timeout("approved", timedelta(hours=1))
        except TimeoutError:
            return "timed out"
        return "approved"

    env = TestWorkflowEnvironment()
    running = await env.start_workflow(timed_wait, None, started("timed-1"))
    await env.advance_time(30 * 60 * 1000)
    assert not running.done()
    await env.advance_time(31 * 60 * 1000)
    assert await running == "timed out"


async def test_a_timed_wait_answers_an_event_before_its_deadline() -> None:
    @workflow(name="timed-wait-ok")
    async def timed_wait_ok(ctx: WorkflowContext) -> Any:
        return await ctx.wait_for_event_with_timeout("approved", timedelta(hours=1))

    env = TestWorkflowEnvironment()
    running = await env.start_workflow(timed_wait_ok, None, started("timed-2"))
    await env.send_event("timed-2", "approved", "yes")
    assert await running == "yes"
    # The deadline was cancelled with the wait.
    await env.advance_time(2 * 60 * 60 * 1000)


async def test_a_workflow_sends_an_event_to_another() -> None:
    @workflow(name="receiver")
    async def receiver(ctx: WorkflowContext) -> Any:
        return await ctx.wait_for_event("ping")

    @workflow(name="sender")
    async def sender(ctx: WorkflowContext) -> None:
        await ctx.send_event("receiver-1", "ping", "hello")

    env = TestWorkflowEnvironment()
    receiving = await env.start_workflow(receiver, None, started("receiver-1"))
    await env.execute_workflow(sender)
    assert await receiving == "hello"


# ---- Queries and updates ----


async def test_queries_and_updates_run_the_workflows_handlers() -> None:
    @workflow(name="counter")
    async def counter(ctx: WorkflowContext) -> int:
        count = {"n": 0}

        def add(ctx: WorkflowContext, delta: int) -> int:
            count["n"] += delta
            return count["n"]

        ctx.register_query_handler("count", lambda ctx: count["n"])
        ctx.register_update_handler("add", add)
        await ctx.wait_for_event("done")
        return count["n"]

    env = TestWorkflowEnvironment()
    running = await env.start_workflow(counter, None, started("counter-1"))
    assert await env.update_workflow("counter-1", "add", 2) == 2
    assert await env.update_workflow("counter-1", "add", 3) == 5
    assert await env.query_workflow("counter-1", "count") == 5
    await env.send_event("counter-1", "done")
    assert await running == 5

    with pytest.raises(ValueError, match="no query handler 'missing'"):
        await env.query_workflow("counter-1", "missing")


# ---- Child workflows ----


async def test_a_child_workflow_runs_in_the_environment() -> None:
    @workflow(name="child-double")
    async def child_double(ctx: WorkflowContext, n: int) -> int:
        return await ctx.execute_task("double", n=n)

    @workflow(name="parent")
    async def parent(ctx: WorkflowContext) -> list[int]:
        first = await ctx.execute_child_workflow("child-double", args=(2,))
        handle = await ctx.start_child_workflow("child-double", args=(5,)).workflow_id("child-b")
        return [first, await handle.result()]

    env = TestWorkflowEnvironment()
    env.mock_task("double").with_fn(lambda data: data["n"] * 2)
    assert await env.execute_workflow(parent, None, started("parent-1")) == [4, 10]

    trace = env.get_execution_trace("parent-1")
    assert trace is not None
    assert [(c.workflow_id, c.status, c.result) for c in trace.child_workflows] == [
        ("parent-1-child-1", ExecutionStatus.COMPLETED, 4),
        ("child-b", ExecutionStatus.COMPLETED, 10),
    ]
    env.assert_workflow_completed("child-b")


async def test_a_failed_child_raises_workflow_error_in_its_parent() -> None:
    @workflow(name="failing-child")
    async def failing_child(ctx: WorkflowContext) -> None:
        raise ValueError("boom")

    @workflow(name="parent-of-failure")
    async def parent(ctx: WorkflowContext) -> str:
        try:
            await ctx.execute_child_workflow("failing-child")
        except WorkflowError as e:
            return f"{e.code.name}: {e.message}"
        return "no error"

    result = await TestWorkflowEnvironment().execute_workflow(parent)
    assert result == "WORKFLOW_EXECUTION_FAILED: boom"


async def test_an_unregistered_child_is_named_in_the_error() -> None:
    @workflow(name="orphan-parent")
    async def parent(ctx: WorkflowContext) -> None:
        await ctx.execute_child_workflow("no-such-workflow")

    with pytest.raises(ValueError, match="no-such-workflow"):
        await TestWorkflowEnvironment().execute_workflow(parent)


# ---- Cancellation ----


async def test_cancellation_is_raised_at_the_wait_and_cleanup_runs() -> None:
    @workflow(name="cancellable")
    async def cancellable(ctx: WorkflowContext) -> str:
        try:
            await ctx.wait_for_event("never")
        except WorkflowError as e:
            assert e.code == ErrorCode.WORKFLOW_CANCELLED
            assert ctx.is_cancel_requested()
            # Cleanup runs normally after the cancellation.
            await ctx.execute_task("release")
            raise
        return "finished"

    env = TestWorkflowEnvironment()
    env.mock_task("release").returns(None)
    running = await env.start_workflow(cancellable, None, started("cancel-1"))
    await env.cancel_workflow("cancel-1")

    with pytest.raises(WorkflowError) as raised:
        await running
    assert raised.value.code == ErrorCode.WORKFLOW_CANCELLED
    env.assert_task_called("release", times=1)
    trace = env.get_execution_trace("cancel-1")
    assert trace is not None and trace.status == ExecutionStatus.CANCELLED


async def test_a_cancelled_child_raises_in_its_parent() -> None:
    @workflow(name="slow-child")
    async def slow_child(ctx: WorkflowContext) -> None:
        await ctx.wait_for_event("never")

    @workflow(name="cancelling-parent")
    async def parent(ctx: WorkflowContext) -> str:
        handle = await ctx.start_child_workflow("slow-child").workflow_id("slow-1")
        await handle.cancel()
        try:
            await handle.result()
        except WorkflowError as e:
            return e.code.name
        return "no error"

    assert await TestWorkflowEnvironment().execute_workflow(parent) == "WORKFLOW_CANCELLED"


# ---- Restart fresh ----


async def test_restart_fresh_runs_the_workflow_again_with_its_new_input() -> None:
    @workflow(name="batches")
    async def batches(ctx: WorkflowContext, batch: int) -> int:
        await ctx.execute_task("process", batch=batch)
        if batch < 3:
            ctx.restart_fresh({"batch": batch + 1})
        return batch

    env = TestWorkflowEnvironment()
    env.mock_task("process").returns(None)
    assert await env.execute_workflow(batches, {"batch": 1}, started("batches-1")) == 3
    env.assert_task_called("process", times=3)
    trace = env.get_execution_trace("batches-1")
    assert trace is not None and trace.restarts == 2


async def test_start_workflow_returns_once_the_workflow_waits() -> None:
    @workflow(name="registers-then-waits")
    async def registers(ctx: WorkflowContext) -> None:
        ctx.register_query_handler("ready", lambda ctx: True)
        await ctx.wait_for_event("done")

    env = TestWorkflowEnvironment()
    running = await env.start_workflow(registers, None, started("ready-1"))
    assert await env.query_workflow("ready-1", "ready") is True
    await env.send_event("ready-1", "done")
    await asyncio.wait_for(running, timeout=1)


async def test_restart_fresh_starts_the_new_execution_with_no_state() -> None:
    # A fresh history holds no state, so the new execution reads none, as it
    # does on a worker; the state it sets is what the environment then reports.
    @workflow(name="restarts-with-state")
    async def restarts(ctx: WorkflowContext, round: int) -> dict:
        seen = ctx.get_state("seen")
        ctx.set_state("seen", round)
        if round < 2:
            ctx.restart_fresh({"round": round + 1})
        return {"round": round, "seen_before_set": seen}

    env = TestWorkflowEnvironment()
    result = await env.execute_workflow(restarts, {"round": 1}, started("restarts-state-1"))
    assert result == {"round": 2, "seen_before_set": None}
    assert env.get_workflow_state("restarts-state-1") == {"seen": 2}
