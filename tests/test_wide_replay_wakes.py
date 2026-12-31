"""Handing out the outcomes of many parallel branches wakes each branch once.

On replay the code is handed the outcomes it holds one at a time, in the
order they came. Each one used to wake every call still waiting, so a run of
N parallel branches did N x N wake-ups: 2,000 branches took seconds. A call
waiting for one step's outcome is now woken when that outcome is handed.
"""

from __future__ import annotations

import asyncio

import pytest

from orcher import TaskContext, WorkflowContext, task, workflow
from orcher.worker.live import LiveWaits
from tests.support.fake_engine import FakeEngine


@task(name="wide-replay-charge")
async def charge(ctx: TaskContext, i: int) -> int:
    return i


@workflow(name="wide-replay")
async def wide(ctx: WorkflowContext, n: int) -> int:
    results = await asyncio.gather(*[ctx.execute_task(charge, i=i) for i in range(n)])
    return sum(results)


@pytest.mark.parametrize("live_runs", [0, 16])
async def test_many_branches_each_wake_about_once(
    live_runs: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    branches = 500
    engine = FakeEngine(wide, {"n": branches}, live_runs=live_runs)
    await engine.activate()
    tasks = [
        body
        for command in engine.activations[-1].commands
        for kind, body in command.items()
        if kind == "ScheduleTask"
    ]
    assert len(tasks) == branches
    for i, scheduled in enumerate(tasks):
        engine.complete_task(scheduled["task_id"], i)

    woken = 0
    settle = LiveWaits._settle

    def counted(parked: list[asyncio.Future[None]]) -> None:
        nonlocal woken
        woken += len(parked)
        settle(parked)

    monkeypatch.setattr(LiveWaits, "_settle", staticmethod(counted))
    await engine.activate()

    assert engine.completed == sum(range(branches))
    # Each branch is woken for its own outcome, plus a continuation's one
    # wake of all; never once for every other branch's outcome.
    assert woken <= 3 * branches, woken


@task(name="two-waits-note")
async def note(ctx: TaskContext) -> str:
    return "noted"


@workflow(name="two-waits-on-one-child")
async def two_waits(ctx: WorkflowContext) -> list[object]:
    child = await ctx.start_child_workflow("charge")
    return list(await asyncio.gather(child.result(), child.result(), ctx.execute_task(note)))


@pytest.mark.parametrize("live_runs", [0, 16])
async def test_two_waits_on_one_child_both_go_on(live_runs: int) -> None:
    engine = FakeEngine(two_waits, workflow_id="order-a", live_runs=live_runs)
    started = await engine.activate()
    [child_id] = [step_id for kind, step_id in started.steps if kind == "StartChildWorkflow"]
    [task_id] = [step_id for kind, step_id in started.steps if kind == "ScheduleTask"]
    # The task's outcome comes first, so the child's is handed second.
    engine.complete_task(task_id, "noted")
    engine.complete_child(child_id, "charged")
    await engine.activate()
    assert engine.completed == ["charged", "charged", "noted"]
