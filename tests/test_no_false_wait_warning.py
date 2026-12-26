"""A run that completes logs no warning that it returned over a waiting step.

A worker that does not hold a run drops it once the activation is answered.
It used to drop a run whose code had already returned, in its last
activation, as if the code had returned over a step still waiting, and to
warn about the workflow every time a run with a task completed.
"""

from __future__ import annotations

import logging

import pytest

from orcher import TaskContext, WorkflowContext, task, workflow
from tests.support.fake_engine import FakeEngine


@task(name="false-warning-reserve")
async def reserve(ctx: TaskContext, oid: str) -> dict:
    return {"id": oid}


@workflow(name="false-warning-sell")
async def sell(ctx: WorkflowContext, oid: str) -> str:
    await ctx.execute_task(reserve, oid=oid)
    return "sold"


@pytest.mark.parametrize("live_runs", [0, 16])
async def test_a_completed_run_logs_no_false_warning(
    live_runs: int, caplog: pytest.LogCaptureFixture
) -> None:
    engine = FakeEngine(sell, {"oid": "t-1"}, live_runs=live_runs)
    with caplog.at_level(logging.WARNING):
        await engine.activate()
        [command] = [
            body
            for command in engine.activations[0].commands
            for kind, body in command.items()
            if kind == "ScheduleTask"
        ]
        engine.complete_task(command["task_id"], {"id": "t-1"})
        await engine.activate()

    assert engine.completed == "sold"
    assert not [r for r in caplog.records if "still waiting" in r.getMessage()]
