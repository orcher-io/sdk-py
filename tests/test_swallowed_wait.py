"""A step that asked to wait keeps the run waiting, whatever the code did next.

A waiting step raises ``WorkflowSuspendedError``, a ``BaseException``, so
``except Exception`` lets it through. Code that catches everything swallows
it: the workflow then returned and completed, or raised and failed, while the
step's task was still scheduled (sdk-py#115). The worker now holds the run to
the step it asked for.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

import pytest

from orcher import TaskContext, WorkflowContext, task, workflow
from orcher.decorators import GlobalRegistry
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker
from tests.support.messages import answered
from tests.test_kernel_activation import activation


@task(name="swallowed-wait-charge")
async def charge(ctx: TaskContext, n: int) -> int:
    return n


def worker_for(name: str, fn: Any) -> Worker:
    registry = GlobalRegistry.get_instance()
    if registry.get_workflow(name) is None:
        workflow(name=name)(fn)
    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    worker._workflow_handlers[name] = registry.get_workflow(name)
    return worker


def kinds(answer: dict[str, Any]) -> list[str]:
    fields = ("seq", "satisfied", "step_id")
    return [next(k for k in c if k not in fields) for c in answer.get("commands", [])]


async def test_a_workflow_that_swallows_the_wait_and_returns_still_waits(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def swallows(ctx: WorkflowContext, n: int) -> str:
        try:  # noqa: SIM105 - the bare catch is what the test is about
            await ctx.execute_task(charge, n=n)
        except BaseException:  # noqa: BLE001
            pass
        return "done"

    worker = worker_for("swallows-and-returns", swallows)
    with caplog.at_level(logging.WARNING):
        answer = await answered(worker, activation(workflow_type="swallows-and-returns"))

    # The task is scheduled and the run is not completed over it.
    assert kinds(answer) == ["run_task"]
    assert "workflow_failed" not in answer
    assert "still waiting (Waiting for task: swallowed-wait-charge)" in caplog.text


async def test_a_workflow_that_swallows_the_wait_and_raises_still_waits() -> None:
    async def swallows(ctx: WorkflowContext, n: int) -> str:
        try:
            await ctx.execute_task(charge, n=n)
        except BaseException as e:  # noqa: BLE001 - what the test is about
            raise RuntimeError("gave up") from e
        return "done"

    worker = worker_for("swallows-and-raises", swallows)
    answer = await answered(worker, activation(workflow_type="swallows-and-raises"))

    assert kinds(answer) == ["run_task"]
    assert "workflow_failed" not in answer


async def test_gathered_waits_returned_as_values_do_not_complete_the_run() -> None:
    # gather(return_exceptions=True) hands the signal back as a value.
    async def gathers(ctx: WorkflowContext, n: int) -> int:
        results = await asyncio.gather(
            ctx.execute_task(charge, n=1), ctx.execute_task(charge, n=2), return_exceptions=True
        )
        return len(results)

    worker = worker_for("gathers-waits", gathers)
    answer = await answered(worker, activation(workflow_type="gathers-waits"))

    assert kinds(answer) == ["run_task", "run_task"]


async def test_a_workflow_that_waited_for_nothing_completes() -> None:
    async def plain(ctx: WorkflowContext, n: int) -> int:
        return n + 1

    worker = worker_for("waits-for-nothing", plain)
    answer = await answered(worker, activation(workflow_type="waits-for-nothing"))

    assert kinds(answer) == ["complete_run"]
