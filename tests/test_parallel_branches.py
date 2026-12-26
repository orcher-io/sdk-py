"""Branches run at once keep their step ids on every replay.

Steps are numbered in the order the code reaches them. A branch whose result
was already in the journal used to run on to its next step before the other
branches had reached their first, so a replay numbered the steps differently
from the first run, and a run with two steps in each of several branches
stopped making progress. The worker now hands the code the journal's outcomes
one at a time, in the order the engine recorded them.
"""

from __future__ import annotations

import asyncio
import json

import pytest

from orcher import TaskContext, WorkflowContext, task, workflow
from tests.support.fake_engine import FakeEngine


@task(name="branches-create-invoice")
async def create_invoice(ctx: TaskContext, customer: int) -> str:
    return f"invoice-{customer}"


@task(name="branches-pay-invoice")
async def pay_invoice(ctx: TaskContext, invoice: str) -> str:
    return f"paid-{invoice}"


@workflow(name="branches-billing")
async def billing(ctx: WorkflowContext) -> list[str]:
    async def bill(customer: int) -> str:
        invoice = await ctx.execute_task(create_invoice, customer=customer)
        return await ctx.execute_task(pay_invoice, invoice=invoice)

    return list(await asyncio.gather(*(bill(i) for i in range(5))))


def _scheduled(engine: FakeEngine, step: int) -> list[tuple[str, str, dict]]:
    """The tasks an activation scheduled: id, type and input."""
    return [
        (
            body["task_id"],
            body["task_type"],
            json.loads(bytes(body["input"][0]["data"])),
        )
        for command in engine.activations[step].commands
        for kind, body in command.items()
        if kind == "ScheduleTask"
    ]


@pytest.mark.parametrize("live_runs", [0, 16])
async def test_branches_keep_their_steps_when_results_come_back_in_any_order(
    live_runs: int,
) -> None:
    engine = FakeEngine(billing, live_runs=live_runs)
    paid: list[str] = []
    for step in range(6):
        await engine.activate()
        if engine.is_completed:
            break
        scheduled = _scheduled(engine, step)
        # They finish in the opposite order to the one they were called in.
        for task_id, task_type, args in reversed(scheduled):
            if task_type == "branches-create-invoice":
                engine.complete_task(task_id, f"invoice-{args['customer']}")
            else:
                paid.append(args["invoice"])
                engine.complete_task(task_id, f"paid-{args['invoice']}")

    assert engine.failure is None
    assert engine.drift == []
    assert engine.completed == [f"paid-invoice-{i}" for i in range(5)]
    # Each invoice was paid once, by its own branch.
    assert sorted(paid) == [f"invoice-{i}" for i in range(5)]
