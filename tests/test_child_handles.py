"""Child handles send events and cancel; a child that ends without a result
fails the parent's wait for it.

Sends and cancellations are journaled as steps of the parent, so a replay does
not repeat them. A canceled, terminated or timed-out child used to leave its
parent waiting for a result that would never come.
"""

from __future__ import annotations

import asyncio

import pytest

from orcher import TaskContext, WorkflowContext, task, workflow
from orcher.errors import WorkflowError
from tests.support.fake_engine import FakeEngine


@workflow(name="children-send-and-cancel")
async def send_and_cancel(ctx: WorkflowContext) -> str:
    approver = await ctx.start_child_workflow("approver", args=({"order": 1},))
    await approver.send_event("approve", {"by": "ops"})
    reviewer = await ctx.start_child_workflow("reviewer")
    await reviewer.cancel()
    return await approver.result()


async def test_a_child_handle_sends_an_event_and_cancels_once_across_replays() -> None:
    engine = FakeEngine(send_and_cancel)

    first = await engine.activate()
    assert engine.failure is None, engine.failure
    assert first.steps == [
        ("StartChildWorkflow", "wf-1-child-1"),
        ("StartChildWorkflow", "wf-1-child-3"),
    ]

    engine.complete_child("wf-1-child-1", "approved")
    await engine.activate()

    assert engine.completed == "approved"
    assert engine.sent_events == [
        {
            "workflow_id": "wf-1-child-1",
            "run_id": None,
            "event_name": "approve",
            "payload": {"data": list(b'{"by": "ops"}'), "metadata": {}},
            "headers": [],
        }
    ]
    assert engine.cancelled_children == ["wf-1-child-3"]
    assert engine.drift == []


@pytest.mark.parametrize(
    ("how", "reason", "message"),
    [
        ("canceled", "", "child workflow was canceled"),
        ("terminated", "operator", "child workflow was terminated: operator"),
        ("terminated", "", "child workflow was terminated"),
        ("timed_out", "", "child workflow timed out"),
    ],
)
async def test_a_child_that_ends_without_a_result_fails_the_wait(
    how: str, reason: str, message: str
) -> None:
    @workflow(name=f"children-ended-{how}-{reason or 'no-reason'}")
    async def parent(ctx: WorkflowContext) -> str:
        child = await ctx.start_child_workflow("worker")
        try:
            return await child.result()
        except WorkflowError as e:
            return f"failed: {e.message}"

    engine = FakeEngine(parent)
    await engine.activate()
    engine.end_child("wf-1-child-1", how, reason)
    await engine.activate()

    assert engine.completed == f"failed: {message}"


async def test_execute_child_workflow_fails_for_a_child_that_ended_without_a_result() -> None:
    @workflow(name="children-execute-canceled")
    async def parent(ctx: WorkflowContext) -> str:
        try:
            return await ctx.execute_child_workflow("worker")
        except WorkflowError as e:
            return f"failed: {e.message}"

    engine = FakeEngine(parent)
    await engine.activate()
    engine.end_child("wf-1-child-1", "canceled")
    await engine.activate()

    assert engine.completed == "failed: child workflow was canceled"


@task(name="children-step")
async def step(ctx: TaskContext) -> str:
    return "ok"


@workflow(name="children-send-to-any-workflow")
async def send_to_any(ctx: WorkflowContext) -> str:
    await ctx.send_event("billing-7", "invoice", {"n": 1})
    await ctx.execute_task(step)
    return await ctx.wait_for_event("paid")


async def test_an_event_to_another_workflow_is_sent_once_across_replays() -> None:
    engine = FakeEngine(send_to_any)
    await engine.activate()
    engine.complete_task("children-step_2", "ok")
    await engine.activate()
    engine.send_event("paid", "yes")
    await engine.activate()

    assert engine.completed == "yes"
    assert [e["workflow_id"] for e in engine.sent_events] == ["billing-7"]


@workflow(name="children-final-activation-commands")
async def final_activation(ctx: WorkflowContext) -> str:
    await ctx.send_event("audit", "closed", None)
    return "done"


async def test_what_the_final_activation_issues_reaches_the_engine() -> None:
    engine = FakeEngine(final_activation)
    activation = await engine.activate()

    kinds = [next(iter(c)) for c in activation.commands]
    assert kinds[-1] == "CompleteWorkflow"
    assert [e["workflow_id"] for e in engine.sent_events] == ["audit"]


@workflow(name="children-send-several")
async def send_several(ctx: WorkflowContext) -> str:
    for n in range(3):
        await ctx.send_event("billing-7", "invoice", {"n": n})
    return "sent"


async def test_each_event_a_run_sends_has_its_own_number(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The kernel names a send's step by its number, and the engine sends each
    # step once: sends that shared a number reached the target as one.
    from orcher.worker import activation as activation_module

    numbers: list[int] = []
    to_kernel = activation_module._kernel_command

    def recording(command: dict) -> object:
        made = to_kernel(command)
        if next(iter(command)) == "SendEvent":
            numbers.append(made.seq)
        return made

    monkeypatch.setattr(activation_module, "_kernel_command", recording)
    engine = FakeEngine(send_several)
    await engine.activate()

    assert len(numbers) == 3
    assert len(set(numbers)) == 3, numbers


@workflow(name="children-send-at-once")
async def send_at_once(ctx: WorkflowContext) -> str:
    await asyncio.gather(*(ctx.send_event(f"billing-{n}", "invoice", n) for n in range(4)))
    return "sent"


async def test_events_sent_at_once_have_numbers_of_their_own(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orcher.worker import activation as activation_module

    numbers: list[int] = []
    to_kernel = activation_module._kernel_command

    def recording(command: dict) -> object:
        made = to_kernel(command)
        if next(iter(command)) == "SendEvent":
            numbers.append(made.seq)
        return made

    monkeypatch.setattr(activation_module, "_kernel_command", recording)
    engine = FakeEngine(send_at_once)
    await engine.activate()

    assert len(numbers) == 4
    assert len(set(numbers)) == 4, numbers
