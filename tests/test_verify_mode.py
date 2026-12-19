"""Verify activations: a release check replays a run's code against its
history and runs nothing the history does not record (sdk-core's
``docs/workflow-versioning.md``, Release check).
"""

from __future__ import annotations

from typing import Any

import pytest

from orcher._proto import kernel_pb2 as kernel
from orcher.errors import WorkflowSuspendedError
from orcher.worker.activation import load_activation
from orcher.workflow.context import WorkflowContext
from tests.support.messages import message as to_message
from tests.test_kernel_step_ids import START_MS, activation, payload, step


def settled(step_id: str, value: Any) -> dict[str, Any]:
    return {
        "step_id": step_id,
        "at_ms": START_MS + 1,
        "replaying": True,
        "step": {"outcome": {"value": payload(value), "end": "completed", "attempts": 1}},
    }


def loaded(steps: dict[str, Any], *, verify: bool) -> WorkflowContext:
    msg = to_message(activation(*(settled(s, v) for s, v in steps.items())))
    msg.recorded_steps.extend(steps)
    if verify:
        msg.mode = kernel.ACTIVATION_MODE_VERIFY
    return load_activation(msg, "ns").context


async def test_a_recorded_value_is_read_back_when_verifying() -> None:
    ctx = loaded({"task-0": 1, "value-1": 7}, verify=True)
    assert await ctx.execute_task(step, n=1) == 1
    ran: list[str] = []

    def pick() -> int:
        ran.append("pick")
        return 99

    assert await ctx.execute("pick", pick) == 7
    assert ran == []


async def test_a_closure_past_the_history_is_not_run_when_verifying() -> None:
    ctx = loaded({"task-0": 1}, verify=True)
    await ctx.execute_task(step, n=1)
    ran: list[str] = []

    def charge() -> int:
        ran.append("charge")
        return 1

    with pytest.raises(WorkflowSuspendedError):
        await ctx.execute("charge", charge)
    assert ran == []
    # Nothing is issued for it.
    assert ctx._commands == []


async def test_a_closure_past_the_history_runs_on_an_ordinary_activation() -> None:
    ctx = loaded({"task-0": 1}, verify=False)
    await ctx.execute_task(step, n=1)
    assert await ctx.execute("charge", lambda: 5) == 5
