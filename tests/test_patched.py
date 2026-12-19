"""Guards a change to a workflow with ``ctx.patched(id)``.

A run whose history records steps the code has not reached yet passed the
patch's place on old code and keeps the old path. A run at the end of its
history (or new) takes the new one, and sdk-core has the engine record a
marker for it. A recorded marker answers true wherever the code asks. The
answer goes in its place among the steps, as sdk-core checks it.
"""

from __future__ import annotations

from typing import Any

import pytest

from orcher._proto import kernel_pb2 as kernel
from orcher.errors import WorkflowSuspendedError
from orcher.worker.activation import continue_activation, kernel_commands, load_activation
from orcher.workflow.context import ReachedStep, WorkflowContext
from tests.support.messages import message as to_message
from tests.test_kernel_step_ids import START_MS, activation, payload, step


def settled(step_id: str, value: Any) -> dict[str, Any]:
    return {
        "step_id": step_id,
        "at_ms": START_MS + 1,
        "replaying": True,
        "step": {"outcome": {"value": payload(value), "end": "completed", "attempts": 1}},
    }


def loaded(steps: dict[str, Any], patches: list[str] | None = None) -> WorkflowContext:
    """A run under the kernel's scheme whose history settled ``steps``."""
    msg = to_message(activation(*(settled(s, v) for s, v in steps.items())))
    msg.recorded_steps.extend(steps)
    msg.recorded_patches.extend(patches or [])
    return load_activation(msg, "ns").context


def shown(ctx: WorkflowContext) -> list[tuple[int, str, bool]]:
    """The calls the code made, as the activation's answer sends them."""
    calls = kernel_commands(ctx._commands, ctx._take_reached())
    out = []
    for call in calls:
        what = call.WhichOneof("what")
        if what == "patch":
            label = f"patch {call.patch.patch_id}={call.patch.taken}"
        elif what == "record_value":
            label = f"value {call.step_id}"
        elif what == "complete_run":
            label = "complete"
        else:
            label = call.step_id
        out.append((call.seq, label, call.satisfied))
    return out


async def test_a_new_run_takes_the_patch() -> None:
    ctx = loaded({})
    assert ctx.patched("fraud-check")
    # A new step: the run waits for it.
    with pytest.raises(WorkflowSuspendedError):
        await ctx.execute_task(step, n=1)
    # Asked again: the first answer, sent once.
    assert ctx.patched("fraud-check")
    assert shown(ctx) == [
        (0, "patch fraud-check=True", False),
        (0, "task-0", False),
    ]


async def test_a_run_past_the_patch_keeps_the_old_path() -> None:
    ctx = loaded({"task-0": 1, "task-1": 2})
    await ctx.execute_task(step, n=1)
    assert not ctx.patched("fraud-check")
    await ctx.execute_task(step, n=2)
    assert shown(ctx) == [
        (0, "task-0", True),
        (1, "patch fraud-check=False", False),
        (1, "task-1", True),
    ]


async def test_a_run_at_the_end_of_its_history_takes_the_patch() -> None:
    ctx = loaded({"task-0": 1, "value-1": 7})
    await ctx.execute_task(step, n=1)
    assert await ctx.execute("pick", lambda: 99) == 7
    assert ctx.patched("fraud-check")
    assert shown(ctx) == [
        (0, "task-0", True),
        (1, "value value-1", True),
        (2, "patch fraud-check=True", False),
    ]


async def test_a_held_run_places_the_patch_after_the_steps_of_its_earlier_activations() -> None:
    # The worker holds the run's code between activations (live runs): its
    # first activation issued task-0, and the continuation carries its outcome.
    ctx = loaded({})
    with pytest.raises(WorkflowSuspendedError):
        await ctx.execute_task(step, n=1)
    ctx._take_reached()
    continuation = to_message(activation(settled("task-0", 1)))
    continuation.continues = True
    # Only the outcomes after the last one the code was given.
    kept = [r for r in continuation.resolutions if r.WhichOneof("what") != "started"]
    del continuation.resolutions[:]
    continuation.resolutions.extend(kept)
    continuation.recorded_steps.append("task-0")
    continue_activation(continuation, ctx)
    # The code has issued every step the history records: sdk-core counts the
    # held calls put ahead of the answer, and so does the SDK.
    assert ctx.patched("fraud-check")
    assert (1, "patch fraud-check=True", False) in shown(ctx)


def test_a_recorded_marker_answers_true() -> None:
    ctx = loaded({"task-0": 1, "task-1": 2}, patches=["fraud-check"])
    assert ctx.patched("fraud-check")
    assert not ctx.patched("other")


def test_a_patch_goes_ahead_of_the_end_of_the_run() -> None:
    calls = kernel_commands(
        [{"CompleteWorkflow": {"result": payload(None)}}],
        [ReachedStep("patch", "fraud-check", taken=True, sequence=3)],
    )
    assert [(c.seq, c.WhichOneof("what")) for c in calls] == [
        (3, "patch"),
        (0, "complete_run"),
    ]


def test_an_empty_patch_id_is_refused() -> None:
    with pytest.raises(ValueError):
        loaded({}).patched("")


def test_the_answer_reaches_the_kernel_as_a_patch_command() -> None:
    call = kernel_commands([], [ReachedStep("patch", "v2", taken=False, sequence=4)])[0]
    assert call == kernel.Command(seq=4, patch=kernel.Patch(patch_id="v2", taken=False))
