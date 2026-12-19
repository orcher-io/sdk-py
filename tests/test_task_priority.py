"""A task's dispatch priority reaches the kernel.

``ctx.execute_task(..., priority=N)`` sets it for one call, ``@task(priority=N)``
declares it for every call of the task, and a task with neither goes out at 0.
Higher starts first among a queue's waiting tasks.
"""

from __future__ import annotations

import itertools
import json
from typing import Any

import pytest

from orcher import TaskContext, WorkflowContext, task, workflow
from orcher.decorators import GlobalRegistry
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker
from tests.support.messages import answered

_names = itertools.count()


@task(name="priority-urgent-refund", priority=7)
async def urgent_refund(ctx: TaskContext, amount: int) -> int:
    return amount


@task(name="priority-plain-refund")
async def plain_refund(ctx: TaskContext, amount: int) -> int:
    return amount


def _payload(value: Any) -> dict[str, Any]:
    return {"data": list(json.dumps(value).encode()), "metadata": {"encoding": list(b"json")}}


def _activation(workflow_type: str) -> dict[str, Any]:
    return {
        "activation_id": [1],
        "run": {
            "workflow_id": "order-7",
            "run_id": "run-1",
            "workflow_type": workflow_type,
            "task_queue": "q",
            "namespace": "ns",
        },
        "resolutions": [
            {
                "step_id": "",
                "at_ms": 1_700_000_000_000,
                "replaying": False,
                "started": {"input": [_payload({})], "attempt": 1},
            }
        ],
        "queries": [],
    }


async def _priorities(flow: Any) -> list[int]:
    """The priority of each task ``flow`` schedules, as the kernel gets them."""
    registry = GlobalRegistry.get_instance()
    # Other tests reset the global registry.
    for declared in (urgent_refund, plain_refund):
        if registry.get_task(declared.__orcher_task__.name) is None:
            registry.register_task(declared.__orcher_task__)
    name = f"task-priority-{next(_names)}"
    workflow(name=name)(flow)
    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    worker._workflow_handlers[name] = registry.get_workflow(name)
    answer = await answered(worker, _activation(name))
    assert "protocol_error" not in answer, answer
    return [c["run_task"].get("priority", 0) for c in answer["commands"] if "run_task" in c]


async def test_a_declared_priority_reaches_the_kernel() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        await ctx.execute_task(urgent_refund, amount=1)

    assert await _priorities(flow) == [7]


async def test_core_sends_the_engine_the_priority() -> None:
    native = pytest.importorskip("orcher._native")
    name = f"task-priority-{next(_names)}"

    async def flow(ctx: WorkflowContext) -> None:
        await ctx.execute_task(urgent_refund, amount=1, priority=5)

    registry = GlobalRegistry.get_instance()
    if registry.get_task(urgent_refund.__orcher_task__.name) is None:
        registry.register_task(urgent_refund.__orcher_task__)
    workflow(name=name)(flow)
    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    worker._workflow_handlers[name] = registry.get_workflow(name)
    answer = await answered(worker, _activation(name))
    result = json.loads(native._kernel_execution_result("run-1", answer.encoded()))
    assert [c["ScheduleTask"]["priority"] for c in result["commands"]] == [5]


async def test_a_call_sets_its_own_priority_over_the_declared_one() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        await ctx.execute_task(urgent_refund, amount=1, priority=9)

    assert await _priorities(flow) == [9]


async def test_a_task_with_no_priority_goes_out_at_zero() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        await ctx.execute_task(plain_refund, amount=1)

    assert await _priorities(flow) == [0]


@pytest.mark.parametrize("priority", [-1, 2**32, 1.5, True])
def test_a_priority_the_engine_cannot_carry_is_refused(priority: Any) -> None:
    with pytest.raises((TypeError, ValueError), match="priority"):
        task(name=f"priority-bad-{next(_names)}", priority=priority)
