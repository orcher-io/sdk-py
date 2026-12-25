"""The names the Python SDK shares with the other SDKs, and the deprecated
names they replace, which keep working with a warning."""

from __future__ import annotations

import itertools
import json
from datetime import timedelta
from typing import Any

import pytest

from orcher import OrphanPolicy, WorkflowContext, workflow
from orcher.decorators import GlobalRegistry
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker
from tests.support.messages import answered

_names = itertools.count()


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
                "started": {"input": [_payload({})], "attempt": 2},
            }
        ],
        "queries": [],
    }


async def _run(flow: Any) -> Any:
    name = f"api-alignment-{next(_names)}"
    workflow(name=name)(flow)
    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    worker._workflow_handlers[name] = GlobalRegistry.get_instance().get_workflow(name)
    answer = await answered(worker, _activation(name))
    assert "protocol_error" not in answer, answer
    return answer


def _children(answer: Any) -> list[dict[str, Any]]:
    return [c["start_child"] for c in answer["commands"] if "start_child" in c]


async def test_the_run_details_are_read_from_the_context() -> None:
    seen: dict[str, Any] = {}

    async def flow(ctx: WorkflowContext) -> None:
        seen.update(
            workflow_id=ctx.workflow_id,
            run_id=ctx.run_id,
            task_queue=ctx.task_queue,
            namespace=ctx.namespace,
            attempt=ctx.attempt,
            is_replaying=ctx.is_replaying,
        )
        seen["workflow_type"] = ctx.workflow_type

    await _run(flow)
    assert seen["workflow_id"] == "order-7"
    assert seen["run_id"] == "run-1"
    assert seen["task_queue"] == "q"
    assert seen["namespace"] == "ns"
    assert seen["attempt"] == 2
    assert seen["is_replaying"] is False
    assert seen["workflow_type"].startswith("api-alignment-")


async def test_child_options_are_chained_on_the_call() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        await (
            ctx.start_child_workflow("ship", args=({"id": 1},))
            .workflow_id("ship-1")
            .task_queue("shipping")
            .execution_timeout(timedelta(minutes=5))
            .orphan_policy(OrphanPolicy.ABANDON)
        )

    (child,) = _children(await _run(flow))
    assert child["workflow_id"] == "ship-1"
    assert child["task_queue"] == "shipping"
    assert child["execution_timeout"] == {"secs": 300, "nanos": 0}
    assert child["orphan_policy"] == "abandon"


async def test_a_child_left_unset_gets_the_defaults() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        await ctx.start_child_workflow("ship")

    (child,) = _children(await _run(flow))
    assert child["workflow_id"].startswith("order-7-child-")
    assert child["task_queue"] == "q"
    assert "execution_timeout" not in child
    assert child["orphan_policy"] == "cancel"


async def test_child_options_given_as_keywords_still_work_with_a_warning() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        with pytest.warns(DeprecationWarning, match="chain them on the call"):
            call = ctx.start_child_workflow("ship", workflow_id="ship-2", task_queue="shipping")
        await call

    (child,) = _children(await _run(flow))
    assert child["workflow_id"] == "ship-2"
    assert child["task_queue"] == "shipping"


async def test_an_unknown_child_keyword_is_refused() -> None:
    raised: list[str] = []

    async def flow(ctx: WorkflowContext) -> None:
        try:
            ctx.start_child_workflow("ship", timeout=5)
        except TypeError as error:
            raised.append(str(error))

    await _run(flow)
    assert raised and "timeout" in raised[0]


async def test_a_call_refuses_options_once_started() -> None:
    raised: list[str] = []

    async def flow(ctx: WorkflowContext) -> None:
        call = ctx.start_child_workflow("ship")
        await call
        try:
            call.task_queue("late")
        except RuntimeError as error:
            raised.append(str(error))

    await _run(flow)
    assert raised


def test_an_execution_timeout_must_be_a_positive_duration() -> None:
    from orcher import ChildWorkflowCall

    async def never(_: Any) -> None:
        return None

    call: ChildWorkflowCall[None] = ChildWorkflowCall(never)
    with pytest.raises(TypeError):
        call.execution_timeout(30)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        call.execution_timeout(timedelta(0))


async def test_the_deprecated_replaying_still_answers_with_a_warning() -> None:
    seen: list[bool] = []

    async def flow(ctx: WorkflowContext) -> None:
        with pytest.warns(DeprecationWarning, match="is_replaying"):
            seen.append(ctx.replaying)

    await _run(flow)
    assert seen == [False]


async def test_cancel_child_still_cancels_with_a_warning() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        handle = await ctx.start_child_workflow("ship").workflow_id("ship-3")
        with pytest.warns(DeprecationWarning, match="handle.cancel"):
            await ctx.cancel_child(handle.workflow_id)

    answer = await _run(flow)
    cancels = [c["cancel_child"] for c in answer["commands"] if "cancel_child" in c]
    assert cancels == [{"step_id": "ship-3"}]
