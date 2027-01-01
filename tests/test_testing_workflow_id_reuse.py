"""A workflow id used again in the test environment follows the start's
reuse policy, as an engine does."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from orcher import workflow
from orcher.errors import ErrorCode, WorkflowError
from orcher.testing import TestWorkflowEnvironment
from orcher.testing.types import TestWorkflowOptions
from orcher.types import WorkflowIdReusePolicy
from orcher.workflow.context import WorkflowContext


@workflow(name="ReuseSucceeds")
class Succeeds:
    async def run(self, ctx: WorkflowContext, **input_data: Any) -> Any:
        return input_data.get("n")


@workflow(name="ReuseFails")
class Fails:
    async def run(self, ctx: WorkflowContext, **input_data: Any) -> Any:
        raise ValueError("boom")


def _options(workflow_id: str, policy: WorkflowIdReusePolicy | None = None) -> TestWorkflowOptions:
    return TestWorkflowOptions(workflow_id=workflow_id, id_reuse_policy=policy)


async def _refused(env: TestWorkflowEnvironment, options: TestWorkflowOptions) -> WorkflowError:
    with pytest.raises(WorkflowError) as refused:
        await env.execute_workflow(Succeeds, {"n": 2}, options)
    assert refused.value.code == ErrorCode.WORKFLOW_ALREADY_EXISTS
    assert options.workflow_id in str(refused.value)
    return refused.value


@pytest.mark.asyncio
async def test_an_id_starts_only_once_without_a_policy() -> None:
    env = TestWorkflowEnvironment()
    assert await env.execute_workflow(Succeeds, {"n": 1}, _options("order-1")) == 1
    await _refused(env, _options("order-1"))
    trace = env.get_execution_trace("order-1")
    assert trace is not None and trace.result == 1


@pytest.mark.asyncio
async def test_a_failed_id_is_refused_too_without_a_policy() -> None:
    env = TestWorkflowEnvironment()
    with pytest.raises(ValueError, match="boom"):
        await env.execute_workflow(Fails, {}, _options("order-2"))
    await _refused(env, _options("order-2"))


@pytest.mark.asyncio
async def test_an_id_runs_again_when_the_start_allows_it() -> None:
    env = TestWorkflowEnvironment()
    await env.execute_workflow(Succeeds, {"n": 1}, _options("order-3"))
    again = _options("order-3", WorkflowIdReusePolicy.ALLOW_DUPLICATE)
    assert await env.execute_workflow(Succeeds, {"n": 2}, again) == 2


@pytest.mark.asyncio
async def test_failed_only_runs_a_failed_id_again_but_not_a_completed_one() -> None:
    env = TestWorkflowEnvironment()
    failed_only = WorkflowIdReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY
    with pytest.raises(ValueError, match="boom"):
        await env.execute_workflow(Fails, {}, _options("failed"))
    assert await env.execute_workflow(Succeeds, {"n": 2}, _options("failed", failed_only)) == 2

    await env.execute_workflow(Succeeds, {"n": 1}, _options("completed"))
    await _refused(env, _options("completed", failed_only))


@pytest.mark.asyncio
async def test_a_running_id_is_refused_under_every_policy() -> None:
    release = asyncio.Event()

    @workflow(name="ReuseWaits")
    class Waits:
        async def run(self, ctx: WorkflowContext, **input_data: Any) -> str:
            await release.wait()
            return "done"

    env = TestWorkflowEnvironment()
    running = await env.start_workflow(Waits, None, _options("open"))
    for policy in [None, *WorkflowIdReusePolicy]:
        await _refused(env, _options("open", policy))
    release.set()
    assert await running == "done"


@pytest.mark.asyncio
async def test_starts_without_a_workflow_id_are_left_alone() -> None:
    env = TestWorkflowEnvironment()
    await env.execute_workflow(Succeeds, {"n": 1})
    await env.execute_workflow(Succeeds, {"n": 2})
    assert env.get_stats().workflows_executed == 2
