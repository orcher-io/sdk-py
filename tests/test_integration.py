"""Integration tests for the Python SDK against a running engine.

These tests run a real worker and client against an Orcher engine reachable at
ORCHER_SERVER_URL (default http://localhost:50051), in ORCHER_NAMESPACE
(default ``default``). Each test run uses a task queue of its own.

The whole module is skipped unless ORCHER_INTEGRATION_TESTS is set to 1, true
or yes:

    ORCHER_INTEGRATION_TESTS=1 pytest tests/test_integration.py -v

The contract suite (``contract/``) checks durable behavior scenario by
scenario; these tests check the public client and worker API end to end.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import uuid
from collections.abc import AsyncGenerator
from datetime import timedelta
from typing import Any

import pytest
import pytest_asyncio

from orcher import (
    Client,
    ClientConfig,
    GlobalRegistry,
    TaskContext,
    Worker,
    WorkflowContext,
    WorkflowStatus,
    task,
    workflow,
)
from orcher.errors import ErrorCode, WorkflowError

pytestmark = [
    pytest.mark.skipif(
        os.environ.get("ORCHER_INTEGRATION_TESTS", "").lower() not in ("1", "true", "yes"),
        reason="Integration tests disabled. Set ORCHER_INTEGRATION_TESTS=1 to enable.",
    ),
    # One event loop for the module, which the worker it starts once runs on.
    pytest.mark.asyncio(loop_scope="module"),
]

SERVER_URL = os.environ.get("ORCHER_SERVER_URL", "http://localhost:50051")
NAMESPACE = os.environ.get("ORCHER_NAMESPACE", "default")
RESULT_TIMEOUT = 30.0


def _define() -> None:
    """Register the workflows and tasks the worker serves."""

    @task(name="integration.greet")
    async def greet(ctx: TaskContext, name: str) -> str:
        return f"Hello, {name}!"

    @workflow(name="integration.greeting")
    async def greeting(ctx: WorkflowContext, name: str) -> str:
        return await ctx.execute_task(greet, name=name)

    @workflow(name="integration.approval")
    async def approval(ctx: WorkflowContext) -> Any:
        decisions: list[Any] = []
        # Query handlers receive the workflow context first, as update handlers do.
        ctx.register_query_handler("decisions", lambda _ctx: list(decisions))
        decision = await ctx.wait_for_event("decided")
        decisions.append(decision)
        return decision

    @workflow(name="integration.waits-forever")
    async def waits_forever(ctx: WorkflowContext) -> None:
        await ctx.sleep(timedelta(hours=1))


@pytest.fixture(scope="module")
def task_queue() -> str:
    return f"integration-{uuid.uuid4().hex[:8]}"


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def worker(task_queue: str) -> AsyncGenerator[Worker, None]:
    GlobalRegistry.reset()
    _define()
    running = (
        Worker.builder()
        .server_url(SERVER_URL)
        .namespace(NAMESPACE)
        .task_queue(task_queue)
        .shutdown_grace_time(timedelta(seconds=1))
        .build()
    )
    run = asyncio.create_task(running.run())
    for _ in range(100):
        if running.is_running() or run.done():
            break
        await asyncio.sleep(0.05)
    if run.done():
        run.result()  # The worker failed to start: raise why.
    yield running
    await running.shutdown()
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.wait_for(run, timeout=10)
    GlobalRegistry.reset()


@pytest_asyncio.fixture(loop_scope="module")
async def client() -> AsyncGenerator[Client, None]:
    async with Client(ClientConfig(server_url=SERVER_URL, namespace=NAMESPACE)) as connected:
        yield connected


def workflow_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4()}"


async def until_status(handle: Any, wanted: WorkflowStatus) -> None:
    for _ in range(100):
        if await handle.status() == wanted:
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"{handle.workflow_id} never reached {wanted}")


@pytest.mark.usefixtures("worker")
class TestWorkflows:
    async def test_the_client_connects_and_closes(self) -> None:
        connected = Client(ClientConfig(server_url=SERVER_URL, namespace=NAMESPACE))
        await connected.connect()
        assert connected.is_connected
        await connected.close()
        assert not connected.is_connected

    async def test_a_workflow_runs_its_task_and_returns(
        self, client: Client, task_queue: str
    ) -> None:
        handle = await client.start_workflow(
            "integration.greeting",
            workflow_id=workflow_id("greeting"),
            task_queue=task_queue,
            args=("World",),
        )
        assert await asyncio.wait_for(handle.result(), RESULT_TIMEOUT) == "Hello, World!"
        assert await handle.status() == WorkflowStatus.COMPLETED

    async def test_an_event_reaches_a_waiting_workflow_and_a_query_sees_it(
        self, client: Client, task_queue: str
    ) -> None:
        handle = await client.start_workflow(
            "integration.approval", workflow_id=workflow_id("approval"), task_queue=task_queue
        )
        await until_status(handle, WorkflowStatus.RUNNING)
        assert await handle.query("decisions") == []
        await handle.send_event("decided", {"approved": True})
        assert await asyncio.wait_for(handle.result(), RESULT_TIMEOUT) == {"approved": True}

    async def test_a_cancelled_workflow_ends_cancelled(
        self, client: Client, task_queue: str
    ) -> None:
        handle = await client.start_workflow(
            "integration.waits-forever", workflow_id=workflow_id("cancel"), task_queue=task_queue
        )
        await until_status(handle, WorkflowStatus.RUNNING)
        await handle.cancel()
        with pytest.raises(WorkflowError):
            await asyncio.wait_for(handle.result(), RESULT_TIMEOUT)
        await until_status(handle, WorkflowStatus.CANCELLED)

    async def test_a_terminated_workflow_ends_terminated(
        self, client: Client, task_queue: str
    ) -> None:
        handle = await client.start_workflow(
            "integration.waits-forever",
            workflow_id=workflow_id("terminate"),
            task_queue=task_queue,
        )
        await until_status(handle, WorkflowStatus.RUNNING)
        await handle.terminate("integration test")
        await until_status(handle, WorkflowStatus.TERMINATED)

    async def test_a_workflow_id_in_use_is_refused(self, client: Client, task_queue: str) -> None:
        taken = workflow_id("taken")
        handle = await client.start_workflow(
            "integration.waits-forever", workflow_id=taken, task_queue=task_queue
        )
        try:
            with pytest.raises(WorkflowError) as raised:
                await client.start_workflow(
                    "integration.waits-forever", workflow_id=taken, task_queue=task_queue
                )
            assert raised.value.code == ErrorCode.WORKFLOW_ALREADY_EXISTS
        finally:
            await handle.terminate("integration test")

    async def test_an_unknown_workflow_is_not_found(self, client: Client) -> None:
        handle = await client.get_workflow(workflow_id("missing"))
        with pytest.raises(WorkflowError) as raised:
            await handle.status()
        assert raised.value.code == ErrorCode.WORKFLOW_NOT_FOUND
