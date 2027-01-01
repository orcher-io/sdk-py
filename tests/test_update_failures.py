"""A failed update tells its caller what its handler said.

An update whose handler raised is answered as failed, with the exception's
message and its class name as the error type, as a task's failure is
reported. An update with no handler is refused.
"""

from __future__ import annotations

from orcher import WorkflowContext, workflow
from orcher.decorators import GlobalRegistry
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker
from tests.support.kernel import activation, update
from tests.support.messages import message


class OutOfStockError(Exception):
    pass


async def test_a_handler_that_raises_fails_the_update_with_its_type() -> None:
    name = "update-failures"

    @workflow(name=name)
    async def waits(ctx: WorkflowContext) -> None:
        def reserve(_ctx: WorkflowContext) -> None:
            raise OutOfStockError("no stock left")

        ctx.register_update_handler("reserve", reserve)
        await ctx.wait_for_event("never")

    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    worker._workflow_handlers[name] = GlobalRegistry.get_instance().get_workflow(name)
    request = activation(name, None, update("u1", "reserve"), update("u2", "release"))

    answer = await worker.run_activation(message(request))

    failed, refused = answer.updates
    assert failed.WhichOneof("answer") == "failed"
    assert (failed.failed.message, failed.failed.error_type) == ("no stock left", "OutOfStockError")
    assert refused.WhichOneof("answer") == "rejected"
    assert refused.rejected.error_type == ""
