"""Each finished closure's result is handed to the worker host at once.

A closure's result reached the engine only with the activation's answer, so a
worker that died later in the activation ran every finished closure again
(sdk-core#190). The worker now hands the host the calls made so far as each
closure finishes; the host sends the new results on to the engine.
"""

from __future__ import annotations

from typing import Any

from orcher import WorkflowContext, workflow
from orcher._proto import kernel_pb2
from orcher.decorators import GlobalRegistry
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker
from tests.support.kernel import activation
from tests.support.messages import message


async def two_closures(ctx: WorkflowContext) -> object:
    first = await ctx.execute("first", lambda: 1)
    second = await ctx.execute("second", lambda: 2)
    return first + second


def a_worker() -> Worker:
    # Registered here, not at import: other tests reset the registry.
    registry = GlobalRegistry.get_instance()
    if registry.get_workflow("closures-ahead") is None:
        workflow(name="closures-ahead")(two_closures)
    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    worker._workflow_handlers["closures-ahead"] = registry.get_workflow("closures-ahead")
    return worker


class RecordingHost:
    """A worker host that keeps every handover."""

    def __init__(self) -> None:
        self.handed: list[kernel_pb2.RunActivationResult] = []

    def checkpoint_activation(self, progress: bytes) -> None:
        handed = kernel_pb2.RunActivationResult()
        handed.ParseFromString(progress)
        self.handed.append(handed)


def values(answer: kernel_pb2.RunActivationResult) -> list[tuple[int, bytes]]:
    return [
        (c.seq, c.record_value.outcome.value.data)
        for c in answer.commands.commands
        if c.WhichOneof("what") == "record_value"
    ]


async def test_each_finished_closure_is_handed_over_with_the_calls_before_it() -> None:
    worker = a_worker()
    host = RecordingHost()

    answer = await worker.run_activation(message(activation("closures-ahead")), host=host)

    assert [values(h) for h in host.handed] == [
        [(1, b"1")],
        [(1, b"1"), (2, b"2")],
    ]
    assert all(h.activation_id == answer.activation_id for h in host.handed)
    # The answer still carries every call.
    assert values(answer) == [(1, b"1"), (2, b"2")]


async def test_a_host_that_refuses_the_handover_changes_nothing() -> None:
    class Refusing:
        def checkpoint_activation(self, progress: bytes) -> Any:
            raise RuntimeError("no activation with this id is held")

    worker = a_worker()

    answer = await worker.run_activation(message(activation("closures-ahead")), host=Refusing())

    assert answer.WhichOneof("outcome") == "commands"
    assert values(answer) == [(1, b"1"), (2, b"2")]
