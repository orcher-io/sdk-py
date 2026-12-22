"""Streams, both ways.

A running task writes to its workflow run's streams with
``ctx.stream(name).write(value)``, an exclusive actor operation to its actor
instance's. A client reads either with ``stream(name)``: live, from an
offset, following a run into the run that continues it.
"""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta
from typing import Any

import pytest

from orcher import StreamReader, StreamWriter, TaskContext, task
from orcher._proto import client_pb2, host_pb2
from orcher.actor.client import ActorInvocationClient
from orcher.actor.context import ActorContext
from orcher.actor.types import ActorKey
from orcher.client.workflow_handle import WorkflowHandle
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker
from tests.support.messages import task_message


class _Host:
    """The worker host calls a task makes: every append is kept, and the
    engine asks to cancel once ``cancel_after`` chunks are in."""

    def __init__(self, cancel_after: int | None = None) -> None:
        self.appends: list[host_pb2.StreamAppend] = []
        self.outcomes: list[host_pb2.TaskOutcome] = []
        self.cancel_after = cancel_after
        self.offsets: dict[str, int] = {}

    def heartbeat(self, heartbeat: bytes) -> bytes:
        return b""

    async def task_cancelled(self, token: bytes) -> bool:
        await asyncio.Event().wait()
        return False

    async def complete_task(self, outcome: bytes) -> None:
        self.outcomes.append(host_pb2.TaskOutcome.FromString(outcome))

    async def append_stream(self, append: bytes) -> bytes:
        message = host_pb2.StreamAppend.FromString(append)
        self.appends.append(message)
        offsets = []
        for chunk in message.chunks:
            offsets.append(self.offsets.get(chunk.stream, 0))
            self.offsets[chunk.stream] = offsets[-1] + 1
        cancel = self.cancel_after is not None and len(self.appends) >= self.cancel_after
        return host_pb2.StreamAppended(offsets=offsets, cancel_requested=cancel).SerializeToString()


written: list[int] = []
cancelled: list[bool] = []


@task(name="stream-tokens")
async def stream_tokens(ctx: TaskContext, prompt: str) -> str:
    for token in ["Hel", "lo"]:
        written.append(await ctx.stream("tokens").write(token))
    written.append(await ctx.stream().write({"done": True}))
    cancelled.append(ctx.cancellation_token.is_cancelled)
    return "Hello"


async def _run(host: _Host) -> host_pb2.TaskOutcome:
    name = stream_tokens.__orcher_task__.name
    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    worker._host = host
    worker._task_handlers[name] = stream_tokens.__orcher_task__
    await worker._handle_task(
        task_message(
            {
                "task_id": f"{name}_0",
                "task_type": name,
                "token": list(b"tok"),
                "input": list(json.dumps({"prompt": "hi"}).encode()),
            }
        )
    )
    (outcome,) = host.outcomes
    return outcome


async def test_a_task_writes_its_runs_streams_as_json_chunks() -> None:
    written.clear()
    host = _Host()
    outcome = await _run(host)
    assert outcome.WhichOneof("result") == "value"
    assert written == [0, 1, 0]
    assert [a.task_token for a in host.appends] == [b"tok"] * 3
    chunks = [(c.stream, json.loads(c.data.data)) for a in host.appends for c in a.chunks]
    assert chunks == [("tokens", "Hel"), ("tokens", "lo"), ("default", {"done": True})]
    assert host.appends[0].chunks[0].data.metadata["encoding"] == b"json"


async def test_a_cancel_the_engine_asks_for_with_a_write_reaches_the_task() -> None:
    cancelled.clear()
    await _run(_Host(cancel_after=2))
    assert cancelled == [True]


async def test_an_exclusive_actor_operation_writes_as_itself() -> None:
    host = _Host()
    ctx = ActorContext(
        ActorKey(actor_name="Conversation", key="chat-1"),
        None,  # type: ignore[arg-type]
        "exec-1",
        operation_id="op-1",
        stream_append=host.append_stream,
    )
    assert await ctx.stream("tokens").write("Hi") == 0
    (append,) = host.appends
    assert append.WhichOneof("writer") == "actor_operation"
    assert (append.actor_operation.operation_id, append.actor_operation.execution_id) == (
        "op-1",
        "exec-1",
    )


def test_a_context_no_worker_runs_has_no_streams() -> None:
    with pytest.raises(RuntimeError):
        TaskContext(info=None).stream("tokens")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        StreamWriter(" ", _Host().append_stream, {})


def _chunks(
    first: int, values: list[Any], *, closed: bool = False, run_id: str = "", successor: str = ""
) -> client_pb2.StreamChunks:
    return client_pb2.StreamChunks(
        chunks=[
            client_pb2.StreamChunkRead(
                offset=first + i, data=json.dumps(v).encode(), attempt=1, task_id="t"
            )
            for i, v in enumerate(values)
        ],
        next_offset=first + len(values),
        closed=closed,
        run_id=run_id,
        successor_run_id=successor,
    )


class _Engine:
    """Answers each read with the next of ``answers``, keeping the reads."""

    def __init__(self, answers: list[client_pb2.StreamChunks]) -> None:
        self.answers = answers
        self.reads: list[client_pb2.ReadStream] = []

    async def read_stream(self, read: client_pb2.ReadStream) -> client_pb2.StreamChunks:
        self.reads.append(read)
        return self.answers.pop(0)


async def test_a_run_stream_is_read_live_and_into_the_run_that_continues_it() -> None:
    engine = _Engine(
        [
            _chunks(0, ["Hel"], run_id="run-1"),
            _chunks(1, [], run_id="run-1"),  # the wait ran out
            _chunks(1, ["lo"], closed=True, run_id="run-1"),
            _chunks(2, [], closed=True, run_id="run-1", successor="run-2"),
            _chunks(0, ["!"], closed=True, run_id="run-2"),
            _chunks(1, [], closed=True, run_id="run-2"),
        ]
    )
    handle: WorkflowHandle[Any] = WorkflowHandle(engine, workflow_id="chat-1")  # type: ignore[arg-type]
    reader = handle.stream("tokens", wait=timedelta(hours=1))
    got = [(c.run_id, c.offset, c.value) async for c in reader]
    assert got == [("run-1", 0, "Hel"), ("run-1", 1, "lo"), ("run-2", 0, "!")]
    assert reader.closed
    assert [(r.workflow.run_id, r.offset) for r in engine.reads] == [
        ("", 0),
        ("", 1),
        ("", 1),
        ("", 2),
        ("run-2", 0),
        ("run-2", 1),
    ]
    assert {r.stream for r in engine.reads} == {"tokens"}
    assert engine.reads[0].wait.ToTimedelta() == timedelta(minutes=5)


async def test_a_reader_resumes_from_an_offset_and_can_stay_on_its_run() -> None:
    engine = _Engine([_chunks(7, ["x"], closed=True), _chunks(8, [], closed=True, successor="r2")])
    handle: WorkflowHandle[Any] = WorkflowHandle(engine, workflow_id="chat-1", run_id="r1")  # type: ignore[arg-type]
    reader = handle.stream(offset=7, follow_runs=False)
    assert [c.offset async for c in reader] == [7]
    assert reader.next_offset == 8
    assert engine.reads[0].workflow.run_id == "r1"
    assert engine.reads[0].stream == "default"


async def test_an_actor_stream_is_read_whole_or_for_one_operation() -> None:
    engine = _Engine(
        [_chunks(0, ["a"]), _chunks(0, ["b"], closed=True), _chunks(1, [], closed=True)]
    )
    actor = ActorInvocationClient(engine, "Conversation", "chat-1")
    whole = actor.stream("tokens")
    assert [c.value for c in await whole.read()] == ["a"]
    turn = actor.stream("tokens", operation_id="op-2")
    assert [c.value async for c in turn] == ["b"]
    refs = [(r.actor.actor_name, r.actor.key, r.actor.operation_id) for r in engine.reads]
    assert refs == [("Conversation", "chat-1", ""), ("Conversation", "chat-1", "op-2")] + [
        ("Conversation", "chat-1", "op-2")
    ]


def test_a_reader_needs_a_name_and_an_offset_of_0_or_more() -> None:
    engine = _Engine([])
    handle: WorkflowHandle[Any] = WorkflowHandle(engine, workflow_id="chat-1")  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        handle.stream(" ")
    with pytest.raises(ValueError):
        handle.stream(offset=-1)
    assert isinstance(handle.stream(), StreamReader)
