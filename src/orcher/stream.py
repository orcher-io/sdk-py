"""Streams: what a running task or actor operation writes as it goes, such as
a model's tokens or progress, for clients to read live.

A task writes to its workflow run's streams, an exclusive actor operation to
its actor instance's. A client reads either with ``stream(name)`` on a
workflow handle or an actor client, from any offset, and can resume after a
disconnect from the last offset it saw. A stream is created by its first
chunk.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from orcher._proto import client_pb2, host_pb2, kernel_pb2

__all__ = ["DEFAULT_STREAM", "StreamChunk", "StreamReader", "StreamWriter"]

DEFAULT_STREAM = "default"
"""The stream a ``stream()`` call without a name writes or reads."""

# The longest a read waits for a new chunk, as the engine allows.
_MAX_WAIT = timedelta(seconds=300)


class StreamWriter:
    """Writes to one stream. Get one from ``ctx.stream(name)``.

    Example:
        >>> async for token in model.stream(prompt):
        ...     await ctx.stream("tokens").write(token)
    """

    __slots__ = ("_append", "_name", "_on_cancel", "_writer")

    def __init__(
        self,
        name: str,
        append: Callable[[bytes], Awaitable[bytes]],
        writer: dict[str, Any],
        on_cancel: Callable[[], None] | None = None,
    ) -> None:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("a stream needs a name")
        self._name = name
        self._append = append
        self._writer = writer
        self._on_cancel = on_cancel

    @property
    def name(self) -> str:
        """The stream's name."""
        return self._name

    async def write(self, value: Any) -> int:
        """Append ``value``, JSON-encoded, and return its offset in the stream.

        Each call is stored once: the worker resends a write that did not get
        through, and a retried attempt's chunks are kept apart by attempt.
        """
        try:
            data = json.dumps(value).encode("utf-8")
        except (TypeError, ValueError) as error:
            raise TypeError(f"a stream chunk must be JSON-serializable: {error}") from None
        append = host_pb2.StreamAppend(
            chunks=[
                host_pb2.StreamChunk(
                    stream=self._name,
                    data=kernel_pb2.Payload(data=data, metadata={"encoding": b"json"}),
                )
            ],
            **self._writer,
        )
        answer = host_pb2.StreamAppended.FromString(await self._append(append.SerializeToString()))
        if answer.cancel_requested and self._on_cancel is not None:
            self._on_cancel()
        return int(answer.offsets[0])

    def __repr__(self) -> str:
        return f"StreamWriter({self._name!r})"


@dataclass(frozen=True)
class StreamChunk:
    """One chunk a client read from a stream."""

    offset: int
    """Where the chunk is in its stream, from 0."""
    data: bytes
    """The chunk as written: the JSON encoding of what was written."""
    attempt: int
    """The attempt of the task or operation that wrote it."""
    task_id: str
    """The task that wrote it; empty for an actor operation."""
    operation_id: str
    """The actor operation that wrote it; empty for a task."""
    written_at: datetime | None
    """When the engine stored it."""
    run_id: str
    """The workflow run whose stream it is; empty for an actor's."""

    @property
    def value(self) -> Any:
        """The value written, decoded from its JSON."""
        return json.loads(self.data) if self.data else None


class StreamReader:
    """Reads one stream, as an async iterator of :class:`StreamChunk`.

    Get one from ``handle.stream(name)`` or ``client.actor(...).stream(name)``.
    It waits for new chunks as they are written and ends once the stream is
    closed: a run's stream when its run has ended (following it into the
    run that continues it), an actor operation's when that operation has
    finished. A whole actor instance's stream never closes.

    ``next_offset`` is where it reads next: keep it to resume later.

    Example:
        >>> async for chunk in handle.stream("tokens"):
        ...     print(chunk.value, end="", flush=True)
    """

    def __init__(
        self,
        read: Callable[[client_pb2.ReadStream], Awaitable[client_pb2.StreamChunks]],
        owner: dict[str, Any],
        name: str,
        offset: int,
        wait: timedelta,
        follow_runs: bool,
    ) -> None:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("a stream needs a name")
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise ValueError(f"an offset is a whole number of 0 or more, got {offset!r}")
        self._read = read
        self._owner = owner
        self._name = name
        self.next_offset = offset
        self._wait = min(wait, _MAX_WAIT)
        self._follow_runs = follow_runs
        self.first_available_offset = 0
        self._closed = False

    @property
    def closed(self) -> bool:
        """The stream has ended and every chunk was read."""
        return self._closed

    async def read(self, max_chunks: int = 0) -> list[StreamChunk]:
        """Read the chunks from ``next_offset`` on, waiting for the first if
        none is there yet, and move ``next_offset`` past them. An empty list
        once the stream is closed. ``max_chunks`` 0 takes the engine's
        default."""
        while not self._closed:
            wait = client_pb2.ReadStream(
                stream=self._name,
                offset=self.next_offset,
                max_chunks=max_chunks,
                **self._owner,
            )
            wait.wait.FromTimedelta(self._wait)
            answer = await self._read(wait)
            self.first_available_offset = int(answer.first_available_offset)
            chunks = [_chunk(c, answer.run_id) for c in answer.chunks]
            self.next_offset = int(answer.next_offset)
            if chunks:
                return chunks
            if not answer.closed:
                continue
            # Ended with every chunk read: go on with the run that continues
            # this one, if any.
            successor = answer.successor_run_id
            if self._follow_runs and successor and "workflow" in self._owner:
                workflow_id = self._owner["workflow"].workflow_id
                self._owner = {
                    "workflow": client_pb2.WorkflowRef(workflow_id=workflow_id, run_id=successor)
                }
                self.next_offset = 0
            else:
                self._closed = True
        return []

    def __aiter__(self) -> AsyncIterator[StreamChunk]:
        return self._chunks()

    async def _chunks(self) -> AsyncIterator[StreamChunk]:
        while True:
            chunks = await self.read()
            if not chunks:
                return
            for chunk in chunks:
                yield chunk


def _chunk(read: client_pb2.StreamChunkRead, run_id: str) -> StreamChunk:
    return StreamChunk(
        offset=int(read.offset),
        data=bytes(read.data),
        attempt=int(read.attempt),
        task_id=read.task_id,
        operation_id=read.operation_id,
        written_at=read.written_at.ToDatetime(tzinfo=UTC) if read.HasField("written_at") else None,
        run_id=run_id,
    )
