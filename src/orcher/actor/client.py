"""Actor invocation client.

Provides ActorInvocationClient for invoking actor operations from
workflows or external code.
"""

from __future__ import annotations

import asyncio
import json
import logging
import warnings
from datetime import timedelta
from typing import Any

from orcher._proto import client_pb2
from orcher.stream import DEFAULT_STREAM, StreamReader

logger = logging.getLogger(__name__)

# Sends not finished yet, held so they are not garbage-collected mid-way.
_sends_in_flight: set[asyncio.Future[Any]] = set()


class _NoInput:
    """The input of an operation invoked without one."""

    def __repr__(self) -> str:
        return "NO_INPUT"


# An operation invoked without input is sent no payload, so the worker calls it
# with no argument; ``None`` is sent as JSON null, an argument of its own.
NO_INPUT: Any = _NoInput()

__all__ = ["ActorInvocationClient"]


class ActorInvocationClient:
    """Client for invoking actor operations.

    Sends operation requests to an actor through anything that invokes
    actor operations, normally a connected :class:`~orcher.Client`, and
    receives their results. Get one from :meth:`orcher.Client.actor`.

    Example::

        async with Client(ClientConfig(server_url="http://localhost:50051")) as orcher:
            cart = orcher.actor("ShoppingCart", "user-123")
            items = await cart.invoke("get_items")
            await cart.invoke("add_item", {"name": "Widget", "price": 9.99})
    """

    def __init__(
        self,
        bridge: Any,
        actor_name: str,
        key: str,
    ) -> None:
        self._bridge = bridge
        self._actor_name = actor_name
        self._key = key

    @property
    def actor_name(self) -> str:
        return self._actor_name

    @property
    def key(self) -> str:
        return self._key

    def stream(
        self,
        name: str = DEFAULT_STREAM,
        *,
        operation_id: str | None = None,
        offset: int = 0,
        wait: timedelta = timedelta(seconds=60),
    ) -> StreamReader:
        """Read a stream this actor instance's operations write, live, from
        ``offset``.

        Iterate the reader for its chunks. Across every operation, it never
        ends, so a chat UI can follow a conversation turn after turn; with
        ``operation_id``, it reads only the chunks that operation wrote and
        ends once it has finished.

        Example:
            >>> async for chunk in orcher.actor("Conversation", chat_id).stream("tokens"):
            ...     print(chunk.value, end="", flush=True)
        """
        if self._bridge is None or not hasattr(self._bridge, "read_stream"):
            raise RuntimeError("this actor client is not attached to a connected client")
        return StreamReader(
            self._bridge.read_stream,
            {
                "actor": client_pb2.ActorRef(
                    actor_name=self._actor_name, key=self._key, operation_id=operation_id or ""
                )
            },
            name,
            offset,
            wait,
            follow_runs=False,
        )

    async def invoke(
        self,
        operation: str,
        input_data: Any = NO_INPUT,
        *,
        timeout: timedelta | None = None,
        timeout_ms: int | None = None,
    ) -> Any:
        """Invoke an actor operation and wait for the result.

        Args:
            operation: Operation name to invoke.
            input_data: The operation's argument, JSON-serialized. A dict is
                spread as keyword arguments; anything else is passed as one
                argument. Left out, the operation is called with no argument;
                ``None`` is passed as an argument of ``None``.
            timeout: How long to wait for the result (default: 30 seconds).
            timeout_ms: Deprecated since 0.6.0: pass ``timeout`` as a
                ``timedelta``.

        Returns:
            The operation result (JSON-deserialized), or None if nothing that
            invokes actor operations is attached; that case is logged as a
            warning.
        """
        # No payload when there is no input, as the TypeScript SDK sends: the
        # worker then calls the operation with no argument. JSON null would
        # arrive as a positional None.
        return await self._invoke(operation, input_data, _timeout_ms(timeout, timeout_ms))

    async def _invoke(self, operation: str, input_data: Any, timeout_ms: int | None) -> Any:
        payload = b"" if input_data is NO_INPUT else json.dumps(input_data).encode("utf-8")

        # The client's own method, or a bridge's (the native one).
        invoke = getattr(self._bridge, "_invoke_actor_bytes", None) or getattr(
            self._bridge, "invoke_actor_operation", None
        )
        if self._bridge is not None and invoke is not None:
            result_bytes = await invoke(
                actor_name=self._actor_name,
                key=self._key,
                operation=operation,
                payload=payload,
                timeout_ms=timeout_ms,
            )
            # An operation that returned nothing may answer with no bytes.
            if result_bytes:
                return json.loads(result_bytes)
            return None

        # Without a native bridge the call cannot reach the server.
        logger.warning(
            f"Native bridge not available for actor invocation: "
            f"{self._actor_name}.{operation}(key={self._key})"
        )
        return None

    async def send(
        self,
        operation: str,
        input_data: Any = NO_INPUT,
        *,
        timeout: timedelta | None = None,
        timeout_ms: int | None = None,
    ) -> None:
        """Invoke an operation without waiting for its result.

        The operation is invoked as :meth:`invoke` does, in a task of its own
        that nothing waits for; a failure is logged.

        Args:
            operation: Operation name to invoke.
            input_data: The operation's argument, as for :meth:`invoke`.
            timeout: How long the operation may take, as for :meth:`invoke`.
            timeout_ms: Deprecated since 0.6.0: pass ``timeout``.
        """
        timeout_ms = _timeout_ms(timeout, timeout_ms)
        # The operation is invoked as invoke() does, in a task of its own that
        # nothing waits for; a failure is logged.
        sending = asyncio.ensure_future(self._invoke(operation, input_data, timeout_ms))
        _sends_in_flight.add(sending)
        sending.add_done_callback(self._sent)

    def _sent(self, sending: asyncio.Future[Any]) -> None:
        _sends_in_flight.discard(sending)
        if not sending.cancelled() and sending.exception() is not None:
            logger.warning(
                "Actor send failed: %s(key=%s): %s",
                self._actor_name,
                self._key,
                sending.exception(),
            )


def _timeout_ms(timeout: timedelta | None, timeout_ms: int | None) -> int | None:
    """The limit in milliseconds, from ``timeout`` or the deprecated
    ``timeout_ms``."""
    if timeout_ms is not None:
        if timeout is not None:
            raise TypeError("pass timeout or timeout_ms, not both")
        warnings.warn(
            "timeout_ms is deprecated: pass timeout as a timedelta, "
            "e.g. timeout=timedelta(seconds=30)",
            DeprecationWarning,
            stacklevel=3,
        )
        return timeout_ms
    if timeout is None:
        return None
    if not isinstance(timeout, timedelta):
        raise TypeError("timeout takes a timedelta")
    return max(1, round(timeout.total_seconds() * 1000))
