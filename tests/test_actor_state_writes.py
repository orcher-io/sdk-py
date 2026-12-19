"""An actor operation's state writes name the operation making them.

The engine owning an actor instance accepts a write naming an operation only
from the operation it is running there. So when the instance moves to another
engine while an operation runs, that operation's writes are refused by the new
owner instead of racing the operation it admitted next.
"""

from __future__ import annotations

from typing import Any

import pytest

from orcher.actor.context import ActorContext
from orcher.decorators.actor import actor, operation
from orcher.decorators.registry import GlobalRegistry
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker

ACTOR = "state_writes_name_their_operation"
OPERATION_ID = "engine-a.4b8a1f0e-7d1c-4c55-9b53-1f6b0b1f2c3d"


class StateHost:
    """The host's state calls, keeping what each write was handed."""

    def __init__(self) -> None:
        self.writes: list[tuple[str, dict[str, Any]]] = []

    async def actor_set_state(self, **call: Any) -> None:
        self.writes.append(("set", call))

    async def actor_delete_state(self, **call: Any) -> bool:
        self.writes.append(("delete", call))
        return True


@pytest.mark.asyncio
async def test_an_operations_state_writes_name_the_operation() -> None:
    host = StateHost()
    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    worker._host = host

    # Registered here, not at import: other tests clear the global registry.
    @actor(name=ACTOR)
    class Ledger:
        @operation()
        async def post(self, ctx: ActorContext, amount: int) -> bool:
            await ctx.state.set("balance", amount)
            await ctx.state.delete("balance")
            return True

    worker._actor_handlers[ACTOR] = GlobalRegistry.get_instance().get_actor(ACTOR)

    result = await worker._execute_actor_operation(
        {
            "operation_id": OPERATION_ID,
            "actor_name": ACTOR,
            "key": "account-1",
            "operation": "post",
            "payload": b'{"amount": 10}',
            "mode": "exclusive",
            "execution_id": "exec-1",
        }
    )

    assert result is True
    assert [(kind, call["operation_id"]) for kind, call in host.writes] == [
        ("set", OPERATION_ID),
        ("delete", OPERATION_ID),
    ]
