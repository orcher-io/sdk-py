"""Invoking actor operations through the public client API.

``Client.actor`` gives the client for one actor instance. An operation invoked
without input is sent no payload, so the worker calls it with no argument, as
the TypeScript SDK's ``invokeActor`` does; JSON null used to be sent instead,
which arrived as a positional ``None``.
"""

from __future__ import annotations

import pytest

from orcher import ActorContext, ActorInvocationClient, actor, operation
from orcher._proto import client_pb2 as pb
from orcher.decorators import GlobalRegistry
from tests._fake_connection import FakeConnection, client_on


@pytest.fixture(autouse=True)
def reset_registry() -> None:
    GlobalRegistry.reset()


def test_an_actor_is_named_by_its_registered_name() -> None:
    cart = client_on(FakeConnection()).actor("ShoppingCart", "user-1")
    assert isinstance(cart, ActorInvocationClient)
    assert (cart.actor_name, cart.key) == ("ShoppingCart", "user-1")


def test_an_actor_class_is_named_by_the_name_it_registered() -> None:
    @actor(name="ShoppingCart")
    class Cart:
        @operation()
        async def total(self, ctx: ActorContext) -> int:
            return 0

    cart = client_on(FakeConnection()).actor(Cart, "user-1")
    assert cart.actor_name == "ShoppingCart"


def test_a_class_that_is_not_an_actor_is_refused() -> None:
    class NotAnActor:
        pass

    with pytest.raises(ValueError, match="NotAnActor is not an actor"):
        client_on(FakeConnection()).actor(NotAnActor, "user-1")


async def test_an_operation_invoked_without_input_is_sent_no_payload() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b"3"))
    cart = client_on(connection).actor("ShoppingCart", "user-1")

    assert await cart.invoke("total") == 3
    invoke = connection.calls[0].invoke_actor
    assert (invoke.actor_name, invoke.key, invoke.operation) == ("ShoppingCart", "user-1", "total")
    assert invoke.payload == b""


async def test_none_is_sent_as_an_argument_of_its_own() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b"null"))
    await client_on(connection).actor("Cart", "k").invoke("set_coupon", None)
    assert connection.calls[0].invoke_actor.payload == b"null"


async def test_input_is_sent_as_its_json_encoding() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b"null"))
    await client_on(connection).actor("Cart", "k").invoke("add_item", {"sku": "a", "qty": 2})
    assert connection.calls[0].invoke_actor.payload == b'{"sku": "a", "qty": 2}'


async def test_an_operation_that_answers_nothing_returns_none() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b""))
    assert await client_on(connection).actor("Cart", "k").invoke("clear") is None
