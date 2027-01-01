"""A caller can name the id an update is known by."""

from __future__ import annotations

import pytest

from orcher._proto import client_pb2 as pb
from orcher.client.workflow_handle import WorkflowHandle
from tests._fake_connection import FakeConnection, client_on


def _handle(connection: FakeConnection) -> WorkflowHandle:
    return WorkflowHandle(client_on(connection), workflow_id="cart-9", run_id="r")


async def test_an_update_is_sent_under_the_id_the_caller_names() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b"3"))
    total = await _handle(connection).update("add_item", {"sku": "A-1"}, update_id="request-5f2c")
    assert total == 3
    assert connection.calls[0].update.update_id == "request-5f2c"
    assert connection.calls[0].update.update_name == "add_item"


async def test_an_update_without_an_id_leaves_the_choice_to_the_sdk() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b"null"))
    await _handle(connection).update("add_item", 1)
    assert connection.calls[0].update.update_id == ""


async def test_an_empty_update_id_is_refused_before_anything_is_sent() -> None:
    connection = FakeConnection()
    with pytest.raises(ValueError, match="update_id is empty"):
        await _handle(connection).update("add_item", 1, update_id="")
    assert connection.calls == []
