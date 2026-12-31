"""The client names the Python SDK shares with the other SDKs, and the
deprecated names they replace, which keep working with a warning."""

from __future__ import annotations

from datetime import timedelta

import pytest

from orcher import Namespace
from orcher._proto import client_pb2 as pb
from tests._fake_connection import FakeConnection, client_on, done


async def test_a_handle_is_had_by_id_and_for_one_run() -> None:
    connection = FakeConnection(
        pb.ClientAnswer(status=pb.WORKFLOW_STATUS_RUNNING),
        pb.ClientAnswer(status=pb.WORKFLOW_STATUS_RUNNING),
    )
    client = client_on(connection)
    latest = client.get_workflow_handle("order-7")
    one_run = latest.for_run("run-1")
    await latest.status()
    await one_run.status()
    refs = [
        (c.get_status.workflow.workflow_id, c.get_status.workflow.run_id) for c in connection.calls
    ]
    assert refs == [("order-7", ""), ("order-7", "run-1")]
    assert (one_run.workflow_id, one_run.run_id) == ("order-7", "run-1")


async def test_get_workflow_still_works_with_a_warning() -> None:
    client = client_on(FakeConnection())
    with pytest.warns(DeprecationWarning, match="get_workflow_handle"):
        handle = await client.get_workflow("order-7", "run-1")
    assert (handle.workflow_id, handle.run_id) == ("order-7", "run-1")


async def test_a_result_waits_as_long_as_its_timedelta() -> None:
    connection = FakeConnection(pb.ClientAnswer(result=pb.WorkflowResult(value=b"5")))
    handle = client_on(connection).get_workflow_handle("order-7")
    assert await handle.result(timeout=timedelta(seconds=90)) == 5
    assert connection.calls[0].wait_for_result.wait.ToTimedelta() == timedelta(seconds=90)


async def test_a_result_timeout_in_seconds_still_works_with_a_warning() -> None:
    connection = FakeConnection(pb.ClientAnswer(result=pb.WorkflowResult(value=b"5")))
    handle = client_on(connection).get_workflow_handle("order-7")
    with pytest.warns(DeprecationWarning, match="timedelta"):
        assert await handle.result(timeout=2.5) == 5
    assert connection.calls[0].wait_for_result.wait.ToTimedelta() == timedelta(seconds=2.5)


async def test_invoke_actor_encodes_the_input_and_decodes_the_result() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b'{"total": 3}'))
    result = await client_on(connection).invoke_actor(
        "Cart", "user-1", "add", {"sku": "a"}, timeout=timedelta(seconds=5)
    )
    assert result == {"total": 3}
    invoke = connection.calls[0].invoke_actor
    assert (invoke.actor_name, invoke.key, invoke.operation) == ("Cart", "user-1", "add")
    assert invoke.payload == b'{"sku": "a"}'
    assert invoke.operation_timeout.ToTimedelta() == timedelta(seconds=5)


async def test_invoke_actor_operation_still_works_with_a_warning() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b"7"))
    with pytest.warns(DeprecationWarning, match="invoke_actor"):
        result = await client_on(connection).invoke_actor_operation(
            actor_name="Cart", key="k", operation="total", payload=b"{}"
        )
    assert result == b"7"


async def test_an_actor_timeout_is_a_timedelta() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b"7"))
    await (
        client_on(connection)
        .actor("Cart", "k")
        .invoke("total", timeout=timedelta(milliseconds=1500))
    )
    timeout = connection.calls[0].invoke_actor.operation_timeout.ToTimedelta()
    assert timeout == timedelta(milliseconds=1500)


async def test_an_actor_timeout_in_milliseconds_is_refused() -> None:
    connection = FakeConnection(pb.ClientAnswer(value=b"7"))
    with pytest.raises(TypeError):
        await client_on(connection).actor("Cart", "k").invoke("total", timeout_ms=1500)  # type: ignore[call-arg]


def _namespace(name: str = "orders") -> pb.Namespace:
    return pb.Namespace(
        name=name, status="active", description="d", owner_email="o", retention_period_days=7
    )


async def test_namespaces_are_created_read_and_listed() -> None:
    connection = FakeConnection(
        pb.ClientAnswer(namespace=_namespace()),
        pb.ClientAnswer(namespace=_namespace()),
        pb.ClientAnswer(namespaces=pb.NamespacePage(namespaces=[_namespace(), _namespace("b")])),
    )
    client = client_on(connection)
    created = await client.create_namespace("orders", 7, description="d", owner_email="o")
    assert created == Namespace(
        name="orders", status="active", description="d", owner_email="o", retention_days=7
    )
    assert (await client.get_namespace("orders")).name == "orders"
    assert [n.name for n in await client.list_namespaces()] == ["orders", "b"]

    create = connection.calls[0].create_namespace
    assert (create.name, create.retention_days, create.description) == ("orders", 7, "d")
    assert connection.calls[1].get_namespace.name == "orders"
    assert connection.calls[2].list_namespaces.page_size == 100


async def test_namespaces_are_updated_deprecated_and_deleted() -> None:
    connection = FakeConnection(pb.ClientAnswer(namespace=_namespace()), done(), done())
    client = client_on(connection)
    await client.update_namespace("orders", description="new")
    await client.deprecate_namespace("orders")
    await client.delete_namespace("orders")

    update = connection.calls[0].update_namespace
    assert (update.name, update.description) == ("orders", "new")
    assert not update.HasField("retention_days")
    assert connection.calls[1].deprecate_namespace.name == "orders"
    assert connection.calls[2].delete_namespace.name == "orders"


async def test_a_namespace_retention_of_0_follows_the_engine() -> None:
    connection = FakeConnection(
        pb.ClientAnswer(namespace=_namespace()), pb.ClientAnswer(namespace=_namespace())
    )
    client = client_on(connection)
    await client.create_namespace("orders")
    await client.update_namespace("orders", retention_days=0)

    assert not connection.calls[0].create_namespace.HasField("retention_days")
    update = connection.calls[1].update_namespace
    assert update.HasField("retention_days") and update.retention_days == 0


async def test_a_namespace_retention_must_not_be_negative() -> None:
    client = client_on(FakeConnection())
    with pytest.raises(ValueError):
        await client.create_namespace("orders", -1)
    with pytest.raises(ValueError):
        await client.update_namespace("orders", retention_days=-1)


def test_statuses_from_sdk_core_0_29() -> None:
    """A reset run reads as reset and terminal, a run not yet started as
    pending, and a status this version does not know as unknown, never as
    running."""
    from orcher._proto import client_pb2 as pb
    from orcher.client import _protocol
    from orcher.types import WorkflowStatus

    assert _protocol.status(pb.WORKFLOW_STATUS_RESET) is WorkflowStatus.RESET
    assert WorkflowStatus.RESET.is_terminal()
    pending = _protocol.status(pb.WORKFLOW_STATUS_PENDING)
    assert pending is WorkflowStatus.PENDING
    assert not pending.is_terminal() and not pending.is_running()
    unknown = _protocol.status(999)
    assert unknown is WorkflowStatus.UNKNOWN
    assert not unknown.is_terminal() and not unknown.is_running()
    for status in WorkflowStatus:
        assert _protocol.status(_protocol.status_value(status)) is status
