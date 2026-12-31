"""How the worker takes work from the engine: the worker stream by default,
or polling."""

from __future__ import annotations

import pytest

from orcher.worker import Transport
from orcher.worker.builder import WorkerBuilder
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker


def _config(**options: object) -> WorkerConfig:
    return WorkerConfig(server_url="http://localhost:50051", task_queue="q", **options)  # type: ignore[arg-type]


def test_the_worker_uses_the_stream_by_default() -> None:
    assert _config().transport == "stream"
    assert Worker(_config())._host_config()["transport"] == "stream"


def test_the_host_is_given_the_transport() -> None:
    transport: Transport = "poll"
    assert Worker(_config(transport=transport))._host_config()["transport"] == "poll"


def test_the_builder_sets_the_transport() -> None:
    config = (
        WorkerBuilder()
        .server_url("http://localhost:50051")
        .task_queue("q")
        .transport("poll")
        .build()
        .config
    )
    assert config.transport == "poll"


def test_a_transport_it_does_not_know_is_refused() -> None:
    with pytest.raises(ValueError, match="transport must be"):
        _config(transport="grpc")
    with pytest.raises(ValueError, match="transport must be"):
        WorkerBuilder().transport("grpc")  # type: ignore[arg-type]
