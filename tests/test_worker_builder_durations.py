"""Every duration option on the worker builder takes a ``timedelta``.

A bare number has no unit, so 30 could mean seconds or milliseconds: a silent
factor of 1000. The builder refuses one, naming ``timedelta``."""

from datetime import timedelta

import pytest

from orcher.worker.builder import WorkerBuilder
from orcher.worker.config import WorkerConfig


def test_the_builder_takes_timedeltas() -> None:
    # The poll intervals and the force shutdown timeout are deprecated and
    # ignored, and say so.
    with pytest.warns(DeprecationWarning, match="no effect"):
        builder = (
            WorkerBuilder()
            .workflow_poll_interval(timedelta(milliseconds=250))
            .task_poll_interval(timedelta(milliseconds=500))
            .shutdown_grace_time(timedelta(seconds=45))
            .force_shutdown_timeout(timedelta(seconds=90))
        )

    assert builder._workflow_poll_interval == timedelta(milliseconds=250)
    assert builder._task_poll_interval == timedelta(milliseconds=500)
    assert builder._shutdown_grace_time == timedelta(seconds=45)
    assert builder._force_shutdown_timeout == timedelta(seconds=90)


@pytest.mark.parametrize("value", [30, 30.0, "30s", None])
def test_a_bare_number_is_refused_and_the_error_names_timedelta(value: object) -> None:
    with pytest.raises(TypeError, match="timedelta"):
        WorkerBuilder().shutdown_grace_time(value)  # type: ignore[arg-type]


def test_a_bool_is_not_taken_as_a_duration() -> None:
    with pytest.raises(TypeError, match="timedelta"):
        WorkerBuilder().shutdown_grace_time(True)  # type: ignore[arg-type]


def test_a_negative_duration_is_refused() -> None:
    with pytest.raises(ValueError, match="shutdown_grace_time"):
        WorkerConfig(
            server_url="http://localhost:50051",
            task_queue="q",
            shutdown_grace_time=timedelta(seconds=-1),
        )


def test_a_config_refuses_a_bare_number() -> None:
    with pytest.raises(TypeError, match="timedelta"):
        WorkerConfig(server_url="http://localhost:50051", task_queue="q", shutdown_grace_time=30)  # type: ignore[arg-type]


def test_binary_checksum_says_it_has_no_effect_and_names_version_id() -> None:
    # Nothing sends the checksum to the engine; version_id is what binds an
    # execution to its code, and the warning says to use it.
    with pytest.warns(DeprecationWarning, match="binary_checksum.*version_id"):
        WorkerBuilder().binary_checksum("abc123")


def test_a_config_with_a_binary_checksum_says_it_has_no_effect() -> None:
    with pytest.warns(DeprecationWarning, match="binary_checksum"):
        WorkerConfig(server_url="http://localhost:50051", task_queue="q", binary_checksum="abc")


def test_the_exported_configs_refuse_numbers() -> None:
    from orcher.actor import ActorStateClientConfig
    from orcher.worker import ExecutorConfig, PollerConfig, TaskTask

    with pytest.raises(TypeError, match="timeout takes a timedelta"):
        ActorStateClientConfig(timeout=10.0)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="cache_ttl takes a timedelta"):
        ActorStateClientConfig(cache_ttl=60)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="poll_interval takes a timedelta"):
        PollerConfig(task_queue="q", namespace="n", identity="i", poll_interval=1000)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="default_timeout takes a timedelta"):
        ExecutorConfig(default_timeout=300.0)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="heartbeat_timeout takes a timedelta"):
        TaskTask(
            task_token=b"t",
            task_id="t",
            workflow_id="w",
            run_id="r",
            task_type="x",
            task_queue="q",
            heartbeat_timeout=3.0,  # type: ignore[arg-type]
        )
