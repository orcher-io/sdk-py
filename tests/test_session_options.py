"""Session options do what they say, or say that they do nothing.

The worker host (sdk-core) hosts sessions: it holds a slot for each open
session, ends one past its execution timeout, and closes them all when the
worker stops. How many slots it has is the worker's ``max_sessions``. A
session's ``max_concurrent_tasks`` and ``heartbeat_interval`` are read by
nothing, and warn when set.
"""

from __future__ import annotations

import json
import os
import warnings
from datetime import timedelta
from unittest import mock

import pytest

from orcher.worker.builder import WorkerBuilder
from orcher.worker.config import WorkerConfig
from orcher.workflow.session import SessionOptions
from tests.test_worker_api_key import started_host_config


def test_the_worker_hosts_ten_sessions_unless_told() -> None:
    from orcher.worker import worker as worker_module

    config = WorkerConfig(server_url="http://localhost:50051", task_queue="q")
    assert started_host_config(worker_module.Worker(config))["max_sessions"] == 10


def test_the_builder_hands_max_sessions_to_the_worker_host() -> None:
    worker = (
        WorkerBuilder().server_url("http://localhost:50051").task_queue("q").max_sessions(3).build()
    )
    assert worker.config.max_sessions == 3
    assert started_host_config(worker)["max_sessions"] == 3


def test_max_sessions_is_read_from_the_environment() -> None:
    env = {"ORCHER_SERVER_URL": "http://localhost:50051", "ORCHER_TASK_QUEUE": "q"}
    with mock.patch.dict(os.environ, {**env, "ORCHER_MAX_SESSIONS": "4"}, clear=True):
        assert WorkerConfig.from_env().max_sessions == 4


def test_a_worker_without_session_slots_is_refused() -> None:
    with pytest.raises(ValueError, match="max_sessions"):
        WorkerConfig(server_url="http://localhost:50051", task_queue="q", max_sessions=0)


def test_the_native_host_accepts_max_sessions() -> None:
    # The host refuses fields it does not know. With max_sessions in its
    # configuration it gets past reading it and refuses the bad key instead.
    native = pytest.importorskip("orcher._native")
    config = {
        "server_url": "http://localhost:50051",
        "task_queue": "q",
        "namespace": "n",
        "max_sessions": 2,
        "api_key": "a\nb",
    }
    with pytest.raises(ValueError, match="api_key"):
        native.WorkerHost.start(json.dumps(config), "{}")


def test_default_session_options_do_not_warn() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        SessionOptions(
            creation_timeout=timedelta(seconds=5), execution_timeout=timedelta(minutes=5)
        )


@pytest.mark.parametrize(
    "options",
    [{"max_concurrent_tasks": 4}, {"heartbeat_interval": timedelta(seconds=1)}],
)
def test_session_options_nothing_reads_say_so(options: dict[str, object]) -> None:
    (option,) = options
    with pytest.warns(DeprecationWarning, match=f"SessionOptions.{option}.*no effect"):
        SessionOptions(**options)  # type: ignore[arg-type]
