"""A worker authenticates with an API key, and never shows it.

The worker accepted an organization but had no way to take a key, and the
native layer sent none on any connection it built, so a worker could not
connect to a server that requires authentication at all. These pin the key's
path from each way of configuring a worker down to the native config the
connections are built from, and that printing a config does not print it.
"""

from __future__ import annotations

import asyncio
import json
import os
from types import SimpleNamespace
from unittest import mock

import pytest

from orcher.client.config import ClientConfig
from orcher.worker.builder import WorkerBuilder
from orcher.worker.config import WorkerConfig

KEY = "orch_secret_0123456789"
REQUIRED = {"ORCHER_SERVER_URL": "http://localhost:50051", "ORCHER_TASK_QUEUE": "q"}


def test_from_env_reads_the_api_key() -> None:
    with mock.patch.dict(os.environ, {**REQUIRED, "ORCHER_API_KEY": KEY}, clear=True):
        config = WorkerConfig.from_env()
    assert config.api_key == KEY


def test_from_env_reads_the_api_key_under_its_prefix() -> None:
    env = {"APP_SERVER_URL": "http://localhost:50051", "APP_TASK_QUEUE": "q", "APP_API_KEY": KEY}
    with mock.patch.dict(os.environ, env, clear=True):
        config = WorkerConfig.from_env(prefix="APP_")
    assert config.api_key == KEY


def test_from_env_without_a_key_sends_none() -> None:
    for env in (REQUIRED, {**REQUIRED, "ORCHER_API_KEY": ""}, {**REQUIRED, "ORCHER_API_KEY": " "}):
        with mock.patch.dict(os.environ, env, clear=True):
            config = WorkerConfig.from_env()
        # An exported-but-empty variable must not become "authorization: Bearer ".
        assert config.api_key is None, env


def test_the_builder_takes_a_key() -> None:
    with mock.patch.dict(os.environ, {}, clear=True):
        builder = WorkerBuilder().api_key(KEY)
    assert builder._api_key == KEY


def test_a_blank_or_none_key_in_code_is_not_given() -> None:
    with mock.patch.dict(os.environ, {"ORCHER_API_KEY": KEY}, clear=True):
        blank = WorkerBuilder().task_queue("q").api_key(" ").build()
        none = WorkerBuilder().task_queue("q").api_key(None).build()
        client_blank = ClientConfig(api_key="")
        client_none = ClientConfig(api_key=None)
    assert blank.config.api_key == KEY
    assert client_blank.api_key == KEY
    assert none.config.api_key == KEY
    assert client_none.api_key == KEY


def test_the_builder_defaults_the_key_from_the_environment() -> None:
    # Parity with from_env and with the client, which both read ORCHER_API_KEY.
    with mock.patch.dict(os.environ, {"ORCHER_API_KEY": KEY}, clear=True):
        worker = WorkerBuilder().task_queue("q").build()
    assert worker.config.api_key == KEY


def test_an_explicit_key_beats_the_environment() -> None:
    with mock.patch.dict(os.environ, {"ORCHER_API_KEY": "from-env"}, clear=True):
        builder = WorkerBuilder().api_key(KEY)
    assert builder._api_key == KEY


def test_the_built_worker_carries_the_key() -> None:
    with mock.patch.dict(os.environ, {}, clear=True):
        worker = (
            WorkerBuilder()
            .server_url("http://localhost:50051")
            .task_queue("q")
            .api_key(KEY)
            .build()
        )
    assert worker.config.api_key == KEY


def started_host_config(worker: object) -> dict[str, object]:
    """The configuration ``worker`` starts its worker host with. Stops at the
    host, which would connect."""
    from orcher.worker import worker as worker_module

    started: list[str] = []

    class StopAtHostError(Exception):
        pass

    async def start(config_json: str, registrations_json: str, payload_seal: object) -> None:
        started.append(config_json)
        raise StopAtHostError

    stub = SimpleNamespace(WorkerHost=SimpleNamespace(start=start))
    with (
        mock.patch.object(worker_module, "is_native_available", return_value=True),
        mock.patch.object(worker_module, "get_native_module", return_value=stub),
        pytest.raises(StopAtHostError),
    ):
        asyncio.run(worker._initialize())  # type: ignore[attr-defined]
    (config_json,) = started
    return dict(json.loads(config_json))


def test_the_worker_hands_the_key_to_the_worker_host() -> None:
    # The Python value only matters if it reaches the host every connection
    # is built from.
    from orcher.worker import worker as worker_module

    config = WorkerConfig(
        server_url="http://localhost:50051",
        task_queue="q",
        api_key=KEY,
        organization_id="org_123",
    )
    host_config = started_host_config(worker_module.Worker(config))
    assert host_config["api_key"] == KEY
    assert host_config["organization_id"] == "org_123"


def test_the_worker_host_refuses_a_key_it_could_not_send() -> None:
    native = pytest.importorskip("orcher._native")
    config = {"server_url": "http://localhost:50051", "task_queue": "q", "namespace": "n"}
    with pytest.raises(ValueError, match="api_key"):
        native.WorkerHost.start(json.dumps({**config, "api_key": "a\nb"}), "{}")


def test_no_config_prints_the_key() -> None:
    native = pytest.importorskip("orcher._native")
    configs = [
        WorkerConfig(server_url="http://localhost:50051", task_queue="q", api_key=KEY),
        ClientConfig(server_url="http://localhost:50051", api_key=KEY),
        native.ClientConfig(server_url="http://localhost:50051", api_key=KEY),
    ]
    for config in configs:
        for shown in (repr(config), str(config)):
            assert KEY not in shown, f"{type(config).__name__} printed the key: {shown}"


def test_a_blank_client_key_is_no_key() -> None:
    # The README passes os.environ.get("ORCHER_API_KEY") straight through.
    for blank in ("", "  "):
        assert ClientConfig(server_url="http://localhost:50051", api_key=blank).api_key is None


def test_no_api_key_sends_none_while_the_variable_is_set() -> None:
    with mock.patch.dict(os.environ, {"ORCHER_API_KEY": KEY}, clear=True):
        worker = WorkerBuilder().task_queue("q").no_api_key().build()
        client = ClientConfig(no_api_key=True)
        config = WorkerConfig(task_queue="q", no_api_key=True)
    assert worker.config.api_key is None
    assert worker._host_config()["api_key"] is None
    assert client.api_key is None
    assert config.api_key is None


def test_a_key_and_no_api_key_together_are_refused() -> None:
    from orcher.errors import ConfigurationError

    with pytest.raises(ConfigurationError, match="not both"):
        ClientConfig(api_key=KEY, no_api_key=True)
    with pytest.raises(ValueError, match="not both"):
        WorkerConfig(task_queue="q", api_key=KEY, no_api_key=True)


def test_on_the_builder_the_last_call_wins() -> None:
    with mock.patch.dict(os.environ, {"ORCHER_API_KEY": "from-env"}, clear=True):
        key_after = WorkerBuilder().task_queue("q").no_api_key().api_key(KEY).build()
        none_after = WorkerBuilder().task_queue("q").api_key(KEY).no_api_key().build()
        blank_after = WorkerBuilder().task_queue("q").no_api_key().api_key(" ").build()
    assert key_after.config.api_key == KEY
    assert none_after.config.api_key is None
    # A blank key after no_api_key() does not bring the variable back.
    assert blank_after.config.api_key is None


def test_from_env_with_a_prefix_reads_only_its_own_variables() -> None:
    env = {
        "STAGING_SERVER_URL": "http://localhost:50052",
        "STAGING_TASK_QUEUE": "q",
        "STAGING_NAMESPACE": " ",
        "ORCHER_API_KEY": "production-key",
        "ORCHER_NAMESPACE": "production",
    }
    with mock.patch.dict(os.environ, env, clear=True):
        config = WorkerConfig.from_env("STAGING_")
    assert config.api_key is None
    assert config.namespace == "default"
