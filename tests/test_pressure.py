"""The event loop's pressure, measured and reported to sdk-core, and the
limits over which the worker claims no new work."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from orcher._proto import kernel_pb2 as kernel
from orcher.worker.builder import WorkerBuilder
from orcher.worker.config import WorkerConfig
from orcher.worker.pressure import pressure_report, queue_depth, report_pressure


def _config(**limits: object) -> WorkerConfig:
    return WorkerConfig(server_url="http://localhost:50051", task_queue="q", **limits)  # type: ignore[arg-type]


def test_a_report_is_an_encoded_pressure() -> None:
    report = kernel.Pressure.FromString(pressure_report(0.2504, 7))
    assert (report.loop_delay_ms, report.queue_depth) == (250, 7)
    # A clock that steps back reads as no delay.
    assert kernel.Pressure.FromString(pressure_report(-0.1, -1)).loop_delay_ms == 0


async def test_the_queue_depth_counts_the_callbacks_waiting_to_run() -> None:
    loop = asyncio.get_running_loop()
    before = queue_depth(loop)
    for _ in range(5):
        loop.call_soon(lambda: None)
    assert queue_depth(loop) == before + 5


def test_a_loop_that_does_not_tell_has_no_queue() -> None:
    class Opaque:
        pass

    assert queue_depth(Opaque()) == 0  # type: ignore[arg-type]


async def test_the_reporter_reports_until_cancelled() -> None:
    class Host:
        def __init__(self) -> None:
            self.reports: list[kernel.Pressure] = []

        def report_pressure(self, report: bytes) -> None:
            self.reports.append(kernel.Pressure.FromString(report))

    host = Host()
    reporter = asyncio.get_running_loop().create_task(report_pressure(host, every=0.01))
    while len(host.reports) < 3:
        await asyncio.sleep(0.01)
    reporter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await reporter
    assert all(report.loop_delay_ms < 1000 for report in host.reports)


async def test_a_host_that_refuses_a_report_does_not_stop_the_reporter() -> None:
    class Host:
        calls = 0

        def report_pressure(self, report: bytes) -> None:
            Host.calls += 1
            raise ValueError("refused")

    reporter = asyncio.get_running_loop().create_task(report_pressure(Host(), every=0.01))
    while Host.calls < 2:
        await asyncio.sleep(0.01)
    reporter.cancel()


def test_no_limit_is_set_by_default() -> None:
    config = _config()
    assert (
        config.max_loop_delay,
        config.max_queue_depth,
        config.max_memory_bytes,
        config.max_cpu,
    ) == (None, None, None, None)


@pytest.mark.parametrize(
    "limits",
    [
        {"max_loop_delay": timedelta(milliseconds=-1)},
        {"max_queue_depth": -1},
        {"max_memory_bytes": -1},
        {"max_cpu": 0.0},
        {"max_cpu": 1.5},
    ],
)
def test_a_limit_out_of_range_is_refused(limits: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        _config(**limits)


def test_the_limits_are_read_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ORCHER_SERVER_URL", "http://localhost:50051")
    monkeypatch.setenv("ORCHER_TASK_QUEUE", "q")
    monkeypatch.setenv("ORCHER_MAX_LOOP_DELAY_MS", "250")
    monkeypatch.setenv("ORCHER_MAX_QUEUE_DEPTH", "40")
    monkeypatch.setenv("ORCHER_MAX_MEMORY_BYTES", "1000000")
    monkeypatch.setenv("ORCHER_MAX_CPU", "0.75")
    monkeypatch.delenv("ORCHER_MAX_LIVE_RUNS", raising=False)
    config = WorkerConfig.from_env()
    assert (
        config.max_loop_delay,
        config.max_queue_depth,
        config.max_memory_bytes,
        config.max_cpu,
    ) == (timedelta(milliseconds=250), 40, 1_000_000, 0.75)


def test_the_builder_sets_the_limits() -> None:
    config = (
        WorkerBuilder()
        .server_url("http://localhost:50051")
        .task_queue("q")
        .pressure_limits(max_loop_delay=timedelta(milliseconds=200), max_cpu=0.9)
        .build()
        .config
    )
    assert (config.max_loop_delay, config.max_cpu) == (timedelta(milliseconds=200), 0.9)
    assert config.max_queue_depth is None


def test_the_host_is_given_the_limits() -> None:
    from orcher.worker.worker import Worker

    host_config = Worker(
        _config(max_loop_delay=timedelta(milliseconds=250), max_cpu=0.5)
    )._host_config()
    assert host_config["max_loop_delay_ms"] == 250
    assert host_config["max_cpu"] == 0.5
    assert host_config["max_queue_depth"] is None
