"""The native core's log lines go to Python's logging, quiet by default."""

from __future__ import annotations

import logging

import pytest

from orcher._internal import logging as sdk_logging


class _Native:
    def __init__(self) -> None:
        self.levels: list[int] = []
        self.lines = [(2, "orcher_sdk_core::worker", "lost the engine attempt=3")]

    def _set_core_log_level(self, level: int) -> None:
        self.levels.append(level)

    def _next_core_log(self, timeout: float) -> tuple[int, str, str] | None:
        return self.lines.pop(0) if self.lines else None


def test_the_core_logs_warnings_unless_debug_is_on(monkeypatch: pytest.MonkeyPatch) -> None:
    native = _Native()
    import orcher

    monkeypatch.setattr(orcher, "_native", native, raising=False)
    monkeypatch.setattr(sdk_logging, "_core_forwarding", object.__new__(_Alive))
    core = logging.getLogger(sdk_logging.CORE_LOGGER_NAME)
    monkeypatch.setattr(core, "level", logging.NOTSET)

    sdk_logging.forward_core_logs()
    core.setLevel(logging.DEBUG)
    sdk_logging.forward_core_logs()

    assert native.levels == [2, 4]


def test_core_lines_reach_the_orcher_core_logger(caplog: pytest.LogCaptureFixture) -> None:
    native = _Native()

    class _StopError(Exception):
        pass

    calls = iter([native.lines[0]])

    class _Once:
        def _next_core_log(self, timeout: float) -> tuple[int, str, str]:
            try:
                return next(calls)
            except StopIteration:
                raise _StopError from None

    with caplog.at_level(logging.WARNING, logger=sdk_logging.CORE_LOGGER_NAME):
        sdk_logging._write_core_logs(_Once(), logging.getLogger(sdk_logging.CORE_LOGGER_NAME))

    [record] = [r for r in caplog.records if r.name == sdk_logging.CORE_LOGGER_NAME]
    assert record.levelno == logging.WARNING
    assert record.getMessage() == "lost the engine attempt=3"
    assert record.target == "orcher_sdk_core::worker"  # type: ignore[attr-defined]


def test_line_breaks_in_a_core_line_are_escapes(caplog: pytest.LogCaptureFixture) -> None:
    class _StopError(Exception):
        pass

    calls = iter([(2, "orcher_sdk_core::worker", "a task attempt failed error=no\nERROR forged")])

    class _Once:
        def _next_core_log(self, timeout: float) -> tuple[int, str, str]:
            try:
                return next(calls)
            except StopIteration:
                raise _StopError from None

    with caplog.at_level(logging.WARNING, logger=sdk_logging.CORE_LOGGER_NAME):
        sdk_logging._write_core_logs(_Once(), logging.getLogger(sdk_logging.CORE_LOGGER_NAME))

    [record] = [r for r in caplog.records if r.name == sdk_logging.CORE_LOGGER_NAME]
    assert record.getMessage() == "a task attempt failed error=no\\nERROR forged"


def test_a_logger_that_raises_loses_only_its_line(caplog: pytest.LogCaptureFixture) -> None:
    class _StopError(Exception):
        pass

    target = "orcher_sdk_core::worker"
    calls = iter([(2, target, "the filter breaks"), (2, target, "next")])

    class _Twice:
        def _next_core_log(self, timeout: float) -> tuple[int, str, str]:
            try:
                return next(calls)
            except StopIteration:
                raise _StopError from None

    def breaks(record: logging.LogRecord) -> bool:
        if record.getMessage() == "the filter breaks":
            raise RuntimeError("the filter broke")
        return True

    core = logging.getLogger(sdk_logging.CORE_LOGGER_NAME)
    core.addFilter(breaks)
    try:
        with caplog.at_level(logging.WARNING, logger=sdk_logging.CORE_LOGGER_NAME):
            sdk_logging._write_core_logs(_Twice(), core)
    finally:
        core.removeFilter(breaks)

    messages = [r.getMessage() for r in caplog.records if r.name == sdk_logging.CORE_LOGGER_NAME]
    assert messages == ["next"]


class _Alive:
    def is_alive(self) -> bool:
        return True
