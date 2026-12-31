"""A failed task attempt is logged once, as one line.

The run sees only the last attempt's failure, so the worker logs each failed
attempt: the task, its id, the attempt and the error, as the other SDKs do.
A failed attempt is expected when the task is retried, so its traceback is
logged at debug only. A logging interceptor on the worker logs the failure
itself, and the worker then says nothing more.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest

from orcher.interceptors.builtin.logging import LoggingInterceptor
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker
from tests.support.messages import task_message


class _Host:
    async def complete_task(self, outcome: bytes) -> None:
        pass


async def _fail(worker: Worker) -> None:
    worker._host = _Host()

    async def raise_it(_request: dict[str, Any]) -> Any:
        raise ConnectionError("the carrier doesn't answer")

    worker._execute_task = raise_it  # type: ignore[method-assign]
    await worker._handle_task(
        task_message({"task_id": "t-1", "task_type": "ship", "attempt": 2, "token": [1]})
    )


def _worker(**options: Any) -> Worker:
    return Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"), **options)


async def test_a_failed_attempt_is_one_warning_without_its_traceback(
    caplog: pytest.LogCaptureFixture,
) -> None:
    worker = _worker()
    with caplog.at_level(logging.INFO, logger="orcher"):
        await _fail(worker)
    lines = [r for r in caplog.records if r.levelno >= logging.INFO]
    assert [r.getMessage() for r in lines] == [
        "Task failed: ship (task_id=t-1, attempt=2) error=the carrier doesn't answer"
    ]
    assert lines[0].levelno == logging.WARNING
    assert lines[0].exc_info is None


async def test_its_traceback_is_at_debug(caplog: pytest.LogCaptureFixture) -> None:
    worker = _worker()
    with caplog.at_level(logging.DEBUG, logger="orcher"):
        await _fail(worker)
    [traced] = [r for r in caplog.records if r.exc_info]
    assert traced.levelno == logging.DEBUG


async def test_a_logging_interceptor_takes_over(caplog: pytest.LogCaptureFixture) -> None:
    interceptor = LoggingInterceptor()
    worker = _worker(task_interceptors=[interceptor.task()])
    with caplog.at_level(logging.INFO, logger="orcher"):
        await _fail(worker)
    assert not [
        r for r in caplog.records if r.getMessage().startswith("Task failed: ship (task_id")
    ]
