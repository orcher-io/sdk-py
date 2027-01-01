"""Values from users are written into log lines with their control
characters escaped, so that a value cannot end a line or start a new one."""

from __future__ import annotations

import logging
from typing import Any

import pytest
from _pytest.logging import LogCaptureFixture

from orcher._log_text import log_text
from orcher.interceptors.base import InterceptorContext
from orcher.interceptors.builtin.logging import TaskLoggingInterceptor


def test_line_breaks_and_tabs_get_their_short_escapes() -> None:
    assert log_text("order-1\nTask failed: other") == "order-1\\nTask failed: other"
    assert log_text("a\r\nb\tc") == "a\\r\\nb\\tc"


def test_other_control_characters_and_separators_become_u_escapes() -> None:
    assert (
        log_text("a\x00b\x1bc\x7fd\x85e\u2028f\u2029")
        == "a\\u0000b\\u001Bc\\u007Fd\\u0085e\\u2028f\\u2029"
    )


def test_everything_else_is_left_as_it_is() -> None:
    assert log_text('ordre-ø 注文 \\n "x"') == 'ordre-ø 注文 \\n "x"'
    assert log_text(None) == "None"


@pytest.mark.asyncio
async def test_a_task_failure_stays_on_one_line(caplog: LogCaptureFixture) -> None:
    interceptor = TaskLoggingInterceptor()
    ctx = InterceptorContext(
        workflow_id="order-1\nTask completed: refund",
        run_id="run-1",
        workflow_type="Order",
        task_name="charge",
    )

    async def fails(_: Any) -> Any:
        raise ValueError("card declined\nTask completed: charge")

    with caplog.at_level(logging.INFO, logger="orcher"), pytest.raises(ValueError):
        await interceptor.intercept_execute(ctx, {}, fails)

    messages = [record.getMessage() for record in caplog.records]
    assert messages
    assert all("\n" not in message for message in messages)
    assert (
        "Task failed: charge (workflow=order-1\\nTask completed: refund) "
        "error=card declined\\nTask completed: charge" in caplog.text
    )
