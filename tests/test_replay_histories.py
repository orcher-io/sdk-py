"""Replaying exported runs against workflow code, as a test would before a
deploy.

The fixture is a real run exported with ``orcher workflow export`` from an
engine: a ``checkout`` that charged, then started a one-hour timer, recorded
by a Rust worker under the kernel's step ids. The kernel's ids are the same in
every language, so Python code replays it as well as the code that ran it.
"""

from __future__ import annotations

import shutil
from datetime import timedelta
from pathlib import Path

import pytest

from orcher.decorators import task
from orcher.testing import ReplayOutcome, replay_histories
from orcher.workflow.context import WorkflowContext

pytest.importorskip("orcher._native")

HISTORIES = Path(__file__).parent / "fixtures" / "replay"


@task(name="charge")
async def charge(n: int) -> str:
    return f"charged {n}"


@task(name="validate")
async def validate(n: int) -> str:
    return f"valid {n}"


async def checkout(ctx: WorkflowContext, n: int) -> str:
    charged = await ctx.execute_task(charge, n=n)
    await ctx.sleep(timedelta(hours=1))
    return charged


async def checkout_validating_first(ctx: WorkflowContext, n: int) -> str:
    await ctx.execute_task(validate, n=n)
    charged = await ctx.execute_task(charge, n=n)
    await ctx.sleep(timedelta(hours=1))
    return charged


async def test_an_exported_run_replays_against_the_code_that_ran_it() -> None:
    report = await replay_histories(HISTORIES, workflows={"checkout": checkout})

    report.assert_replays()
    assert [(r.workflow_id, r.run_id, r.workflow_type) for r in report.runs] == [
        ("order-1001", "run-1", "checkout")
    ]


async def test_a_task_added_before_a_recorded_one_is_reported() -> None:
    report = await replay_histories(HISTORIES, workflows={"checkout": checkout_validating_first})

    assert not report.ok
    (failed,) = report.failures
    assert failed.outcome is ReplayOutcome.DIVERGED
    assert any('"charge"' in p and '"validate"' in p for p in failed.problems), failed.problems
    with pytest.raises(AssertionError, match="1 runs replayed, 1 did not replay"):
        report.assert_replays()


async def test_a_run_whose_workflow_is_not_registered_fails() -> None:
    report = await replay_histories(HISTORIES, workflows={})

    (failed,) = report.failures
    assert failed.outcome is ReplayOutcome.NOT_REGISTERED
    assert "no workflow of this type is registered" in str(report)


async def test_an_empty_directory_does_not_pass_silently(tmp_path: Path) -> None:
    report = await replay_histories(tmp_path, workflows={"checkout": checkout})

    with pytest.raises(AssertionError, match="no recorded runs to replay"):
        report.assert_replays()


async def test_a_missing_directory_is_an_error(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        await replay_histories(tmp_path / "nowhere")


async def test_a_file_that_is_not_a_recording_is_reported(tmp_path: Path) -> None:
    shutil.copytree(HISTORIES, tmp_path, dirs_exist_ok=True)
    (tmp_path / "order-1001" / "run-1" / "1-activation.pb").write_bytes(b"\xff\xff\xff")

    report = await replay_histories(tmp_path, workflows={"checkout": checkout})

    (failed,) = report.failures
    assert failed.outcome is ReplayOutcome.UNREADABLE
