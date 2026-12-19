"""Replaying real runs against the workflow code you are about to ship.

A run that is still open when new code is deployed is replayed against that
code: the code runs again from the start, and every durable call it makes must
match the one the run's history recorded. If it does not, the worker holds the
run until code that replays it is deployed.

``replay_histories`` makes that check a test. Export the open runs with
``orcher workflow export --out histories``, or record them with
``ORCHER_RECORD_ACTIVATIONS=histories``, then replay them against the code in
your branch::

    import myapp.workflows  # registers the workflows with @workflow

    from orcher.testing import replay_histories

    async def test_open_runs_still_replay():
        report = await replay_histories("histories")
        report.assert_replays()

The check is the worker's own: the kernel compares each call with history
exactly as it does before it sends anything to the engine. No task runs,
nothing is sent anywhere, and no engine is needed.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any

from orcher import _native
from orcher._proto import kernel_pb2

if TYPE_CHECKING:
    from orcher.worker.worker import Worker

__all__ = ["ReplayOutcome", "ReplayReport", "ReplayedRun", "replay_histories"]

# The namespace replayed activations are resolved in. A run's namespace changes
# only the namespace a child is started in, which is never compared.
_NAMESPACE = "default"


class ReplayOutcome(Enum):
    """What replaying a run found."""

    REPLAYS = "replays"
    """The code made the calls the history recorded."""

    DIVERGED = "diverged"
    """The code no longer makes the calls the history recorded. A worker
    running it would hold the run."""

    NOT_REGISTERED = "not_registered"
    """No workflow of the run's type is registered."""

    UNREADABLE = "unreadable"
    """The recording could not be read, or the kernel refused the code's
    answer."""


@dataclass
class ReplayedRun:
    """One run's replay."""

    workflow_id: str
    """The run's workflow id, as its directory names it."""
    run_id: str
    """The run's id, as its directory names it."""
    workflow_type: str
    """The run's workflow type."""
    outcome: ReplayOutcome
    """What the replay found."""
    problems: list[str] = field(default_factory=list)
    """For a run that did not replay: why, each way described."""

    def __str__(self) -> str:
        name = f"{self.workflow_id}/{self.run_id} ({self.workflow_type})"
        if self.outcome is ReplayOutcome.REPLAYS:
            return f"ok    {name}"
        if self.outcome is ReplayOutcome.DIVERGED:
            lines = [f"FAIL  {name}: the code no longer replays this run's history"]
        elif self.outcome is ReplayOutcome.NOT_REGISTERED:
            lines = [
                f"FAIL  {name}: no workflow of this type is registered, "
                "so this run could not continue"
            ]
        else:
            lines = [f"FAIL  {name}"]
        lines.extend(f"        {problem}" for problem in self.problems)
        return "\n".join(lines)


@dataclass
class ReplayReport:
    """What replaying the runs under a directory found."""

    runs: list[ReplayedRun] = field(default_factory=list)
    """Every run replayed, in the order the directory sorts them."""

    @property
    def failures(self) -> list[ReplayedRun]:
        """The runs that did not replay."""
        return [run for run in self.runs if run.outcome is not ReplayOutcome.REPLAYS]

    @property
    def ok(self) -> bool:
        """Whether every run replayed."""
        return not self.failures

    def assert_replays(self) -> None:
        """Raise ``AssertionError``, listing every run that did not replay,
        unless all of them did. Also raises when there was no run to replay,
        since a check that checked nothing would pass silently."""
        if not self.runs:
            raise AssertionError(
                "no recorded runs to replay: export some with `orcher workflow export`"
            )
        if not self.ok:
            raise AssertionError(str(self))

    def __str__(self) -> str:
        failures = self.failures
        lines = [f"{len(self.runs)} runs replayed, {len(failures)} did not replay"]
        lines.extend(str(run) for run in failures)
        return "\n".join(lines)


async def replay_histories(
    directory: str | Path,
    *,
    workflows: Mapping[str, Callable[..., Any] | type] | None = None,
) -> ReplayReport:
    """Replay every run under ``directory`` against the workflows registered
    with ``@workflow``, and report what each run's replay found.

    ``directory`` is laid out as ``orcher workflow export`` and
    ``ORCHER_RECORD_ACTIVATIONS`` write it: ``<dir>/<workflow>/<run>/*.pb``.
    Import the modules that define your workflows first, so they are
    registered.

    ``workflows`` replays each workflow type named in it against the code
    given instead, and no other type: for example a candidate implementation,
    ``{"checkout": checkout_v2}``. The code may be a ``@workflow`` function or
    class, or a plain workflow function.

    A run that does not replay is not an error: it is in the report. Raises
    ``FileNotFoundError`` if ``directory`` does not exist.
    """
    # Imported here: the worker module pulls in the transport, which a test
    # that never replays should not pay for.
    from orcher.worker.config import WorkerConfig
    from orcher.worker.worker import Worker

    root = Path(directory)
    if not root.is_dir():
        raise FileNotFoundError(f"no recorded runs directory at {root}")

    # Never run, so it connects to nothing; it only answers activations.
    worker = Worker(
        WorkerConfig(server_url="http://127.0.0.1:1", task_queue="replay", namespace=_NAMESPACE)
    )
    if workflows is not None:
        worker._workflow_handlers = {
            name: _metadata(name, code) for name, code in workflows.items()
        }
    # A workflow's own failure is part of what is replayed, not news.
    quiet = logging.getLogger("orcher")
    level = quiet.level
    quiet.setLevel(logging.CRITICAL)
    try:
        report = ReplayReport()
        for run_dir in _run_dirs(root):
            replayed = await _replay_run(worker, run_dir)
            if replayed is not None:
                report.runs.append(replayed)
        return report
    finally:
        quiet.setLevel(level)


def _metadata(name: str, code: Callable[..., Any] | type) -> Any:
    """The handler metadata a worker runs ``code`` from, as workflow type
    ``name``."""
    import dataclasses

    from orcher.decorators.registry import HandlerType, WorkflowMetadata

    registered = getattr(code, "__orcher_workflow__", None)
    if registered is not None:
        return dataclasses.replace(registered, name=name)
    if isinstance(code, type):
        raise TypeError(f"{code.__name__} is a class; decorate it with @workflow to replay it")
    return WorkflowMetadata(
        name=name, version="1.0.0", handler=code, handler_type=HandlerType.FUNCTION
    )


def _run_dirs(root: Path) -> list[Path]:
    """Every ``<workflow>/<run>`` directory under ``root``, sorted."""
    return sorted(
        run
        for workflow in sorted(p for p in root.iterdir() if p.is_dir())
        for run in workflow.iterdir()
        if run.is_dir()
    )


async def _replay_run(worker: Worker, run_dir: Path) -> ReplayedRun | None:
    """Replay every whole activation recorded for one run; the first that does
    not replay decides the outcome. None for a run with none to replay."""
    replayed = ReplayedRun(
        workflow_id=run_dir.parent.name,
        run_id=run_dir.name,
        workflow_type="",
        outcome=ReplayOutcome.REPLAYS,
    )
    activations = sorted(run_dir.glob("*-activation.pb"))
    any_replayed = False
    for path in activations:
        recorded = path.read_bytes()
        try:
            if not _native._kernel_carries_whole_journal(recorded):
                continue
        except ValueError as e:
            replayed.outcome = ReplayOutcome.UNREADABLE
            replayed.problems = [f"{path.name}: {e}"]
            return replayed
        any_replayed = True
        outcome, workflow_type, problems = await _replay_activation(worker, recorded)
        replayed.workflow_type = workflow_type
        if outcome is not ReplayOutcome.REPLAYS:
            replayed.outcome = outcome
            replayed.problems = problems
            break
    return replayed if any_replayed else None


async def _replay_activation(
    worker: Worker, recorded: bytes
) -> tuple[ReplayOutcome, str, list[str]]:
    """Replay one recorded activation: what it found, the run's workflow type,
    and the problems found."""
    try:
        resolved = _native._kernel_resolve(recorded, _NAMESPACE)
    except ValueError as e:
        return ReplayOutcome.UNREADABLE, "", [str(e)]
    activation = kernel_pb2.RunActivation.FromString(resolved)
    workflow_type = activation.run.workflow_type
    if workflow_type not in worker._workflow_handlers:
        return ReplayOutcome.NOT_REGISTERED, workflow_type, []
    answer = await worker.run_activation(activation)
    try:
        problems = _native._kernel_check(recorded, answer.SerializeToString())
    except ValueError as e:
        return ReplayOutcome.UNREADABLE, workflow_type, [f"the kernel refused the answer: {e}"]
    if problems:
        return ReplayOutcome.DIVERGED, workflow_type, list(problems)
    return ReplayOutcome.REPLAYS, workflow_type, []
