"""The Python contract worker: serves the shared contract catalog for
orcher-verify (sdk-core's ``verify/``), which runs and judges the shared
contract scenarios. The scenarios and their judgement are sdk-core's, the same
for every SDK; CI runs them with sdk-core's contract action.

orcher-verify starts this worker itself, once for each queue a scenario needs,
and stops it with SIGTERM. What it reads is in sdk-core's verify/README.md,
"The worker command":

- ``ORCHER_SERVER_URL``, ``ORCHER_NAMESPACE``, ``ORCHER_TASK_QUEUE`` and
  ``ORCHER_API_KEY`` (when set; the worker builder reads it);
- ``ORCHER_CONTRACT_DOOMED_WORKER=1``: the catalog's crash task exits the
  process, as a worker dying mid-task would;
- ``ORCHER_CONTRACT_NO_TASKS=1``: serve workflows and actors, run no tasks.

With ``ORCHER_CONTRACT_WIRE_REPORT`` naming a directory, a worker that runs
tasks and is not doomed writes there, when stopped, whether its own wire
measurements add up (contract/check-wire-reports.sh reads them).

Usage (against an already-running engine on :50051):
    ./contract/run.sh
"""

from __future__ import annotations

import asyncio
import os
import signal
from pathlib import Path

# Importing the catalog registers its @workflow/@task handlers with the global
# registry, which the worker builder collects at build time.
import catalog  # noqa: F401

from orcher import Worker
from orcher.worker import Transport


async def main() -> None:
    task_queue = os.environ.get("ORCHER_TASK_QUEUE", "contract")
    no_tasks = bool(os.environ.get("ORCHER_CONTRACT_NO_TASKS"))
    doomed = bool(os.environ.get("ORCHER_CONTRACT_DOOMED_WORKER"))
    transport = contract_transport()
    worker = (
        Worker.builder()
        .server_url(os.environ.get("ORCHER_SERVER_URL", "http://localhost:50051"))
        .namespace(os.environ.get("ORCHER_NAMESPACE", "contract"))
        .task_queue(task_queue)
        .transport(transport)
        .build()
    )
    if no_tasks:
        # With no task registered the worker does not poll for tasks, so a
        # task scheduled on its queue waits. The SDK has no public way to
        # leave tasks out, so the handlers it loaded are dropped before it
        # starts.
        worker._task_handlers.clear()

    # Stopped with SIGTERM: shut down gracefully, as a deployment would.
    loop = asyncio.get_running_loop()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, lambda: asyncio.ensure_future(worker.shutdown()))

    await worker.run()

    report_dir = os.environ.get("ORCHER_CONTRACT_WIRE_REPORT")
    if report_dir and not no_tasks and not doomed:
        problem = wire_metrics_problem(worker, transport)
        directory = Path(report_dir)
        directory.mkdir(parents=True, exist_ok=True)
        (directory / f"{task_queue}.txt").write_text(
            "PASS\n" if problem is None else f"FAIL {problem}\n"
        )


def contract_transport() -> Transport:
    """The transport ORCHER_CONTRACT_TRANSPORT names: poll (the default) or stream."""
    named = os.environ.get("ORCHER_CONTRACT_TRANSPORT") or "poll"
    if named == "poll":
        return "poll"
    if named == "stream":
        return "stream"
    raise SystemExit(f"ORCHER_CONTRACT_TRANSPORT must be poll or stream, not {named}")


SESSION_OPEN = "/orcher.v1.WorkerSession/Open"

# The calls a polling worker gets its work with.
POLLS = (
    "/orcher.v1.ExecutionService/PollWorkflowExecution",
    "/orcher.v1.ExecutionService/PollWorkflowExecutions",
    "/orcher.v1.ExecutionService/PollTaskExecution",
    "/orcher.v1.ExecutionService/PollTaskExecutions",
)


def wire_metrics_problem(worker: Worker, transport: Transport) -> str | None:
    """What is missing from the measurements of a worker that ran the suite."""
    wire = worker.wire_metrics()
    if wire is None:
        return "no measurements: the worker never started"

    def calls(method: str) -> int:
        return int(wire["methods"].get(method, {}).get("calls", 0))

    if transport == "stream":
        # On the stream the work is pushed and the results go back on it, so
        # the session was opened and nothing was polled: a poll would mean the
        # worker fell back to polling, and the suite ran on the wrong path.
        if calls(SESSION_OPEN) == 0:
            return f"no calls of {SESSION_OPEN}"
        for method in POLLS:
            if calls(method) > 0:
                return f"{method} called {calls(method)} times: the worker fell back to polling"
        if wire["work"]["activations"] == 0 or wire["work"]["tasks"] == 0:
            return f"no work counted: {wire['work']}"
        return None

    # An engine that hands out several items per poll is polled with the
    # batch calls; an older one, one item at a time.
    for one in (
        "/orcher.v1.ExecutionService/PollWorkflowExecution",
        "/orcher.v1.ExecutionService/PollTaskExecution",
    ):
        if calls(one) + calls(one + "s") == 0:
            return f"no calls of {one} or {one}s"
    for method in (
        "/orcher.v1.ExecutionService/CompleteWorkflowExecution",
        "/orcher.v1.ExecutionService/CompleteTaskExecution",
    ):
        if calls(method) == 0:
            return f"no calls of {method}"
    if wire["work"]["activations"] == 0 or wire["work"]["tasks"] == 0:
        return f"no work counted: {wire['work']}"
    return None


if __name__ == "__main__":
    asyncio.run(main())
