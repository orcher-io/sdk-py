"""Cross-SDK contract harness: a Python worker, checked by orcher-verify.

Starts a worker serving the shared contract catalog, then has orcher-verify
(sdk-core's ``verify/``) run the shared contract scenarios against it: the
catalog and the judgement are sdk-core's, the same for every SDK. What
orcher-verify cannot judge from a client, because it needs workers of this
harness's own, is run here: the scenarios in ``harness-scenarios.json``, and
the worker's own wire metrics.

Usage (against an already-running engine on :50051):
    ./contract/run.sh

Exits non-zero if any scenario fails.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

# Importing the catalog registers its @workflow/@task handlers with the global
# registry, which the worker builder collects at build time.
import catalog  # noqa: F401

from orcher import Client, ClientConfig, Worker

# This runner's name in a scenario's `known_gap_sdks`.
THIS_SDK = "python"


def json_matches(expected: Any, actual: Any) -> bool:
    """Structural match: every field in ``expected`` must be present and deep-equal
    in ``actual``. Extra fields in ``actual`` are ignored, so a scenario asserts
    only the fields it lists."""
    if isinstance(expected, dict) and isinstance(actual, dict):
        return all(k in actual and json_matches(v, actual[k]) for k, v in expected.items())
    if isinstance(expected, list) and isinstance(actual, list):
        return len(expected) == len(actual) and all(
            json_matches(e, a) for e, a in zip(expected, actual, strict=False)
        )
    return json_equal(expected, actual)


def json_equal(expected: Any, actual: Any) -> bool:
    """Exact match: equal JSON with no extra fields, for ``expect.result_exact``.

    Python's ``==`` takes ``0`` for ``False``; JSON does not, so a boolean only
    matches a boolean here. Numbers compare by value, as JSON numbers do."""
    if isinstance(expected, bool) or isinstance(actual, bool):
        return type(expected) is type(actual) and expected == actual
    if isinstance(expected, (int, float)) and isinstance(actual, (int, float)):
        return expected == actual
    if type(expected) is not type(actual):
        return False
    if isinstance(expected, dict):
        return expected.keys() == actual.keys() and all(
            json_equal(v, actual[k]) for k, v in expected.items()
        )
    if isinstance(expected, list):
        return len(expected) == len(actual) and all(
            json_equal(e, a) for e, a in zip(expected, actual, strict=False)
        )
    return expected == actual


async def _wait_until_parked(key: str, deadline_secs: float) -> bool:
    """Wait until the catalog reports the keyed workflow parked, or give up.

    The worker runs in this process, so "parked" is observed directly rather
    than inferred from a status the engine reports as RUNNING either way."""
    until = time.monotonic() + deadline_secs
    while time.monotonic() < until:
        if key in catalog.PARKED_WORKFLOWS:
            return True
        await asyncio.sleep(0.05)
    return False


async def _wait_until_task_pending(handle: Any, deadline_secs: float) -> bool:
    """Wait until the engine reports a task of the workflow pending, or give up."""
    until = time.monotonic() + deadline_secs
    while time.monotonic() < until:
        if (await handle.describe()).pending_tasks > 0:
            return True
        await asyncio.sleep(0.05)
    return False


def _start_local_worker(
    args: argparse.Namespace, task_queue: str, run_tasks: bool
) -> tuple[Worker, asyncio.Task[None]]:
    """Start a worker in this process serving ``task_queue`` alone.

    With ``run_tasks`` unset it runs workflows and no tasks: with no task
    registered it does not poll for tasks, so a task scheduled on its queue
    waits. The SDK has no public way to leave tasks out, so the handlers it
    loaded are dropped before it starts."""
    worker = (
        Worker.builder()
        .server_url(args.server_url)
        .namespace(args.namespace)
        .task_queue(task_queue)
        .build()
    )
    if not run_tasks:
        worker._task_handlers.clear()
    return worker, asyncio.create_task(worker.run())


async def run_cancel_queued_task_scenario(
    client: Client, args: argparse.Namespace, sc: dict
) -> tuple[bool, str]:
    """Cancel a workflow parked on a task no worker could start yet.

    The workflow starts on a queue of its own, served by a worker that runs
    workflows and no tasks, so the task it schedules and parks on waits for a
    worker. Once it has parked it is cancelled, and only then is a worker that
    runs tasks started on the queue: a queued task the cancellation failed to
    end would start there. The workflow's cleanup runs on it too. The run must
    end cancelled, and what the worker observed must match ``expect.observed``.
    """
    from orcher.types import WorkflowStatus

    expect = sc["expect"]
    key = f"conf-{uuid.uuid4()}"
    task_queue = f"contract-queued-{uuid.uuid4()}"
    scenario_input = sc.get("input", {})
    payload = {**(scenario_input if isinstance(scenario_input, dict) else {}), "key": key}

    workers = [_start_local_worker(args, task_queue, run_tasks=False)]
    try:
        handle = await client.start_workflow(sc["workflow"], task_queue=task_queue, args=(payload,))
        if not await _wait_until_parked(key, args.result_timeout_secs):
            with contextlib.suppress(Exception):  # best effort
                await handle.cancel()
            return False, "the workflow never parked"
        # The workflow code has run, but the engine may not have recorded the
        # task it scheduled yet. Cancel only once it has: a task scheduled
        # after the request is the workflow's cleanup, which the cancellation
        # lets run, so cancelling first would make the queued task run and the
        # scenario fail for a reason of the harness's own (sdk-py#58).
        if not await _wait_until_task_pending(handle, args.result_timeout_secs):
            with contextlib.suppress(Exception):  # best effort
                await handle.cancel()
            return False, "the engine never recorded the queued task as pending"
        await handle.cancel()
        workers.append(_start_local_worker(args, task_queue, run_tasks=True))

        deadline = time.monotonic() + args.result_timeout_secs
        while True:
            current = await handle.status()
            if current == WorkflowStatus.CANCELLED:
                break
            if current != WorkflowStatus.RUNNING or time.monotonic() >= deadline:
                return False, f"expected the workflow cancelled, it is {current}"
            await asyncio.sleep(0.2)
        # A queued task the cancellation missed would be claimed by now; give
        # its handler a moment to be seen running.
        await asyncio.sleep(1)

        observed = {
            "queued_task_ran": key in catalog.QUEUED_TASK_RAN,
            "queued_task_wait": catalog.QUEUED_TASK_WAIT.get(key),
            "cleanup_ran": key in catalog.CLEANUP_RAN,
        }
        if json_matches(expect.get("observed", {}), observed):
            return True, ""
        return False, (
            f"observed mismatch\n    expected: {expect.get('observed')}\n    actual:   {observed}"
        )
    finally:
        for worker, running in workers:
            with contextlib.suppress(Exception):
                await worker.shutdown()
            with contextlib.suppress(BaseException):
                await asyncio.wait_for(running, timeout=30)


def _spawn_worker(args: argparse.Namespace, task_queue: str, doomed: bool) -> subprocess.Popen:
    """Start a worker process of this harness that serves only ``task_queue``.

    When ``doomed`` is set, the crash task kills the process it runs in."""
    env = os.environ.copy()
    env.pop("ORCHER_CONTRACT_DOOMED_WORKER", None)
    if doomed:
        env["ORCHER_CONTRACT_DOOMED_WORKER"] = "1"
    return subprocess.Popen(  # noqa: S603 - this interpreter and this script
        [
            sys.executable,
            str(Path(__file__).resolve()),
            "--worker-only",
            "--server-url",
            args.server_url,
            "--namespace",
            args.namespace,
            "--task-queue",
            task_queue,
        ],
        stdin=subprocess.DEVNULL,
        env=env,
    )


async def run_worker_crash_scenario(
    client: Client, args: argparse.Namespace, sc: dict
) -> tuple[bool, str]:
    """Check that a task is retried on a new worker after its worker process dies.

    The workflow runs on a queue of its own, served by a worker process that its
    task kills. Once that process is gone, another is started, and the workflow
    must complete on it. The task sets no timeouts, so only the engine's default
    heartbeat timeout recovers the attempt that died with its worker; the engine
    gives that default because the worker heartbeats on its own. The wait allows
    for an engine at its defaults: a one-minute timeout and a thirty-second sweep.
    """
    task_queue = f"contract-crash-{uuid.uuid4()}"
    doomed = _spawn_worker(args, task_queue, True)
    handle = await client.start_workflow(
        sc["workflow"],
        workflow_id=f"conf-crash-{uuid.uuid4()}",
        task_queue=task_queue,
        args=(sc.get("input", {}),),
    )
    deadline = time.monotonic() + 30
    while doomed.poll() is None:
        if time.monotonic() > deadline:
            doomed.kill()
            return False, "the task never took its worker down"
        await asyncio.sleep(0.1)
    if doomed.returncode == 0:
        return False, "the first worker exited cleanly, not mid-task"

    survivor = _spawn_worker(args, task_queue, False)
    try:
        result = await handle.result(timeout=args.result_timeout_secs + 120)
    except Exception as e:
        return False, f"the task was never retried after its worker died: {e}"
    finally:
        survivor.kill()
        survivor.wait()
    expect = sc["expect"]
    if json_matches(expect.get("result", {}), result):
        return True, ""
    return False, (f"result mismatch\n    expected: {expect.get('result')}\n    actual:   {result}")


async def run_worker_only(args: argparse.Namespace) -> None:
    """Serve ``--task-queue`` until killed, running no scenarios."""
    worker = (
        Worker.builder()
        .server_url(args.server_url)
        .namespace(args.namespace)
        .task_queue(args.task_queue)
        .build()
    )
    await worker.run()


async def run_verify(args: argparse.Namespace) -> bool:
    """Run orcher-verify's scenarios against the worker on ``--task-queue``.

    Its report goes to this process's output. Returns whether every scenario
    passed. Awaited, not blocking: the worker runs on this event loop."""
    verify = args.verify
    try:
        proc = await asyncio.create_subprocess_exec(
            verify,
            "scenarios",
            "--server-url",
            args.server_url,
            "--namespace",
            args.namespace,
            "--task-queue",
            args.task_queue,
            "--sdk",
            THIS_SDK,
            "--result-timeout",
            str(int(args.result_timeout_secs)),
        )
    except FileNotFoundError:
        print(
            f"  FAIL  cannot start {verify}: install it with contract/run.sh, "
            "or name it with ORCHER_VERIFY"
        )
        return False
    return await proc.wait() == 0


async def main() -> None:
    ap = argparse.ArgumentParser(
        description="ORCHER contract harness (Python worker, judged by orcher-verify)"
    )
    ap.add_argument(
        "--server-url", default=os.environ.get("ORCHER_SERVER_URL", "http://localhost:50051")
    )
    # A real namespace, not `default`. In `default`, a child workflow created in
    # the wrong namespace lands in the right one by coincidence, so the
    # child-workflow scenarios could not tell namespace propagation works.
    # Create it once: `orcher namespace create contract`.
    ap.add_argument("--namespace", default=os.environ.get("ORCHER_NAMESPACE", "contract"))
    ap.add_argument("--task-queue", default="contract")
    # The scenarios this harness runs itself: those orcher-verify skips.
    ap.add_argument("--scenarios", default=str(Path(__file__).parent / "harness-scenarios.json"))
    # The orcher-verify binary that runs the shared scenarios.
    ap.add_argument("--verify", default=os.environ.get("ORCHER_VERIFY", "orcher-verify"))
    ap.add_argument("--result-timeout-secs", type=float, default=30.0)
    # Run only a worker, no scenarios. The harness starts itself this way for a
    # `worker_crash` scenario, whose task takes its worker process down.
    ap.add_argument("--worker-only", action="store_true")
    args = ap.parse_args()

    if args.worker_only:
        await run_worker_only(args)
        return

    scenarios = json.loads(Path(args.scenarios).read_text())["scenarios"]
    print(f"ORCHER contract — Python worker | server {args.server_url}")

    worker = (
        Worker.builder()
        .server_url(args.server_url)
        .namespace(args.namespace)
        .task_queue(args.task_queue)
        .build()
    )
    worker_task = asyncio.create_task(worker.run())
    await asyncio.sleep(2)  # let the worker register and start polling

    # The shared scenarios, judged by orcher-verify against this worker.
    print("\norcher-verify: the shared contract scenarios", flush=True)
    verified = await run_verify(args)

    # The workers read ORCHER_API_KEY through the builder; the client must use
    # the same key, so the suite runs unchanged against an engine that requires
    # authentication.
    client = Client(
        ClientConfig(
            server_url=args.server_url,
            namespace=args.namespace,
            api_key=os.environ.get("ORCHER_API_KEY") or None,
        )
    )
    await client.connect()

    print(f"\nThis harness: {len(scenarios)} scenarios orcher-verify skips")
    passed = failed = 0
    for sc in scenarios:
        kind = sc.get("kind")
        label = sc.get("workflow", "")
        if kind == "cancel_queued_task":
            ok, msg = await run_cancel_queued_task_scenario(client, args, sc)
        elif kind == "worker_crash":
            ok, msg = await run_worker_crash_scenario(client, args, sc)
        else:
            ok, msg = False, f"kind {kind!r} is orcher-verify's to judge, not this harness's"
        if ok:
            print(f"  PASS  {sc['id']} ({label}){': ' + msg if msg else ''}")
            passed += 1
        else:
            print(f"  FAIL  {sc['id']} ({label}): {msg}")
            failed += 1

    # The worker measured its own calls to the engine and the work it ran.
    problem = wire_metrics_problem(worker)
    if problem:
        print(f"  FAIL  wire metrics: {problem}")
        failed += 1
    else:
        print("  PASS  wire metrics")

    worker_task.cancel()
    print(f"\n{passed} passed, {failed} failed")
    if not verified:
        print("orcher-verify: some shared scenarios failed (above)")
    sys.exit(1 if failed or not verified else 0)


def wire_metrics_problem(worker: Worker) -> str | None:
    """What is missing from the measurements of a worker that ran the suite."""
    wire = worker.wire_metrics()
    if wire is None:
        return "no measurements: the worker never started"

    def calls(method: str) -> int:
        return int(wire["methods"].get(method, {}).get("calls", 0))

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
