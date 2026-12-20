"""Live runs: a run's code held suspended between activations, and sent only
its new outcomes (sdk-core's ``docs/workflow-cache.md``).

``FakeEngine`` sends continuations as sdk-core does, and puts the calls of
earlier activations ahead of each answer, so every test that drives a run
through it can run with live runs on (``ORCHER_TEST_LIVE_RUNS=16``). These
cover what only a held run does.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from orcher import TaskContext, WorkflowContext, task, workflow
from orcher._proto import kernel_pb2 as kernel
from orcher.worker.activation import ProtocolRefusalError, continue_activation, load_activation
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker
from tests.support.fake_engine import FakeEngine
from tests.support.messages import message

ran: list[str] = []


@task(name="live-step")
async def step(ctx: TaskContext, n: int = 0) -> int:
    return n


@workflow(name="live-steps")
async def steps(ctx: WorkflowContext) -> int:
    ran.append("start")
    total = 0
    for n in range(3):
        total += await ctx.execute_task(step, n=n)
    return total


def _worker(live_runs: int) -> Worker:
    return Worker(
        WorkerConfig(server_url="http://localhost:50051", task_queue="q", max_live_runs=live_runs)
    )


async def test_a_held_run_goes_on_from_where_it_waited() -> None:
    ran.clear()
    engine = FakeEngine(steps, live_runs=4)
    issued = []
    for n in range(3):
        activation = await engine.activate()
        ((_, task_id),) = activation.steps
        issued.append(task_id)
        engine.complete_task(task_id, n)
    await engine.activate()

    assert engine.completed == 3
    assert engine.continued == [False, True, True, True]
    # The code ran once, from the start, across four activations.
    assert ran == ["start"]
    assert issued == ["live-step_1", "live-step_2", "live-step_3"]
    assert engine.drift == []
    # The finished run is not held.
    assert len(engine.worker._live_runs) == 0  # type: ignore[arg-type]


async def test_a_run_sdk_core_releases_is_answered_not_held_and_replayed_whole() -> None:
    ran.clear()
    worker = _worker(1)
    first = FakeEngine(steps, worker=worker, run_id="run-1", workflow_id="wf-1")
    second = FakeEngine(steps, worker=worker, run_id="run-2", workflow_id="wf-2")

    await first.activate()
    # sdk-core gives the first run's place to the second.
    await second.activate(release_runs=["run-1"])
    first.complete_task("live-step_1", 0)
    replayed = await first.activate()

    # Sent as a continuation, answered not held, sent again whole.
    assert first.continued == [False, False]
    assert replayed.steps == [("ScheduleTask", "live-step_2")]
    assert ran == ["start", "start", "start"]
    assert first.drift == []


async def test_the_worker_drops_no_run_on_its_own() -> None:
    ran.clear()
    worker = _worker(1)
    first = FakeEngine(steps, worker=worker, run_id="run-1", workflow_id="wf-1")
    second = FakeEngine(steps, worker=worker, run_id="run-2", workflow_id="wf-2")

    await first.activate()
    # Told to hold both, the worker holds both: sdk-core decides which runs
    # are held, so a cap below the active runs does not trade them away.
    await second.activate()
    first.complete_task("live-step_1", 0)
    second.complete_task("live-step_1", 0)
    await first.activate()
    await second.activate()

    assert first.continued == [False, True]
    assert second.continued == [False, True]
    assert ran == ["start", "start"]


async def test_a_run_sdk_core_does_not_hold_runs_whole_each_time() -> None:
    ran.clear()
    engine = FakeEngine(steps, live_runs=4)
    activation = engine.activation()
    activation["hold"] = False
    answer = await engine.worker.run_activation(message(activation))

    assert answer.WhichOneof("outcome") == "commands"
    assert len(engine.worker._live_runs) == 0  # type: ignore[arg-type]


async def test_a_full_activation_drops_what_is_held_of_the_run() -> None:
    ran.clear()
    engine = FakeEngine(steps, live_runs=4)
    await engine.activate()
    engine.complete_task("live-step_1", 0)
    # As sdk-core sends it after the run ran elsewhere: whole.
    engine.held_calls = None
    activation = await engine.activate()

    assert engine.continued == [False, False]
    assert activation.steps == [("ScheduleTask", "live-step_2")]
    assert ran == ["start", "start"]


@workflow(name="live-closure")
async def with_closure(ctx: WorkflowContext) -> list[int]:
    async def fetch() -> int:
        # I/O on the worker's own loop, which a held run's loop does not do.
        await asyncio.sleep(0.01)
        return 7

    first = await ctx.execute_task(step, n=1)
    fetched = await ctx.execute("fetch", fetch)
    return [first, fetched]


async def test_a_held_run_runs_its_closures_on_the_workers_loop() -> None:
    engine = FakeEngine(with_closure, live_runs=4)
    await engine.activate()
    engine.complete_task("live-step_1", 1)
    await engine.activate()

    assert engine.continued == [False, True]
    assert engine.completed == [1, 7]
    assert engine.closure_records == ["fetch_2"]


@workflow(name="live-gather")
async def gathered(ctx: WorkflowContext) -> list[int]:
    async def branch(n: int) -> int:
        return await ctx.execute_task(step, n=n)

    both = list(await asyncio.gather(branch(1), branch(2)))
    await ctx.sleep(timedelta(seconds=1))
    return both


async def test_a_held_run_issues_what_a_replay_issues() -> None:
    held = FakeEngine(gathered, live_runs=4)
    replayed = FakeEngine(gathered, live_runs=0)
    for engine in (held, replayed):
        first = await engine.activate()
        # The second branch's task finishes first.
        for _, task_id in reversed(first.steps):
            engine.complete_task(task_id, 5)
            await engine.activate()
        ((_, timer_id),) = engine.activations[-1].steps
        engine.fire_timer(timer_id)
        await engine.activate()

    assert held.continued == [False, True, True, True]
    # The same steps, under the same ids. A replay issues again a step still
    # waiting, which a held run, waiting on it, does not.
    assert held.issued == replayed.issued
    assert held.drift == replayed.drift == []
    assert held.completed == replayed.completed == [5, 5]


@workflow(name="live-event")
async def waits_for_event(ctx: WorkflowContext) -> object:
    return await ctx.wait_for_event("go")


async def test_a_held_run_receives_its_event() -> None:
    engine = FakeEngine(waits_for_event, live_runs=4)
    await engine.activate()
    engine.send_event("go", {"ok": True})
    await engine.activate()

    assert engine.continued == [False, True]
    assert engine.completed == {"ok": True}


@workflow(name="live-asyncio-timer")
async def asyncio_timer(ctx: WorkflowContext) -> None:
    await ctx.execute_task(step)
    await asyncio.sleep(1)


async def test_asyncio_timers_in_a_held_run_fail_it_plainly() -> None:
    engine = FakeEngine(asyncio_timer, live_runs=4)
    await engine.activate()
    engine.complete_task("live-step_1", 0)
    answer = await engine._answer(engine.activation())

    assert engine.continued == [False, True]
    assert "ctx.sleep" in answer.workflow_failed.message


def _run_ref() -> dict[str, object]:
    return {"workflow_id": "wf-1", "run_id": "run-1", "workflow_type": "live-steps"}


@pytest.mark.parametrize(
    "resolution",
    [
        {"sequence": 3, "cancel": {"reason": "stop"}},
        {"sequence": 3, "update": {"update_id": "u1", "name": "rename"}},
    ],
)
def test_a_continuation_with_a_cancel_or_an_update_is_run_from_the_start(
    resolution: dict[str, object],
) -> None:
    full = load_activation(
        message(
            {
                "run": _run_ref(),
                "resolutions": [{"sequence": 1, "started": {"attempt": 1}}],
            }
        ),
        "default",
    )
    continuation = message(
        {"run": _run_ref(), "resolutions": [resolution], "continues": True, "resumes_after": 2}
    )
    with pytest.raises(ProtocolRefusalError) as refused:
        continue_activation(continuation, full.context)
    assert refused.value.kind == "run_not_held"


async def test_a_worker_without_live_runs_answers_a_continuation_not_held() -> None:
    answer = await _worker(0).run_activation(
        message({"run": _run_ref(), "resolutions": [], "continues": True, "resumes_after": 2})
    )
    assert answer.protocol_error.kind == kernel.PROTOCOL_ERROR_KIND_RUN_NOT_HELD


def test_the_builder_sets_live_runs_and_reads_them_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from orcher.worker.builder import WorkerBuilder

    def built() -> WorkerBuilder:
        return WorkerBuilder().server_url("http://localhost:50051").task_queue("q")

    monkeypatch.delenv("ORCHER_MAX_LIVE_RUNS", raising=False)
    assert built().build().config.max_live_runs == 0
    assert built().max_live_runs(50).build().config.max_live_runs == 50
    monkeypatch.setenv("ORCHER_MAX_LIVE_RUNS", "200")
    assert built().build().config.max_live_runs == 200
    assert built().max_live_runs(5).build().config.max_live_runs == 5


picked: list[int] = []


@workflow(name="live-pick")
async def with_pick(ctx: WorkflowContext) -> list[int]:
    async def pick() -> int:
        picked.append(7)
        return 7

    first = await ctx.execute_task(step, n=1)
    value = await ctx.execute("pick", pick)
    return [first, value]


async def test_a_verify_activation_leaves_a_held_run_as_it_was() -> None:
    # A release check replays the run under the code being checked, which need
    # not be the code running it: the run's held code stays, and goes on
    # running the closures its history does not record.
    picked.clear()
    engine = FakeEngine(with_pick, live_runs=4)
    await engine.activate()
    engine.complete_task("live-step_1", 1)

    verify = message(engine.activation())
    verify.mode = kernel.ACTIVATION_MODE_VERIFY
    await engine.worker.run_activation(verify)
    assert picked == []
    assert len(engine.worker._live_runs) == 1  # type: ignore[arg-type]

    await engine.activate()

    assert engine.continued == [False, True]
    assert picked == [7]
    assert engine.completed == [1, 7]
