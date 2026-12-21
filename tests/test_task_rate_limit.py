"""A task call's provider rate limit, both ways.

``ctx.execute_task(...).rate_limit(key, cost)`` sends the limit to
the kernel with the task. The task reads it from its context, records what it
actually used, and reports a provider's refusal by raising
``RateLimitedError``; both reach the engine with the task's outcome.
"""

from __future__ import annotations

import asyncio
import itertools
import json
import warnings
from datetime import timedelta
from typing import Any

import pytest

from orcher import RateLimit, RateLimitedError, TaskContext, WorkflowContext, task, workflow
from orcher._proto import host_pb2
from orcher.decorators import GlobalRegistry
from orcher.worker.config import WorkerConfig
from orcher.worker.worker import Worker
from orcher.workflow.task_call import TaskCall
from tests.support.messages import answered, task_message

_names = itertools.count()
seen: list[RateLimit | None] = []


@task(name="rate-limit-ask-model")
async def ask_model(ctx: TaskContext, prompt: str) -> str:
    seen.append(ctx.rate_limit)
    ctx.record_rate_limit_use(830)
    return prompt


@task(name="rate-limit-refused")
async def refused(ctx: TaskContext, prompt: str) -> str:
    raise RateLimitedError(timedelta(seconds=20), "429 Too Many Requests")


def _payload(value: Any) -> dict[str, Any]:
    return {"data": list(json.dumps(value).encode()), "metadata": {"encoding": list(b"json")}}


def _activation(workflow_type: str) -> dict[str, Any]:
    return {
        "activation_id": [1],
        "run": {
            "workflow_id": "chat-1",
            "run_id": "run-1",
            "workflow_type": workflow_type,
            "task_queue": "q",
            "namespace": "ns",
        },
        "resolutions": [
            {
                "step_id": "",
                "at_ms": 1_700_000_000_000,
                "replaying": False,
                "started": {"input": [_payload({})], "attempt": 1},
            }
        ],
        "queries": [],
    }


async def _scheduled(flow: Any) -> list[dict[str, Any]]:
    """Each task ``flow`` schedules, as the kernel gets it."""
    registry = GlobalRegistry.get_instance()
    # Other tests reset the global registry.
    if registry.get_task(ask_model.__orcher_task__.name) is None:
        registry.register_task(ask_model.__orcher_task__)
    name = f"task-rate-limit-{next(_names)}"
    workflow(name=name)(flow)
    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    worker._workflow_handlers[name] = registry.get_workflow(name)
    answer = await answered(worker, _activation(name))
    assert "protocol_error" not in answer, answer
    return [c["run_task"] for c in answer["commands"] if "run_task" in c]


async def test_a_calls_rate_limit_reaches_the_kernel() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        await ctx.execute_task(ask_model, prompt="hi").rate_limit("openai", cost=1200)

    (scheduled,) = await _scheduled(flow)
    assert scheduled["rate_limit"]["key"] == "openai"
    assert int(scheduled["rate_limit"]["cost"]) == 1200


async def test_calls_with_options_gather_like_any_coroutines() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        first = asyncio.create_task(
            ctx.execute_task(ask_model, prompt="a").rate_limit("key-a", 10)
        )
        await asyncio.gather(first, ctx.execute_task(ask_model, prompt="b").rate_limit("key-b", 10))

    scheduled = await _scheduled(flow)
    assert [s["rate_limit"]["key"] for s in scheduled] == ["key-a", "key-b"]


@task(name="rate-limit-named-inputs")
async def named_inputs(ctx: TaskContext, priority: str, timeout: int) -> str:
    return priority


async def test_option_names_are_a_tasks_own_inputs_when_it_takes_them() -> None:
    registry = GlobalRegistry.get_instance()
    if registry.get_task(named_inputs.__orcher_task__.name) is None:
        registry.register_task(named_inputs.__orcher_task__)

    async def flow(ctx: WorkflowContext) -> None:
        await ctx.execute_task(named_inputs, priority="high", timeout=5).priority(3)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        (scheduled,) = await _scheduled(flow)
    assert int(scheduled.get("priority", 0)) == 3
    sent = json.loads(bytes(scheduled["input"][0]["data"]))
    assert sent == {"priority": "high", "timeout": 5}


async def test_an_option_keyword_still_works_but_is_deprecated() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        await ctx.execute_task(ask_model, prompt="hi", priority=7)

    with pytest.warns(DeprecationWarning, match="priority"):
        (scheduled,) = await _scheduled(flow)
    assert int(scheduled["priority"]) == 7
    assert json.loads(bytes(scheduled["input"][0]["data"])) == {"prompt": "hi"}


def test_options_are_set_before_the_call_runs() -> None:
    call = TaskCall(lambda _options: asyncio.sleep(0))
    call.send(None)
    with pytest.raises(RuntimeError):
        call.priority(1)
    call.close()


async def test_a_call_without_one_sends_none() -> None:
    async def flow(ctx: WorkflowContext) -> None:
        await ctx.execute_task(ask_model, prompt="hi")

    (scheduled,) = await _scheduled(flow)
    assert "rate_limit" not in scheduled


@pytest.mark.parametrize(("key", "cost"), [(" ", 1), ("openai", -1), ("openai", 1.5)])
def test_a_limit_needs_a_key_and_a_whole_cost(key: str, cost: Any) -> None:
    with pytest.raises(ValueError):
        RateLimit(key, cost)


class _Host:
    """The worker host calls a task makes; no cancellation ever comes."""

    def __init__(self) -> None:
        self.outcomes: list[host_pb2.TaskOutcome] = []

    def heartbeat(self, heartbeat: bytes) -> bytes:
        return b""

    async def task_cancelled(self, token: bytes) -> bool:
        await asyncio.Event().wait()
        return False

    async def complete_task(self, outcome: bytes) -> None:
        self.outcomes.append(host_pb2.TaskOutcome.FromString(outcome))


async def _outcome(handler: Any, rate_limit: tuple[str, int] | None) -> host_pb2.TaskOutcome:
    name = handler.__orcher_task__.name
    worker = Worker(WorkerConfig(server_url="http://localhost:50051", task_queue="q"))
    host = _Host()
    worker._host = host
    worker._task_handlers[name] = handler.__orcher_task__
    assignment = task_message(
        {
            "task_id": f"{name}_0",
            "task_type": name,
            "token": list(b"tok"),
            "input": list(json.dumps({"prompt": "hi"}).encode()),
        }
    )
    if rate_limit is not None:
        assignment.rate_limit.key, assignment.rate_limit.cost = rate_limit
    await worker._handle_task(assignment)
    assert len(host.outcomes) == 1
    return host.outcomes[0]


async def test_a_task_reads_its_limit_and_reports_what_it_used() -> None:
    seen.clear()
    outcome = await _outcome(ask_model, ("openai", 1200))
    assert seen == [RateLimit("openai", 1200)]
    assert outcome.WhichOneof("result") == "value"
    assert outcome.rate_limit_used_cost == 830
    assert not outcome.HasField("rate_limited_for")


async def test_a_providers_refusal_reaches_the_engine_with_its_wait() -> None:
    outcome = await _outcome(refused, ("openai", 1200))
    assert outcome.WhichOneof("result") == "failure"
    assert outcome.failure.error_type == "RateLimited"
    assert not outcome.failure.non_retryable
    assert outcome.failure.message == "429 Too Many Requests"
    assert outcome.rate_limited_for.ToTimedelta() == timedelta(seconds=20)


async def test_a_task_without_a_limit_has_none() -> None:
    seen.clear()
    outcome = await _outcome(ask_model, None)
    assert seen == [None]
    # Recorded, but there is no limit to correct: the engine reads it only
    # for a task that has one.
    assert outcome.rate_limit_used_cost == 830
