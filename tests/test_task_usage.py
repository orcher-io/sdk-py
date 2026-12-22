"""What a task attempt used of a model, and the headers a call sends.

``ctx.record_usage(input, output)`` records one model call's tokens, with
why it stopped and what it cost chained on. Calls add up, and the sum reaches
the engine with the attempt's outcome, whatever its result.
``ctx.execute_task(...).header(name, value)`` sends a JSON header with the
task, such as ``orcher.llm``.
"""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

import pytest

from orcher import TaskContext, WorkflowContext, task
from orcher.task.usage import TaskUsage, UsageRecord
from tests.test_task_rate_limit import _outcome, _scheduled, ask_model


@task(name="usage-agent-loop")
async def agent_loop(ctx: TaskContext, prompt: str) -> str:
    ctx.record_usage(1000, 120).finish_reason("tool_calls").cost(0.0041, "USD")
    ctx.record_usage(1300, 250).finish_reason("stop").cost("0.0059", "USD")
    return prompt


@task(name="usage-then-fails")
async def then_fails(ctx: TaskContext, prompt: str) -> str:
    ctx.record_usage(500, 0).finish_reason("length")
    raise ValueError("the reply did not parse")


async def test_an_agent_loops_calls_add_up_on_its_outcome() -> None:
    outcome = await _outcome(agent_loop, None)
    assert outcome.WhichOneof("result") == "value"
    usage = outcome.usage
    assert (usage.input_tokens, usage.output_tokens) == (2300, 370)
    assert usage.finish_reason == "stop"
    assert (usage.cost_micros, usage.currency) == (10_000, "USD")


async def test_a_failed_attempt_still_reports_what_it_used() -> None:
    outcome = await _outcome(then_fails, None)
    assert outcome.WhichOneof("result") == "failure"
    assert (outcome.usage.input_tokens, outcome.usage.finish_reason) == (500, "length")
    assert outcome.usage.cost_micros == 0


async def test_an_attempt_that_records_nothing_sends_none() -> None:
    outcome = await _outcome(ask_model, None)
    assert not outcome.HasField("usage")


@pytest.mark.parametrize(
    ("amount", "micros"),
    [(0.0041, 4100), ("0.0000005", 0), (Decimal("1.2345675"), 1_234_568), (2, 2_000_000)],
)
def test_a_cost_is_kept_exact_to_a_millionth(amount: Any, micros: int) -> None:
    usage = TaskUsage()
    UsageRecord(usage).cost(amount, "EUR")
    assert (usage.cost_micros, usage.currency) == (micros, "EUR")


@pytest.mark.parametrize(
    ("amount", "currency"), [(1, "usd"), (1, "US"), (-1, "USD"), (float("nan"), "USD")]
)
def test_a_cost_needs_a_currency_code_and_an_amount_of_0_or_more(
    amount: Any, currency: str
) -> None:
    with pytest.raises(ValueError):
        UsageRecord(TaskUsage()).cost(amount, currency)


def test_one_attempts_costs_share_a_currency() -> None:
    record = UsageRecord(TaskUsage()).cost(1, "USD")
    with pytest.raises(ValueError, match="same currency"):
        record.cost(1, "EUR")


def test_tokens_are_whole_numbers_and_a_finish_reason_is_short() -> None:
    ctx = TaskContext(info=None)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        ctx.record_usage(-1, 0)
    with pytest.raises(ValueError):
        ctx.record_usage(1.5, 0)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        ctx.record_usage(1, 1).finish_reason("x" * 129)


async def test_a_calls_header_reaches_the_kernel_as_json() -> None:
    llm = {"kind": "llm", "provider": "openai", "model": "gpt-4o"}

    async def flow(ctx: WorkflowContext) -> None:
        await (
            ctx.execute_task(ask_model, prompt="hi")
            .header("orcher.llm", {"kind": "draft"})
            .header("orcher.llm", llm)
        )

    (scheduled,) = await _scheduled(flow)
    headers = scheduled["headers"]
    assert list(headers) == ["orcher.llm"]
    assert json.loads(bytes(headers["orcher.llm"]["data"])) == llm


def test_a_header_needs_a_name_and_a_json_value() -> None:
    from orcher.workflow.task_call import TaskCall

    call: TaskCall[Any] = TaskCall(lambda _options: None)  # type: ignore[arg-type,return-value]
    with pytest.raises(ValueError):
        call.header(" ", 1)
    with pytest.raises(TypeError):
        call.header("x", object())
