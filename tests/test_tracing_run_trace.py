"""One trace for each workflow run, with IDs every Orcher SDK derives alike."""

from __future__ import annotations

import contextlib
import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

pytest.importorskip("opentelemetry.sdk")

from opentelemetry.sdk.trace import TracerProvider  # noqa: E402
from opentelemetry.sdk.trace.export import SimpleSpanProcessor  # noqa: E402
from opentelemetry.sdk.trace.export.in_memory_span_exporter import (  # noqa: E402
    InMemorySpanExporter,
)

from orcher.errors import WorkflowSuspendedError  # noqa: E402
from orcher.interceptors.base import InterceptorContext  # noqa: E402
from orcher.interceptors.builtin.tracing import (  # noqa: E402
    RunIdGenerator,
    TaskTracingInterceptor,
    WorkflowTracingInterceptor,
    run_trace_ids,
)


def test_run_ids_are_the_sha256_of_the_run_id() -> None:
    digest = hashlib.sha256(b"run-1").digest()
    assert run_trace_ids("run-1") == (
        int.from_bytes(digest[:16], "big"),
        int.from_bytes(digest[16:24], "big"),
    )


def _traced(id_generator: Any) -> tuple[InMemorySpanExporter, Any]:
    exporter = InMemorySpanExporter()
    provider = TracerProvider(id_generator=id_generator) if id_generator else TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    return exporter, provider.get_tracer("test")


async def _run_once(tracer: Any) -> None:
    workflow = WorkflowTracingInterceptor(tracer=tracer)
    task = TaskTracingInterceptor(tracer=tracer)
    ctx = InterceptorContext(
        workflow_id="order-7",
        run_id="run-1",
        workflow_type="order",
        run_started_at=datetime.now(UTC) - timedelta(seconds=5),
    )

    async def waits(data: Any) -> Any:
        raise WorkflowSuspendedError("waiting for charge")

    async def done(data: Any) -> int:
        return 1

    # The first activation waits for a task, which runs, and a second ends
    # the run.
    with pytest.raises(WorkflowSuspendedError):
        await workflow.intercept_execute(ctx, None, waits)
    await task.intercept_execute(ctx.with_task("charge", "t-1"), None, done)
    await workflow.intercept_execute(ctx, None, done)


@pytest.mark.asyncio
async def test_a_run_is_one_trace_with_its_span_the_parent_of_its_tasks() -> None:
    exporter, tracer = _traced(RunIdGenerator())
    await _run_once(tracer)

    trace_id, span_id = run_trace_ids("run-1")
    spans = {span.name: span for span in exporter.get_finished_spans()}
    # The activation that waited sent no span: the run's is sent once.
    assert sorted(spans) == ["task.charge", "workflow.order"]
    run, charge = spans["workflow.order"], spans["task.charge"]
    assert run.context.trace_id == charge.context.trace_id == trace_id
    assert run.context.span_id == span_id
    assert run.parent is None
    assert charge.parent is not None and charge.parent.span_id == span_id
    # From when the run started, not when its last activation did.
    assert (run.end_time - run.start_time) / 1e9 >= 5


@pytest.mark.asyncio
async def test_without_the_id_generator_the_spans_still_share_the_trace() -> None:
    exporter, tracer = _traced(None)
    await _run_once(tracer)

    trace_id, _ = run_trace_ids("run-1")
    assert {span.context.trace_id for span in exporter.get_finished_spans()} == {trace_id}


@pytest.mark.asyncio
async def test_the_run_span_carries_its_outcome_and_a_cancel_is_not_an_error() -> None:
    from opentelemetry.trace import StatusCode

    from orcher.errors import ErrorCode

    class WorkflowCanceledError(Exception):
        code = ErrorCode.WORKFLOW_CANCELED

    exporter, tracer = _traced(RunIdGenerator())
    workflow = WorkflowTracingInterceptor(tracer=tracer)

    async def done(data: Any) -> int:
        return 1

    async def cancelled(data: Any) -> Any:
        raise WorkflowCanceledError("cancelled")

    async def fails(data: Any) -> Any:
        raise RuntimeError("boom")

    for run_id, body in (("run-ok", done), ("run-cancel", cancelled), ("run-fail", fails)):
        ctx = InterceptorContext(workflow_id="w", run_id=run_id, workflow_type="order")
        with contextlib.suppress(Exception):
            await workflow.intercept_execute(ctx, None, body)

    spans = {
        span.attributes["orcher.workflow.run_id"]: span for span in exporter.get_finished_spans()
    }
    assert spans["run-ok"].attributes["orcher.outcome"] == "completed"
    assert spans["run-ok"].status.status_code == StatusCode.OK
    assert spans["run-cancel"].attributes["orcher.outcome"] == "cancelled"
    assert spans["run-cancel"].status.status_code == StatusCode.UNSET
    assert spans["run-fail"].attributes["orcher.outcome"] == "failed"
    assert spans["run-fail"].status.status_code == StatusCode.ERROR


@pytest.mark.asyncio
async def test_a_run_inside_another_span_still_has_its_own_trace() -> None:
    exporter, tracer = _traced(RunIdGenerator())
    with tracer.start_as_current_span("outside"):
        await _run_once(tracer)

    trace_id, span_id = run_trace_ids("run-1")
    run = next(s for s in exporter.get_finished_spans() if s.name == "workflow.order")
    assert run.context.trace_id == trace_id
    assert run.context.span_id == span_id
    assert run.parent is None
