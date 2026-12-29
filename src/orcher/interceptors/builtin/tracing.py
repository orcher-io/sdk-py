"""OpenTelemetry tracing interceptors for workflow and task executions.

The interceptors create one span per workflow or task execution. OpenTelemetry
is optional: without it installed, they pass executions through untouched.

Example usage:

    from orcher.interceptors.builtin import TracingInterceptor

    # Requires the opentelemetry-api and opentelemetry-sdk packages.
    tracing = TracingInterceptor(service_name="my-service")

    service = (
        Worker.builder()
        .workflow_interceptor(tracing.workflow())
        .task_interceptor(tracing.task())
        .build()
    )
"""

import contextlib
import contextvars
import hashlib
from datetime import datetime
from typing import Any

from orcher.errors import ErrorCode, WorkflowSuspendedError
from orcher.errors.workflow import _RestartingFreshError
from orcher.interceptors.base import (
    ExecutionInfo,
    InterceptorContext,
    NextFn,
    TaskInterceptor,
    WorkflowInterceptor,
)

__all__ = [
    "RunIdGenerator",
    "run_trace_ids",
    "TracingInterceptor",
    "WorkflowTracingInterceptor",
    "TaskTracingInterceptor",
]

# OpenTelemetry is an optional dependency.
OTEL_AVAILABLE = False
_trace_module: Any = None
_SpanKind: Any = None
_Status: Any = None
_StatusCode: Any = None
_Context: Any = None

try:
    from opentelemetry import trace as _trace_mod  # type: ignore[import-not-found]
    from opentelemetry.context import Context as _OtelContext  # type: ignore[import-not-found]
    from opentelemetry.trace import SpanKind, Status, StatusCode  # type: ignore[import-not-found]

    OTEL_AVAILABLE = True
    _trace_module = _trace_mod
    _SpanKind = SpanKind
    _Status = Status
    _StatusCode = StatusCode
    _Context = _OtelContext
except ImportError:
    pass

_RandomIdGenerator: Any = None
with contextlib.suppress(ImportError):
    from opentelemetry.sdk.trace.id_generator import (  # type: ignore[import-not-found]
        RandomIdGenerator as _RandomIdGenerator,
    )


def run_trace_ids(run_id: str) -> tuple[int, int]:
    """The trace ID and the workflow span's ID of a run, the same in every
    Orcher SDK: bytes 0 to 15 and 16 to 23 of the SHA-256 of the run ID. Every
    span of a run lands in one trace, whichever workers did its work, and
    whichever language they are written in."""
    digest = hashlib.sha256(run_id.encode()).digest()
    return int.from_bytes(digest[:16], "big"), int.from_bytes(digest[16:24], "big")


# The IDs the next span the workflow interceptor starts is to have.
_run_span_ids: contextvars.ContextVar[tuple[int, int] | None] = contextvars.ContextVar(
    "orcher_run_span_ids", default=None
)


class RunIdGenerator:
    """An OpenTelemetry ID generator that gives each workflow run's span the
    IDs :func:`run_trace_ids` names, and every other span random ones.

    Give it to the tracer provider, ``TracerProvider(id_generator=RunIdGenerator())``,
    so that a run's span is the parent of its tasks' spans. Without it they
    still share a trace, but a viewer shows their parent as missing.
    """

    def __init__(self) -> None:
        if _RandomIdGenerator is None:
            raise ImportError("RunIdGenerator needs the opentelemetry-sdk package")
        self._random = _RandomIdGenerator()

    def generate_trace_id(self) -> int:
        ids = _run_span_ids.get()
        return ids[0] if ids is not None else int(self._random.generate_trace_id())

    def generate_span_id(self) -> int:
        ids = _run_span_ids.get()
        return ids[1] if ids is not None else int(self._random.generate_span_id())

    def is_trace_id_random(self) -> bool:
        # A run's trace ID comes from a hash, which is as evenly spread.
        return True


def _run_parent(run_id: str) -> Any:
    """A context whose current span is the run's, as a remote parent: what
    the spans of a run's tasks, and its own span when the provider does not
    use :class:`RunIdGenerator`, are started in."""
    from opentelemetry.trace import (  # type: ignore[import-not-found]
        NonRecordingSpan,
        SpanContext,
        TraceFlags,
        set_span_in_context,
    )

    trace_id, span_id = run_trace_ids(run_id)
    parent = SpanContext(
        trace_id=trace_id,
        span_id=span_id,
        is_remote=True,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
    )
    return set_span_in_context(NonRecordingSpan(parent))


def _nanos(at: datetime | None) -> int | None:
    return int(at.timestamp() * 1_000_000_000) if at is not None else None


class WorkflowTracingInterceptor(WorkflowInterceptor):
    """Interceptor that creates OpenTelemetry spans for workflow executions."""

    def __init__(
        self,
        tracer: Any | None = None,
        service_name: str = "orcher",
        record_input: bool = False,
        record_output: bool = False,
    ) -> None:
        """Initialize the workflow tracing interceptor.

        Args:
            tracer: Optional OpenTelemetry Tracer. Defaults to a tracer from
                the global tracer provider.
            service_name: Service name for the tracer.
            record_input: Whether to record input data as span attributes.
            record_output: Whether to record output data as span attributes.
        """
        self._service_name = service_name
        self._record_input = record_input
        self._record_output = record_output
        self._tracer: Any | None = None

        if OTEL_AVAILABLE and _trace_module is not None:
            if tracer is not None:
                self._tracer = tracer
            else:
                self._tracer = _trace_module.get_tracer(service_name)

    @property
    def name(self) -> str:
        return "WorkflowTracingInterceptor"

    @property
    def order(self) -> int:
        # Tracing should run early to capture full execution
        return 10

    async def intercept_execute(
        self,
        context: InterceptorContext,
        input_data: Any,
        next_fn: NextFn,
    ) -> Any:
        """Intercept workflow execution and create a span."""
        if not OTEL_AVAILABLE or self._tracer is None:
            return await next_fn(input_data)

        span_name = f"workflow.{context.workflow_type}"

        # One span for the whole run, from when it started: every activation
        # starts it again with the same IDs, and only the one that ends the run
        # ends it, so it is sent once.
        uses_run_ids = isinstance(getattr(self._tracer, "id_generator", None), RunIdGenerator)
        token = _run_span_ids.set(run_trace_ids(context.run_id))
        try:
            span = self._tracer.start_span(
                span_name,
                # An empty context, not None: None would make whatever span is
                # current the parent, and the run would join that trace.
                context=_Context() if uses_run_ids else _run_parent(context.run_id),
                kind=_SpanKind.INTERNAL,
                start_time=_nanos(context.run_started_at),
            )
        finally:
            _run_span_ids.reset(token)
        span.set_attribute("orcher.workflow.id", context.workflow_id)
        span.set_attribute("orcher.workflow.run_id", context.run_id)
        span.set_attribute("orcher.workflow.type", context.workflow_type)

        if self._record_input and input_data is not None:
            span.set_attribute("orcher.workflow.input", str(input_data)[:1000])

        # Lets the on_* hooks add events to this span.
        context.set_attribute("otel.span", span)

        with _trace_module.use_span(span, end_on_exit=False, record_exception=False):
            try:
                result = await next_fn(input_data)
            except _RestartingFreshError:
                # Neither a success nor an error: no status.
                span.set_attribute("orcher.outcome", "restarted_fresh")
                span.end()
                raise
            except WorkflowSuspendedError:
                # The run waits: it has not ended, and this span is not sent.
                raise
            except Exception as e:
                if getattr(e, "code", None) == ErrorCode.WORKFLOW_CANCELED:
                    span.set_attribute("orcher.outcome", "cancelled")
                else:
                    span.set_attribute("orcher.outcome", "failed")
                    span.set_status(_Status(_StatusCode.ERROR, str(e)))
                    span.record_exception(e)
                span.end()
                raise

        if self._record_output and result is not None:
            span.set_attribute("orcher.workflow.output", str(result)[:1000])
        span.set_attribute("orcher.outcome", "completed")
        span.set_status(_Status(_StatusCode.OK))
        span.end()
        return result

    async def on_enter(
        self,
        context: InterceptorContext,
        info: ExecutionInfo,
    ) -> None:
        """Add an event when workflow starts."""
        span = context.get_attribute("otel.span")
        if span is not None and OTEL_AVAILABLE:
            span.add_event("workflow.started")

    async def on_success(
        self,
        context: InterceptorContext,
        info: ExecutionInfo,
    ) -> None:
        """Add an event when workflow succeeds."""
        span = context.get_attribute("otel.span")
        if span is not None and OTEL_AVAILABLE:
            span.add_event("workflow.completed")

    async def on_error(
        self,
        context: InterceptorContext,
        info: ExecutionInfo,
    ) -> None:
        """Add an event when workflow fails."""
        span = context.get_attribute("otel.span")
        if span is not None and OTEL_AVAILABLE:
            span.add_event(
                "workflow.failed",
                attributes={"error": str(info.error) if info.error else "unknown"},
            )


class TaskTracingInterceptor(TaskInterceptor):
    """Interceptor that creates OpenTelemetry spans for task executions."""

    def __init__(
        self,
        tracer: Any | None = None,
        service_name: str = "orcher",
        record_input: bool = False,
        record_output: bool = False,
    ) -> None:
        """Initialize the task tracing interceptor.

        Args:
            tracer: Optional OpenTelemetry Tracer. Defaults to a tracer from
                the global tracer provider.
            service_name: Service name for the tracer.
            record_input: Whether to record input data as span attributes.
            record_output: Whether to record output data as span attributes.
        """
        self._service_name = service_name
        self._record_input = record_input
        self._record_output = record_output
        self._tracer: Any | None = None

        if OTEL_AVAILABLE and _trace_module is not None:
            if tracer is not None:
                self._tracer = tracer
            else:
                self._tracer = _trace_module.get_tracer(service_name)

    @property
    def name(self) -> str:
        return "TaskTracingInterceptor"

    @property
    def order(self) -> int:
        # Tracing should run early to capture full execution
        return 10

    async def intercept_execute(
        self,
        context: InterceptorContext,
        input_data: Any,
        next_fn: NextFn,
    ) -> Any:
        """Intercept task execution and create a span."""
        if not OTEL_AVAILABLE or self._tracer is None:
            return await next_fn(input_data)

        task_name = context.task_name or "unknown"
        span_name = f"task.{task_name}"

        # Under the run's span, in the run's trace.
        with self._tracer.start_as_current_span(
            span_name,
            context=_run_parent(context.run_id) if context.run_id else None,
            kind=_SpanKind.INTERNAL,
        ) as span:
            span.set_attribute("orcher.task.name", task_name)
            span.set_attribute("orcher.task.id", context.task_id or "")
            span.set_attribute("orcher.workflow.id", context.workflow_id)
            span.set_attribute("orcher.workflow.run_id", context.run_id)
            span.set_attribute("orcher.workflow.type", context.workflow_type)

            if self._record_input and input_data is not None:
                span.set_attribute("orcher.task.input", str(input_data)[:1000])

            # Lets on_retry add events to this span.
            context.set_attribute("otel.task.span", span)

            try:
                result = await next_fn(input_data)

                if self._record_output and result is not None:
                    span.set_attribute("orcher.task.output", str(result)[:1000])

                span.set_status(_Status(_StatusCode.OK))
                return result

            except Exception as e:
                span.set_status(_Status(_StatusCode.ERROR, str(e)))
                span.record_exception(e)
                raise

    async def on_retry(
        self,
        context: InterceptorContext,
        info: ExecutionInfo,
        attempt: int,
        max_attempts: int,
    ) -> None:
        """Add an event when task retries."""
        span = context.get_attribute("otel.task.span")
        if span is not None and OTEL_AVAILABLE:
            span.add_event(
                "task.retry",
                attributes={
                    "attempt": attempt,
                    "max_attempts": max_attempts,
                    "error": str(info.error) if info.error else "unknown",
                },
            )


class TracingInterceptor:
    """Factory for creating workflow and task tracing interceptors.

    Creates matched workflow and task interceptors that share one tracer and
    configuration.

    Example:
        tracing = TracingInterceptor(service_name="my-service")

        service = (
            Worker.builder()
            .workflow_interceptor(tracing.workflow())
            .task_interceptor(tracing.task())
            .build()
        )
    """

    def __init__(
        self,
        service_name: str = "orcher",
        record_input: bool = False,
        record_output: bool = False,
    ) -> None:
        """Initialize the tracing interceptor factory.

        Args:
            service_name: Service name for the tracer.
            record_input: Whether to record input data as span attributes.
            record_output: Whether to record output data as span attributes.
        """
        if not OTEL_AVAILABLE:
            import warnings

            warnings.warn(
                "OpenTelemetry packages not installed. Install with: "
                "pip install opentelemetry-api opentelemetry-sdk",
                ImportWarning,
                stacklevel=2,
            )

        self._service_name = service_name
        self._record_input = record_input
        self._record_output = record_output
        self._tracer: Any | None = None

        if OTEL_AVAILABLE and _trace_module is not None:
            self._tracer = _trace_module.get_tracer(service_name)

    def workflow(self) -> WorkflowTracingInterceptor:
        """Create a workflow tracing interceptor."""
        return WorkflowTracingInterceptor(
            tracer=self._tracer,
            service_name=self._service_name,
            record_input=self._record_input,
            record_output=self._record_output,
        )

    def task(self) -> TaskTracingInterceptor:
        """Create a task tracing interceptor."""
        return TaskTracingInterceptor(
            tracer=self._tracer,
            service_name=self._service_name,
            record_input=self._record_input,
            record_output=self._record_output,
        )

    @staticmethod
    def is_available() -> bool:
        """Check if OpenTelemetry is available."""
        return OTEL_AVAILABLE
