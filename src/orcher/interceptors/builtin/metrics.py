"""Metrics interceptor for workflow and task executions."""

import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

from orcher.errors import ErrorCode, WorkflowSuspendedError
from orcher.errors.workflow import _RestartingFreshError
from orcher.interceptors.base import (
    ExecutionInfo,
    InterceptorContext,
    NextFn,
    TaskInterceptor,
    WorkflowInterceptor,
    run_seconds,
)


@dataclass
class MetricPoint:
    """A single metric data point."""

    name: str
    value: float
    tags: dict[str, str] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)


@dataclass
class ExecutionMetrics:
    """Aggregated execution metrics for one workflow type or task name.

    Durations are in seconds.
    """

    total_count: int = 0
    success_count: int = 0
    error_count: int = 0
    total_duration: float = 0.0
    min_duration: float = float("inf")
    max_duration: float = 0.0

    @property
    def avg_duration(self) -> float:
        """Average duration in seconds."""
        if self.total_count == 0:
            return 0.0
        return self.total_duration / self.total_count

    @property
    def success_rate(self) -> float:
        """Success rate as a percentage."""
        if self.total_count == 0:
            return 0.0
        return (self.success_count / self.total_count) * 100

    def record(self, duration: float, success: bool) -> None:
        """Record an execution that took ``duration`` seconds."""
        self.total_count += 1
        if success:
            self.success_count += 1
        else:
            self.error_count += 1
        self.total_duration += duration
        self.min_duration = min(self.min_duration, duration)
        self.max_duration = max(self.max_duration, duration)


class MetricsCollector(ABC):
    """Abstract interface for collecting metrics."""

    @abstractmethod
    def record_counter(
        self,
        name: str,
        value: float = 1.0,
        tags: dict[str, str] | None = None,
    ) -> None:
        """Record a counter metric."""
        pass

    @abstractmethod
    def record_gauge(
        self,
        name: str,
        value: float,
        tags: dict[str, str] | None = None,
    ) -> None:
        """Record a gauge metric."""
        pass

    @abstractmethod
    def record_histogram(
        self,
        name: str,
        value: float,
        tags: dict[str, str] | None = None,
    ) -> None:
        """Record a histogram metric."""
        pass


class InMemoryMetricsCollector(MetricsCollector):
    """In-memory metrics collector for testing and development.

    Not thread-safe; use it from a single event loop.
    """

    def __init__(self) -> None:
        self._counters: dict[str, list[MetricPoint]] = {}
        self._gauges: dict[str, list[MetricPoint]] = {}
        self._histograms: dict[str, list[MetricPoint]] = {}
        self._workflow_metrics: dict[str, ExecutionMetrics] = {}
        self._task_metrics: dict[str, ExecutionMetrics] = {}

    def record_counter(
        self,
        name: str,
        value: float = 1.0,
        tags: dict[str, str] | None = None,
    ) -> None:
        if name not in self._counters:
            self._counters[name] = []
        self._counters[name].append(MetricPoint(name, value, tags or {}))

    def record_gauge(
        self,
        name: str,
        value: float,
        tags: dict[str, str] | None = None,
    ) -> None:
        if name not in self._gauges:
            self._gauges[name] = []
        self._gauges[name].append(MetricPoint(name, value, tags or {}))

    def record_histogram(
        self,
        name: str,
        value: float,
        tags: dict[str, str] | None = None,
    ) -> None:
        if name not in self._histograms:
            self._histograms[name] = []
        self._histograms[name].append(MetricPoint(name, value, tags or {}))

    def get_counter(self, name: str) -> list[MetricPoint]:
        """Get all recorded counter values."""
        return self._counters.get(name, [])

    def get_counter_total(self, name: str) -> float:
        """Get the sum of all counter values."""
        return sum(p.value for p in self._counters.get(name, []))

    def get_gauge(self, name: str) -> list[MetricPoint]:
        """Get all recorded gauge values."""
        return self._gauges.get(name, [])

    def get_gauge_latest(self, name: str) -> float | None:
        """Get the latest gauge value."""
        gauges = self._gauges.get(name, [])
        if not gauges:
            return None
        return gauges[-1].value

    def get_histogram(self, name: str) -> list[MetricPoint]:
        """Get all recorded histogram values."""
        return self._histograms.get(name, [])

    def record_workflow_execution(
        self,
        workflow_type: str,
        duration: float,
        success: bool,
    ) -> None:
        """Record a workflow run that took ``duration`` seconds."""
        if workflow_type not in self._workflow_metrics:
            self._workflow_metrics[workflow_type] = ExecutionMetrics()
        self._workflow_metrics[workflow_type].record(duration, success)

    def record_task_execution(
        self,
        task_name: str,
        duration: float,
        success: bool,
    ) -> None:
        """Record a task attempt that took ``duration`` seconds."""
        if task_name not in self._task_metrics:
            self._task_metrics[task_name] = ExecutionMetrics()
        self._task_metrics[task_name].record(duration, success)

    def get_workflow_metrics(self, workflow_type: str) -> ExecutionMetrics | None:
        """Get metrics for a workflow type."""
        return self._workflow_metrics.get(workflow_type)

    def get_task_metrics(self, task_name: str) -> ExecutionMetrics | None:
        """Get metrics for a task."""
        return self._task_metrics.get(task_name)

    def get_all_workflow_metrics(self) -> dict[str, ExecutionMetrics]:
        """Get all workflow metrics."""
        return dict(self._workflow_metrics)

    def get_all_task_metrics(self) -> dict[str, ExecutionMetrics]:
        """Get all task metrics."""
        return dict(self._task_metrics)

    def clear(self) -> None:
        """Clear all metrics."""
        self._counters.clear()
        self._gauges.clear()
        self._histograms.clear()
        self._workflow_metrics.clear()
        self._task_metrics.clear()


# Metric names, the same in every Orcher SDK.
WORKFLOW_STARTED = "orcher.worker.workflow.started"
WORKFLOW_COMPLETED = "orcher.worker.workflow.completed"
WORKFLOW_FAILED = "orcher.worker.workflow.failed"
WORKFLOW_DURATION = "orcher.worker.workflow.duration"
TASK_STARTED = "orcher.worker.task.started"
TASK_COMPLETED = "orcher.worker.task.completed"
TASK_FAILED = "orcher.worker.task.failed"
TASK_RETRY = "orcher.worker.task.retry"
TASK_DURATION = "orcher.worker.task.duration"


class WorkflowMetricsInterceptor(WorkflowInterceptor):
    """Interceptor that counts and times workflow runs.

    A run is counted once, however many activations it takes: started on the
    activation that begins it, and completed or failed on the one that ends
    it. Its duration, in seconds, runs from when the run started. Labels are
    the workflow type and, on the duration, the outcome, never the workflow
    ID, which would make a new time series for every run.
    """

    def __init__(self, collector: MetricsCollector) -> None:
        self._collector = collector

    @property
    def order(self) -> int:
        return 10  # System level, runs early

    async def intercept_execute(
        self,
        context: InterceptorContext,
        input_data: Any,
        next_fn: NextFn,
    ) -> Any:
        workflow_type = context.workflow_type
        tags = {"orcher.workflow.type": workflow_type}

        if not context.is_replaying:
            self._collector.record_counter(WORKFLOW_STARTED, tags=tags)

        start_time = time.perf_counter()
        try:
            result = await next_fn(input_data)
        except _RestartingFreshError:
            self._record_end(context, tags, start_time, "restarted_fresh")
            raise
        except WorkflowSuspendedError:
            # The run is waiting for work to finish: it has not ended.
            raise
        except BaseException as e:
            cancelled = getattr(e, "code", None) == ErrorCode.WORKFLOW_CANCELED
            self._record_end(context, tags, start_time, "cancelled" if cancelled else "failed")
            raise
        self._record_end(context, tags, start_time, "completed")
        return result

    def _record_end(
        self,
        context: InterceptorContext,
        tags: dict[str, str],
        start_time: float,
        outcome: str,
    ) -> None:
        """A run ended. One cancelled or restarted fresh is timed with that
        outcome, and counted neither completed nor failed."""
        duration = run_seconds(context, start_time)
        if outcome == "completed":
            self._collector.record_counter(WORKFLOW_COMPLETED, tags=tags)
        elif outcome == "failed":
            self._collector.record_counter(WORKFLOW_FAILED, tags=tags)
        self._collector.record_histogram(
            WORKFLOW_DURATION, duration, tags={**tags, "orcher.outcome": outcome}
        )

        # Only the in-memory collector keeps per-type aggregates.
        if isinstance(self._collector, InMemoryMetricsCollector) and outcome in (
            "completed",
            "failed",
        ):
            self._collector.record_workflow_execution(
                context.workflow_type, duration, outcome == "completed"
            )


class TaskMetricsInterceptor(TaskInterceptor):
    """Interceptor that counts and times task attempts.

    Labels are the task name and, on the duration, the outcome. Durations are
    in seconds.
    """

    def __init__(self, collector: MetricsCollector) -> None:
        self._collector = collector

    @property
    def order(self) -> int:
        return 10  # System level, runs early

    async def intercept_execute(
        self,
        context: InterceptorContext,
        input_data: Any,
        next_fn: NextFn,
    ) -> Any:
        task_name = context.task_name or "unknown"
        tags = {"orcher.task.name": task_name}

        self._collector.record_counter(TASK_STARTED, tags=tags)

        start_time = time.perf_counter()
        success = False
        try:
            result = await next_fn(input_data)
            success = True
            return result
        finally:
            duration = time.perf_counter() - start_time
            self._collector.record_counter(TASK_COMPLETED if success else TASK_FAILED, tags=tags)
            self._collector.record_histogram(
                TASK_DURATION,
                duration,
                tags={**tags, "orcher.outcome": "completed" if success else "failed"},
            )

            # Only the in-memory collector keeps per-type aggregates.
            if isinstance(self._collector, InMemoryMetricsCollector):
                self._collector.record_task_execution(task_name, duration, success)

    async def on_retry(
        self,
        context: InterceptorContext,
        info: ExecutionInfo,
        attempt: int,
        max_attempts: int,
    ) -> None:
        """Count a retried attempt."""
        self._collector.record_counter(
            TASK_RETRY, tags={"orcher.task.name": context.task_name or "unknown"}
        )


class MetricsInterceptor:
    """Factory for creating workflow and task metrics interceptors.

    Example usage:
        collector = InMemoryMetricsCollector()
        metrics = MetricsInterceptor(collector)
        service = (
            Worker.builder()
            .workflow_interceptor(metrics.workflow())
            .task_interceptor(metrics.task())
            .build()
        )

        # Later, query metrics:
        workflow_metrics = collector.get_workflow_metrics("MyWorkflow")
        print(f"Success rate: {workflow_metrics.success_rate}%")
        print(f"Average: {workflow_metrics.avg_duration:.3f} s")
    """

    def __init__(self, collector: MetricsCollector | None = None) -> None:
        self._collector = collector or InMemoryMetricsCollector()

    @property
    def collector(self) -> MetricsCollector:
        """Get the underlying metrics collector."""
        return self._collector

    def workflow(self) -> WorkflowMetricsInterceptor:
        """Create a workflow metrics interceptor."""
        return WorkflowMetricsInterceptor(self._collector)

    def task(self) -> TaskMetricsInterceptor:
        """Create a task metrics interceptor."""
        return TaskMetricsInterceptor(self._collector)
