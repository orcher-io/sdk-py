"""
Test Workflow Environment for ORCHER Python SDK.

This module provides the TestWorkflowEnvironment class, which is the primary
entry point for testing workflows in-memory without a running server.
"""

from __future__ import annotations

import asyncio
import inspect
import uuid
import warnings
import zlib
from collections import deque
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Any, TypeVar

from orcher._duration import duration as check_duration
from orcher._internal.arguments import pack_arguments, unpack_arguments
from orcher.errors import ErrorCode, WorkflowError, WorkflowSuspendedError
from orcher.testing.mocks import MockTaskBuilder, MockTaskRegistry
from orcher.testing.time_controller import TimeController
from orcher.testing.types import (
    ChildWorkflowExecution,
    ExecutionStatus,
    ExecutionTrace,
    TaskExecution,
    TestEnvOptions,
    TestEnvStats,
    TestWorkflowOptions,
    TimerExecution,
    WorkflowEvent,
    WorkflowQuery,
)
from orcher.types import WorkflowExecution, WorkflowIdReusePolicy
from orcher.workflow.child import ChildWorkflowHandle
from orcher.workflow.child_call import (
    ChildWorkflowCall,
    ChildWorkflowCallOptions,
    _child_legacy_options,
)
from orcher.workflow.info import WorkflowInfo
from orcher.workflow.random import WorkflowRandom
from orcher.workflow.time import WorkflowTime

TInput = TypeVar("TInput")
TResult = TypeVar("TResult")


class TestWorkflowEnvironment:
    """
    Test environment for in-memory workflow execution.

    Provides a complete testing harness for workflows including:
    - In-memory workflow execution without a server
    - Task mocking with fluent API
    - Time control for deterministic testing
    - Execution history tracking
    - State inspection and assertions

    Example:
        >>> from orcher.testing import TestWorkflowEnvironment
        >>> from myapp.workflows import OrderWorkflow
        >>>
        >>> async def test_order_workflow():
        ...     env = TestWorkflowEnvironment()
        ...
        ...     # Mock task responses
        ...     env.mock_task("charge_card").returns({"charge_id": "ch_123"})
        ...     env.mock_task("reserve_inventory").returns({"reserved": True})
        ...
        ...     # Execute workflow
        ...     result = await env.execute_workflow(
        ...         OrderWorkflow,
        ...         {"order_id": "order-123", "amount": 99.99}
        ...     )
        ...
        ...     # Assertions
        ...     assert result["status"] == "completed"
        ...     env.assert_task_called("charge_card", times=1)
    """

    __test__ = False  # Prevent pytest from collecting this class

    def __init__(self, options: TestEnvOptions | None = None) -> None:
        """
        Create a new test workflow environment.

        Args:
            options: Environment configuration options

        Example:
            >>> env = TestWorkflowEnvironment(TestEnvOptions(
            ...     namespace="test",
            ...     task_queue="test-queue",
            ...     timeout=timedelta(seconds=5),
            ... ))
        """
        self._options = options or TestEnvOptions()
        self._mock_registry = MockTaskRegistry()
        self._time_controller = TimeController(self._options.initial_time)
        self._traces: dict[str, ExecutionTrace] = {}
        self._stats = TestEnvStats()
        # The context of each workflow run so far, by workflow id, and the
        # events sent to each workflow id, including ones not started yet.
        self._contexts: dict[str, TestWorkflowContext] = {}
        self._mailboxes: dict[str, _Mailbox] = {}

    @classmethod
    def create(cls, options: TestEnvOptions | None = None) -> TestWorkflowEnvironment:
        """
        Factory method to create a test environment.

        Args:
            options: Environment configuration options

        Returns:
            New TestWorkflowEnvironment instance

        Example:
            >>> env = TestWorkflowEnvironment.create(TestEnvOptions(
            ...     namespace="test",
            ...     initial_time=datetime(2025, 1, 1)
            ... ))
        """
        return cls(options)

    # =========================================================================
    # Workflow Execution
    # =========================================================================

    async def execute_workflow(
        self,
        workflow_class: Callable[..., Any],
        input_data: Any = None,
        options: TestWorkflowOptions | None = None,
    ) -> Any:
        """
        Execute a workflow with given input.

        The input reaches the workflow the way a worker passes it: a dict is
        spread as keyword arguments, ``None`` passes nothing, and any other
        value is passed as one positional argument.

        Args:
            workflow_class: A ``@workflow`` function, or a ``@workflow`` class
                with a ``run`` method
            input_data: Input data for the workflow
            options: Execution options

        Returns:
            Workflow result

        Raises:
            Exception: If workflow execution fails

        Example:
            >>> result = await env.execute_workflow(
            ...     OrderWorkflow,
            ...     {"order_id": "123", "amount": 99.99},
            ...     TestWorkflowOptions(workflow_id="test-wf-1")
            ... )
        """
        options = options or TestWorkflowOptions()
        workflow_id = options.workflow_id or f"test-{uuid.uuid4().hex[:8]}"
        _refuse_reuse(self._traces.get(workflow_id), options.id_reuse_policy)
        return await self._run(workflow_class, input_data, workflow_id, options)

    async def _run(
        self,
        workflow_class: Any,
        input_data: Any,
        workflow_id: str,
        options: TestWorkflowOptions,
    ) -> Any:
        """Run a workflow to its end, and again from the start each time it
        restarts fresh."""
        workflow_type = _workflow_type(workflow_class)

        trace = ExecutionTrace(
            workflow_id=workflow_id,
            workflow_type=workflow_type,
            status=ExecutionStatus.RUNNING,
            start_time=self._time_controller.now(),
            state=dict(options.initial_state or {}),
        )
        self._traces[workflow_id] = trace

        start_time = datetime.now()

        try:
            while True:
                # The test context routes every task call through the mock
                # registry, and every other durable call to this environment.
                context = TestWorkflowContext(
                    workflow_id=workflow_id,
                    workflow_type=workflow_type,
                    mock_registry=self._mock_registry,
                    time_controller=self._time_controller,
                    trace=trace,
                    stats=self._stats,
                    environment=self,
                    task_queue=options.task_queue or self._options.task_queue,
                )
                self._contexts[workflow_id] = context
                try:
                    result = await _call_workflow(workflow_class, context, input_data)
                except _RestartFreshError as restart:
                    # A new execution under the same workflow id, with a
                    # fresh history and the input it was given.
                    input_data = restart.input
                    if restart.workflow_type:
                        workflow_class = _registered_workflow(restart.workflow_type)
                    trace.restarts += 1
                    # A fresh history holds no state: the new execution
                    # starts with none, as it does on a worker.
                    trace.state.clear()
                    continue
                break

            trace.status = ExecutionStatus.COMPLETED
            trace.result = result
            trace.end_time = self._time_controller.now()

            self._stats.workflows_executed += 1
            self._stats.total_execution_time += datetime.now() - start_time

            return result

        except Exception as e:
            cancelled = isinstance(e, WorkflowError) and e.code == ErrorCode.WORKFLOW_CANCELED
            trace.status = ExecutionStatus.CANCELLED if cancelled else ExecutionStatus.FAILED
            trace.error = e
            trace.end_time = self._time_controller.now()

            self._stats.workflows_executed += 1
            self._stats.total_execution_time += datetime.now() - start_time

            raise

    async def start_workflow(
        self,
        workflow_class: Callable[..., Any],
        input_data: Any,
        options: TestWorkflowOptions | None = None,
    ) -> asyncio.Task[Any]:
        """
        Start a workflow without waiting for result.

        Returns a task that can be awaited later.

        Args:
            workflow_class: A ``@workflow`` function, or a ``@workflow`` class
                with a ``run`` method
            input_data: Workflow input
            options: Execution options

        Returns:
            Task that resolves with workflow result

        Example:
            >>> task = await env.start_workflow(LongWorkflow, input_data)
            >>> # Do other things...
            >>> await env.advance_time(timedelta(seconds=5))
            >>> result = await task

        The workflow runs until it first waits before this returns, so the
        events, queries and updates sent to it next find it waiting and its
        handlers registered.
        """
        running = asyncio.create_task(self.execute_workflow(workflow_class, input_data, options))
        await _let_run()
        return running

    # =========================================================================
    # Events, queries, updates and cancellation
    # =========================================================================

    async def send_event(self, workflow_id: str, event_name: str, data: Any = None) -> None:
        """
        Send an event to a workflow, as a client's ``send_event`` does.

        The workflow receives it from ``ctx.wait_for_event(event_name)``. An
        event sent before the workflow waits for it, or before it starts, is
        held until it does.

        Example:
            >>> running = await env.start_workflow(
            ...     ApprovalWorkflow, None, TestWorkflowOptions(workflow_id="approval-1")
            ... )
            >>> await env.send_event("approval-1", "approved", {"by": "ops"})
            >>> result = await running
        """
        self._mailbox(workflow_id).put(event_name, data)
        await _let_run()

    async def query_workflow(self, workflow_id: str, query_name: str, *args: Any) -> Any:
        """
        Run a workflow's query handler, registered with
        ``ctx.register_query_handler``, and answer what it returns. The
        handler is called with the workflow's context and then ``args``, as
        the worker calls it.

        Raises:
            ValueError: If the workflow has not run, or registered no handler
                by that name.
        """
        context, handler = self._handler(workflow_id, query_name, "query")
        # Called as the worker calls it: the workflow context first.
        result = handler(context, *args)
        if inspect.isawaitable(result):
            result = await result
        self._traces[workflow_id].queries_handled.append(
            WorkflowQuery(name=query_name, args=list(args), result=result)
        )
        return result

    async def update_workflow(self, workflow_id: str, update_name: str, *args: Any) -> Any:
        """
        Run a workflow's update handler, registered with
        ``ctx.register_update_handler``, and answer what it returns. The
        handler is called with the workflow's context and then ``args``, as
        the worker calls it.

        Raises:
            ValueError: If the workflow has not run, or registered no handler
                by that name.
        """
        context, handler = self._handler(workflow_id, update_name, "update")
        result = handler(context, *args)
        if inspect.isawaitable(result):
            result = await result
        await _let_run()
        return result

    async def cancel_workflow(self, workflow_id: str) -> None:
        """
        Request cancellation of a running workflow, as a client's ``cancel``
        does.

        The workflow learns of it at its next wait, or the one it is in, which
        raises ``WorkflowError`` with code ``WORKFLOW_CANCELED``. What it runs
        after that is its cleanup, and ``ctx.is_cancel_requested()`` is then
        True. Cancelling a workflow that has ended does nothing.
        """
        context = self._contexts.get(workflow_id)
        trace = self._traces.get(workflow_id)
        if context is None or trace is None or trace.status != ExecutionStatus.RUNNING:
            return
        context._request_cancel()
        await _let_run()

    def _mailbox(self, workflow_id: str) -> _Mailbox:
        mailbox = self._mailboxes.get(workflow_id)
        if mailbox is None:
            mailbox = self._mailboxes[workflow_id] = _Mailbox()
        return mailbox

    def _handler(
        self, workflow_id: str, name: str, kind: str
    ) -> tuple[TestWorkflowContext, Callable[..., Any]]:
        context = self._contexts.get(workflow_id)
        if context is None:
            raise ValueError(f"No workflow {workflow_id!r} has run in this environment")
        handlers = context._query_handlers if kind == "query" else context._update_handlers
        handler = handlers.get(name)
        if handler is None:
            raise ValueError(
                f"Workflow {workflow_id!r} registered no {kind} handler {name!r}; "
                f"it registered {sorted(handlers)}"
            )
        return context, handler

    # =========================================================================
    # Task Mocking
    # =========================================================================

    def mock_task(self, task_name: str) -> MockTaskBuilder[Any, Any]:
        """
        Create a mock for a task.

        Returns a fluent builder for configuring mock behavior.

        Args:
            task_name: Task name to mock

        Returns:
            MockTaskBuilder for configuring the mock

        Example:
            >>> # Fixed value
            >>> env.mock_task("charge_card").returns({"charge_id": "ch_123"})

            >>> # Sequence
            >>> env.mock_task("fetch_page").returns_sequence([
            ...     {"page": 1, "data": [...]},
            ...     {"page": 2, "data": [...]},
            ... ])

            >>> # Function
            >>> env.mock_task("calc_tax").with_fn(lambda amt: amt * 0.08)

            >>> # Error
            >>> env.mock_task("failing").throws(RuntimeError("Down"))
        """
        return MockTaskBuilder(task_name, self._mock_registry)

    def is_task_mocked(self, task_name: str) -> bool:
        """
        Check if a task is mocked.

        Args:
            task_name: Task name

        Returns:
            True if task has a mock
        """
        return self._mock_registry.has_mock(task_name)

    def get_task_call_count(self, task_name: str) -> int:
        """
        Get task call count.

        Args:
            task_name: Task name

        Returns:
            Number of times task was called
        """
        return self._mock_registry.get_call_count(task_name)

    # =========================================================================
    # Time Control
    # =========================================================================

    async def advance_time(self, by: timedelta) -> None:
        """
        Advance time by ``by``.

        Fires all timers that expire during advancement.

        Args:
            by: How far to advance, a ``timedelta``

        Example:
            >>> await env.advance_time(timedelta(seconds=5))
        """
        await self._time_controller.advance(by)

    async def advance_time_to(self, target_time: datetime) -> None:
        """
        Advance time to specific datetime.

        Args:
            target_time: Target time

        Example:
            >>> await env.advance_time_to(datetime(2025, 1, 1, 12, 0, 0))
        """
        await self._time_controller.advance_to(target_time)

    def get_current_time(self) -> datetime:
        """
        Get current time in test environment.

        Returns:
            Current simulated time
        """
        return self._time_controller.now()

    def set_current_time(self, time: datetime) -> None:
        """
        Set current time to specific value.

        Args:
            time: New current time
        """
        self._time_controller.set_time(time)

    # =========================================================================
    # Execution Inspection
    # =========================================================================

    def get_execution_trace(self, workflow_id: str) -> ExecutionTrace | None:
        """
        Get execution trace for a workflow.

        Args:
            workflow_id: Workflow ID

        Returns:
            ExecutionTrace or None if not found
        """
        return self._traces.get(workflow_id)

    def get_all_execution_traces(self) -> dict[str, ExecutionTrace]:
        """
        Get all execution traces.

        Returns:
            Dictionary of workflow_id -> ExecutionTrace
        """
        return dict(self._traces)

    def get_workflow_state(
        self,
        workflow_id: str,
        key: str | None = None,
    ) -> Any:
        """
        Get workflow state.

        Args:
            workflow_id: Workflow ID
            key: State key (optional, returns all state if omitted)

        Returns:
            State value, state dict, or None
        """
        trace = self._traces.get(workflow_id)
        if trace is None:
            return None

        if key is not None:
            return trace.get_state(key)
        return dict(trace.state)

    # =========================================================================
    # Assertions
    # =========================================================================

    def assert_task_called(
        self,
        task_name: str,
        times: int | None = None,
    ) -> None:
        """
        Assert that a task was called.

        Args:
            task_name: Task name
            times: Expected call count (optional)

        Raises:
            AssertionError: If assertion fails

        Example:
            >>> env.assert_task_called("charge_card")
            >>> env.assert_task_called("charge_card", times=3)
        """
        if times is None:
            self._mock_registry.verify_called(task_name)
        else:
            self._mock_registry.verify_called_times(task_name, times)

    def assert_task_called_with(self, task_name: str, expected_input: Any) -> None:
        """
        Assert that a task was called with specific input.

        Args:
            task_name: Task name
            expected_input: Expected input

        Raises:
            AssertionError: If assertion fails

        Example:
            >>> env.assert_task_called_with("charge_card", {"amount": 99.99})
        """
        self._mock_registry.verify_called_with(task_name, expected_input)

    def assert_task_not_called(self, task_name: str) -> None:
        """
        Assert that a task was never called.

        Args:
            task_name: Task name

        Raises:
            AssertionError: If task was called

        Example:
            >>> env.assert_task_not_called("refund")
        """
        self._mock_registry.verify_not_called(task_name)

    def assert_workflow_completed(self, workflow_id: str) -> None:
        """
        Assert that a workflow completed successfully.

        Args:
            workflow_id: Workflow ID

        Raises:
            AssertionError: If workflow did not complete

        Example:
            >>> env.assert_workflow_completed("test-wf-1")
        """
        trace = self._traces.get(workflow_id)
        if trace is None:
            raise AssertionError(f"Workflow '{workflow_id}' not found")

        if trace.status != ExecutionStatus.COMPLETED:
            raise AssertionError(
                f"Expected workflow '{workflow_id}' to be completed, "
                f"but status is {trace.status.value}"
            )

    def assert_workflow_failed(
        self,
        workflow_id: str,
        error_message: str | None = None,
    ) -> None:
        """
        Assert that a workflow failed.

        Args:
            workflow_id: Workflow ID
            error_message: Optional expected error message substring

        Raises:
            AssertionError: If workflow did not fail

        Example:
            >>> env.assert_workflow_failed("test-wf-1")
            >>> env.assert_workflow_failed("test-wf-1", "Payment failed")
        """
        trace = self._traces.get(workflow_id)
        if trace is None:
            raise AssertionError(f"Workflow '{workflow_id}' not found")

        if trace.status != ExecutionStatus.FAILED:
            raise AssertionError(
                f"Expected workflow '{workflow_id}' to be failed, "
                f"but status is {trace.status.value}"
            )

        if error_message is not None and trace.error is not None:
            actual_message = str(trace.error)
            if error_message not in actual_message:
                raise AssertionError(
                    f"Expected workflow '{workflow_id}' to fail with message "
                    f"containing '{error_message}', but got: {actual_message}"
                )

    def assert_state_equals(
        self,
        workflow_id: str,
        key: str,
        expected_value: Any,
    ) -> None:
        """
        Assert that workflow state has specific value.

        Args:
            workflow_id: Workflow ID
            key: State key
            expected_value: Expected value

        Raises:
            AssertionError: If state doesn't match

        Example:
            >>> env.assert_state_equals("test-wf-1", "counter", 5)
        """
        trace = self._traces.get(workflow_id)
        if trace is None:
            raise AssertionError(f"Workflow '{workflow_id}' not found")

        actual_value = trace.get_state(key)
        if actual_value != expected_value:
            raise AssertionError(
                f"Expected state['{key}'] to be {expected_value!r}, but got {actual_value!r}"
            )

    # =========================================================================
    # Statistics
    # =========================================================================

    def get_stats(self) -> TestEnvStats:
        """
        Get test environment statistics.

        Returns:
            Copy of current statistics
        """
        return TestEnvStats(
            workflows_executed=self._stats.workflows_executed,
            tasks_executed=self._stats.tasks_executed,
            events_sent=self._stats.events_sent,
            queries_handled=self._stats.queries_handled,
            child_workflows_spawned=self._stats.child_workflows_spawned,
            timers_created=self._stats.timers_created,
            total_execution_time=self._stats.total_execution_time,
        )

    def get_summary(self) -> str:
        """
        Get summary of test environment.

        Returns:
            Human-readable summary
        """
        traces = self._traces
        completed = sum(1 for t in traces.values() if t.status == ExecutionStatus.COMPLETED)
        failed = sum(1 for t in traces.values() if t.status == ExecutionStatus.FAILED)

        lines = [
            "Test Environment Summary",
            "=" * 40,
            f"Namespace: {self._options.namespace}",
            f"Task Queue: {self._options.task_queue}",
            "",
            "Statistics:",
            f"- Workflows Executed: {self._stats.workflows_executed} "
            f"({completed} completed, {failed} failed)",
            f"- Tasks Executed: {self._stats.tasks_executed}",
            f"- Events Sent: {self._stats.events_sent}",
            f"- Timers Created: {self._stats.timers_created}",
            f"- Total Execution Time: {self._stats.total_execution_time}",
            "",
            f"Current Time: {self._time_controller.now().isoformat()}",
            f"Pending Timers: {self._time_controller.get_pending_timer_count()}",
            "",
            self._mock_registry.get_summary(),
        ]

        return "\n".join(lines)

    # =========================================================================
    # Cleanup
    # =========================================================================

    async def cleanup(self) -> None:
        """
        Clean up test environment.

        Clears all mocks, traces, and timers.

        Example:
            >>> # In test teardown
            >>> await env.cleanup()
        """
        self._mock_registry.clear()
        self._traces.clear()
        self._contexts.clear()
        self._mailboxes.clear()
        self._time_controller.clear_timers()

    def reset(self) -> None:
        """
        Reset test environment to initial state.

        Keeps configuration but clears all execution data.

        Example:
            >>> env.reset()
        """
        self._mock_registry.clear()
        self._traces.clear()
        self._contexts.clear()
        self._mailboxes.clear()
        self._time_controller.reset(self._options.initial_time)
        self._stats = TestEnvStats()


class TestWorkflowContext:
    """
    Workflow context for test execution.

    Provides the interface of ``WorkflowContext``, run in memory: tasks go
    through the mock registry; timers run on the environment's controlled
    time; events, queries, updates and cancellation come from the
    environment's ``send_event``, ``query_workflow``, ``update_workflow`` and
    ``cancel_workflow``; and child workflows run in the same environment.
    Nothing is journaled, so nothing is replayed and ``is_replaying`` is always
    False.
    """

    __test__ = False  # Prevent pytest from collecting this class

    def __init__(
        self,
        workflow_id: str,
        workflow_type: str,
        mock_registry: MockTaskRegistry,
        time_controller: TimeController,
        trace: ExecutionTrace,
        stats: TestEnvStats,
        environment: TestWorkflowEnvironment | None = None,
        task_queue: str = "test-queue",
    ) -> None:
        """Initialize the test context."""
        self._workflow_id = workflow_id
        self._workflow_type = workflow_type
        self._mock_registry = mock_registry
        self._time_controller = time_controller
        self._trace = trace
        self._stats = stats
        self._state: dict[str, Any] = trace.state
        self._env = environment if environment is not None else TestWorkflowEnvironment()
        self._task_queue = task_queue
        self._info = WorkflowInfo(
            workflow_id=workflow_id,
            run_id=str(uuid.uuid4()),
            workflow_type=workflow_type,
            task_queue=task_queue,
            namespace=self._env._options.namespace,
            attempt=1,
            started_at=time_controller.now(),
        )
        # Seeded from the workflow id, so a test sees the same numbers each run.
        self._random = WorkflowRandom(zlib.crc32(workflow_id.encode("utf-8")))
        self._time = _TestWorkflowTime(time_controller)
        self._query_handlers: dict[str, Callable[..., Any]] = {}
        self._update_handlers: dict[str, Callable[..., Any]] = {}
        self._children: dict[str, tuple[asyncio.Task[Any], ChildWorkflowExecution]] = {}
        self._cancel_requested = False
        self._cancel_delivered = False
        self._cancel_event = asyncio.Event()

    # ── Identity ─────────────────────────────────────────────────────

    @property
    def workflow_id(self) -> str:
        """Get workflow ID."""
        return self._workflow_id

    @property
    def workflow_type(self) -> str:
        """Get workflow type."""
        return self._workflow_type

    @property
    def run_id(self) -> str:
        """The id of this run of the workflow."""
        return self._info.run_id

    @property
    def task_queue(self) -> str:
        """The task queue the workflow runs on."""
        return self._info.task_queue

    @property
    def namespace(self) -> str:
        """The namespace the workflow runs in."""
        return self._info.namespace

    @property
    def attempt(self) -> int:
        """Which attempt of the workflow this run is, from 1."""
        return self._info.attempt

    @property
    def info(self) -> WorkflowInfo:
        """Get workflow execution information."""
        return self._info

    @property
    def execution(self) -> WorkflowExecution:
        """Get the workflow execution identifier."""
        return WorkflowExecution(workflow_id=self._info.workflow_id, run_id=self._info.run_id)

    @property
    def replaying(self) -> bool:
        """Deprecated since 0.6.0: use :attr:`is_replaying`."""
        warnings.warn(
            "WorkflowContext.replaying is deprecated: use ctx.is_replaying",
            DeprecationWarning,
            stacklevel=2,
        )
        return False

    @property
    def is_replaying(self) -> bool:
        """Always False: nothing is journaled in tests, so nothing replays."""
        return False

    @property
    def random(self) -> WorkflowRandom:
        """The workflow's random numbers, seeded from its workflow id."""
        return self._random

    @property
    def time(self) -> WorkflowTime:
        """The workflow clock: the environment's controlled time."""
        return self._time

    def now(self) -> datetime:
        """Get current time."""
        return self._time_controller.now()

    # ── Tasks and closures ───────────────────────────────────────────

    async def execute_task(
        self,
        task_ref: Any,
        input_data: Any = None,
        /,
        *,
        retry_policy: Any = None,
        timeout: timedelta | None = None,
        heartbeat_timeout: timedelta | None = None,
        queue_timeout: timedelta | None = None,
        priority: int | None = None,
        **kwargs: Any,
    ) -> Any:
        """
        Execute a task (via mock registry).

        Called the way ``WorkflowContext.execute_task`` is: the task's
        arguments as keyword arguments, which the mock receives as one dict.
        A single positional ``input_data`` is also accepted. The retry policy,
        timeouts and priority are accepted and ignored, since a mock neither
        retries, times out nor queues.

        Args:
            task_ref: A ``@task`` function, a TaskReference or a task name
            input_data: Task input, when no keyword arguments are given
            **kwargs: The task's arguments

        Returns:
            Task result from mock
        """
        self._deliver_cancel()
        task_name = _task_name(task_ref)
        if kwargs:
            input_data = kwargs

        task_exec = TaskExecution(
            task_name=task_name,
            input=input_data,
            status="running",
            start_time=self._time_controller.now(),
            attempt=1,
        )
        self._trace.tasks_executed.append(task_exec)

        try:
            result = await self._mock_registry.execute(task_name, input_data)
            task_exec.status = "completed"
            task_exec.output = result
            task_exec.end_time = self._time_controller.now()
            self._stats.tasks_executed += 1
            return result
        except Exception as e:
            task_exec.status = "failed"
            task_exec.error = e
            task_exec.end_time = self._time_controller.now()
            self._stats.tasks_executed += 1
            raise

    async def execute(self, step_name: str, closure: Callable[[], Any]) -> Any:
        """Run a closure as a step and return its result.

        In production its result is journaled so a replay does not run it
        again; in tests nothing replays, so it simply runs.
        """
        result = closure()
        if inspect.isawaitable(result):
            result = await result
        return result

    async def create_session(self, options: Any = None) -> _TestSession:
        """Create a session. In tests its tasks run through the mocks as any
        other task does; ``complete()`` closes it."""
        self._deliver_cancel()
        return _TestSession(self, f"session_{len(self._trace.tasks_executed)}")

    # ── Timers ───────────────────────────────────────────────────────

    async def sleep(self, duration: timedelta) -> None:
        """
        Sleep for the specified duration (advances test time).

        The environment's time moves forward by ``duration`` at once, firing
        the timers due on the way.

        Args:
            duration: How long to sleep, a ``timedelta``.

        Example:
            >>> await ctx.sleep(timedelta(hours=1))
        """
        await self._sleep(None, duration)

    async def sleep_with_id(self, timer_id: str, duration: timedelta) -> None:
        """Sleep, as :meth:`sleep` does, on a timer with the given id."""
        await self._sleep(timer_id, duration)

    async def _sleep(self, timer_id: str | None, duration: timedelta) -> None:
        self._deliver_cancel()
        duration = check_duration("duration", duration)
        created_at = self._time_controller.now()
        timer = TimerExecution(
            timer_id=timer_id or f"timer-{len(self._trace.timers) + 1}",
            duration=duration,
            created_at=created_at,
            fire_at=created_at + duration,
        )
        self._trace.timers.append(timer)
        await self._time_controller.advance(duration)
        timer.fired = True
        self._stats.timers_created += 1

    # ── Events ───────────────────────────────────────────────────────

    async def wait_for_event(self, event_name: str) -> Any:
        """Wait for an event, sent with the environment's ``send_event`` or a
        workflow's ``ctx.send_event``.

        Returns:
            The event payload.
        """
        return await self._wait_for_event(event_name, None)

    async def wait_for_event_with_timeout(self, event_name: str, timeout: timedelta) -> Any:
        """Wait for an event up to ``timeout`` of the environment's time.

        The deadline passes when the test moves time past it, with
        ``env.advance_time``, or a workflow's ``sleep`` does.

        Raises:
            TimeoutError: If the timeout expires before the event is received.
        """
        if timeout.total_seconds() <= 0:
            raise ValueError("wait_for_event_with_timeout: timeout must be greater than zero")
        return await self._wait_for_event(event_name, timeout)

    async def _wait_for_event(self, event_name: str, timeout: timedelta | None) -> Any:
        self._deliver_cancel()
        wait = self._env._mailbox(self._workflow_id).take(event_name)
        deadline: str | None = None
        if timeout is not None and not wait.done():

            def expire() -> None:
                if not wait.done():
                    wait.set_exception(
                        TimeoutError(f"Timed out after {timeout} waiting for event {event_name!r}")
                    )

            deadline = self._time_controller.create_timer(timeout, expire)
        try:
            data = await self._block(wait, abandon=True)
        finally:
            if deadline is not None:
                self._time_controller.cancel_timer(deadline)
        self._trace.events_received.append(
            WorkflowEvent(
                name=event_name,
                data=data,
                timestamp=self._time_controller.now(),
                event_id=str(uuid.uuid4()),
            )
        )
        return data

    async def send_event(self, target_workflow_id: str, event_name: str, data: Any = None) -> None:
        """Send an event to another workflow run in this environment."""
        self._env._mailbox(target_workflow_id).put(event_name, data)

    # ── Queries and updates ──────────────────────────────────────────

    def register_query_handler(self, name: str, handler: Callable[..., Any]) -> None:
        """Register a query handler, run by the environment's ``query_workflow``."""
        self._query_handlers[name] = handler

    def register_update_handler(self, name: str, handler: Callable[..., Any]) -> None:
        """Register an update handler, run by the environment's ``update_workflow``."""
        self._update_handlers[name] = handler

    # ── Child workflows ──────────────────────────────────────────────

    def execute_child_workflow(
        self,
        workflow_type: Any,
        *,
        args: tuple[Any, ...] = (),
        **legacy: Any,
    ) -> ChildWorkflowCall[Any]:
        """Run a child workflow in this environment and return its result.

        The child is the registered ``@workflow`` of that name (or the
        decorated function or class itself), run with ``args`` as the worker
        passes them. Its tasks go through the same mocks. Options are chained
        on the call, as in a worker.

        Raises:
            WorkflowError: If the child failed or was cancelled.
        """

        async def run(options: ChildWorkflowCallOptions) -> Any:
            handle = await self._begin_child(workflow_type, args, options)
            return await handle.result()

        return _child_legacy_options(ChildWorkflowCall(run), legacy, "execute_child_workflow")

    def start_child_workflow(
        self,
        workflow_type: Any,
        *,
        args: tuple[Any, ...] = (),
        **legacy: Any,
    ) -> ChildWorkflowCall[ChildWorkflowHandle[Any]]:
        """Start a child workflow in this environment and return its handle."""
        return _child_legacy_options(
            ChildWorkflowCall(lambda options: self._begin_child(workflow_type, args, options)),
            legacy,
            "start_child_workflow",
        )

    async def _begin_child(
        self, workflow_type: Any, args: tuple[Any, ...], options: ChildWorkflowCallOptions
    ) -> ChildWorkflowHandle[Any]:
        workflow_id, task_queue = options.workflow_id, options.task_queue
        self._deliver_cancel()
        handler = _registered_workflow(workflow_type)
        child_type = _workflow_type(handler)
        child_id = workflow_id or f"{self._workflow_id}-child-{len(self._children) + 1}"
        input_data = pack_arguments(args)
        record = ChildWorkflowExecution(
            workflow_id=child_id,
            workflow_type=child_type,
            input=input_data,
            status=ExecutionStatus.RUNNING,
            parent_workflow_id=self._workflow_id,
        )
        self._trace.child_workflows.append(record)
        running = asyncio.ensure_future(
            self._env._run(
                handler,
                input_data,
                child_id,
                TestWorkflowOptions(workflow_id=child_id, task_queue=task_queue),
            )
        )

        def ended(done: asyncio.Task[Any]) -> None:
            if done.cancelled():
                record.status = ExecutionStatus.CANCELLED
            elif done.exception() is not None:
                error = done.exception()
                cancelled = (
                    isinstance(error, WorkflowError) and error.code == ErrorCode.WORKFLOW_CANCELED
                )
                record.status = ExecutionStatus.CANCELLED if cancelled else ExecutionStatus.FAILED
            else:
                record.status = ExecutionStatus.COMPLETED
                record.result = done.result()

        running.add_done_callback(ended)
        self._children[child_id] = (running, record)
        await _let_run()
        run_id = (
            self._env._contexts[child_id]._info.run_id if child_id in self._env._contexts else ""
        )
        return ChildWorkflowHandle(child_id, run_id, child_type, context=self)  # type: ignore[arg-type]

    async def _resolve_child(self, workflow_id: str) -> Any:
        running, _ = self._children[workflow_id]
        try:
            return await self._block(running, abandon=False)
        except WorkflowError as e:
            if e.code == ErrorCode.WORKFLOW_CANCELED and e.workflow_id == workflow_id:
                raise
            if e.workflow_id == self._workflow_id:
                # This workflow's own cancellation, delivered at the wait.
                raise
            raise WorkflowError.execution_failed(workflow_id=workflow_id, message=str(e)) from e
        except Exception as e:
            raise WorkflowError.execution_failed(workflow_id=workflow_id, message=str(e)) from e

    async def cancel_child(self, workflow_id: str) -> None:
        """Deprecated since 0.6.0: use ``await handle.cancel()``."""
        warnings.warn(
            "WorkflowContext.cancel_child is deprecated: use handle.cancel() on the "
            "handle start_child_workflow gives",
            DeprecationWarning,
            stacklevel=2,
        )
        await self._cancel_child(workflow_id)

    async def _cancel_child(self, workflow_id: str) -> None:
        """Request cancellation of a child workflow, as the environment's
        ``cancel_workflow`` does."""
        await self._env.cancel_workflow(workflow_id)

    # ── State ────────────────────────────────────────────────────────

    def get_state(self, key: str, default: Any = None) -> Any:
        """Get workflow state value, or ``default`` when it is not set."""
        return self._state.get(key, default)

    def set_state(self, key: str, value: Any) -> None:
        """Set workflow state value."""
        self._state[key] = value

    # ── Restart and cancellation ─────────────────────────────────────

    def restart_fresh(
        self,
        input: Any = None,  # noqa: A002
        *,
        workflow_type: str | None = None,
        task_queue: str | None = None,
        timeout: timedelta | None = None,
        retry_policy: Any = None,
    ) -> None:
        """Restart the workflow with a fresh history: the environment runs it
        again from the start with ``input``, under the same workflow id.
        ``trace.restarts`` counts how many times it did."""
        if timeout is not None and not isinstance(timeout, timedelta):
            raise TypeError(
                f"restart_fresh timeout must be a timedelta, not {type(timeout).__name__}"
            )
        raise _RestartFreshError(input, workflow_type)

    def is_cancel_requested(self) -> bool:
        """Whether the workflow has been told it is being cancelled: True from
        the wait that raised ``WORKFLOW_CANCELED`` onwards."""
        return self._cancel_delivered

    def _request_cancel(self) -> None:
        self._cancel_requested = True
        self._cancel_event.set()

    def _deliver_cancel(self) -> None:
        """At a wait: raise the cancellation the first time after it was
        requested; the waits after that run normally, as the cleanup's."""
        if self._cancel_requested and not self._cancel_delivered:
            self._cancel_delivered = True
            raise WorkflowError.cancelled(self._workflow_id)

    async def _block(self, waiting: asyncio.Future[Any], *, abandon: bool) -> Any:
        """Wait for ``waiting``, or for a cancellation requested meanwhile,
        which is raised instead. ``abandon`` cancels what was waited for then,
        so an event that arrives later is left for the next wait."""
        if waiting.done() or self._cancel_delivered:
            return await waiting
        cancel = asyncio.ensure_future(self._cancel_event.wait())
        try:
            await asyncio.wait({waiting, cancel}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            cancel.cancel()
        if waiting.done():
            return waiting.result()
        if abandon:
            waiting.cancel()
        self._deliver_cancel()
        return await waiting


def _task_name(task_ref: Any) -> str:
    """The registered name of a ``@task`` function, a TaskReference or a name."""
    for attr in ("__orcher_task_name__", "task_name", "_task_name"):
        name = getattr(task_ref, attr, None)
        if isinstance(name, str):
            return name
    return str(task_ref)


def _workflow_arguments(input_data: Any) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """Spread a workflow input into call arguments, as the worker does."""
    return unpack_arguments(input_data)


def _workflow_type(workflow_class: Any) -> str:
    """The registered name of a ``@workflow`` function or class."""
    metadata = getattr(workflow_class, "__orcher_workflow__", None)
    return metadata.name if metadata else workflow_class.__name__


def _registered_workflow(workflow: Any) -> Any:
    """The handler of a workflow named by its registered name, or the
    ``@workflow`` function or class itself."""
    if not isinstance(workflow, str):
        return workflow
    from orcher.decorators.registry import GlobalRegistry

    metadata = GlobalRegistry.get_instance().get_workflow(workflow)
    if metadata is None:
        raise ValueError(
            f"No workflow named {workflow!r} is registered: import the module that "
            "defines it with @workflow"
        )
    return metadata.handler


async def _call_workflow(workflow_class: Any, context: TestWorkflowContext, input_data: Any) -> Any:
    args, kwargs = _workflow_arguments(input_data)
    if isinstance(workflow_class, type):
        workflow_instance = workflow_class()
        if not hasattr(workflow_instance, "run"):
            raise ValueError(f"Workflow class {workflow_class.__name__} has no 'run' method")
        result = workflow_instance.run(context, *args, **kwargs)
    else:
        result = workflow_class(context, *args, **kwargs)
    if inspect.isawaitable(result):
        result = await result
    return result


async def _let_run() -> None:
    """Let the workflows this environment runs go on until each waits."""
    for _ in range(10):
        await asyncio.sleep(0)


class _RestartFreshError(WorkflowSuspendedError):
    """Raised by ``restart_fresh``: the environment runs the workflow again."""

    def __init__(self, input_data: Any, workflow_type: str | None) -> None:
        super().__init__("Restarting workflow with fresh history")
        self.input = input_data
        self.workflow_type = workflow_type


class _Mailbox:
    """The events sent to one workflow id, matched to its waits by name."""

    def __init__(self) -> None:
        self._events: dict[str, deque[Any]] = {}
        self._waits: dict[str, deque[asyncio.Future[Any]]] = {}

    def put(self, event_name: str, data: Any) -> None:
        waits = self._waits.get(event_name)
        while waits:
            wait = waits.popleft()
            if not wait.done():
                wait.set_result(data)
                return
        self._events.setdefault(event_name, deque()).append(data)

    def take(self, event_name: str) -> asyncio.Future[Any]:
        """A future resolved with the next event by this name."""
        wait: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        held = self._events.get(event_name)
        if held:
            wait.set_result(held.popleft())
        else:
            self._waits.setdefault(event_name, deque()).append(wait)
        return wait


class _TestWorkflowTime(WorkflowTime):
    """The workflow clock, read from the environment's controlled time."""

    def __init__(self, time_controller: TimeController) -> None:
        super().__init__(time_controller.now())
        self._controller = time_controller

    def now(self) -> datetime:
        return self._controller.now()

    def elapsed(self) -> timedelta:
        return self._controller.now() - self._started_at


class _TestSession:
    """A session in the test environment: its tasks run as any others."""

    def __init__(self, context: TestWorkflowContext, session_id: str) -> None:
        from orcher.workflow.session import SessionInfo, SessionState

        self._ctx = context
        self._info = SessionInfo(
            session_id=session_id,
            session_queue=f"{context._task_queue}__session__test",
            worker_identity="test-worker",
            state=SessionState.OPEN,
        )

    async def execute_task(self, task_fn: Callable[..., Any], **kwargs: Any) -> Any:
        if not self.is_open:
            raise RuntimeError(
                f"Cannot execute task on session '{self._info.session_id}': "
                f"state is {self._info.state.value}"
            )
        return await self._ctx.execute_task(task_fn, **kwargs)

    def complete(self) -> None:
        from orcher.workflow.session import SessionState

        self._info.state = SessionState.CLOSED

    @property
    def info(self) -> Any:
        return self._info

    @property
    def is_open(self) -> bool:
        from orcher.workflow.session import SessionState

        return self._info.state == SessionState.OPEN

    @property
    def session_id(self) -> str:
        return self._info.session_id

    @property
    def worker_identity(self) -> str:
        return self._info.worker_identity

    @property
    def session_queue(self) -> str:
        return self._info.session_queue


# The states in which an execution has closed without completing.
_CLOSED_UNCOMPLETED = frozenset(
    {ExecutionStatus.FAILED, ExecutionStatus.CANCELLED, ExecutionStatus.TIMED_OUT}
)


def _refuse_reuse(earlier: ExecutionTrace | None, policy: WorkflowIdReusePolicy | None) -> None:
    """Raise the engine's refusal if a start under ``policy`` may not use the
    id of ``earlier``, the last execution that carried it here. As an engine
    does, a start with no policy uses an id only once."""
    if earlier is None:
        return
    if policy is not None:
        policy = WorkflowIdReusePolicy(policy)
    if earlier.status in (ExecutionStatus.PENDING, ExecutionStatus.RUNNING):
        if policy is WorkflowIdReusePolicy.TERMINATE_IF_RUNNING:
            problem = "it is running, and the test environment cannot end a running execution"
        else:
            problem = "it is running"
    elif policy in (
        WorkflowIdReusePolicy.ALLOW_DUPLICATE,
        WorkflowIdReusePolicy.TERMINATE_IF_RUNNING,
    ) or (
        policy is WorkflowIdReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY
        and earlier.status in _CLOSED_UNCOMPLETED
    ):
        return
    else:
        problem = (
            "it has already run, and the start's id_reuse_policy does not allow running it again"
        )
    raise WorkflowError(
        ErrorCode.WORKFLOW_ALREADY_EXISTS,
        f"Workflow already exists: {earlier.workflow_id} ({problem})",
        workflow_id=earlier.workflow_id,
    )
