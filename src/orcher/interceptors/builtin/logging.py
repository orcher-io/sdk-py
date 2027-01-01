"""Logging interceptor for workflow and task executions."""

import contextlib
import logging
import time
from typing import Any

from orcher._log_text import log_text
from orcher.errors import ErrorCode
from orcher.errors.workflow import _RestartingFreshError
from orcher.interceptors.base import (
    ExecutionInfo,
    InterceptorContext,
    NextFn,
    TaskInterceptor,
    WorkflowInterceptor,
    run_seconds,
)


class LoggingConfig:
    """Configuration for logging interceptors.

    Inputs and results are left out unless ``log_input`` or ``log_output`` is
    set, because they can hold personal data, and data the worker encrypts for
    the engine.
    """

    def __init__(
        self,
        *,
        log_input: bool = False,
        log_output: bool = False,
        log_duration: bool = True,
        max_input_length: int = 500,
        max_output_length: int = 500,
        logger: logging.Logger | None = None,
    ) -> None:
        self.log_input = log_input
        self.log_output = log_output
        self.log_duration = log_duration
        self.max_input_length = max_input_length
        self.max_output_length = max_output_length
        self.logger = logger or logging.getLogger("orcher")


def _truncate(value: Any, max_length: int) -> str:
    """Stringify a value for logging, truncated to ``max_length`` characters."""
    s = str(value)
    if len(s) > max_length:
        s = s[:max_length] + "..."
    return log_text(s)


class WorkflowLoggingInterceptor(WorkflowInterceptor):
    """Interceptor that logs workflow execution."""

    def __init__(self, config: LoggingConfig | None = None) -> None:
        self._config = config or LoggingConfig()

    @property
    def order(self) -> int:
        return 50  # Framework level

    async def intercept_execute(
        self,
        context: InterceptorContext,
        input_data: Any,
        next_fn: NextFn,
    ) -> Any:
        logger = self._config.logger
        workflow_type = log_text(context.workflow_type)
        ids = f"(id={log_text(context.workflow_id)}, run={log_text(context.run_id)})"

        # A run is started once: an activation that runs it again from its
        # history writes no start line.
        if not context.is_replaying:
            input_str = ""
            if self._config.log_input:
                input_str = f" input={_truncate(input_data, self._config.max_input_length)}"
            logger.info(f"Workflow started: {workflow_type} {ids}{input_str}")

        start_time = time.perf_counter()
        try:
            result = await next_fn(input_data)
        except _RestartingFreshError:
            logger.info(
                f"Workflow restarted fresh: {workflow_type} {ids}"
                f"{self._duration(context, start_time)}"
            )
            raise
        except Exception as e:
            cancelled = getattr(e, "code", None) == ErrorCode.WORKFLOW_CANCELED
            if cancelled:
                logger.info(
                    f"Workflow cancelled: {workflow_type} {ids}"
                    f"{self._duration(context, start_time)}"
                )
            else:
                logger.error(
                    f"Workflow failed: {workflow_type} {ids} error={log_text(e)}"
                    f"{self._duration(context, start_time)}"
                )
            raise
        # A run waiting for work raises WorkflowSuspendedError, a
        # BaseException, and writes nothing: it has not ended.

        output_str = ""
        if self._config.log_output:
            output_str = f" output={_truncate(result, self._config.max_output_length)}"
        logger.info(
            f"Workflow completed: {workflow_type} {ids}{output_str}"
            f"{self._duration(context, start_time)}"
        )
        return result

    def _duration(self, context: InterceptorContext, start_time: float) -> str:
        if not self._config.log_duration:
            return ""
        return f" duration={run_seconds(context, start_time):.3f}s"


class TaskLoggingInterceptor(TaskInterceptor):
    """Interceptor that logs task execution."""

    def __init__(self, config: LoggingConfig | None = None) -> None:
        self._config = config or LoggingConfig()

    @property
    def order(self) -> int:
        return 50  # Framework level

    async def intercept_execute(
        self,
        context: InterceptorContext,
        input_data: Any,
        next_fn: NextFn,
    ) -> Any:
        logger = self._config.logger
        task_name = log_text(context.task_name or "unknown")
        workflow_id = log_text(context.workflow_id)

        input_str = ""
        if self._config.log_input:
            input_str = f" input={_truncate(input_data, self._config.max_input_length)}"
        logger.info(f"Task started: {task_name} (workflow={workflow_id}){input_str}")

        start_time = time.perf_counter()
        try:
            result = await next_fn(input_data)

            duration = time.perf_counter() - start_time
            output_str = ""
            duration_str = ""
            if self._config.log_output:
                output_str = f" output={_truncate(result, self._config.max_output_length)}"
            if self._config.log_duration:
                duration_str = f" duration={duration:.3f}s"
            logger.info(
                f"Task completed: {task_name} (workflow={workflow_id}){output_str}{duration_str}"
            )

            return result
        except Exception as e:
            duration = time.perf_counter() - start_time
            duration_str = ""
            if self._config.log_duration:
                duration_str = f" duration={duration:.3f}s"
            error = log_text(e)
            logger.error(
                f"Task failed: {task_name} (workflow={workflow_id}) error={error}{duration_str}"
            )
            _mark_logged(e)
            raise

    async def on_retry(
        self,
        context: InterceptorContext,
        info: ExecutionInfo,
        attempt: int,
        max_attempts: int,
    ) -> None:
        """Log retry attempts."""
        logger = self._config.logger
        task_name = log_text(context.task_name or "unknown")
        error = log_text(info.error)
        logger.warning(f"Task retry: {task_name} (attempt {attempt}/{max_attempts}) error={error}")


class LoggingInterceptor:
    """Factory for creating workflow and task logging interceptors.

    Both interceptors share one configuration.

    Example usage:
        logging_interceptor = LoggingInterceptor()
        service = (
            Worker.builder()
            .workflow_interceptor(logging_interceptor.workflow())
            .task_interceptor(logging_interceptor.task())
            .build()
        )
    """

    def __init__(
        self,
        *,
        log_input: bool = False,
        log_output: bool = False,
        log_duration: bool = True,
        max_input_length: int = 500,
        max_output_length: int = 500,
        logger: logging.Logger | None = None,
    ) -> None:
        self._config = LoggingConfig(
            log_input=log_input,
            log_output=log_output,
            log_duration=log_duration,
            max_input_length=max_input_length,
            max_output_length=max_output_length,
            logger=logger,
        )

    def workflow(self) -> WorkflowLoggingInterceptor:
        """Create a workflow logging interceptor."""
        return WorkflowLoggingInterceptor(self._config)

    def task(self) -> TaskLoggingInterceptor:
        """Create a task logging interceptor."""
        return TaskLoggingInterceptor(self._config)


_LOGGED = "_orcher_failure_logged"


def _mark_logged(error: BaseException) -> None:
    """Mark ``error`` as logged, so that the worker doesn't log it again."""
    with contextlib.suppress(AttributeError):
        setattr(error, _LOGGED, True)


def failure_logged(error: BaseException) -> bool:
    """Whether a logging interceptor logged ``error``, or the error it was raised from."""
    seen: BaseException | None = error
    for _ in range(8):
        if seen is None:
            return False
        if getattr(seen, _LOGGED, False) is True:
            return True
        seen = seen.__cause__
    return False
