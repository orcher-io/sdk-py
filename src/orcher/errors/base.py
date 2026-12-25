"""Base error types for the SDK."""

from typing import Any

from orcher.errors.codes import ErrorCode, ErrorSeverity

__all__ = [
    "OrcherError",
    "ConfigurationError",
]


class OrcherError(Exception):
    """Base exception for all ORCHER SDK errors.

    Attributes:
        code: Error code identifying the error type.
        message: Human-readable error message.
        severity: Error severity level.
        cause: Original exception that caused this error.
        details: Additional error details.
    """

    def __init__(
        self,
        code: ErrorCode,
        message: str,
        *,
        severity: ErrorSeverity = ErrorSeverity.ERROR,
        cause: Exception | None = None,
        details: dict[str, Any] | None = None,
        retryable: bool | None = None,
    ) -> None:
        self.code = code
        self._retryable = retryable
        self.message = message
        self.severity = severity
        self.cause = cause
        self.details = details or {}
        super().__init__(self._format_message())

    def _format_message(self) -> str:
        return f"[{self.code.name}] {self.message}"

    @property
    def is_retryable(self) -> bool:
        """Whether this error may succeed if retried.

        A client call's error says so as sdk-core decided, the same as in the
        Go and Java SDKs. Otherwise cancellation, termination, non-determinism,
        authentication and configuration errors, a missing or taken workflow
        id and a run that ended without a result are never retryable; all
        other codes are.
        """
        if self._retryable is not None:
            return self._retryable
        non_retryable = {
            ErrorCode.WORKFLOW_NON_DETERMINISTIC,
            ErrorCode.WORKFLOW_CANCELED,
            ErrorCode.WORKFLOW_TERMINATED,
            ErrorCode.WORKFLOW_NOT_FOUND,
            ErrorCode.WORKFLOW_ALREADY_EXISTS,
            ErrorCode.WORKFLOW_EXECUTION_FAILED,
            ErrorCode.WORKFLOW_TIMEOUT,
            ErrorCode.PERMISSION_DENIED,
            ErrorCode.INVALID_ARGUMENT,
            ErrorCode.TASK_CANCELLED,
            ErrorCode.UNAUTHENTICATED,
            ErrorCode.CONFIGURATION_INVALID,
        }
        return self.code not in non_retryable

    def __repr__(self) -> str:
        return (
            f"{self.__class__.__name__}("
            f"code={self.code.name}, "
            f"message={self.message!r}, "
            f"severity={self.severity.name}"
            f")"
        )


class ConfigurationError(OrcherError):
    """Errors related to SDK configuration."""

    def __init__(self, message: str, **kwargs: Any) -> None:
        super().__init__(ErrorCode.CONFIGURATION_INVALID, message, **kwargs)

    @classmethod
    def missing_required(cls, field: str) -> "ConfigurationError":
        """Create a missing required field error."""
        return cls(f"Missing required configuration field: {field}")

    @classmethod
    def invalid_value(cls, field: str, value: Any, reason: str) -> "ConfigurationError":
        """Create an invalid value error."""
        return cls(f"Invalid value for {field}={value!r}: {reason}")
