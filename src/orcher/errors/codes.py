"""Error codes and severity levels for SDK errors."""

import warnings
from enum import Enum, EnumMeta, StrEnum
from typing import Any

__all__ = [
    "ErrorCode",
    "ErrorSeverity",
    "FailureCode",
]


# Old names of ErrorCode members, kept as aliases, and what to use instead.
_DEPRECATED_CODES = {
    "WORKFLOW_CANCELLED": "WORKFLOW_CANCELED",
    "CLIENT_CONNECTION_FAILED": "CONNECTION_FAILED",
    "CLIENT_UNAUTHORIZED": "UNAUTHENTICATED",
    "CLIENT_REQUEST_TIMEOUT": "TIMEOUT",
    "CLIENT_INVALID_REQUEST": "INVALID_ARGUMENT",
    "INTERNAL_ERROR": "INTERNAL",
}


class _ErrorCodeType(EnumMeta):
    """Warns when code names a member by one of its deprecated names."""

    def __getattribute__(cls, name: str) -> Any:
        instead = _DEPRECATED_CODES.get(name)
        if instead is not None:
            warnings.warn(
                f"ErrorCode.{name} is deprecated since 0.6.0; use ErrorCode.{instead}",
                DeprecationWarning,
                stacklevel=2,
            )
        return super().__getattribute__(name)

    def __getitem__(cls, name: str) -> Any:
        instead = _DEPRECATED_CODES.get(name)
        if instead is not None:
            warnings.warn(
                f"ErrorCode.{name} is deprecated since 0.6.0; use ErrorCode.{instead}",
                DeprecationWarning,
                stacklevel=2,
            )
        return super().__getitem__(name)


class ErrorCode(Enum, metaclass=_ErrorCodeType):
    """Numeric error codes, grouped by category in blocks of 1000.

    A client call's code comes from sdk-core and is named as in the Go and
    Java SDKs. The older names (``WORKFLOW_CANCELLED``,
    ``CLIENT_CONNECTION_FAILED``, ``CLIENT_UNAUTHORIZED``,
    ``CLIENT_REQUEST_TIMEOUT``, ``CLIENT_INVALID_REQUEST`` and
    ``INTERNAL_ERROR``) are deprecated aliases of the same members, so
    comparing with them still works.
    """

    # Workflow errors (1xxx)
    WORKFLOW_EXECUTION_FAILED = 1001
    WORKFLOW_TIMEOUT = 1002
    WORKFLOW_NON_DETERMINISTIC = 1003
    WORKFLOW_REPLAY_ERROR = 1004
    WORKFLOW_NOT_FOUND = 1005
    WORKFLOW_ALREADY_EXISTS = 1006
    WORKFLOW_CANCELED = 1007
    WORKFLOW_CANCELLED = 1007  # Deprecated since 0.6.0: use WORKFLOW_CANCELED.
    WORKFLOW_TERMINATED = 1008
    WORKFLOW_QUERY_FAILED = 1009
    WORKFLOW_EVENT_FAILED = 1010
    WORKFLOW_INVALID_STATE = 1011

    # Task errors (2xxx)
    TASK_EXECUTION_FAILED = 2001
    TASK_TIMEOUT = 2002
    TASK_RETRY_LIMIT_EXCEEDED = 2003
    TASK_CANCELLED = 2004
    TASK_NOT_FOUND = 2005
    TASK_HEARTBEAT_TIMEOUT = 2006
    TASK_INVALID_INPUT = 2007
    TASK_SCHEDULE_FAILED = 2008

    # Client errors (3xxx), as sdk-core names them
    CONNECTION_FAILED = 3001
    UNAUTHENTICATED = 3002
    TIMEOUT = 3003
    INVALID_ARGUMENT = 3004
    PERMISSION_DENIED = 3005
    NOT_FOUND = 3006
    ALREADY_EXISTS = 3007
    UNAVAILABLE = 3008
    RESOURCE_EXHAUSTED = 3009
    FAILED_PRECONDITION = 3010
    ABORTED = 3011
    OUT_OF_RANGE = 3012
    UNIMPLEMENTED = 3013
    DATA_LOSS = 3014
    UNKNOWN = 3015
    UPDATE_REJECTED = 3016
    UPDATE_FAILED = 3017
    ACTOR_OPERATION_FAILED = 3018

    # Deprecated since 0.6.0: the names above.
    CLIENT_CONNECTION_FAILED = 3001
    CLIENT_UNAUTHORIZED = 3002
    CLIENT_REQUEST_TIMEOUT = 3003
    CLIENT_INVALID_REQUEST = 3004

    # Service errors (4xxx)
    SERVICE_NOT_RUNNING = 4001
    SERVICE_STARTUP_ERROR = 4002
    SERVICE_SHUTDOWN_ERROR = 4003

    # Configuration errors (5xxx)
    CONFIGURATION_INVALID = 5001

    # Internal errors (9xxx)
    INTERNAL = 9001
    INTERNAL_ERROR = 9001  # Deprecated since 0.6.0: use INTERNAL.
    SERIALIZATION_ERROR = 9002
    DESERIALIZATION_ERROR = 9003


class ErrorSeverity(Enum):
    """Severity levels for errors."""

    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class FailureCode(StrEnum):
    """Why a step the engine settled failed, as the engine records it.

    A task failure carries one in ``TaskError.failure_code``. The values are
    the kernel protocol's ``FailureCode`` names in lower case. The attribute is
    a plain string, so a code added to the protocol after this release still
    reaches the workflow's code unchanged; compare it with these members.
    """

    UNSPECIFIED = "unspecified"
    APPLICATION = "application"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"
    TERMINATED = "terminated"
    NON_DETERMINISM = "non_determinism"
    PAYLOAD_TOO_LARGE = "payload_too_large"
    INVALID_COMMAND = "invalid_command"
