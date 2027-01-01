"""Client-related error types."""

from orcher.errors.base import OrcherError
from orcher.errors.codes import ErrorCode

__all__ = [
    "ActorOperationFailedError",
    "ClientError",
    "UpdateFailedError",
    "UpdateRejectedError",
]


class ClientError(OrcherError):
    """Errors related to client operations."""

    @classmethod
    def connection_failed(cls, address: str, reason: str) -> "ClientError":
        """Create a connection failed error."""
        return cls(
            ErrorCode.CONNECTION_FAILED,
            f"Failed to connect to {address}: {reason}",
        )

    @classmethod
    def unauthorized(cls, message: str = "Unauthorized") -> "ClientError":
        """Create an unauthorized error."""
        return cls(ErrorCode.UNAUTHENTICATED, message)

    @classmethod
    def timeout(cls, operation: str) -> "ClientError":
        """Create a request timeout error."""
        return cls(
            ErrorCode.TIMEOUT,
            f"Request timed out: {operation}",
        )

    @classmethod
    def invalid_request(cls, message: str) -> "ClientError":
        """Create an invalid request error."""
        return cls(ErrorCode.INVALID_ARGUMENT, message)


class UpdateFailedError(ClientError):
    """An update whose handler failed while applying it: changes it made
    before failing may stand.

    Every failed update arrives as this error until the engine tells a
    refusal apart, and a refusal is an :class:`UpdateRejectedError`, a kind
    of this one. So ``except UpdateFailedError`` keeps catching refusals
    after an engine upgrade.

    Attributes:
        message: What the workflow's code said, with nothing in front.
        error_type: The type of error it raised, or ``None`` when it named
            none or the engine does not pass it on.
        workflow_id: The workflow the update was sent to.
        update_name: The update's name.
    """

    _code = ErrorCode.UPDATE_FAILED

    def __init__(
        self,
        message: str,
        *,
        workflow_id: str,
        update_name: str,
        error_type: str | None = None,
    ) -> None:
        self.error_type = error_type
        self.workflow_id = workflow_id
        self.update_name = update_name
        super().__init__(self._code, message, retryable=False)


class UpdateRejectedError(UpdateFailedError):
    """An update the workflow refused before applying it, so nothing changed.

    Only an engine that tells a refusal apart reports one; attributes as for
    :class:`UpdateFailedError`.
    """

    _code = ErrorCode.UPDATE_REJECTED


class ActorOperationFailedError(ClientError):
    """An actor operation whose handler failed. An operation that timed out
    or was canceled raises its own error.

    Attributes:
        message: What the operation's code said, with nothing in front.
        error_type: The type of error it raised, or ``None`` when it named
            none or the engine does not pass it on.
        actor_name: The actor type.
        key: The actor instance.
        operation: The operation called.
    """

    def __init__(
        self,
        message: str,
        *,
        actor_name: str,
        key: str,
        operation: str,
        error_type: str | None = None,
    ) -> None:
        self.error_type = error_type
        self.actor_name = actor_name
        self.key = key
        self.operation = operation
        super().__init__(ErrorCode.ACTOR_OPERATION_FAILED, message, retryable=False)
