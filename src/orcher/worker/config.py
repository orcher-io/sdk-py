"""
Worker configuration.

Defines the WorkerConfig dataclass that configures the Worker runtime.
"""

import os
import uuid
import warnings
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Literal, TypeVar, get_args

from orcher import _environment
from orcher._duration import duration, optional_duration
from orcher.encryption import Compression, Encryption, check_compression, check_encryption

_T = TypeVar("_T")

Transport = Literal["poll", "stream"]
"""How a worker takes work from the engine.

- ``"poll"``: each poller long-polls the engine. The default.
- ``"stream"``: one stream per worker process, on which the engine pushes work
  as the worker has room for it. A worker whose engine does not serve the
  stream, or whose stream keeps failing, polls instead.
"""


def check_transport(transport: object) -> None:
    """Raise ValueError unless ``transport`` is a known transport."""
    if transport not in get_args(Transport):
        known = " or ".join(repr(name) for name in get_args(Transport))
        raise ValueError(f"transport must be {known}, got {transport!r}")

# The defaults of the options the worker no longer uses, which it warns about
# when they are set to anything else.
_IGNORED_DEFAULTS: dict[str, object] = {
    "workflow_poll_interval": timedelta(milliseconds=100),
    "task_poll_interval": timedelta(milliseconds=100),
    "force_shutdown_timeout": timedelta(seconds=60),
    "binary_checksum": None,
}

_IGNORED_BECAUSE = (
    "the worker host waits for work in long polls, and a stopping worker is "
    "bounded by its shutdown grace"
)

# Why an option is ignored, for the options with a reason of their own.
_IGNORED_REASONS = {
    "binary_checksum": (
        "nothing sends it to the engine, which binds an execution to the code "
        "it started on by the worker's version_id; set version_id instead"
    ),
}


def warn_ignored(option: str) -> None:
    """Warn that a worker option is deprecated and has no effect."""
    reason = _IGNORED_REASONS.get(option, _IGNORED_BECAUSE)
    warnings.warn(
        f"the worker option {option} is deprecated and has no effect: {reason}",
        DeprecationWarning,
        stacklevel=3,
    )


def _generate_identity() -> str:
    """Generate a unique worker identity from host name, pid, and a random suffix."""
    hostname = os.uname().nodename
    pid = os.getpid()
    return f"service-{hostname}-{pid}-{uuid.uuid4().hex[:8]}"


def _millis_from(name: str, default: int) -> timedelta:
    """The milliseconds variable ``name`` sets, as a timedelta."""
    return timedelta(milliseconds=int(os.environ.get(name, str(default))))


def _optional(value: str | None, parse: Callable[[str], _T]) -> _T | None:
    """``value`` parsed, or None when unset or blank."""
    if value is None or not value.strip():
        return None
    return parse(value.strip())


def _undeclared_if_blank(value: str | None) -> str | None:
    """Treat an empty or whitespace release as "not declared".

    The wire type is a bare string. Without this, an unset environment
    variable would bind executions to a release named "". That value looks
    like a real release, so versioning would appear to work when it does not.
    """
    if value is None or not value.strip():
        return None
    return value


@dataclass
class WorkerConfig:
    """
    Configuration for a Worker.

    Specifies how the Worker connects to the Orcher server and sets
    execution parameters such as concurrency limits.

    Attributes:
        server_url: Orcher server address (e.g., "http://localhost:50051")
        namespace: Namespace to operate in (default: "default")
        task_queue: Task queue to poll from
        max_concurrent_workflow_executions: Maximum concurrent workflow executions (default: 100)
        max_concurrent_task_executions: Maximum concurrent task executions (default: 100)
        identity: Unique identity for this worker (auto-generated if not provided)
        workflow_poll_interval: Deprecated and ignored: the worker host waits
            for work in long polls, with no interval between them
        task_poll_interval: Deprecated and ignored, as workflow_poll_interval
        workflow_poller_count: Number of workflow polls kept open (default: 4)
        task_poller_count: Number of task polls kept open (default: 4)
        max_live_runs: How many workflow runs the worker keeps suspended
            between activations (default: 0, none). A run it keeps moves on
            from where its code waited when its next outcome comes, rather than
            running again from the start, so an activation costs the same
            however long the run's history. sdk-core decides which runs are
            kept: with more runs active than this, the ones it keeps stay
            kept while they are active, and a kept run gives its place to
            another only once idle for a minute. A run not kept (a new worker,
            one that gave up its place) runs from the start as before.
            from_env reads it from {prefix}MAX_LIVE_RUNS.
        max_loop_delay: Stop claiming new work while the asyncio event loop
            runs later than this, a ``timedelta`` (default: None, no limit).
            Work in hand goes on; claiming resumes once the delay is back under
            80% of it. The worker measures the delay every second.
            {prefix}MAX_LOOP_DELAY_MS.
        max_queue_depth: Stop claiming new work while more than this many
            callbacks wait to run on the event loop (default: None, no limit).
            {prefix}MAX_QUEUE_DEPTH.
        max_memory_bytes: Stop claiming new work while the process holds more
            memory than this, in bytes (default: None, no limit).
            {prefix}MAX_MEMORY_BYTES.
        max_cpu: Stop claiming new work while the process uses more than this
            share of the machine's CPUs, from 0 to 1 (default: None, no limit).
            {prefix}MAX_CPU.
        shutdown_grace_time: How long a stopping worker gives the work it is
            running to finish, a ``timedelta`` (default: 30 seconds). Workflow
            activations still unfinished after it are handed back to the
            engine; tasks still running are asked to cancel.
        force_shutdown_timeout: Deprecated and ignored: a stopping worker is
            bounded by its shutdown grace
        version_id: Optional code release this worker runs. The server binds an
            execution to it on first claim, so replay stays on the code the
            execution started on. from_env reads it from {prefix}VERSION_ID.
        binary_checksum: Deprecated and ignored: nothing sends it to the
            engine. Use version_id to bind executions to a code release
        actor_poller_count: Number of actor polls kept open (default: 4)
        max_concurrent_actor_operations: Maximum concurrent actor operations (default: 100)
        max_sessions: How many sessions the worker hosts at once (default: 10).
            A session creation waits for a slot until its creation timeout,
            then fails.
        organization_id: Optional organization ID, sent as the `X-Organization-Id` header
        api_key: Optional API key, sent as `authorization: Bearer <key>` on every
            request the worker makes, for servers that require one. None or
            blank reads ORCHER_API_KEY; from_env reads {prefix}API_KEY only.
            Never shown by repr.
        no_api_key: True sends no key, also when ORCHER_API_KEY is set. Not
            allowed together with api_key.
        encryption: Optional `orcher.Encryption`. Encrypts every payload the
            worker sends with AES-256-GCM and decrypts every payload it
            receives: workflow and task inputs and results, step results,
            events, query and update arguments and answers, child workflows,
            actor calls and actor state. Clients and every other worker must
            be given the same key; a worker with the wrong key or none leaves
            the work waiting rather than failing it. Names, ids, task queues,
            labels, annotations, headers, error messages and stack traces are
            not encrypted. Not read by from_env.
        transport: How the worker takes work from the engine: "poll" (the
            default), each poller long-polling, or "stream", one stream per
            process on which the engine pushes work as the worker has room
            for it. A worker whose engine does not serve the stream polls
            instead. Not read by from_env.
        compression: Optional "gzip". Compresses every payload the worker
            sends and decompresses every payload it receives; clients and
            other workers must be given the same. With encryption, payloads
            are compressed first and then encrypted.
        tls_ca_cert_path: Optional path to a CA certificate PEM file, for a
            private or self-signed authority. Without one the server is
            verified against the system trust store.
        tls_client_cert_path: Optional path to a client certificate PEM file,
            for mTLS. Requires tls_client_key_path.
        tls_client_key_path: Optional path to the client key PEM file, for
            mTLS. Requires tls_client_cert_path.

    TLS follows the URL scheme: an ``https://`` server_url connects over TLS
    verified against the system trust store, ``http://`` in plaintext. The
    tls_* paths apply to every connection the worker opens.

    Example:
        >>> config = WorkerConfig(
        ...     server_url="http://localhost:50051",
        ...     namespace="default",
        ...     task_queue="order-queue",
        ...     max_concurrent_workflow_executions=50,
        ...     max_concurrent_task_executions=100,
        ... )
    """

    # The engine's address: ORCHER_SERVER_URL, else http://localhost:50051,
    # when empty. The task queue is required.
    server_url: str = ""
    task_queue: str = ""

    # Optional fields with defaults
    # ORCHER_NAMESPACE, else "default", when empty.
    namespace: str = ""
    max_concurrent_workflow_executions: int = 100
    max_concurrent_task_executions: int = 100
    identity: str = field(default_factory=_generate_identity)

    # Polling configuration
    workflow_poll_interval: timedelta = timedelta(milliseconds=100)
    task_poll_interval: timedelta = timedelta(milliseconds=100)
    workflow_poller_count: int = 4
    task_poller_count: int = 4

    # Runs kept suspended between activations; 0 keeps none. Defaults to
    # ORCHER_MAX_LIVE_RUNS, which must then be a whole number of at least 0.
    max_live_runs: int = field(default_factory=_environment.max_live_runs)

    # Pressure: over any of these the worker claims no new work. None: no limit.
    max_loop_delay: timedelta | None = None
    max_queue_depth: int | None = None
    max_memory_bytes: int | None = None
    max_cpu: float | None = None

    # Shutdown configuration
    shutdown_grace_time: timedelta = timedelta(seconds=30)
    force_shutdown_timeout: timedelta = timedelta(seconds=60)

    # Versioning (optional)
    version_id: str | None = None
    binary_checksum: str | None = None

    # Actor configuration
    actor_poller_count: int = 4
    max_concurrent_actor_operations: int = 100

    # Sessions
    max_sessions: int = 10

    # How the worker takes work from the engine.
    transport: Transport = "poll"

    # Multi-tenancy (optional). When set, the worker sends it to the server in
    # the `X-Organization-Id` header, enabling organization-level quotas and
    # billing attribution.
    organization_id: str | None = None

    # Authentication (optional). Kept out of repr so that logging a config
    # never logs the key.
    # ORCHER_API_KEY unless given, also when the key given is None or
    # blank; no_api_key sends none.
    api_key: str | None = field(default=None, repr=False)
    # True sends no key, also when ORCHER_API_KEY is set.
    no_api_key: bool = False

    # Payload encryption and compression (optional). The Encryption's own
    # repr hides its keys.
    encryption: Encryption | None = None
    compression: Compression | None = None

    # TLS (optional). An https:// server_url uses TLS without any of these;
    # they add a private CA or a client certificate (mTLS).
    tls_ca_cert_path: str | None = None
    tls_client_cert_path: str | None = None
    tls_client_key_path: str | None = None

    def __post_init__(self) -> None:
        """Validate configuration after initialization."""
        # An empty value counts as not given.
        self.server_url = _environment.server_url(self.server_url)
        self.namespace = _environment.namespace(self.namespace)
        self.api_key = _environment.api_key(self.api_key, self.no_api_key)
        self._validate()
        for option, default in _IGNORED_DEFAULTS.items():
            if getattr(self, option) != default:
                warn_ignored(option)

    def _validate(self) -> None:
        """Validate configuration values."""
        if not self.server_url or not self.server_url.strip():
            raise ValueError("server_url is required and cannot be empty")

        if not self.task_queue or not self.task_queue.strip():
            raise ValueError("task_queue is required and cannot be empty")

        if not self.namespace or not self.namespace.strip():
            raise ValueError("namespace is required and cannot be empty")

        if self.max_concurrent_workflow_executions < 1:
            raise ValueError("max_concurrent_workflow_executions must be >= 1")

        if self.max_concurrent_task_executions < 1:
            raise ValueError("max_concurrent_task_executions must be >= 1")

        for name in (
            "workflow_poll_interval",
            "task_poll_interval",
            "shutdown_grace_time",
            "force_shutdown_timeout",
        ):
            if duration(name, getattr(self, name)) < timedelta(0):
                raise ValueError(f"{name} must not be negative")
        max_loop_delay = optional_duration("max_loop_delay", self.max_loop_delay)
        if max_loop_delay is not None and max_loop_delay < timedelta(0):
            raise ValueError("max_loop_delay must not be negative")

        if self.workflow_poller_count < 1:
            raise ValueError("workflow_poller_count must be >= 1")

        if self.task_poller_count < 1:
            raise ValueError("task_poller_count must be >= 1")

        if self.max_sessions < 1:
            raise ValueError("max_sessions must be >= 1")

        if self.max_live_runs < 0:
            raise ValueError("max_live_runs must be >= 0")

        for name in ("max_queue_depth", "max_memory_bytes"):
            value = getattr(self, name)
            if value is not None and value < 0:
                raise ValueError(f"{name} must be >= 0")

        if self.max_cpu is not None and not 0 < self.max_cpu <= 1:
            raise ValueError("max_cpu must be greater than 0 and at most 1")

        if (self.tls_client_cert_path is None) != (self.tls_client_key_path is None):
            raise ValueError("tls_client_cert_path and tls_client_key_path must be set together")

        check_encryption(self.encryption)
        check_compression(self.compression)
        check_transport(self.transport)

    @classmethod
    def from_env(cls, prefix: str = "ORCHER_") -> "WorkerConfig":
        """
        Create a WorkerConfig from environment variables.

        Environment variables are read with the given prefix:
        - {prefix}SERVER_URL
        - {prefix}NAMESPACE
        - {prefix}TASK_QUEUE
        - {prefix}MAX_CONCURRENT_WORKFLOWS
        - {prefix}MAX_CONCURRENT_TASKS
        - {prefix}IDENTITY
        - {prefix}WORKFLOW_POLL_INTERVAL_MS, {prefix}TASK_POLL_INTERVAL_MS
        - {prefix}WORKFLOW_POLLER_COUNT, {prefix}TASK_POLLER_COUNT
        - {prefix}SHUTDOWN_GRACE_TIME_MS, {prefix}FORCE_SHUTDOWN_TIMEOUT_MS
        - {prefix}VERSION_ID, {prefix}BINARY_CHECKSUM, {prefix}ORGANIZATION_ID
        - {prefix}API_KEY
        - {prefix}MAX_SESSIONS
        - {prefix}TLS_CA_CERT_PATH, {prefix}TLS_CLIENT_CERT_PATH, {prefix}TLS_CLIENT_KEY_PATH

        Only SERVER_URL and TASK_QUEUE are required.

        Args:
            prefix: Environment variable prefix (default: "ORCHER_")

        Returns:
            WorkerConfig instance

        Raises:
            ValueError: If required environment variables are not set

        Example:
            >>> # With ORCHER_SERVER_URL=http://localhost:50051
            >>> # and ORCHER_TASK_QUEUE=my-queue set
            >>> config = WorkerConfig.from_env()
        """
        server_url = os.environ.get(f"{prefix}SERVER_URL")
        if not server_url:
            raise ValueError(f"{prefix}SERVER_URL environment variable is required")

        task_queue = os.environ.get(f"{prefix}TASK_QUEUE")
        if not task_queue:
            raise ValueError(f"{prefix}TASK_QUEUE environment variable is required")

        api_key = _undeclared_if_blank(os.environ.get(f"{prefix}API_KEY"))
        return cls(
            server_url=server_url,
            task_queue=task_queue,
            # Only {prefix} variables: a blank namespace or key here never
            # falls back to ORCHER_NAMESPACE or ORCHER_API_KEY, which may be
            # another engine's.
            namespace=_undeclared_if_blank(os.environ.get(f"{prefix}NAMESPACE")) or "default",
            max_concurrent_workflow_executions=int(
                os.environ.get(f"{prefix}MAX_CONCURRENT_WORKFLOWS", "100")
            ),
            max_concurrent_task_executions=int(
                os.environ.get(f"{prefix}MAX_CONCURRENT_TASKS", "100")
            ),
            identity=os.environ.get(f"{prefix}IDENTITY") or _generate_identity(),
            workflow_poll_interval=_millis_from(f"{prefix}WORKFLOW_POLL_INTERVAL_MS", 100),
            task_poll_interval=_millis_from(f"{prefix}TASK_POLL_INTERVAL_MS", 100),
            workflow_poller_count=int(os.environ.get(f"{prefix}WORKFLOW_POLLER_COUNT", "4")),
            task_poller_count=int(os.environ.get(f"{prefix}TASK_POLLER_COUNT", "4")),
            shutdown_grace_time=_millis_from(f"{prefix}SHUTDOWN_GRACE_TIME_MS", 30000),
            max_live_runs=int(os.environ.get(f"{prefix}MAX_LIVE_RUNS", "0")),
            max_loop_delay=_optional(
                os.environ.get(f"{prefix}MAX_LOOP_DELAY_MS"),
                lambda ms: timedelta(milliseconds=int(ms)),
            ),
            max_queue_depth=_optional(os.environ.get(f"{prefix}MAX_QUEUE_DEPTH"), int),
            max_memory_bytes=_optional(os.environ.get(f"{prefix}MAX_MEMORY_BYTES"), int),
            max_cpu=_optional(os.environ.get(f"{prefix}MAX_CPU"), float),
            force_shutdown_timeout=_millis_from(f"{prefix}FORCE_SHUTDOWN_TIMEOUT_MS", 60000),
            version_id=_undeclared_if_blank(os.environ.get(f"{prefix}VERSION_ID")),
            binary_checksum=os.environ.get(f"{prefix}BINARY_CHECKSUM"),
            organization_id=os.environ.get(f"{prefix}ORGANIZATION_ID"),
            max_sessions=int(os.environ.get(f"{prefix}MAX_SESSIONS", "10")),
            # Blank is "no key": an exported-but-empty variable must not send
            # an empty bearer token.
            api_key=api_key,
            no_api_key=api_key is None,
            tls_ca_cert_path=_undeclared_if_blank(os.environ.get(f"{prefix}TLS_CA_CERT_PATH")),
            tls_client_cert_path=_undeclared_if_blank(
                os.environ.get(f"{prefix}TLS_CLIENT_CERT_PATH")
            ),
            tls_client_key_path=_undeclared_if_blank(
                os.environ.get(f"{prefix}TLS_CLIENT_KEY_PATH")
            ),
        )
