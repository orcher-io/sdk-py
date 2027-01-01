"""
Worker Builder

Fluent API for constructing Worker instances with optional auto-discovery.
"""

from __future__ import annotations

import os
from concurrent.futures import Executor
from datetime import timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any

from orcher import _environment
from orcher.encryption import Compression, Encryption, check_compression, check_encryption
from orcher.interceptors.base import (
    Interceptor,
    InterceptorFactory,
    TaskInterceptor,
    WorkflowInterceptor,
)
from orcher.worker.config import (
    Transport,
    WorkerConfig,
    _undeclared_if_blank,
    check_transport,
    warn_ignored,
)

if TYPE_CHECKING:
    from orcher.worker.worker import Worker


def _to_millis(value: timedelta | int) -> int:
    """Normalize a duration option to milliseconds.

    Accepts a ``timedelta``, which states its unit at the call site, or a bare
    ``int`` of milliseconds. A bare number lets a seconds/milliseconds mix-up
    pass silently, so ``timedelta`` is preferred; ``int`` remains supported.
    """
    if isinstance(value, timedelta):
        return int(value.total_seconds() * 1000)
    return value


class WorkerBuilder:
    """
    Builder for constructing Worker instances.

    Provides a fluent API for configuring and creating Worker instances.
    Supports optional auto-discovery of decorated classes.

    Example:
        >>> # Option 1: With auto-discovery
        >>> worker = (
        ...     Worker.builder()
        ...     .server_url("http://localhost:50051")
        ...     .namespace("default")
        ...     .task_queue("my-queue")
        ...     .auto_discover("./src")
        ...     .build()
        ... )

        >>> # Option 2: Manual imports (no auto-discovery)
        >>> from myapp.tasks import PaymentTasks
        >>> from myapp.workflows import OrderWorkflow
        >>>
        >>> worker = (
        ...     Worker.builder()
        ...     .server_url("http://localhost:50051")
        ...     .namespace("default")
        ...     .task_queue("my-queue")
        ...     .build()
        ... )
    """

    def __init__(self) -> None:
        """Initialize the builder with default values."""
        self._server_url: str | None = None
        self._namespace: str | None = None
        self._task_queue: str | None = None
        self._max_concurrent_workflow_executions: int = 100
        self._max_concurrent_task_executions: int = 100
        self._identity: str | None = None
        self._workflow_poll_interval_ms: int = 100
        self._task_poll_interval_ms: int = 100
        self._workflow_poller_count: int = 4
        self._task_poller_count: int = 4
        self._shutdown_grace_time_ms: int = 30000
        self._force_shutdown_timeout_ms: int = 60000
        # None: ORCHER_MAX_LIVE_RUNS, read when the worker is built, so a
        # deployment turns live runs on whether the worker is built here or by
        # from_env. A number set in code wins.
        self._max_live_runs: int | None = None
        self._pressure_limits: dict[str, Any] = {}
        # Default from the environment, matching WorkerConfig.from_env and the
        # other SDKs. The release id usually comes from CI, so ORCHER_VERSION_ID
        # must work whether the worker is built here or by from_env. An
        # explicit .version_id() takes precedence.
        self._version_id: str | None = _undeclared_if_blank(os.environ.get("ORCHER_VERSION_ID"))
        self._binary_checksum: str | None = None
        self._organization_id: str | None = None
        # Keys are issued out of band, so the environment is the usual way one
        # reaches a process: unless .api_key() is given one, ORCHER_API_KEY is
        # read when the worker is built.
        self._api_key: str | None = None
        self._no_api_key = False
        self._tls_ca_cert_path: str | None = None
        self._tls_client_cert_path: str | None = None
        self._tls_client_key_path: str | None = None
        self._encryption: Encryption | None = None
        self._compression: Compression | None = None
        self._transport: Transport = "poll"

        # Auto-discovery settings
        self._auto_discover_paths: list[str] | None = None
        self._auto_discover_patterns: list[str] | None = None
        self._auto_discover_exclude: list[str] | None = None

        # Actor configuration
        self._actor_poller_count: int = 4
        self._max_concurrent_actor_operations: int = 100
        self._max_sessions: int = 10

        # Executor for sync tasks (CPU-bound or blocking I/O)
        self._task_executor: Executor | None = None

        # Interceptors
        self._workflow_interceptors: list[WorkflowInterceptor] = []
        self._task_interceptors: list[TaskInterceptor] = []

    def server_url(self, url: str) -> WorkerBuilder:
        """
        Set the server URL.

        Without one, or with an empty one, the worker uses the
        ORCHER_SERVER_URL environment variable, else http://localhost:50051.

        Args:
            url: Server URL (e.g., "http://localhost:50051")

        Returns:
            Builder instance for chaining
        """
        self._server_url = url
        return self

    def namespace(self, namespace: str) -> WorkerBuilder:
        """
        Set the namespace.

        Without one, or with an empty one, the worker uses the
        ORCHER_NAMESPACE environment variable, else "default".

        Args:
            namespace: Namespace to operate in

        Returns:
            Builder instance for chaining
        """
        self._namespace = namespace
        return self

    def task_queue(self, queue: str) -> WorkerBuilder:
        """
        Set the task queue.

        Args:
            queue: Task queue name

        Returns:
            Builder instance for chaining
        """
        self._task_queue = queue
        return self

    def max_concurrent_workflows(self, max_count: int) -> WorkerBuilder:
        """
        Set maximum concurrent workflow executions.

        Args:
            max_count: Maximum concurrent workflows

        Returns:
            Builder instance for chaining
        """
        self._max_concurrent_workflow_executions = max_count
        return self

    def max_concurrent_tasks(self, max_count: int) -> WorkerBuilder:
        """
        Set maximum concurrent task executions.

        Args:
            max_count: Maximum concurrent tasks

        Returns:
            Builder instance for chaining
        """
        self._max_concurrent_task_executions = max_count
        return self

    def identity(self, identity: str) -> WorkerBuilder:
        """
        Set worker identity.

        Args:
            identity: Worker identity string

        Returns:
            Builder instance for chaining
        """
        self._identity = identity
        return self

    def workflow_poll_interval(self, interval: timedelta | int) -> WorkerBuilder:
        """
        Deprecated, and ignored: the worker host waits for work in long polls
        and hands it over as it arrives, with no interval between polls.

        Args:
            interval: Polling interval as a ``timedelta``, or milliseconds as an ``int``

        Returns:
            Builder instance for chaining
        """
        warn_ignored("workflow_poll_interval")
        self._workflow_poll_interval_ms = _to_millis(interval)
        return self

    def task_poll_interval(self, interval: timedelta | int) -> WorkerBuilder:
        """
        Deprecated, and ignored: the worker host waits for work in long polls
        and hands it over as it arrives, with no interval between polls.

        Args:
            interval: Polling interval as a ``timedelta``, or milliseconds as an ``int``

        Returns:
            Builder instance for chaining
        """
        warn_ignored("task_poll_interval")
        self._task_poll_interval_ms = _to_millis(interval)
        return self

    def workflow_poller_count(self, count: int) -> WorkerBuilder:
        """
        Set number of concurrent workflow pollers.

        Args:
            count: Number of workflow pollers

        Returns:
            Builder instance for chaining
        """
        self._workflow_poller_count = count
        return self

    def task_poller_count(self, count: int) -> WorkerBuilder:
        """
        Set number of concurrent task pollers.

        Args:
            count: Number of task pollers

        Returns:
            Builder instance for chaining
        """
        self._task_poller_count = count
        return self

    def actor_poller_count(self, count: int) -> WorkerBuilder:
        """Set number of concurrent actor pollers.

        Args:
            count: Number of actor pollers

        Returns:
            Builder instance for chaining
        """
        self._actor_poller_count = count
        return self

    def max_concurrent_actor_operations(self, max_count: int) -> WorkerBuilder:
        """Set maximum concurrent actor operations.

        Args:
            max_count: Maximum concurrent actor operations

        Returns:
            Builder instance for chaining
        """
        self._max_concurrent_actor_operations = max_count
        return self

    def max_sessions(self, max_count: int) -> WorkerBuilder:
        """Set how many sessions the worker hosts at once (default: 10).

        Each open session holds a slot until the workflow completes it, it
        passes its execution timeout, or the worker stops. A session creation
        that finds no free slot waits until its creation timeout, then fails.

        Args:
            max_count: Maximum concurrent sessions

        Returns:
            Builder instance for chaining
        """
        self._max_sessions = max_count
        return self

    def pressure_limits(
        self,
        *,
        max_loop_delay_ms: int | None = None,
        max_queue_depth: int | None = None,
        max_memory_bytes: int | None = None,
        max_cpu: float | None = None,
    ) -> WorkerBuilder:
        """Stop claiming new work while the worker is over one of these limits
        (default: none). Work in hand goes on, and claiming resumes once every
        signal is back under 80% of its limit. See ``WorkerConfig.max_loop_delay_ms``
        and the fields after it.

        Args:
            max_loop_delay_ms: How late the event loop may run, in milliseconds
            max_queue_depth: How many callbacks may wait to run on the loop
            max_memory_bytes: How much memory the process may hold
            max_cpu: How much of the machine's CPU the process may use, 0 to 1

        Returns:
            Builder instance for chaining
        """
        self._pressure_limits = {
            "max_loop_delay_ms": max_loop_delay_ms,
            "max_queue_depth": max_queue_depth,
            "max_memory_bytes": max_memory_bytes,
            "max_cpu": max_cpu,
        }
        return self

    def max_live_runs(self, max_count: int) -> WorkerBuilder:
        """Set how many workflow runs the worker keeps suspended between
        activations (default: 0, none; ``ORCHER_MAX_LIVE_RUNS`` when set). See
        ``WorkerConfig.max_live_runs``.

        Args:
            max_count: Maximum runs held

        Returns:
            Builder instance for chaining
        """
        self._max_live_runs = max_count
        return self

    def shutdown_grace_time(self, timeout: timedelta | int) -> WorkerBuilder:
        """
        Set shutdown grace time.

        Args:
            timeout: Grace time as a ``timedelta``, or milliseconds as an ``int``

        Returns:
            Builder instance for chaining
        """
        self._shutdown_grace_time_ms = _to_millis(timeout)
        return self

    def force_shutdown_timeout(self, timeout: timedelta | int) -> WorkerBuilder:
        """
        Deprecated, and ignored: a stopping worker is bounded by its shutdown
        grace (``shutdown_grace_time``), after which the worker host hands
        back what is unfinished and stops.

        Args:
            timeout: Timeout as a ``timedelta``, or milliseconds as an ``int``

        Returns:
            Builder instance for chaining
        """
        warn_ignored("force_shutdown_timeout")
        self._force_shutdown_timeout_ms = _to_millis(timeout)
        return self

    def version_id(self, version_id: str) -> WorkerBuilder:
        """
        Declare the code release this worker is running.

        Opaque — a git sha, an image digest, a release tag. The server records
        it on an execution the first time this worker claims one, so that
        execution keeps replaying against the code it started on.

        Args:
            version_id: Release identifier

        Returns:
            Builder instance for chaining
        """
        self._version_id = version_id
        return self

    def binary_checksum(self, checksum: str) -> WorkerBuilder:
        """
        Deprecated, and ignored: nothing sends the checksum to the engine,
        which binds an execution to the code it started on by the worker's
        ``version_id``. Use :meth:`version_id` instead.

        Args:
            checksum: Binary checksum

        Returns:
            Builder instance for chaining
        """
        warn_ignored("binary_checksum")
        self._binary_checksum = checksum
        return self

    def organization_id(self, org_id: str) -> WorkerBuilder:
        """
        Set the organization ID for multi-tenancy.

        This enables organization-level quotas and billing attribution.
        When set, the worker sends it to the server in the
        `X-Organization-Id` header on every request.

        Args:
            org_id: Organization ID

        Returns:
            Builder instance for chaining

        Example:
            >>> builder.organization_id("org_abc123")
        """
        self._organization_id = org_id
        return self

    def api_key(self, key: str | None) -> WorkerBuilder:
        """
        Set the API key the worker authenticates with.

        Sent as `authorization: Bearer <key>` on every request the worker
        makes: polling, reporting results, heartbeats, registration and actor
        calls. Defaults to the `ORCHER_API_KEY` environment variable when the
        key given is None or blank, as in every Orcher SDK.

        Args:
            key: API key.

        Returns:
            Builder instance for chaining

        Example:
            >>> builder.api_key(os.environ["ORCHER_API_KEY"])
        """
        if key is not None and key.strip():
            self._no_api_key = False
        self._api_key = key
        return self

    def no_api_key(self) -> WorkerBuilder:
        """
        Send no API key, also when `ORCHER_API_KEY` is set.

        For a worker of a second engine that must not get the first one's key.
        Covers every request the worker makes. A later `.api_key()` with a key
        replaces it; a None or blank one does not bring the variable back.

        Returns:
            Self for method chaining
        """
        self._api_key = None
        self._no_api_key = True
        return self

    def encryption(self, encryption: Encryption | None) -> WorkerBuilder:
        """
        Encrypt every payload the worker exchanges with the engine.

        Payloads are encrypted with AES-256-GCM just before they are sent and
        decrypted just after they arrive: workflow and task inputs and
        results, step results, events, query and update arguments and
        answers, child workflows, actor calls and actor state. The engine
        never holds the key and stores only ciphertext; workflow and task
        code sees plain values.

        Clients and every worker that exchange payloads need the same key. A
        worker with a different key, or none, cannot read what it is handed:
        the work is not failed, it stays waiting for a worker with the right
        key, and this worker logs an error.

        Names, ids, task queues, labels, annotations, headers, error messages
        and stack traces are not encrypted.

        Args:
            encryption: The key, its id and any rotated-out keys still needed
                for reading. None turns encryption off.

        Returns:
            Builder instance for chaining

        Example:
            >>> key = bytes.fromhex(os.environ["PAYLOAD_KEY"])
            >>> builder.encryption(Encryption(key=key, key_id="2026-11"))
        """
        check_encryption(encryption)
        self._encryption = encryption
        return self

    def compression(self, compression: Compression | None) -> WorkerBuilder:
        """
        Compress every payload the worker exchanges with the engine.

        Clients and every worker that exchange payloads must be given the
        same compression. With encryption, payloads are compressed first and
        then encrypted.

        Args:
            compression: "gzip", or None for no compression.

        Returns:
            Builder instance for chaining

        Example:
            >>> builder.compression("gzip")
        """
        check_compression(compression)
        self._compression = compression
        return self

    def transport(self, transport: Transport) -> WorkerBuilder:
        """
        Choose how the worker takes work from the engine (default: "poll").

        With "stream" the worker holds one stream per process, on which the
        engine pushes work as the worker has room for it. A worker whose
        engine does not serve the stream polls instead. See
        ``WorkerConfig.transport``.

        Args:
            transport: "poll" or "stream".

        Returns:
            Builder instance for chaining

        Example:
            >>> builder.transport("stream")
        """
        check_transport(transport)
        self._transport = transport
        return self

    def tls(
        self,
        ca_cert_path: str | os.PathLike[str] | None = None,
        client_cert_path: str | os.PathLike[str] | None = None,
        client_key_path: str | os.PathLike[str] | None = None,
    ) -> WorkerBuilder:
        """
        Set the TLS certificates for every connection the worker opens.

        An ``https://`` server URL needs none of this: it connects over TLS
        verified against the system trust store by default. Supply a CA for a
        private or self-signed authority, and a client certificate and key for
        mTLS. The paths match the client's ``tls_*`` options.

        Args:
            ca_cert_path: CA certificate PEM file. None verifies the server
                against the system trust store.
            client_cert_path: Client certificate PEM file, for mTLS. Requires
                client_key_path.
            client_key_path: Client private key PEM file, for mTLS. Requires
                client_cert_path.

        Returns:
            Builder instance for chaining

        Raises:
            ValueError: If only one of client_cert_path and client_key_path is given.

        Example:
            >>> builder.server_url("https://orcher.internal:443").tls(
            ...     ca_cert_path="ca.pem",
            ...     client_cert_path="client.pem",
            ...     client_key_path="client-key.pem",
            ... )
        """
        if (client_cert_path is None) != (client_key_path is None):
            raise ValueError("client_cert_path and client_key_path must be set together")
        self._tls_ca_cert_path = os.fspath(ca_cert_path) if ca_cert_path is not None else None
        self._tls_client_cert_path = (
            os.fspath(client_cert_path) if client_cert_path is not None else None
        )
        self._tls_client_key_path = (
            os.fspath(client_key_path) if client_key_path is not None else None
        )
        return self

    def task_executor(self, executor: Executor) -> WorkerBuilder:
        """
        Set the executor for sync tasks.

        Use this to provide a custom executor for running synchronous tasks:
        - ThreadPoolExecutor: For I/O-bound sync tasks (default if not specified)
        - ProcessPoolExecutor: For CPU-bound tasks (pandas, numpy, ML inference)

        Async tasks always run directly in the event loop regardless of this setting.

        Args:
            executor: The executor instance (ThreadPoolExecutor or ProcessPoolExecutor)

        Returns:
            Builder instance for chaining

        Example:
            >>> from concurrent.futures import ProcessPoolExecutor
            >>> worker = (
            ...     Worker.builder()
            ...     .server_url("http://localhost:50051")
            ...     .task_queue("ml-queue")
            ...     .task_executor(ProcessPoolExecutor(max_workers=4))
            ...     .build()
            ... )
        """
        self._task_executor = executor
        return self

    def interceptor(self, interceptor: Interceptor | InterceptorFactory) -> WorkerBuilder:
        """Add an interceptor for cross-cutting concerns.

        An interceptor is routed to the workflow or task chain based on its
        type. If it implements both WorkflowInterceptor and TaskInterceptor,
        it is added to both chains.

        A factory such as the built-in ``LoggingInterceptor``,
        ``MetricsInterceptor`` or ``TracingInterceptor`` is not an interceptor
        itself; passing one adds ``factory.workflow()`` to the workflow chain
        and ``factory.task()`` to the task chain.

        Args:
            interceptor: A WorkflowInterceptor, a TaskInterceptor, one that is
                both, or an InterceptorFactory.

        Returns:
            Builder instance for chaining

        Raises:
            TypeError: If ``interceptor`` is none of these, rather than
                ignoring it.

        Example:
            >>> from orcher.interceptors.builtin import LoggingInterceptor
            >>> worker = (
            ...     Worker.builder()
            ...     .server_url("http://localhost:50051")
            ...     .task_queue("my-queue")
            ...     .interceptor(LoggingInterceptor())
            ...     .build()
            ... )
        """
        if isinstance(interceptor, WorkflowInterceptor | TaskInterceptor):
            if isinstance(interceptor, WorkflowInterceptor):
                self._workflow_interceptors.append(interceptor)
            if isinstance(interceptor, TaskInterceptor):
                self._task_interceptors.append(interceptor)
            return self

        if isinstance(interceptor, InterceptorFactory):
            workflow_interceptor = interceptor.workflow()
            task_interceptor = interceptor.task()
            if not isinstance(workflow_interceptor, WorkflowInterceptor) or not isinstance(
                task_interceptor, TaskInterceptor
            ):
                raise TypeError(
                    f"{type(interceptor).__name__}.workflow() and .task() must return a "
                    "WorkflowInterceptor and a TaskInterceptor; got "
                    f"{type(workflow_interceptor).__name__} and "
                    f"{type(task_interceptor).__name__}"
                )
            self._workflow_interceptors.append(workflow_interceptor)
            self._task_interceptors.append(task_interceptor)
            return self

        raise TypeError(
            "interceptor() expects a WorkflowInterceptor, a TaskInterceptor, or a "
            "factory with workflow() and task() methods (such as LoggingInterceptor); "
            f"got {type(interceptor).__name__}"
        )

    def workflow_interceptor(self, interceptor: WorkflowInterceptor) -> WorkerBuilder:
        """Add a workflow-specific interceptor.

        Args:
            interceptor: A WorkflowInterceptor instance.

        Returns:
            Builder instance for chaining
        """
        self._workflow_interceptors.append(interceptor)
        return self

    def task_interceptor(self, interceptor: TaskInterceptor) -> WorkerBuilder:
        """Add a task-specific interceptor.

        Args:
            interceptor: A TaskInterceptor instance.

        Returns:
            Builder instance for chaining
        """
        self._task_interceptors.append(interceptor)
        return self

    def auto_discover(
        self,
        paths: list[str] | None = None,
        *,
        patterns: list[str] | None = None,
        exclude: list[str] | None = None,
    ) -> WorkerBuilder:
        """
        Enable optional auto-discovery of decorated classes.

        Scans Python files in the given paths and imports them so their
        decorators register. Without this call, import the decorated classes
        yourself before build().

        Each file is imported once, under its real module name: a scanned
        directory is an import root, and a directory holding ``__init__.py``
        is a package within its parent. A module already imported, such as
        the running script or one imported by hand, is not imported again.
        ``build()`` raises ``ImportError`` naming every file that failed to
        import, including one whose decorators clash with a registration
        made elsewhere.

        Args:
            paths: List of directories to scan (default: ["./src"])
            patterns: Glob patterns for files to include (default: ["**/*.py"])
            exclude: Glob patterns for files to exclude
                (default: ["**/__pycache__/**", "**/*.pyc", "**/*_test.py"])

        Returns:
            Builder instance for chaining

        Example:
            >>> # Use defaults
            >>> builder.auto_discover()

            >>> # Custom paths
            >>> builder.auto_discover(["./src/tasks", "./src/workflows"])

            >>> # Custom patterns
            >>> builder.auto_discover(
            ...     patterns=["**/tasks/*.py", "**/workflows/*.py"],
            ...     exclude=["**/*_test.py"]
            ... )
        """
        self._auto_discover_paths = paths or ["./src"]
        self._auto_discover_patterns = patterns or ["**/*.py"]
        self._auto_discover_exclude = exclude or ["**/__pycache__/**", "**/*.pyc", "**/*_test.py"]
        return self

    def build(self) -> Worker:
        """
        Build the Worker instance.

        If auto-discovery is enabled, scans and imports files first. The
        Worker then registers every handler found in the GlobalRegistry.

        Returns:
            Worker instance

        Raises:
            ValueError: If required options are missing

        Example:
            >>> worker = builder.build()
            >>> await worker.run()
        """
        if not self._task_queue:
            raise ValueError("task_queue is required. Call .task_queue(queue) before .build()")

        if self._auto_discover_paths is not None:
            self._run_auto_discovery()

        config_kwargs: dict[str, Any] = {
            # An empty value counts as not given.
            "server_url": _environment.server_url(self._server_url),
            "namespace": _environment.namespace(self._namespace),
            "task_queue": self._task_queue,
            "max_concurrent_workflow_executions": self._max_concurrent_workflow_executions,
            "max_concurrent_task_executions": self._max_concurrent_task_executions,
            "workflow_poll_interval_ms": self._workflow_poll_interval_ms,
            "task_poll_interval_ms": self._task_poll_interval_ms,
            "workflow_poller_count": self._workflow_poller_count,
            "task_poller_count": self._task_poller_count,
            "shutdown_grace_time_ms": self._shutdown_grace_time_ms,
            "force_shutdown_timeout_ms": self._force_shutdown_timeout_ms,
            "actor_poller_count": self._actor_poller_count,
            "max_concurrent_actor_operations": self._max_concurrent_actor_operations,
            "max_sessions": self._max_sessions,
            "max_live_runs": (
                _environment.max_live_runs() if self._max_live_runs is None else self._max_live_runs
            ),
            **self._pressure_limits,
        }

        if self._identity:
            config_kwargs["identity"] = self._identity

        if self._version_id:
            config_kwargs["version_id"] = self._version_id

        if self._binary_checksum:
            config_kwargs["binary_checksum"] = self._binary_checksum

        if self._organization_id:
            config_kwargs["organization_id"] = self._organization_id

        config_kwargs["api_key"] = _environment.api_key(self._api_key, self._no_api_key)
        config_kwargs["no_api_key"] = self._no_api_key

        config_kwargs["tls_ca_cert_path"] = self._tls_ca_cert_path
        config_kwargs["tls_client_cert_path"] = self._tls_client_cert_path
        config_kwargs["tls_client_key_path"] = self._tls_client_key_path
        config_kwargs["encryption"] = self._encryption
        config_kwargs["compression"] = self._compression
        config_kwargs["transport"] = self._transport

        config = WorkerConfig(**config_kwargs)

        # Imported here to avoid a circular import.
        from orcher.worker.worker import Worker

        return Worker(
            config,
            task_executor=self._task_executor,
            workflow_interceptors=self._workflow_interceptors,
            task_interceptors=self._task_interceptors,
        )

    def _run_auto_discovery(self) -> None:
        """Import the modules auto-discovery finds, so their decorators register.

        Raises:
            ImportError: If any of them fails to import.
        """
        if not self._auto_discover_paths:
            return
        _discover_modules(
            self._auto_discover_paths,
            self._auto_discover_patterns or ["**/*.py"],
            self._auto_discover_exclude or [],
        )

    @classmethod
    def create(cls) -> WorkerBuilder:
        """
        Create a new WorkerBuilder instance.

        Returns:
            New builder instance

        Example:
            >>> worker = WorkerBuilder.create().server_url("...").task_queue("q").build()
        """
        return cls()


def _discover_modules(paths: list[str], patterns: list[str], exclude: list[str]) -> list[str]:
    """Import every module under ``paths`` matching ``patterns`` and not ``exclude``.

    Each is imported once, by its real module name, so a module the program
    also imports by name is the same module and its decorators run once. A
    module already loaded, the running script among them, is left alone.

    Returns:
        The names of the modules imported.

    Raises:
        ImportError: Naming each file that failed to import and why. The first
            failure is chained as the cause.
    """
    import fnmatch
    import importlib
    import sys

    loaded = {
        Path(file).resolve()
        for module in list(sys.modules.values())
        if isinstance(file := getattr(module, "__file__", None), str)
    }
    seen: set[Path] = set()
    imported: list[str] = []
    failures: list[tuple[Path, str, BaseException]] = []

    for base_path in paths:
        base = Path(base_path).resolve()
        if not base.is_dir():
            continue
        root = _import_root(base)
        for pattern in patterns:
            for py_file in sorted(base.glob(pattern)):
                if py_file.suffix != ".py" or py_file in seen:
                    continue
                relative = str(py_file.relative_to(base))
                if any(fnmatch.fnmatch(relative, exc) for exc in exclude):
                    continue
                seen.add(py_file)
                if py_file in loaded:
                    continue
                name = _module_name(root, py_file)
                try:
                    if name is None:
                        raise ImportError(f"{py_file.relative_to(root)} is not a valid module name")
                    _put_on_path(root)
                    module = importlib.import_module(name)
                    file = getattr(module, "__file__", None)
                    if file is None or Path(file).resolve() != py_file:
                        raise ImportError(f"module {name!r} is already {file or module!r}")
                except Exception as error:  # noqa: BLE001 - every failure is reported
                    failures.append((py_file, name or "?", error))
                else:
                    imported.append(name)

    if failures:
        lines = [f"auto_discover could not import {len(failures)} file(s):"]
        lines += [
            f"  {path} (as {name}): {type(error).__name__}: {error}"
            for path, name, error in failures
        ]
        raise ImportError("\n".join(lines)) from failures[0][2]
    return imported


def _import_root(base: Path) -> Path:
    """The directory modules under ``base`` are imported relative to: ``base``
    itself, or, if it is a package, the directory above its outermost package."""
    root = base
    while (root / "__init__.py").is_file():
        root = root.parent
    return root


def _module_name(root: Path, py_file: Path) -> str | None:
    """The dotted name ``py_file`` imports as from ``root``, or None if its path
    is not one."""
    parts = list(py_file.relative_to(root).with_suffix("").parts)
    if parts[-1] == "__init__":
        parts.pop()
    if not parts or not all(part.isidentifier() for part in parts):
        return None
    return ".".join(parts)


def _put_on_path(root: Path) -> None:
    """Make ``root`` an import root, after those already on ``sys.path``."""
    import importlib
    import sys

    if any(Path(entry or ".").resolve() == root for entry in sys.path):
        return
    sys.path.append(str(root))
    importlib.invalidate_caches()
