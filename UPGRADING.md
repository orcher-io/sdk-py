# Upgrading

This file lists what changes for your code from one release to the next, and
what to use in place of anything deprecated.

## How deprecation works

- A deprecated name raises a `DeprecationWarning` that says what to use
  instead. It is listed here and in the changelog.
- It keeps working for at least two minor releases and six months, whichever is
  longer.
- It is removed only in a major release. Before 1.0 that means a release that
  says so here; nothing deprecated is removed in 0.x without one.

To find what your code still uses, run its tests with
`python -W error::DeprecationWarning`.

## Unreleased

With engine ENGINE_VERSION and later, a workflow id starts only once. This
comes with the engine, not with this SDK: a start that sets no
`id_reuse_policy` and uses an id an earlier run carried is refused with a
`WorkflowError` whose code is `WORKFLOW_ALREADY_EXISTS`, naming the earlier run,
however that run ended. Before, a closed id started again and ran the whole
workflow a second time. To go on with the earlier run, take a handle on the
id. To run an id again, say so on the start:
`id_reuse_policy=WorkflowIdReusePolicy.ALLOW_DUPLICATE`, or
`ALLOW_DUPLICATE_FAILED_ONLY` to start again only if the earlier run did not
complete, or `TERMINATE_IF_RUNNING` to end an open run and start. Older
engines know all these policies, so you can set them before you upgrade the
engine. Starts without a workflow id, schedules and child workflows are not
affected.

A workflow id used again in `TestWorkflowEnvironment` now follows the start's
reuse policy, as engine ENGINE_VERSION and later do. A start with no
`id_reuse_policy` in `TestWorkflowOptions` uses an id only once: starting it
again raises `WorkflowError` with `WORKFLOW_ALREADY_EXISTS`, however the first
run ended. Before, the environment started it again and replaced its trace, so
a test could pass for a program the engine refuses. To run an id again, say so
as you would to the engine:
`TestWorkflowOptions(workflow_id="order-1", id_reuse_policy=WorkflowIdReusePolicy.ALLOW_DUPLICATE)`.
`ALLOW_DUPLICATE_FAILED_ONLY` starts it again only if the run did not complete.
A running id is refused under every policy, `TERMINATE_IF_RUNNING` included,
because the environment cannot end a running workflow. Starts without a
`workflow_id` get a new id each time and are not affected.

A client or worker given no server URL, namespace or API key reads
`ORCHER_SERVER_URL`, `ORCHER_NAMESPACE` and `ORCHER_API_KEY`, before falling
back to `http://localhost:50051`, `"default"` and no key, as every Orcher SDK
now does. A value set in code always wins, and an empty one counts as not set:
`ClientConfig()`, `WorkerConfig(task_queue="q")` and a builder without
`.server_url()` no longer fail. A blank or `None` key given in code now means
`ORCHER_API_KEY`: `api_key=None` used to send no key and now sends the
variable's, so code that must send none, for example to a second engine, now
passes `no_api_key=True` to `ClientConfig` or `WorkerConfig`, or calls
`.no_api_key()` on the worker builder. `WorkerConfig.from_env(prefix)` reads
only its own prefix's variables: a blank or unset `{prefix}API_KEY` sends no
key and a blank `{prefix}NAMESPACE` means `"default"`, never `ORCHER_API_KEY`
or `ORCHER_NAMESPACE`. A worker whose code does not set
`max_live_runs` refuses an `ORCHER_MAX_LIVE_RUNS` that is not a whole number of
at least 0, naming the variable. If your deployment sets these variables for
something else, set the values in code.

Every length of time is now a `timedelta`, as in Go, Java and Rust. A bare
number had no unit: `timeout=30` was 30 seconds on `@task` and 30
milliseconds on the worker builder, and nothing in the number said which.
Anything that takes a length of time now refuses a number with a `TypeError`
that says to pass a `timedelta`, and names ending in `_ms` or `_seconds` lose
the suffix. Values the SDK gives back are `timedelta`s too.

| Before | Now |
| --- | --- |
| `@task(timeout=30.0, heartbeat_timeout=10.0)` | `@task(timeout=timedelta(seconds=30), heartbeat_timeout=timedelta(seconds=10))` |
| `@query(timeout=..., cache_ttl=...)`, `@update(timeout=...)`, actor `@operation(timeout=...)` as numbers | the same names, as `timedelta`s |
| `actor(...).invoke(op, timeout_ms=1500)`, `client.invoke_actor_operation(..., timeout_ms=...)` | `timeout=timedelta(milliseconds=1500)` |
| `events.get(timeout=3600)` | `events.get(timeout=timedelta(hours=1))` |
| `WorkerBuilder().shutdown_grace_time(30000)` and the other builder durations as numbers | `.shutdown_grace_time(timedelta(seconds=30))` |
| `.pressure_limits(max_loop_delay_ms=200)` | `.pressure_limits(max_loop_delay=timedelta(milliseconds=200))` |
| `WorkerConfig(workflow_poll_interval_ms=, task_poll_interval_ms=, max_loop_delay_ms=, shutdown_grace_time_ms=, force_shutdown_timeout_ms=)` | `workflow_poll_interval=`, `task_poll_interval=`, `max_loop_delay=`, `shutdown_grace_time=`, `force_shutdown_timeout=` |
| `worker.shutdown(timeout_ms=...)` (it had no effect) | `worker.shutdown()`; set `shutdown_grace_time` on the worker |
| `WorkflowExecutionConfig(execution_timeout_seconds=, run_timeout_seconds=, default_task_timeout_seconds=)` | `execution_timeout=`, `run_timeout=`, `task_timeout=` |
| `WorkflowExecutionInfo.execution_duration_seconds` | `execution_duration` |
| `ServiceStats.uptime_seconds` | `uptime` |
| `ActorStateClientConfig(timeout=10.0, cache_ttl=60.0)` | `timeout=timedelta(seconds=10)`, `cache_ttl=timedelta(minutes=1)` |
| `PollerConfig(poll_interval_ms=1000)` | `poll_interval=timedelta(seconds=1)` |
| `ExecutorConfig(default_timeout_seconds=300.0)` | `default_timeout=timedelta(minutes=5)` |
| `TaskTask(heartbeat_timeout_seconds=, schedule_to_close_timeout_seconds=, start_to_close_timeout_seconds=)` | `heartbeat_timeout=`, `schedule_to_close_timeout=`, `start_to_close_timeout=`, as `timedelta`s |
| `ExecutionInfo.duration_ms` (interceptors), task execution `duration_ms` | `duration` |
| `TimeoutFailure.timeout_duration_ms`, and `task_timeout(timeout_duration_ms=)`, `workflow_timeout(timeout_duration_ms=)` | `timeout_duration` |
| Testing: `env.advance_time(5000)`, `controller.advance(5000)`, `controller.create_timer(5000, fn)` | `timedelta(seconds=5)` in each |
| Testing: `env.sleep(5)` with a number | `env.sleep(timedelta(seconds=5))` |
| Testing: `TestEnvOptions(timeout_ms=)`, `WorkflowExecutionOptions(timeout_ms=)`, `.with_timeout_ms(60000)` | `timeout=`, `.with_timeout(timedelta(minutes=1))` |
| Testing: `resolves_after(value, 5000)`, `rejects_after(error, 5000)` | `timedelta(seconds=5)` as the delay |
| Testing: `TaskCall.duration_ms`, `TimerExecution.duration_ms`, `TestEnvStats.total_execution_time_ms`, `controller.elapsed_ms()` | `duration`, `duration`, `total_execution_time`, `controller.elapsed()` |

Environment variables keep their names, such as
`ORCHER_SHUTDOWN_GRACE_TIME_MS`, and are still read as milliseconds.
`retention_days` stays a whole number of days, as Go's `RetentionDays` is.

The native core's log lines now go to Python's `logging`, on the
`orcher.core` logger, in place of their own coloured lines on stderr. By
default only its warnings and errors are written. Enable `orcher.core` (or
`orcher`) for `DEBUG` to see its debug lines too, the way Go and Java workers
decide. `RUST_LOG` still writes the lines it selects to stderr, for debugging
the native side.

A failed task attempt is now logged as one warning, `Task failed: <task>
(task_id=..., attempt=N) error=...`, in place of an error with its full
traceback. A retried task fails on purpose before it succeeds, so the
traceback is logged at `DEBUG` only. With a `LoggingInterceptor` on the
worker, a failure the interceptor has logged isn't logged again; a failure it
never saw, such as an unknown task type or a result that can't be sent, still
is. This is the line Go and Rust workers log.

This release builds on sdk-core 0.30.1. It refuses a workflow answer in which
two calls share a step, and waits a little before handing back an activation
it could not process, in place of handing it back at once. Workflows written
with this SDK never do the first, so there is nothing to change in your code.
With 0.30.1, a worker logs one start line at info and nothing per poller or
activation. A worker that fell back to polling goes back to the stream once
the stream opens again, trying after 30 seconds and then less often, up to
every 5 minutes. A query or update that a stopping engine took back is sent
again, and a missed actor heartbeat is sent again after a second.

A retry policy is now always a `RetryPolicy`. The plain dict form is gone from
`@task(retry_policy=...)`, `Client.start_workflow(retry_policy=...)` and the
chained `retry_policy()` of task and child workflow calls. Its keys differed
between them (`initial_interval_seconds` on a task, `initial_interval_ms` on a
start) and an unknown key was ignored. A dict now raises a `TypeError` where it
is given. Write `RetryPolicy(max_attempts=5, initial_interval=timedelta(seconds=2))`
in its place. `@task(retry=5)` still works.

`SessionOptions.max_concurrent_tasks` and `SessionOptions.heartbeat_interval`
are removed. They were deprecated and did nothing: a worker's sessions share
one session queue, so a per-session limit can't be kept, and sessions send no
heartbeats. Remove them where you pass them. How many sessions a worker hosts
is the worker's `max_sessions`.

The built-in logging and metrics interceptors now follow the same rules as the
other Orcher SDKs:

- `LoggingInterceptor` leaves inputs and results out unless you pass
  `log_input=True` or `log_output=True`, because they can hold personal data.
  Durations are logged in seconds.
- `MetricsInterceptor` names its metrics `orcher.worker.workflow.started`,
  `.completed`, `.failed` and `.duration`, and `orcher.worker.task.started`,
  `.completed`, `.failed`, `.retry` and `.duration`, in place of
  `workflow.started`, `task.duration_ms` and so on. Durations are in seconds.
  Metrics no longer carry the workflow ID, which made a new time series for
  every run. They are labelled `orcher.workflow.type` or `orcher.task.name`,
  and durations with `orcher.outcome` as well, the keys Go uses.
  `workflow.suspended` is gone. The run's span carries `orcher.outcome` too.
- A workflow run is counted, timed and logged once, not once per activation.
  Its duration counts from when the run started. A run that is cancelled or
  restarted fresh is timed with that outcome, and counts as neither completed
  nor failed.
- `ExecutionMetrics` reads `total_duration`, `min_duration`, `max_duration`
  and `avg_duration`, in seconds, in place of the `_ms` fields.
- `TracingInterceptor` sends one span for each workflow run, from when it
  started, in place of one per activation. Every span of a run, its tasks'
  included, lands in one trace whose ID comes from the run ID, the same in
  every Orcher SDK. For the run's span to be the parent of its tasks' spans,
  give the tracer provider `id_generator=RunIdGenerator()`, from
  `orcher.interceptors.builtin.tracing`.

## 0.7.0

`ctx.version` is removed, along with the `version` argument of `@workflow`
and `WorkflowInfo.version`. The value was a label that always read "1.0.0",
whatever the workflow declared, and it played no part in replay. The other
Orcher SDKs have no such value.

- Drop `version=` from `@workflow(...)`: passing it now raises `TypeError`.
- To name the code release a worker runs, set the worker's `version_id`.
- To change a workflow's code safely while runs are open, use `ctx.patched`.

### Parallel branches

Branches that run at the same time (`asyncio.gather`, tasks started with
`asyncio.create_task`) now keep the same step ids on every replay, however
their results come back. Before, a branch whose result was already in the
history ran on to its next step before the other branches had reached their
first, so the steps were numbered differently from the first run. With two or
more steps in each branch, the run failed as not deterministic.

The worker now hands the workflow the history's results one at a time, in the
order the engine recorded them, and lets the code run as far as it can before
handing it the next, as the Go and Java SDKs do. Nothing changes in your code.

A run started before this release with two or more steps in each of several
branches at once may not replay under it, if its results came back in another
order from the calls. Such a run was already affected by the bug above.

## 0.6.0

The Python SDK now uses the names the other Orcher SDKs use. Each old name
still works and gives a deprecation warning.

| Deprecated | Use instead |
|---|---|
| `ctx.replaying` | `ctx.is_replaying` |
| `ctx.execute_child_workflow(type, workflow_id=.., task_queue=.., retry_policy=..)` | `ctx.execute_child_workflow(type, args=(..)).workflow_id(..).task_queue(..).retry_policy(..)` |
| `ctx.start_child_workflow(type, workflow_id=.., task_queue=.., retry_policy=..)` | `ctx.start_child_workflow(type, args=(..))` with the same chained options |
| `ctx.cancel_child(workflow_id)` | `await handle.cancel()` on the handle `start_child_workflow` gives |
| `await client.get_workflow(id)` | `client.get_workflow_handle(id)` (no `await`: nothing is sent until the handle is used) |
| `await client.get_workflow(id, run_id)` | `client.get_workflow_handle(id).for_run(run_id)` |
| `handle.result(timeout=30)` (seconds) | `handle.result(timeout=timedelta(seconds=30))` |
| `client.invoke_actor_operation(actor_name=.., key=.., operation=.., payload=b"..")` | `await client.invoke_actor(actor, key, operation, input)`, which encodes the input and decodes the result |
| `actor.invoke(op, input, timeout_ms=1500)` and `actor.send(..., timeout_ms=..)` | `timeout=timedelta(milliseconds=1500)` |

New:

- `ctx.workflow_id`, `ctx.run_id`, `ctx.workflow_type`, `ctx.task_queue`,
  `ctx.namespace` and `ctx.attempt` read the run's details straight from the
  context. `ctx.info` still gives them all as one record.
- Child workflow calls also chain `.execution_timeout(timedelta)` and
  `.orphan_policy(OrphanPolicy.ABANDON)`, which Python could not set before.
- The client manages namespaces: `create_namespace`, `get_namespace`,
  `list_namespaces`, `update_namespace`, `deprecate_namespace` and
  `delete_namespace`.

Your code still runs as it is: `execute_child_workflow` and
`start_child_workflow` now return a call that you can chain options onto, and
awaiting it gives the same result as before.

```python
# Before
receipt = await ctx.execute_child_workflow(
    "charge", args=(order,), workflow_id=f"charge-{order_id}"
)

# Now
receipt = await ctx.execute_child_workflow("charge", args=(order,)).workflow_id(
    f"charge-{order_id}"
)
```

### Error codes

Client errors now carry the same codes as the Go and Java SDKs, taken from
sdk-core, and `is_retryable` says what sdk-core says.

| Deprecated | Use instead |
|---|---|
| `ErrorCode.WORKFLOW_CANCELLED` | `ErrorCode.WORKFLOW_CANCELED` |
| `ErrorCode.CLIENT_CONNECTION_FAILED` | `ErrorCode.CONNECTION_FAILED` |
| `ErrorCode.CLIENT_UNAUTHORIZED` | `ErrorCode.UNAUTHENTICATED` |
| `ErrorCode.CLIENT_REQUEST_TIMEOUT` | `ErrorCode.TIMEOUT` |
| `ErrorCode.CLIENT_INVALID_REQUEST` | `ErrorCode.INVALID_ARGUMENT` |
| `ErrorCode.INTERNAL_ERROR` | `ErrorCode.INTERNAL` |

Each old name is the same member as the new one, so comparisons with it still
work. A member's `.name` is now the new name.

What changes:

- A run that timed out raises `WorkflowError` with `WORKFLOW_TIMEOUT`, not
  `WORKFLOW_EXECUTION_FAILED`.
- A refused API key is `UNAUTHENTICATED`, a missing scope `PERMISSION_DENIED`,
  an unavailable engine `UNAVAILABLE`, and so on. Before, these were all
  `CLIENT_INVALID_REQUEST`. The new codes are `PERMISSION_DENIED`, `NOT_FOUND`,
  `ALREADY_EXISTS`, `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `FAILED_PRECONDITION`,
  `ABORTED`, `OUT_OF_RANGE`, `UNIMPLEMENTED`, `DATA_LOSS` and `UNKNOWN`.
- `start_workflow(..., task_queue="")` sends the empty name, which the engine
  refuses with `INVALID_ARGUMENT`, as it does for the other SDKs. It used to
  start the run on the `default` queue. Leave `task_queue` out for that.
- `is_retryable` is false for a missing workflow, a taken id, a run that
  failed, was cancelled, was terminated or timed out, a refused key and a
  missing scope. It is true for an unreachable or unavailable engine.
