<!-- Generated from README.md by scripts/registry-readme.sh: edit README.md, then run it. -->
<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/orcher-io/sdk-py/main/assets/banner.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/orcher-io/sdk-py/main/assets/banner-light.svg">
    <img alt="ORCHER Python SDK" src="https://raw.githubusercontent.com/orcher-io/sdk-py/main/assets/banner.svg" width="100%">
  </picture>
</p>

<p align="center"><sub>Crash-proof workflows, written as plain async Python.</sub></p>

<br />

<div>
  <a href="https://pypi.org/project/orcher-sdk/"><img src="https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fpypi.org%2Fpypi%2Forcher-sdk%2Fjson&query=%24.info.version&prefix=v&style=flat-square&labelColor=0a0a0a&color=04B385&logo=pypi&logoColor=white&label=pypi&cacheSeconds=600" alt="PyPI"></a>
  <a href="https://pypi.org/project/orcher-sdk/"><img src="https://img.shields.io/pypi/pyversions/orcher-sdk?style=flat-square&labelColor=0a0a0a&color=38BDF0&logo=python&logoColor=white" alt="Python versions"></a>
  <a href="https://github.com/orcher-io/sdk-py/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/orcher-io/sdk-py/ci.yml?branch=main&style=flat-square&labelColor=0a0a0a&color=04B385&logo=github&logoColor=white&label=CI" alt="CI"></a>
  <a href="https://github.com/orcher-io/sdk-py/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache_2.0-38BDF0?style=flat-square&labelColor=0a0a0a" alt="Apache 2.0"></a>
  <a href="https://docs.orcher.io"><img src="https://img.shields.io/badge/docs-docs.orcher.io-04B385?style=flat-square&labelColor=0a0a0a" alt="docs"></a>
  <a href="https://discord.gg/38gKYBUqjZ"><img src="https://img.shields.io/badge/chat-Discord-38BDF0?style=flat-square&labelColor=0a0a0a&logo=discord&logoColor=white" alt="Discord"></a>
</div>

<br />

Write async functions; ORCHER journals each step and resumes interrupted runs where they stopped.

- <img height="14" src="https://octicons-col.vercel.app/sync/38BDF0"> **Durable**: every step journaled; crashed runs resume on another worker
- <img height="14" src="https://octicons-col.vercel.app/code/38BDF0"> **Plain Python**: `@workflow` and `@task` on async functions, no DSL
- <img height="14" src="https://octicons-col.vercel.app/history/38BDF0"> **Deterministic replay**: step ids, time and randomness stay the same on every replay
- <img height="14" src="https://octicons-col.vercel.app/iterations/38BDF0"> **Smart retries**: per-task policies and never-retry error types
- <img height="14" src="https://octicons-col.vercel.app/clock/38BDF0"> **Timers and events**: sleep for days or wait for an outside event
- <img height="14" src="https://octicons-col.vercel.app/git-branch/38BDF0"> **Child workflows**: compose and run workflows in parallel
- <img height="14" src="https://octicons-col.vercel.app/database/38BDF0"> **Actors**: stateful objects with a single writer per key
- <img height="14" src="https://octicons-col.vercel.app/beaker/38BDF0"> **Testing**: run workflows in memory with mocks and a fake clock
- <img height="14" src="https://octicons-col.vercel.app/shield-lock/38BDF0"> **Multi-tenant**: API keys, organizations and namespaces built in
- <img height="14" src="https://octicons-col.vercel.app/cpu/38BDF0"> **Native core**: the engine protocol, replay and the worker run in Rust, shared with the Rust and TypeScript SDKs

<br />

### <img height="16" src="https://octicons-col.vercel.app/download/38BDF0"> Install

```bash
pip install orcher-sdk
```

The package installs as `orcher`:

```python
import orcher
```

> [!NOTE]
> You need Python 3.11 or later and an ORCHER engine to run workflows against.
> pip installs a prebuilt wheel for macOS (arm64 and x86_64) and Linux (x86_64
> and aarch64, glibc or musl); anywhere else it builds the native core from
> source, which needs a Rust toolchain. The SDK is pre-1.0: the API may change
> between minor releases, and every breaking change is listed in
> [CHANGELOG.md](https://github.com/orcher-io/sdk-py/blob/main/CHANGELOG.md).

<br />

### <img height="16" src="https://octicons-col.vercel.app/play/38BDF0"> Quick start

Decorate a task and a workflow that calls it. Both register themselves when
their module is imported, and the worker runs everything registered:

```python
import asyncio
import os

from orcher import TaskContext, Worker, WorkflowContext, task, workflow


@task(name="send-confirmation", retry=3)
async def send_confirmation(ctx: TaskContext, order_id: str, email: str) -> str:
    return f"sent confirmation for {order_id} to {email}"


@workflow(name="confirm-order")
async def confirm_order(ctx: WorkflowContext, order_id: str, email: str) -> str:
    return await ctx.execute_task(send_confirmation, order_id=order_id, email=email)


async def main() -> None:
    worker = (
        Worker.builder()
        .server_url("http://localhost:50051")
        .namespace("default")
        .task_queue("orders")
        .api_key(os.environ.get("ORCHER_API_KEY"))  # for an engine that requires one
        .build()
    )
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
```

Tasks that need clients or connections can be methods of a `@tasks` class
instead; hand the worker a built instance with `worker.register_task_instance()`.

Start it from any process and wait for the result. A dict input reaches the
workflow as keyword arguments:

```python
import os

from orcher import Client, ClientConfig

config = ClientConfig(
    server_url="http://localhost:50051",
    api_key=os.environ.get("ORCHER_API_KEY"),  # for an engine that requires one
)
async with Client(config) as client:
    handle = await client.start_workflow(
        "confirm-order",
        task_queue="orders",
        args=({"order_id": "order-1", "email": "ada@example.com"},),
    )
    receipt = await handle.result()
```

> [!TIP]
> Workflow code is replayed from its history every time it resumes, so it must
> be deterministic. Do I/O and anything else that touches the outside world in
> tasks, and use `ctx.time`, `ctx.random` and `ctx.sleep()` in workflows.

<br />

### <img height="16" src="https://octicons-col.vercel.app/book/38BDF0"> Guide

<details>
<summary><b>Timers</b>: sleep for minutes or months</summary>

<br />

A timer is recorded by the engine, so no worker is busy while it runs, and a
restart doesn't reset it:

```python
from datetime import timedelta

from orcher import WorkflowContext, workflow


@workflow(name="trial")
async def trial(ctx: WorkflowContext, email: str) -> None:
    await ctx.sleep(timedelta(days=14))
    await ctx.execute_task(send_trial_ended, email=email)
```

</details>

<details>
<summary><b>Events</b>: wait for something outside the workflow</summary>

<br />

A workflow can park until a named event arrives, optionally with a deadline:

```python
from datetime import timedelta

from orcher import WorkflowContext, workflow


@workflow(name="approval")
async def approval(ctx: WorkflowContext, request_id: str) -> str:
    try:
        approved = await ctx.wait_for_event_with_timeout("approved", timedelta(days=3))
    except TimeoutError:
        return f"{request_id} expired"
    return f"{request_id} approved" if approved else f"{request_id} rejected"
```

Send the event from a client:

```python
handle = client.get_workflow_handle("approval-42")
await handle.send_event("approved", True)
```

Cancel it the same way, optionally limiting how long its cleanup may take before the engine terminates it. Engines from before cancellation cleanup ignore the limit and cancel at once:

```python
await handle.cancel(cleanup_timeout=timedelta(seconds=30))
```

An update can carry an id of your choosing, such as the id of the request that asked for it. A second call under the same id joins the update while it still waits for its answer, so a retry does not run the handler twice. From engine 0.9.0, a call under the id of an update the run already answered gets that first answer, also after the run has ended. Older engines can run the handler again once the update is answered, and before 0.8.0 only calls that reach the same engine join:

```python
total = await handle.update("add_item", item, update_id=request_id)
```

</details>

<details>
<summary><b>Child workflows</b>: compose workflows from workflows</summary>

<br />

```python
from orcher import WorkflowContext, workflow


@workflow(name="ship-order")
async def ship_order(ctx: WorkflowContext, order_id: str) -> str:
    label = await ctx.execute_child_workflow("print-label", args=(order_id,))
    return f"{order_id} shipped with {label}"
```

`ctx.start_child_workflow()` returns a handle instead, to run several children
at once and collect their results later.

</details>

<details>
<summary><b>Retries</b>: decide which failures are worth retrying</summary>

<br />

A failure's type is the exception's class name (`CardDeclined`, not
`payments.CardDeclined`). List the types never to retry in the task's policy.
An exception whose `non_retryable` attribute is true is never retried,
whatever the policy allows:

```python
from orcher import RetryPolicy, TaskContext, task


class CardDeclined(Exception):
    pass


class AccountClosed(Exception):
    non_retryable = True


@task(
    name="charge",
    retry_policy=RetryPolicy(max_attempts=5, non_retryable_error_types=["CardDeclined"]),
)
async def charge(ctx: TaskContext, order_id: str) -> str:
    # Runs once:
    raise CardDeclined(f"card declined for {order_id}")
    # Also runs once, listed or not:
    # raise AccountClosed(f"account closed for {order_id}")
```

Any other exception is retried. `non_retryable` can also be set on a single
instance before it is raised.

A workflow is marked the same way: an exception whose `non_retryable`
attribute is true, raised from workflow code, fails the workflow without a
retry, whatever its retry policy allows. Any other exception a workflow raises
is retried as its policy says.

A workflow that catches the failure reads its type and whether the task was
cancelled from the `TaskError`:

```python
try:
    await ctx.execute_task(charge, order_id)
except TaskError as e:
    if e.is_cancelled:
        ...  # the task was cancelled
    elif e.error_type == "CardDeclined":
        ...  # ask for another card
```

</details>

<details>
<summary><b>Large payloads</b>: what fits, and what happens when it doesn't</summary>

<br />

Workers and clients send and receive gRPC messages of up to 32 MiB; set
`ORCHER_MAX_MESSAGE_BYTES` to change that. The engine accepts one payload (an
input, a result, an event) of up to 8 MiB unless configured otherwise. A task
whose result is too large fails straight away with a `PayloadTooLarge` failure
that says how large it was, and is not retried: store large data elsewhere and
pass a reference.

</details>

<details>
<summary><b>Encryption</b>: keep payloads unreadable to the engine</summary>

<br />

Give the client and the worker a key and every payload is encrypted with
AES-256-GCM just before it is sent to the engine and decrypted just after it
arrives. The engine never holds the key: it stores ciphertext and returns it
unchanged, so the values cannot be read in its database or its dashboard.
Workflow, task and actor code sees plain values, as without encryption.

```python
import os

from orcher import ClientConfig, Encryption, Worker

encryption = Encryption(
    key=bytes.fromhex(os.environ["PAYLOAD_KEY"]),  # exactly 32 bytes
    key_id="2026-11",
)

config = ClientConfig(server_url="http://localhost:50051", encryption=encryption)

worker = (
    Worker.builder()
    .server_url("http://localhost:50051")
    .task_queue("orders")
    .encryption(encryption)
    .build()
)
```

`WorkerConfig` takes the same `encryption=` and `compression=` as
`ClientConfig`. `Encryption.generate_key()` makes a key; a key of any other
length than 32 bytes is refused when the `Encryption` is made. Its `repr`
never shows a key.

**What is encrypted:** workflow inputs and results, task inputs and results,
step results, event payloads, query and update arguments and answers, child
workflow inputs and results, actor calls and actor state.

**What is not encrypted:** names (of workflows, tasks, actors, events, queries
and updates), ids, task queues, labels, annotations, headers, and error
messages and stack traces. Keep secrets out of those, including out of the
text of the exceptions your code raises. Encryption keeps payloads from the
engine, not from your own processes: what your code logs, or a logging
interceptor you add to the worker, is written in the clear.

> [!IMPORTANT]
> A client and every worker that exchange payloads need the same key. A worker
> with a different key, or with none, cannot read what it is handed. The
> workflow or task is not failed: it stays waiting until a worker with the
> right key takes it, and the worker without it logs an error each time it
> tries. Roll a key out to every worker before a client starts using it.

To rotate a key, give the new one a new `key_id` and keep the old one for
reading:

```python
Encryption(
    key=new_key,
    key_id="2027-01",
    decryption_keys={"2026-11": old_key},
)
```

New payloads are written with the new key, and payloads that name an id in
`decryption_keys` are still read, so workflows started before the rotation
carry on. Only payloads written with a `key_id` name their key, so set one
from the start. The id is stored unencrypted beside each payload and must not
be derived from the key.

`compression="gzip"` (on `ClientConfig` and `WorkerConfig`, or
`.compression("gzip")` on the builder) compresses payloads the same way, and
needs the same setting everywhere. With both, a payload is compressed first
and then encrypted. Payloads written before either was turned on stay
readable afterwards.

</details>

<details>
<summary><b>Time and randomness</b>: the replay-safe way</summary>

<br />

`ctx.time` reads the time the engine recorded, and `ctx.random` is seeded from
the run, so both give the same answer every time the workflow is replayed:

```python
from orcher import WorkflowContext, workflow


@workflow(name="invoice")
async def invoice(ctx: WorkflowContext, customer: str) -> str:
    number = ctx.random.uuid()
    issued_at = ctx.time.now()
    return f"invoice {number} for {customer}, issued at {issued_at.isoformat()}"
```

</details>

<details>
<summary><b>Changing a workflow</b>: runs in flight keep their path</summary>

<br />

Guard a change with `ctx.patched("id")`. Runs that already passed that point on the
old code replay the old path; new runs, and runs that reach the point for the first
time, take the new one, and the engine labels them `orcher.patch.<id>`:

```python
@workflow(name="checkout")
async def checkout(ctx: WorkflowContext, order: str) -> str:
    if ctx.patched("fraud-check"):
        await ctx.execute_task(check_fraud, order=order)
    return await ctx.execute_task(charge, order=order)
```

Once no run without the label is left, drop the old branch.

</details>

<details>
<summary><b>Testing</b>: run workflows in memory</summary>

<br />

`orcher.testing` runs a workflow without an engine, with its tasks mocked by
name. With pytest and pytest-asyncio:

```python
import pytest

from orcher.testing import TestWorkflowEnvironment

from orders import confirm_order


@pytest.mark.asyncio
async def test_confirms_the_order() -> None:
    env = TestWorkflowEnvironment()
    env.mock_task("send-confirmation").returns("sent")

    receipt = await env.execute_workflow(
        confirm_order, {"order_id": "order-1", "email": "ada@example.com"}
    )

    assert receipt == "sent"
    env.assert_task_called_with(
        "send-confirmation", {"order_id": "order-1", "email": "ada@example.com"}
    )
```

Mocks can also raise, return a sequence or compute their result, and the
environment controls the clock. Child workflows run in the same environment,
with the same mocks. A workflow started with `env.start_workflow` runs until it
waits; the test then drives it with `env.send_event`, `env.query_workflow`,
`env.update_workflow`, `env.cancel_workflow` and `env.advance_time`, which
fires timers and the deadlines of timed event waits.

</details>

<details>
<summary><b>Workers</b>: concurrency and stopping</summary>

<br />

A worker runs at most `max_concurrent_workflows` workflow activations,
`max_concurrent_tasks` tasks and `max_concurrent_actor_operations` actor
operations at once (set on the builder), and takes no more work from the
engine while it is full. It hosts at most `max_sessions` sessions (10 unless
set); a session creation that finds no free slot waits until its creation
timeout, then fails. It
registers with the engine when it starts, and the engine sees which SDK and
release it runs.

`await worker.shutdown()` stops it taking work at once, and gives the work it
is running the shutdown grace (`shutdown_grace_time`, 30 seconds unless set)
to finish. Workflow activations still unfinished after that are handed back
to the engine for another worker; tasks still running are asked to cancel
(`ctx.cancellation_token`) and are retried once they time out.
`shutdown(force=True)` cancels the running work without waiting for it.

</details>

<br />

### <img height="16" src="https://octicons-col.vercel.app/heart/38BDF0"> Contributing

Issues and pull requests are welcome. See
[CONTRIBUTING.md](https://github.com/orcher-io/sdk-py/blob/main/CONTRIBUTING.md)
for how to build, test and propose a change.

### <img height="16" src="https://octicons-col.vercel.app/law/38BDF0"> License

Licensed under the [Apache License, Version 2.0](https://github.com/orcher-io/sdk-py/blob/main/LICENSE).

<sub>"Python" and the Python logos are trademarks or registered trademarks of the Python Software Foundation, shown here to indicate the language this SDK is for.</sub>
