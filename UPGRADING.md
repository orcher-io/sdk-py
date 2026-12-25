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
