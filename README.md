# Asyncio Task Status

Track background asyncio work as a tree, with elapsed times, explicit progress,
and consolidated polling attempts. Works with native `asyncio.create_task()` and
`asyncio.TaskGroup`, without replacing their scheduling or exception handling.

Requires Python 3.14+. Install with:

```sh
uv add asyncio-task-status
```

## Instrument your code

Decorate whole operations, use `task()` for inline steps, and update the
innermost scope without passing tracking objects through your application:

```python
import asyncio

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer


@ts.asyncstatus("Check readiness")
async def check_ready(client):
    return await client.is_ready()


@ts.asyncstatus("Wait for readiness", waiter=True)
async def wait_until_ready(client):
    while not await check_ready(client):
        ts.update(message="Not ready; checking again shortly")
        await asyncio.sleep(1)
    ts.update(message="Ready")


@ts.asyncstatus("Provision server", total=2)
async def provision_server(client):
    with ts.task("Create server"):
        await client.create()
    await wait_until_ready(client)


@ts.asyncstatus("Provision servers")
async def provision_servers(clients):
    ts.set_total(len(clients))
    async with asyncio.TaskGroup() as group:
        for client in clients:
            group.create_task(provision_server(client))


async def main(clients):
    tracker = ts.StatusTracker()
    background = asyncio.create_task(tracker.run(provision_servers(clients)))
    async with TerminalRenderer(tracker):
        await background
    return tracker.snapshot()
```

Tracking is opt-in: the same instrumented functions execute normally outside a
session. `StatusTracker()` creates a session without activating it;
`tracker.run(coroutine)` installs its context inside the task awaiting it.
`get_status()` retrieves the current invocation's handle and never starts a
session. `run()` returns the coroutine's result and propagates its exceptions.

For work awaited directly, the tracker can instead be used as an async context
manager:

```python
tracker = ts.StatusTracker()
async with TerminalRenderer(tracker), tracker:
    await provision_servers(clients)
```

The tracker exits before the renderer, so the final display includes the
terminal session state. Like `run()`, the context manager requires one enclosing
instrumented root and propagates exceptions and cancellation.

For synchronous applications, `SyncStatusTracker` provides the equivalent
regular context manager:

```python
@ts.syncstatus("Build config")
def build_config(): ...


tracker = ts.SyncStatusTracker()
with tracker:
    build_config()
tracker.snapshot()
```

Use `@ts.syncstatus(...)` and `ts.task(...)` for synchronous scopes inside it.
Like `StatusTracker`, the session requires one enclosing instrumented root and
is single-use. See the [synchronous example](examples/sync_status.py), runnable
with `uv run examples/sync_status.py`.

Context is inherited when asyncio tasks are created, so parallel scopes attach
to the correct parent. Keep a parent scope open until its spawned children have
finished, preferably using a TaskGroup. Tracking does not await or cancel your
application tasks for you. Custom `context=` arguments can opt out of inherited
tracking. Late children inheriting a closed scope raise `TrackingError`.

### Public API

- `StatusTracker()` creates an independent tracking session without starting
  application work.
- `StatusTracker.run(coroutine)` activates tracking inside the task awaiting the
  coroutine, restores the caller's context on exit, and returns or propagates
  the coroutine's result.
- `async with StatusTracker() as tracker` activates tracking in the current task
  for the duration of the block and restores the previous context on exit.
- `asyncstatus(name, *, total=None, waiter=False, ignore_children=False)`
  decorates async operations.
- `syncstatus(name, *, total=None, waiter=False, ignore_children=False)`
  decorates synchronous functions called inside a session.
- `task(name, *, total=None, waiter=False)` creates a synchronous inline scope
  and returns a `TaskStatus` handle.
- `get_status()` returns the innermost active handle or a no-op handle outside
  a session. It does not start a session.
- `update(message=..., total=...)`, `set_total(total)`, and
  `record_attempt(*, message=None)` update the innermost active scope.
- `no_result()` marks the innermost scope as completed without a result.
- `TaskStatus.update(...)`, `TaskStatus.set_total(...)`, and
  `TaskStatus.record_attempt(...)` update a specific scope;
  `TaskStatus.no_result()` marks it as having no result. Retained handles refer
  to their original scope and are closed when that scope exits.
- `StatusTracker.snapshot()` returns a detached `SessionSnapshot`.
- `SyncStatusTracker()` activates a synchronous session with `with tracker:`;
  `snapshot()` returns the same detached `SessionSnapshot` shape.
- `SessionSnapshot.to_dict()` returns JSON-compatible primitives.
- `TerminalRenderer(tracker, *, output=None,
  refresh_interval=timedelta(seconds=0.1))` attaches an async terminal view
  without running or owning application tasks.

Decorators preserve function arguments, metadata, return values, and exception
behavior. Inline and decorated scopes share the same validation and lifecycle
rules. Tracker and inline scope instances are single-use; decorated functions
are reusable.

## Progress and attempts

- Progress counts each successful direct logical child once. Grandchildren and
  repeated polling attempts do not count again. Failed/cancelled children are
  separate counts, not successful work.
- Use `ts.no_result()` when a successful operation found nothing, for example:

  ```python
  @ts.asyncstatus("Look up customer")
  async def lookup_customer(database, customer_id):
      customer = await database.find(customer_id)
      if customer is None:
          ts.no_result()
      return customer
  ```

  The scope remains running until it exits, then becomes `no_result`. This
  counts as success in progress, child counts, and terminal collapsing. An
  exception or cancellation takes precedence. Ordinary `None` returns are still
  `succeeded` unless explicitly marked. The session itself still succeeds.
  A successful task with one or more children is also marked `no_result`
  automatically when all its direct children are `no_result`; mixed child
  outcomes leave the parent `succeeded`. Run
  `uv run examples/no_result_parent.py` to see this behavior with a terminal
  display and nested sibling tasks (the example takes about 10 seconds).
  Run `uv run examples/no_result.py` (or add `--json`) to see parallel database
  lookups with both found and empty results.
- Use `ts.set_total(total)` or `ts.update(message=..., total=...)` to set or
  revise the expected child count. Totals may be unknown (`None`) or zero. A
  known total cannot be below the number of registered children, and
  registration cannot exceed it. Omitting `total` from `update` leaves it
  unchanged.
- `ts.update(message=...)` replaces the latest message. `ts.get_status()` returns
  a handle with the same `update`, `set_total`, and `record_attempt` methods.
  Handles close when their invocation exits.
- `waiter=True` groups repeated sequential calls to the same directly nested
  decorated operation, or inline `task()` scopes with the same name and options,
  in the same asyncio task. Fifty checks become one child with fifty attempts,
  latest outcome, aggregate failure count, and timing. Different caller tasks,
  decorated operations, and inline scopes with different names or options are
  not merged. Inline scopes and decorated operations are never merged with each
  other. Give independent inline checks different names or use nesting to keep
  them separate. The same rules apply to synchronous sessions.
- Application code owns retries and polling intervals. Returning `False` is a
  successful check, not readiness or failure. A group stays running until its
  waiter exits; its latest attempt outcome is reported separately. If the
  waiter is cancelled, the group is cancelled even if its latest check
  succeeded; that check's outcome remains available in `attempt_summary`.
  Marking one check as `no_result` does not affect a subsequent check.
- For uninstrumented polling, call `ts.record_attempt(message=...)` explicitly.
  Do not double-count a check already recorded by automatic consolidation.

Known remaining work is `total - completed`; this includes failed/cancelled
children, so also inspect child-state counts. Successful scope exit does not
fill in unreported child progress. No percentage, weighted progress, or ETA is
inferred.

Elapsed times are inclusive wall-clock durations measured with a monotonic
clock; parallel child times are not summed into a parent. Consolidated checks
also expose cumulative time inside attempts and the last attempt's duration.

## Snapshots, Pydantic, and HTTP polling

`tracker.snapshot()` returns a detached, frozen Pydantic `SessionSnapshot`.
Nested children are tuples; subsequent progress updates do not change earlier
snapshots. Duration fields are `datetime.timedelta` values in Python. JSON
snapshots encode durations as nonnegative finite seconds. Public models use
strict field validation and reject nonfinite durations.

Use `@ts.asyncstatus("Operation", ignore_children=True)` to keep that task in
snapshots but omit its entire descendant subtree (`children` is empty).
Progress and child-state counts still include its tracked direct children,
and child validation, errors, and lifecycle rules are unchanged. The default,
`ignore_children=False`, includes children as usual.

Run the [visible versus hidden children example](examples/ignore_children.py)
to compare two transfers doing identical work. Both report three completed
children, but only the detailed transfer exposes chunk and byte-send tasks:

```sh
uv run examples/ignore_children.py
uv run examples/ignore_children.py --json
```

```python
snapshot = tracker.snapshot()
payload = {"job_id": job_id, "status": snapshot.to_dict()}
json_text = snapshot.model_dump_json()
json_schema = ts.SessionSnapshot.model_json_schema()
```

`to_dict()` uses Pydantic's `model_dump(mode="json")`, producing JSON-compatible
values. An application can return `payload` from `GET /jobs/{job_id}/status`.
The application owns job lookup, authentication, authorization, error
sanitization, and retention; the library does not provide an HTTP server.

A newly created session returns:

```json
{
  "schema_version": 2,
  "state": "pending",
  "root": null
}
```

Once instrumentation begins, `root` contains the recursive task tree with:

- Stable session-local `id` and `parent_id`, `name`, `state`, `elapsed_seconds`.
- `progress`: `completed`, `total`, `remaining`.
- `child_counts`: `total`, `succeeded`, `failed`, `cancelled`, `active`.
- `manual_attempts`, optional `attempt_summary`, latest `message` and `error`.
- Ordered `children`, including only the latest subtree of a consolidated check.

The session is `pending` before execution, `running` during execution, and then
`succeeded`, `failed`, or `cancelled`. Clients stop polling on a terminal session
state (`snapshot.state.terminal`). Read snapshots without starting a renderer;
attaching a viewer never activates or owns the job.

Node IDs are opaque and stable for the lifetime of a session, but are not global
job identifiers. A response is a full snapshot, not an event stream: replace the
previous client state using the stable IDs. Nodes in superseded consolidated
attempt subtrees may disappear.

The snapshot representation uses `schema_version: 2`. JSON state values are
strings, counts and durations are JSON numbers, unknown or not-applicable values
are `null`, and children are arrays. Durations are nonnegative finite seconds;
Python snapshot fields use `datetime.timedelta`. The `error` and
`attempt_summary.latest_error` fields are lightweight descriptions, not
exception or traceback objects. A task or latest attempt can have the state
`no_result`; it is terminal and included in the `succeeded` child count.

`progress.remaining` is `total - completed` when a total is known, otherwise
`null`. It includes failed and cancelled children. Use `child_counts` to
distinguish active, succeeded, failed, and cancelled immediate children.
`manual_attempts` is for explicit `record_attempt()` calls;
`attempt_summary` is for automatic waiter consolidation. Do not add these
counters together to infer application loop iterations.

## WebSocket live updates

An application can push the same full snapshots over
`WS /jobs/{job_id}/status`. The dependency-free
[WebSocket adapter example](examples/websocket_status.py) expects an authorized
connection with async `send_json()` and `close()` methods:

```python
await send_status_updates(websocket, tracker, job_id)
```

Import that helper into your application's connection handler from your own copy
of the example. It is not part of the installed library API.

The adapter immediately sends the latest snapshot, then samples every 200 ms:

```json
{
  "type": "status.snapshot",
  "job_id": "job-123",
  "sequence": 1,
  "status": {"schema_version": 2, "state": "pending", "root": null}
}
```

It awaits each send, applies a five-second send/close deadline, and sends a final
terminal snapshot before normal close (`1000`). There is no unbounded send queue,
event replay, or guarantee that every intermediate transition will be observed.
Sequence numbers are connection-local. Reconnecting clients receive a fresh full
snapshot, not missed events.

The host framework must handle its specific disconnect exception, cancel and
await connection-local helpers, log unexpected transport failures, and configure
ping/pong and transport buffer limits. Disconnecting a viewer must not cancel the
independently owned application job. Do not treat a socket close as job
completion unless a terminal snapshot was received. Use `wss://` outside local
development and apply appropriate authorization and browser-origin checks.

## Terminal rendering

`TerminalRenderer(tracker, *, output=None, refresh_interval=timedelta(seconds=0.1))`
is an async context manager; `refresh_interval` must be a positive
`datetime.timedelta`. It uses Rich Live on an interactive terminal and emits one
final tree when output is redirected. Task names and messages are literal text,
not markup. States are labeled in text, not just color.
Tasks marked `no_result` display a dim `○` and a "No result" label.

During live rendering, completed branches with entirely successful descendants
are collapsed, even while a sibling is running. Siblings remain separate while
any sibling is active. Once all siblings finish, successful siblings are grouped
if at least one branch was unsuccessful; failures, cancellations, and failed
check history remain visible. Tasks using `ignore_children=True` can also be
collapsed or grouped when their child-state counts report all children succeeded.
If the live tree still exceeds the terminal
height, it is clipped. When the session finishes, the interactive renderer
prints the complete uncollapsed tree. Exiting the renderer earlier prints the
current tree uncollapsed instead; redirected output is printed on exit.

`output` accepts a Rich `Console`, a text stream, or `None` for standard output.
A supplied console is used as-is, preserving its configuration.

The renderer owns only its refresh task. It reports refresh failures immediately
through logging and raises them on exit if no application exception is already
unwinding. Original application failures and cancellation are preserved. It does
not redirect application stdout/stderr globally or coordinate unrelated prints.

## Examples and limits

Run the complete nested TaskGroup/polling example:

```sh
uv run examples/provision.py
uv run examples/provision.py --json
uv run examples/provision_new.py
```

The provisioning examples intentionally fail one server to demonstrate
failure reporting and propagate the resulting exception.

Run `uv run examples/terminal_collapse.py` in a terminal to see nested build and
documentation branches collapse while their publish sibling is still running,
followed by the expanded final tree. The example runs for about 12 seconds.

For a larger live display, run `uv run examples/balanced_tree.py`. It builds
149 nodes over about 30 seconds, with at most four children per node and
interleaved growth across the four main branches. Work finishes at varying
times, so some nodes complete while others are still starting.

- Each tracker and inline scope instance is single-use; decorated functions are
  reusable. A session requires one enclosing instrumented root operation.
- Sessions are in-memory and event-loop-local, not thread-safe. Multi-process
  workers need application-level routing or an external snapshot transport.
- Ordinary task nodes are retained for the session's lifetime. Consolidation
  discards superseded attempt subtrees, not ordinary task history.
- Exception descriptions and messages may contain application data; sanitize
  responses before exposing them to external clients. Return values and
  traceback objects are not stored in snapshots.

## Development

```sh
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run pyright
```
