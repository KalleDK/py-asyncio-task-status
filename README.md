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


@ts.asyncstatus("Check readiness")
async def check_ready(client):
    return await client.is_ready()


@ts.asyncstatus("Wait for readiness", waiter=True)
async def wait_until_ready(client):
    while not await check_ready(client):
        ts.update(message="Not ready; checking again shortly")
        await asyncio.sleep(1)
    ts.update(message="Ready")


@ts.asyncstatus("Provision server", total=2, progress=ts.ProgressMode.CHILDREN)
async def provision_server(client):
    with ts.task("Create server"):
        await client.create()
    await wait_until_ready(client)


@ts.asyncstatus("Provision servers", progress=ts.ProgressMode.CHILDREN)
async def provision_servers(clients):
    ts.set_total(len(clients))
    async with asyncio.TaskGroup() as group:
        for client in clients:
            group.create_task(provision_server(client))


async def main(clients):
    tracker = ts.StatusTracker()
    background = asyncio.create_task(tracker.run(provision_servers(clients)))
    async with ts.TerminalRenderer(tracker):
        await background
    return tracker.snapshot()
```

Tracking is opt-in: the same instrumented functions execute normally outside a
session. `StatusTracker()` creates a session without activating it;
`tracker.run(coroutine)` installs its context inside the task awaiting it.
`get_status()` retrieves the current invocation's handle and never starts a
session. `run()` returns the coroutine's result and propagates its exceptions.

Context is inherited when asyncio tasks are created, so parallel scopes attach
to the correct parent. Keep a parent scope open until its spawned children have
finished, preferably using a TaskGroup. Tracking does not await or cancel your
application tasks for you. Custom `context=` arguments can opt out of inherited
tracking. Late children inheriting a closed scope raise `TrackingError`.

## Progress and attempts

- **Manual progress** is the default: use `ts.set_total(total)` and
  `ts.advance(amount=1)` for bytes, records, or application-defined work units.
  Totals may be unknown (`None`) or zero. Increments must be positive integers.
- **Child progress**, enabled by `progress=ts.ProgressMode.CHILDREN`, counts each successful
  direct logical child once. Grandchildren and repeated polling attempts do not
  advance it again. Failed/cancelled children are separate counts, not successful
  work. `advance()` is invalid in this mode.
- `ts.update(message=...)` replaces the latest message. `ts.get_status()` returns
  a handle with the same `update`, `advance`, `set_total`, and `record_attempt`
  methods. Handles close when their invocation exits.
- `waiter=True` groups repeated sequential calls to the same directly nested
  decorated operation in the same asyncio task. Fifty checks become one child
  with fifty attempts, latest outcome, aggregate failure count, and timing.
  Different caller tasks and decorated operations are not merged. Inline
  `task()` scopes remain distinct; use nesting to distinguish independent checks.
- Application code owns retries and polling intervals. Returning `False` is a
  successful check, not readiness or failure. A group stays running until its
  waiter exits; its latest attempt outcome is reported separately.
- For uninstrumented polling, call `ts.record_attempt(message=...)` explicitly.
  Do not double-count a check already recorded by automatic consolidation.

Known remaining work is `total - completed`; in child mode this includes
failed/cancelled children, so also inspect child-state counts. Successful scope
exit does not fill in unreported progress. No percentage, weighted progress, or
ETA is inferred.

Elapsed times are inclusive wall-clock durations measured with a monotonic
clock; parallel child times are not summed into a parent. Consolidated checks
also expose cumulative time inside attempts and the last attempt's duration.

## Snapshots, Pydantic, and HTTP polling

`tracker.snapshot()` returns a detached, frozen Pydantic `SessionSnapshot`.
Nested children are tuples; subsequent progress updates do not change earlier
snapshots. Duration fields are `datetime.timedelta` values in Python. JSON
snapshots encode durations as nonnegative finite seconds. Public models use
strict field validation and reject nonfinite durations.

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
  "schema_version": 1,
  "state": "pending",
  "root": null
}
```

Once instrumentation begins, `root` contains the recursive task tree with:

- Stable session-local `id` and `parent_id`, `name`, `state`, `elapsed_seconds`.
- `progress`: `mode`, `completed`, `total`, `remaining`.
- `child_counts`: `total`, `succeeded`, `failed`, `cancelled`, `active`.
- `manual_attempts`, optional `attempt_summary`, latest `message` and `error`.
- Ordered `children`, including only the latest subtree of a consolidated check.

The session is `pending` before execution, `running` during execution, and then
`succeeded`, `failed`, or `cancelled`. Clients stop polling on a terminal session
state (`snapshot.state.terminal`). Read snapshots without starting a renderer;
attaching a viewer never activates or owns the job.

See the [plan's full response example](PLAN.md#suggested-json-response-for-status-polling)
for a running tree and consolidation fields.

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
  "status": {"schema_version": 1, "state": "pending", "root": null}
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

`TerminalRenderer(tracker, file=None, refresh_interval=timedelta(seconds=0.1))`
is an async context manager; `refresh_interval` must be a positive
`datetime.timedelta`. It uses Rich Live on an interactive terminal and emits one
final tree when output is redirected. Task names and messages are literal text,
not markup. States are labeled in text, not just color.

The renderer owns only its refresh task. It reports refresh failures immediately
through logging and raises them on exit if no application exception is already
unwinding. Original application failures and cancellation are preserved. It does
not redirect application stdout/stderr globally or coordinate unrelated prints.

## Examples and limits

Run the complete nested TaskGroup/polling example:

```sh
uv run examples/provision.py
uv run examples/provision.py --json
```

- Each tracker and inline scope instance is single-use; decorated functions are
  reusable. A session requires one enclosing instrumented root operation.
- Sessions are in-memory and event-loop-local, not thread-safe. Multi-process
  workers need application-level routing or an external snapshot transport.
- Ordinary task nodes are retained for the session's lifetime. Consolidation
  discards superseded attempt subtrees, not ordinary task history.
- Exception descriptions and messages may contain application data; sanitize
  responses before exposing them to external clients. Return values and
  traceback objects are not stored in snapshots.

See [PLAN.md](PLAN.md) for the detailed semantics and transport suggestions.

## Development

```sh
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run pyright
```
