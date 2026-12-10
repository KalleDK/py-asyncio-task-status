# Asyncio task status implementation plan

## Problem and approach

Give developers a small, explicit instrumentation API for reporting background
work as a tree, including parallel subtasks, elapsed time, known work remaining,
and consolidated retry/polling information.

Use decorators for whole async operations, synchronous context managers for
individual steps, and context-local functions for status updates. Back all three
with `contextvars`. Python already copies context into newly created asyncio
tasks, including tasks created by a native `asyncio.TaskGroup`. No task factory,
monkey-patching, custom TaskGroup, or automatic task discovery is needed.

Separate a structured, snapshot-based tracking core from an asynchronous Rich
terminal renderer. Instrumented library code becomes a no-op when its caller
has not enabled tracking.

## Confirmed scope and decisions

- Explicit tracking using contextvars.
- Structured status snapshots and a built-in Rich terminal renderer.
- Rich is an approved new production dependency; add it using `uv add rich`.
- Use Pydantic for public data models and JSON serialization; add it using
  `uv add pydantic`.
- Explicit progress mode: manually advanced work units by default, or automatic
  completion counts for direct logical children with `progress="children"`.
- Do not infer overall percentage, weighted progress, remaining duration, or ETA.
- With `waiter=True`, consolidate repeated sequential instrumented checks into
  logical child entries with attempt counts and latest outcomes. Also support
  explicitly recorded attempts for uninstrumented loops. Neither feature
  controls retries, polling intervals, or application execution.
- No-op instrumentation outside a tracking session.
- Preserve native asyncio scheduling, exception propagation, cancellation, and
  TaskGroup behavior.
- No automatic discovery, external persistence, web UI, event subscription API,
  or cross-thread/cross-event-loop support in the initial implementation.
- HTTP polling and WebSocket streaming are application adapters over the same
  snapshots, not built-in network servers or a new event subscription API.

## Proposed developer API

Public exports, with exact names to use consistently in implementation:

- `StatusTracker()`: creates an independent tracking session without changing
  the caller's context or starting application work.
- `StatusTracker.run(coroutine)`: async method that establishes the session
  context while awaiting a coroutine, returns its result, and restores context
  on exit. The top-level decorated function supplies the root name.
- `asyncstatus(name, *, total=None, progress="manual", waiter=False)`: decorator
  for async functions; tracks each invocation without changing its arguments,
  return value, or exception behavior.
- `task(name, *, total=None, progress="manual", waiter=False)`: equivalent
  synchronous context manager for inline steps, returning a `TaskStatus` handle.
- `get_status()`: returns the current `TaskStatus` handle, or a no-op handle
  outside a session. It never creates or activates a tracking session.
- `update(message=...)`, `advance(amount=1)`, `set_total(total)`, and
  `record_attempt(*, message=None)`: convenience functions delegating to the
  current handle. Each has the corresponding handle method below.
- `TaskStatus.update(message=...)`: replaces the task's latest message.
- `TaskStatus.advance(amount=1)`: increments completed work units.
- `TaskStatus.set_total(total)`: sets or revises a known total.
- `TaskStatus.record_attempt(*, message=None)`: increments the attempt counter
  and optionally replaces the latest message.
- `StatusTracker.snapshot()`: returns an immutable session snapshot with its
  state and optional root tree, suitable for another application or renderer.
- `SessionSnapshot.to_dict()`: converts a snapshot to JSON-compatible primitive
  values using the suggested versioned representation below; performs no I/O.
- `TerminalRenderer(tracker, *, file=None,
  refresh_interval=timedelta(seconds=0.1))`: async context manager that displays
  status without running or owning application tasks. The refresh interval must
  be a positive `timedelta`.

Example:

```python
import asyncio

import asyncio_task_status as ts


@ts.asyncstatus("Poll client status")
async def get_client_status(client):
    return await client.is_ready()


@ts.asyncstatus("Wait for readiness", waiter=True)
async def wait_until_ready(client):
    while True:
        if await get_client_status(client):
            ts.update(message="Ready")
            return
        ts.update(message="Not ready; checking again shortly")
        await asyncio.sleep(1)


@ts.asyncstatus("Provision Server", total=2, progress="children")
async def provision_server(client):
    with ts.task("Create server"):
        await client.create()
    await wait_until_ready(client)


@ts.asyncstatus("Provision Servers", progress="children")
async def provision_servers(clients):
    ts.set_total(len(clients))
    async with asyncio.TaskGroup() as group:
        for client in clients:
            group.create_task(provision_server(client))


async def start_provision_all(clients):
    status = ts.StatusTracker()
    background_task = asyncio.create_task(status.run(provision_servers(clients)))
    return status, background_task


async def provision_all(clients):
    status, background_task = await start_provision_all(clients)
    async with ts.TerminalRenderer(status):
        await background_task
    return status.snapshot()
```

Starting work and displaying it are independent. `StatusTracker.run()` installs
the context inside the background task, not in the caller. The renderer can
attach before, during, or after execution. In this example its body awaits the
background task, so the final refresh includes the terminal root status.

The same instrumented functions can be called without a session and still
execute normally. Decorators and inline scopes do not create implicit sessions.

For manual progress, use application-defined units rather than child counts:

```python
@ts.asyncstatus("Upload")
async def upload(chunks, *, total_bytes):
    ts.set_total(total_bytes)
    for chunk in chunks:
        await send(chunk)
        ts.advance(len(chunk))
```

Here the caller supplies the known byte total. Completed bytes are never
inferred from calls to `send()`.

## Tracking semantics

### Context and tree construction

- `StatusTracker.run()` activates a fresh session in its own execution context.
  Separate background sessions must not share trees merely because they were
  started by the same caller.
- Store the current tracker and parent node in one immutable context value.
  Keep the mutable task tree owned by the tracker, not by a global registry.
- Entering a decorated invocation or inline scope registers a node, saves the
  ContextVar token, and sets that node as the current parent. The first scope
  establishes the session's single root; nested scopes become children, subject
  to the waiter consolidation rules below.
- Require one enclosing root scope for the coroutine passed to `run()`. Raise
  a clear usage error if it finishes without entering any scope or attempts to
  create additional top-level roots.
- Use one shared scope implementation for decorators and context managers.
  Decorators preserve function metadata and typed call signatures.
- Always restore context with the token on exit, including exceptions and
  cancellation.
- Concurrent siblings inherit the same parent but enter their own scopes in
  their own contexts. Their nested tasks must not attach to one another.
- Independent trackers must remain isolated, even when run concurrently.
- Context-local update functions affect only the innermost active scope, never
  a global current task. Explicitly retained handles continue to refer to their
  original node.
- Tasks are registered when their explicit instrumentation scope is entered.
  An asyncio task that has merely been scheduled is not yet a registered node.
- Custom `context=` arguments and deliberately cleared contexts follow Python's
  native context propagation rules; document that they can opt out of tracking.
- Without a current session, return a lightweight no-op handle with the same
  public methods. Apply the same basic input validation to both real and no-op
  handles so enabling tracking does not uncover different input contracts.

### Lifetimes and asyncio compatibility

- Trackers and inline scope instances are single-use; decorated functions can
  be called repeatedly, producing independent invocations unless consolidated
  by an enclosing waiter.
- Constructing a tracker does not start its timer or leak context. `run()` owns
  session activation and cleanup, including when nested in a different session.
- A scope's elapsed time measures its own wall-clock duration, inclusive of
  nested work. Do not sum parallel child durations into the parent's elapsed
  time.
- Native TaskGroups keep the parent scope open until children finish. Recommend
  this pattern inside decorated functions as well as inline scopes.
- `asyncio.create_task()` also inherits the tracking context. Its caller must
  retain and await the task before leaving the parent scope.
- Tracking does not await, cancel, or retain asyncio Task objects on behalf of
  the application.
- Detect successful parent-scope exit while registered descendant invocations
  are still active and raise a clear lifecycle error. Finalize idle waiter
  aggregates as part of normal waiter exit, not as leaked invocations. Do not
  claim to detect scheduled coroutines that have not entered their scopes yet.
- Reject new tracked children or handle mutations after a scope has closed,
  including children that inherit a stale context and start too late. Do not
  silently detach them or create a success-shaped no-op.
- Handles from a completed consolidated attempt are also closed; reusing the
  aggregate for another invocation does not reactivate old handles.
- Lifecycle diagnostics must not replace an application exception or
  cancellation already unwinding the scope.

### States, timing, and failures

- States: `pending`, `running`, `succeeded`, `failed`, and `cancelled`.
  A session starts pending with no root, becomes running when `run()` starts,
  and records its terminal state on exit. Scope nodes are registered running.
- Use a monotonic clock for durations. Freeze end time at termination so elapsed
  values stop increasing.
- An exception escaping a scope marks it failed and is propagated unchanged.
  Handle `asyncio.CancelledError` separately as cancellation.
- Preserve ExceptionGroup/BaseExceptionGroup behavior; do not flatten, suppress,
  or replace TaskGroup failures.
- Record a lightweight error description, not exception objects or tracebacks
  that unnecessarily retain application state.
- A child failure caught by the application remains visible on that child;
  its parent can still succeed if its own scope exits normally. For consolidated
  checks, preserve an aggregate failure count even if a later attempt succeeds.
- Preserve original exceptions if cleanup or rendering also fails. Surface a
  secondary renderer error using the repository's available standard-library
  logging mechanism rather than swallowing it.

### Progress modes

- `progress="manual"` is the default. Completed work changes only through
  `advance()`, not because child operations finish.
- `progress="children"` counts each successful direct logical child once.
  Grandchildren do not also advance the parent. Failed and cancelled children
  are reported separately and do not count as successful work.
- A consolidated check counts as one logical child, not one child per attempt.
  It contributes to child-based completion when its aggregate is finalized.
- Reject `advance()` in child-progress mode rather than mixing two meanings of
  completed work.
- Totals and completed units are nonnegative integers. Totals can be unknown
  (`None`) or zero; manual increments must be positive, with booleans rejected.
- Reject updates that would make completed work exceed a known total or reduce
  a total below completed work. In child mode, reject registration of a new
  distinct child beyond a known total, allowing already registered children to
  finish without an accounting error during cleanup.
- Successful scope exit does not automatically fill in incomplete work units.
  Lifecycle success and explicitly reported progress are separate facts.
- Show completed units even when the total is unknown; show remaining units
  only when the total is known.
- Compute immediate-child counts separately: total registered, succeeded,
  failed, cancelled, and active; use unambiguous labels.
- Registered child counts are not the total future workload. A caller can
  declare that workload with `total` in child mode, as in `len(clients)`, but the
  library must not infer it from currently registered children.
- Do not infer a percentage, weighted progress, or ETA in either mode.

### Waiters and consolidated attempts

- `waiter=True` changes reporting only. Application code still owns loops,
  sleeps, retry decisions, exception handling, and exit conditions.
- Within a waiter, consolidate repeated sequential calls to the same directly
  nested decorated operation in the same asyncio task into one logical child.
  Use stable decorated-operation identity and caller-task identity scoped to
  that waiter, not a display name or process-global grouping key.
- Concurrent invocations from different asyncio tasks remain separate, even
  when their names and decorated functions match. Separate waiter instances
  also remain separate. Use nested scopes to distinguish different logical
  checks made sequentially by the same task.
- Inline child scopes remain distinct; automatic consolidation applies to
  decorated direct children only. Deeper descendants follow their own parent's
  rules, not an ambient global waiter flag.
- Increment the consolidated child's attempt count on every invocation,
  including the first. Keep its logical ID stable, retain its latest attempt
  outcome/message/error and aggregate failure count, and discard previous
  attempt detail rather than accumulating a history.
- Keep the aggregate logically running between attempts until the waiter
  closes. Expose whether an attempt is currently active separately. When the
  waiter closes, finalize an idle aggregate using its last attempt's outcome.
  An active attempt still follows normal exception/cancellation unwinding.
- Preserve the overall waiter's elapsed time, including sleeps. For each
  consolidated child, report the wall-clock window from its first attempt
  through finalization, cumulative time spent inside attempts, and last-attempt
  duration. Do not confuse cumulative execution time with elapsed waiting time.
- Returning `False` from a readiness check is a successful function call, not a
  tracking failure. Do not inspect return values to decide readiness; the
  waiting function stays running until its application code returns.
- A caught attempt exception increments the child's failure count; a later
  successful attempt can leave the finalized aggregate successful. The waiter
  fails only if an exception escapes its own scope.
- Also retain `record_attempt()` for polling without decorated child checks.
  It increments the current node's explicitly reported attempts without creating
  children, resetting timing, or catching exceptions. Do not call it for the
  same check already counted by automatic child consolidation. The waiter's own
  manual attempt count is not inferred from arbitrary loop iterations or from
  the sum of potentially different child checks.
- Do not retain trees from earlier consolidated attempts. Replace their
  descendant detail on the next invocation; retain at most the current/latest
  attempt's subtree plus aggregate counters and timings.
- Retain actual task nodes until the session ends so snapshots and final
  summaries can show completed steps, except for superseded consolidated attempt
  detail. Document that ordinary task-tree retention is not bounded for
  arbitrarily large sessions.

## Structured snapshots

Use frozen Pydantic models, immutable child tuples, and a public string-valued
state enum. Validate public fields strictly and reject nonfinite durations.
`to_dict()` delegates to Pydantic's JSON-mode serialization; standard
`model_dump_json()` and `model_json_schema()` are also available. A session
snapshot includes its state and optional root; a pending session has no root yet.
Each task snapshot includes:

- Stable node ID and parent ID, task name, and state.
- Elapsed duration as `timedelta`, progress mode, completed work, optional total
  and remaining work.
- Explicit attempt count, latest message, and optional error description.
- For consolidated checks: automatic attempt count, failure count, latest
  attempt outcome, whether an attempt is active, cumulative and last-attempt
  durations as `timedelta`.
- Immediate-child counts and ordered child snapshots.

Snapshots must be detached values: later tracker updates cannot mutate earlier
snapshots. Calculate all active durations using one clock reading per snapshot.
Keep timing injectable internally for deterministic tests, without adding a
public clock configuration API.

The tracking core must be usable without starting the terminal renderer, and
must not import or perform terminal I/O.

## Suggested JSON response for status polling

An application could expose `GET /jobs/{job_id}/status`, returning an envelope
with its own job identifier and the serialized session snapshot:

```python
payload = {
    "job_id": job_id,
    "status": tracker.snapshot().to_dict(),
}
```

The application owns the job-to-tracker lookup, HTTP endpoint, authorization,
polling interval, and retention policy. The library supplies the snapshot and
JSON-compatible conversion, not an HTTP server or job registry.

The following illustrative response shows two parallel service checks. One has
finished; the other is waiting and has made fifty readiness checks. Those fifty
calls appear as one logical child, not fifty entries:

```json
{
  "job_id": "job-123",
  "status": {
    "schema_version": 1,
    "state": "running",
    "root": {
      "id": "task-1",
      "parent_id": null,
      "name": "Check services",
      "state": "running",
      "elapsed_seconds": 50.5,
      "progress": {
        "mode": "children",
        "completed": 1,
        "total": 2,
        "remaining": 1
      },
      "manual_attempts": 0,
      "attempt_summary": null,
      "message": null,
      "error": null,
      "child_counts": {
        "total": 2, "succeeded": 1, "failed": 0, "cancelled": 0, "active": 1
      },
      "children": [
        {
          "id": "task-2",
          "parent_id": "task-1",
          "name": "Check service A",
          "state": "succeeded",
          "elapsed_seconds": 0.1,
          "progress": {
            "mode": "manual",
            "completed": 0,
            "total": null,
            "remaining": null
          },
          "manual_attempts": 0,
          "attempt_summary": null,
          "message": "Ready",
          "error": null,
          "child_counts": {
            "total": 0, "succeeded": 0, "failed": 0, "cancelled": 0, "active": 0
          },
          "children": []
        },
        {
          "id": "task-3",
          "parent_id": "task-1",
          "name": "Wait for service B",
          "state": "running",
          "elapsed_seconds": 50.4,
          "progress": {
            "mode": "manual",
            "completed": 0,
            "total": null,
            "remaining": null
          },
          "manual_attempts": 0,
          "attempt_summary": null,
          "message": "Not ready; checking again shortly",
          "error": null,
          "child_counts": {
            "total": 1, "succeeded": 0, "failed": 0, "cancelled": 0, "active": 1
          },
          "children": [
            {
              "id": "task-4",
              "parent_id": "task-3",
              "name": "Poll service B status",
              "state": "running",
              "elapsed_seconds": 50.4,
              "progress": {
                "mode": "manual",
                "completed": 0,
                "total": null,
                "remaining": null
              },
              "manual_attempts": 0,
              "attempt_summary": {
                "count": 50,
                "failure_count": 0,
                "active": false,
                "latest_state": "succeeded",
                "latest_error": null,
                "cumulative_seconds": 0.5,
                "last_seconds": 0.01
              },
              "message": null,
              "error": null,
              "child_counts": {
                "total": 0, "succeeded": 0, "failed": 0, "cancelled": 0, "active": 0
              },
              "children": []
            }
          ]
        }
      ]
    }
  }
}
```

### Response conventions

- `job_id` belongs to the application's envelope, not the snapshot. Node IDs are
  opaque and stable across polls within that session; they are not globally
  unique job identifiers.
- `schema_version` versions the snapshot representation independently of the
  application endpoint. Use strings for states and modes, JSON numbers for
  counts/durations, `null` for unknown/not-applicable values, and arrays for
  children. Do not expose model instances, exceptions, or enum objects directly.
- `state` at session level tells the client when to stop polling: `succeeded`,
  `failed`, and `cancelled` are terminal. Both `pending` and `running` are
  nonterminal; a snapshot can have `"root": null` before a root scope starts.
- `progress.remaining` is `total - completed` when a total is known, otherwise
  `null`. In child mode it means children not yet successfully completed,
  including failed/cancelled children; consult `child_counts` to distinguish
  unsuccessful work from work still active.
- A successful manual-progress node may have zero reported units and an unknown
  total, as service A does above. State and reported work are separate facts.
- `child_counts` describes immediate registered logical children, not all future
  work or all descendants. Its `active` count includes open consolidated groups,
  even between attempts.
- `manual_attempts` reflects explicit `record_attempt()` calls.
  `attempt_summary` is `null` for ordinary nodes and contains automatic
  consolidation metrics for grouped checks. Do not add these two counters
  together as an inferred number of waiter-loop iterations.
- In the example, `latest_state="succeeded"` means the last check returned
  normally, not that the service was ready. The aggregate remains running until
  its waiter closes; `attempt_summary.active=false` means it is between checks.
- `error` is `null` or a lightweight description of a failed node.
  `attempt_summary.latest_error` describes the latest failed attempt, if any;
  earlier failures remain represented by `failure_count`, not an error history.
- All durations use seconds, are nonnegative finite numbers, and share the
  snapshot's single monotonic clock reading for active measurements in the JSON
  representation; Python snapshot fields use `timedelta`. Do not expose raw
  monotonic timestamps, which clients cannot interpret as dates.
- A response is a full snapshot, not an event stream. Clients replace their
  previous state using stable IDs; nodes from superseded attempt subtrees may
  disappear. Polling does not itself create nodes or increment attempt counts.
- Final snapshots remain available according to the application's retention
  policy; no session needs to remain active merely so it can be polled.
- Task names, messages, and error descriptions may contain application data.
  The application must authorize access and sanitize public responses as needed;
  never serialize traceback objects or arbitrary task return values.

## Suggested WebSocket live-status delivery

An application could expose `WS /jobs/{job_id}/status` for clients that want
ongoing updates without making repeated HTTP requests. Reuse exactly the same
serialized session snapshot as HTTP polling; only the transport envelope changes.

Start with full snapshots at a bounded interval, for example every 200 ms, rather
than introducing per-mutation events or JSON patches. This is server-side
sampling pushed over a WebSocket, not a lossless change stream. It also refreshes
elapsed time while application work is waiting without emitting status changes.
No new public subscription API or WebSocket dependency is needed in the core.

### Connection lifecycle and message shape

1. Authenticate and authorize access to the requested job before accepting the
   connection. The application resolves the job to its existing tracker.
2. Send the latest snapshot immediately, including when the job is pending or
   already complete.
3. Send another full snapshot at the configured interval while the session is
   pending or running.
4. On observing `succeeded`, `failed`, or `cancelled`, send that final snapshot
   and then close normally with WebSocket close code `1000`. An application task
   failure is reported in the snapshot, not as a transport failure.

For example, the first message for a job that has not started yet could be:

```json
{
  "type": "status.snapshot",
  "job_id": "job-123",
  "sequence": 1,
  "status": {
    "schema_version": 1,
    "state": "pending",
    "root": null
  }
}
```

Later messages carry the complete root tree shown in the HTTP response example.
`sequence` increases for each message sent on this connection; it is not a
persisted revision of the job. A new connection starts again at one.

### Application adapter sketch

This helper illustrates the sending loop using common asynchronous socket
methods. The host framework supplies `send_json()` and `close()`; its endpoint
handler owns acceptance, authentication, disconnect detection, and reporting
transport exceptions. This is not a proposed library API:

```python
async def send_status_updates(websocket, tracker, job_id):
    sequence = 0
    terminal_states = {"succeeded", "failed", "cancelled"}

    while True:
        snapshot = tracker.snapshot().to_dict()
        sequence += 1
        async with asyncio.timeout(5):
            await websocket.send_json(
                {
                    "type": "status.snapshot",
                    "job_id": job_id,
                    "sequence": sequence,
                    "status": snapshot,
                }
            )

        if snapshot["state"] in terminal_states:
            async with asyncio.timeout(5):
                await websocket.close(code=1000)
            return

        await asyncio.sleep(0.2)
```

Import `asyncio` in the adapter's module. Use the same frozen snapshot for both
the payload and terminal-state check so a completion between reads cannot cause
the final snapshot to be skipped.

### Delivery, cleanup, and deployment considerations

- Keep at most one send in flight per connection. Await it before sampling
  again; do not enqueue every intermediate snapshot or spawn a send task on
  every interval. A slow client receives a later current snapshot instead of
  an unbounded backlog. This does not guarantee delivery of every transition.
- Apply a send deadline, as above. If it expires, the application reports the
  timeout and closes/cleans up the connection; do not label it successful task
  completion. Bound transport buffers and message sizes in the host framework
  as well.
- The endpoint handler should recognize its framework's specific disconnect
  exception and clean up normally. Unexpected errors must be logged/reported,
  not hidden by a broad catch. Configure protocol ping/pong and disconnect
  detection in the host framework rather than mixing them into task status.
- Run the sender within the connection handler's lifetime, not as an unowned
  background task. On disconnect or handler cancellation, stop and await any
  connection-local helper tasks. Do not cancel the independently owned
  application job; losing a viewer must not stop provisioning.
- Multiple viewers can read the same tracker independently, as long as they run
  in its supported event loop. Closing one viewer does not close the session.
- Clients replace their displayed tree with each complete snapshot. On an
  unexpected disconnect, reconnect with bounded backoff and receive the current
  snapshot immediately. No replay cursor, missed-event recovery, or exactly-once
  delivery is promised.
- Clients stop reconnecting once a terminal snapshot has been received. A
  normal close without such a snapshot is not proof of job completion; reconnect
  or use HTTP polling to determine the job's actual state.
- Terminal snapshots remain available through either transport according to the
  application's retention policy, including when completion occurred while a
  client was disconnected.
- Apply the HTTP example's data-sanitization rules. Use secure WebSockets
  (`wss://`) outside local development and validate browser origins as
  appropriate for the application's authentication scheme.
- A tracker is in-memory and event-loop-local. If jobs execute in another
  process or an application uses multiple workers, the application needs routing
  to the owning worker or an external snapshot store/message transport. Neither
  mechanism is included in this initial library design.

## Rich renderer

- Add Rich with `uv add rich`; do not edit the lockfile manually.
- Build a Rich tree from snapshots. Display state, name, elapsed time, labeled
  manual work or child progress, child-state counts, attempts, and latest
  message. Distinguish a running waiter from its latest completed check's
  outcome; returned values are not interpreted. Show errors for failed nodes
  and aggregate failure counts for consolidated checks.
- Support attachment to pending, running, and completed sessions. A pending
  session has no named root yet; do not fabricate one. Rendering never
  activates a session or changes application task ownership.
- Render application-provided names, messages, and errors as literal text, not
  Rich markup.
- Use Rich Live with automatic refresh disabled and an asyncio refresh task;
  avoid renderer threads and blocking sleeps.
- Validate the refresh interval and manage the refresh task explicitly. On exit,
  stop and await that task, refresh with the final snapshot, and restore terminal
  state even if the body raises or is cancelled.
- Surface background rendering failures when they occur rather than losing them
  as unobserved task exceptions. If application work also fails, preserve that
  original failure and report the renderer failure separately.
- For non-interactive output, avoid repeated cursor-control frames and emit a
  single readable final tree.
- Support an injectable output stream for tests and embedding. Do not redirect
  application stdout/stderr globally or promise to coordinate unrelated prints.
- Ensure successful, failed, and cancelled steps are distinguishable without
  color.

## Implementation todos

1. Implement the structured core and public types in focused private modules,
   with exports in `src/asyncio_task_status/__init__.py`, including versioned
   JSON-compatible snapshot conversion.
2. Implement explicit session execution, ContextVar-backed scopes, async
   decorators, context-local helpers, and no-op instrumentation. Share lifecycle
   and validation logic between the decorator and context-manager APIs.
3. Implement manual/child progress modes and waiter consolidation, with bounded
   attempt detail and separate timing/outcome fields.
4. Implement the async Rich renderer and add its approved dependency.
5. Add focused tests for the core, native asyncio integration, and renderer.
6. Document the API and limitations in `README.md`; add a runnable example under
   `examples/` demonstrating decorators, nested TaskGroups, child progress,
   consolidated polling, and starting work separately from displaying it.
   Include the suggested HTTP response and WebSocket adapter/lifecycle without
   adding a web framework or WebSocket dependency.
7. Run targeted tests, then the small full suite and the repository quality
   checks. Review the diff for public API consistency and scope.

Use only as many modules as responsibilities require: core, instrumentation
(context/scopes/decorators), and terminal rendering are sufficient. Avoid a
general event bus, plugin system, or abstract backend architecture.

## Tests and verification

Use existing pytest with `asyncio.run()` in synchronous test functions; no
pytest-asyncio dependency is necessary.

Core and integration cases:

- Nested scopes and TaskGroup siblings attach to the correct parents, including
  decorated functions, inline scopes, nested TaskGroups, and ordinary
  `asyncio.create_task()`.
- Decorators preserve arguments, return values, function metadata, and original
  exceptions; decorators and inline scopes share lifecycle semantics.
- Starting two independent sessions from the same caller keeps their roots
  separate. `get_status()` never creates or activates a session.
- Snapshots work before startup and after completion. `run()` restores the
  caller's context and propagates the coroutine's result or failure. Missing
  roots and multiple top-level roots produce explicit usage errors.
- Context is restored after normal exit, exceptions, and cancellation; concurrent
  sessions stay isolated.
- No-op decorators, scopes, and context-local updates work without configuration.
- Deterministic elapsed times are inclusive, do not sum overlapping durations,
  and stop changing after completion.
- Known/unknown/zero totals, revised totals, invalid increments, closed handles,
  and detached immutable snapshots follow the defined contract.
- Child progress counts successful direct logical children once, excluding
  grandchildren, failed/cancelled children, and repeated polling attempts.
  Manual progress remains explicit; mixed-mode updates are rejected.
- Parent exit with active registered descendants and stale inherited context
  produce explicit lifecycle errors without masking an existing exception.
- TaskGroup failure preserves the original exception group, and cancelled
  siblings report cancellation.
- Fifty calls to a decorated check inside a waiter produce one logical child
  with fifty attempts, the latest detail, aggregate timings, and no retained
  trees from earlier attempts.
- Concurrent same-operation checks, same-name different operations, separate
  waiters, and explicitly nested independent checks are not accidentally merged.
- Returning `False` does not fail a check or complete the waiter. A caught
  failure followed by success preserves the failure count and final successful
  outcome without counting multiple completed children.
- Manual attempt reporting also works for uninstrumented checks without
  inventing automatic loop-iteration counts.
- Snapshot dictionaries serialize with standard-library
  `json.dumps(..., allow_nan=False)`. Cover pending/rootless, running, failed,
  cancelled, and successful sessions; known/unknown totals; and consolidated
  attempt fields. Verify the documented response shape, terminal-state behavior,
  stable IDs across polls, and that polling does not mutate tracking state.

Renderer cases:

- In-memory Rich output includes tree relationships, state, elapsed time, known
  remaining work, and consolidated attempts.
- Names/messages containing Rich markup are shown literally.
- Redirected output contains one final summary and no live cursor-control frames.
- Root terminal status appears in the final render.
- Attaching before startup, during execution, or after completion does not
  activate sessions or affect task ownership.
- Success, failure, cancellation, and renderer failure clean up the refresh task;
  the renderer neither swallows nor replaces application failures.
- Use controlled synchronization and a fake clock where appropriate, not
  real-time sleep thresholds.

WebSocket adapter example checks:

- Validate the illustrated message shape reuses the HTTP snapshot schema.
- If the sending helper is included as executable example code, use a fake
  socket and controlled scheduling to check immediate initial output,
  increasing per-connection sequence numbers, final output before normal close,
  and immediate final output for a job already complete.
- Check that slow sends do not create a queue of pending send tasks, timeouts
  surface, and disconnect/cancellation ends the sender without cancelling the
  application job. Do not add a network-test framework for this example.

Commands:

- Targeted `uv run pytest` selectors during development.
- `uv run pytest`
- `uv run ruff check .`
- `uv run ruff format --check .`
- Run the new example via `uv run` with redirected output to verify the complete
  developer workflow.

Preserve strict typing configured in `pyproject.toml`; use an existing type
checker if available without introducing additional tooling just for this
change.
