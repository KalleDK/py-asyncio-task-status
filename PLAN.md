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
- `TerminalRenderer(tracker, *, file=None, refresh_interval=0.1)`: async context
  manager that displays status without running or owning application tasks.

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
    background_task = asyncio.create_task(
        status.run(provision_servers(clients))
    )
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

Use frozen dataclasses, immutable child tuples, and a public string-valued state
enum. A session snapshot includes its state and optional root; a pending session
has no root yet. Each task snapshot includes:

- Stable node ID and parent ID, task name, and state.
- Elapsed seconds, progress mode, completed work, optional total and remaining
  work.
- Explicit attempt count, latest message, and optional error description.
- For consolidated checks: automatic attempt count, failure count, latest
  attempt outcome, whether an attempt is active, cumulative attempt duration,
  and last-attempt duration.
- Immediate-child counts and ordered child snapshots.

Snapshots must be detached values: later tracker updates cannot mutate earlier
snapshots. Calculate all active durations using one clock reading per snapshot.
Keep timing injectable internally for deterministic tests, without adding a
public clock configuration API.

The tracking core must be usable without starting the terminal renderer, and
must not import or perform terminal I/O.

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
   with exports in `src/asyncio_task_status/__init__.py`.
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
