import asyncio
import inspect
import json
from contextlib import suppress
from datetime import timedelta
from io import StringIO

import pytest
from pydantic import ValidationError

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer


def root(tracker: ts.StatusTracker) -> ts.TaskSnapshot:
    node = tracker.snapshot().root
    assert node is not None
    return node


def test_native_taskgroups_and_context_local_updates() -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("worker", total=1)
    async def worker(name: str) -> None:
        ts.update(message=name)
        async with asyncio.TaskGroup() as group:
            group.create_task(step(name))

    async def step(name: str) -> None:
        with ts.task("step"):
            await asyncio.sleep(0)
            ts.update(message=f"step-{name}")

    @ts.asyncstatus("root", total=2)
    async def work() -> None:
        ts.update(message="parent")
        async with asyncio.TaskGroup() as group:
            for name in ("a", "b"):
                group.create_task(worker(name))

    asyncio.run(tracker.run(work()))
    node = root(tracker)
    assert node.message == "parent"
    assert node.progress.completed == 2
    assert [child.message for child in node.children] == ["a", "b"]
    assert [child.children[0].message for child in node.children] == ["step-a", "step-b"]
    assert all(child.parent_id == node.id and child.progress.completed == 1 for child in node.children)
    assert len({node.id, *(child.id for child in node.children)}) == 3


def test_no_result_is_explicit_and_counts_as_success() -> None:
    tracker = ts.StatusTracker()
    handles: list[ts.TaskStatus] = []

    @ts.asyncstatus("lookup")
    async def lookup(found: bool) -> str | None:
        if not found:
            handles.append(ts.get_status())
            ts.no_result()
            assert root(tracker).children[-1].state == ts.TaskState.RUNNING
            return None
        return "found"

    @ts.asyncstatus("root", total=3)
    async def work() -> list[str | None]:
        results = [await lookup(True), await lookup(False)]
        with ts.task("ordinary None"):
            pass
        return results

    assert asyncio.run(tracker.run(work())) == ["found", None]
    snapshot = tracker.snapshot()
    node = root(tracker)
    assert snapshot.state == ts.TaskState.SUCCEEDED
    assert [child.state for child in node.children] == [
        ts.TaskState.SUCCEEDED,
        ts.TaskState.NO_RESULT,
        ts.TaskState.SUCCEEDED,
    ]
    assert node.progress == ts.ProgressSnapshot(completed=3, total=3, remaining=0)
    assert node.child_counts == ts.ChildCounts(total=3, succeeded=3, failed=0, cancelled=0, active=0)
    assert node.children[1].state.terminal
    assert ts.SessionSnapshot.model_validate_json(snapshot.model_dump_json()) == snapshot
    with pytest.raises(ts.TrackingError, match="closed"):
        handles[0].no_result()
    ts.no_result()


def test_parent_with_only_no_result_children_is_no_result() -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("lookup")
    async def lookup() -> None:
        ts.no_result()

    @ts.asyncstatus("group", total=2)
    async def group() -> None:
        await lookup()
        await lookup()

    @ts.asyncstatus("root")
    async def work() -> None:
        await group()
        await group()

    asyncio.run(tracker.run(work()))
    node = root(tracker)
    assert node.state == ts.TaskState.NO_RESULT
    assert [child.state for child in node.children] == [ts.TaskState.NO_RESULT, ts.TaskState.NO_RESULT]
    assert all(
        [child.state for child in group.children] == [ts.TaskState.NO_RESULT, ts.TaskState.NO_RESULT]
        for group in node.children
    )


@pytest.mark.parametrize("error", [ValueError("failure"), asyncio.CancelledError("cancelled")])
def test_no_result_does_not_override_errors(error: BaseException) -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("lookup")
    async def lookup() -> None:
        ts.no_result()
        raise error

    with pytest.raises(type(error)):
        asyncio.run(tracker.run(lookup()))
    assert root(tracker).state == (
        ts.TaskState.CANCELLED if isinstance(error, asyncio.CancelledError) else ts.TaskState.FAILED
    )


def test_no_result_with_inline_and_sync_scopes() -> None:
    tracker = ts.SyncStatusTracker()
    with tracker, ts.task("root") as handle:
        with ts.task("empty") as child:
            child.no_result()
        handle.no_result()
    snapshot = tracker.snapshot()
    assert snapshot.state == ts.TaskState.SUCCEEDED
    assert snapshot.root is not None
    assert snapshot.root.state == ts.TaskState.NO_RESULT
    assert snapshot.root.children[0].state == ts.TaskState.NO_RESULT
    assert snapshot.root.child_counts.succeeded == 1


@pytest.mark.parametrize("nested", [False, True])
@pytest.mark.parametrize("ignore_children", [False, True])
def test_ignore_children_only_hides_descendants_in_snapshots(nested: bool, ignore_children: bool) -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("operation", total=3, ignore_children=ignore_children)
    async def operation() -> int:
        with ts.task("successful"), ts.task("grandchild"):
            ts.update(message="grandchild")
            node = root(tracker)
            if nested:
                node = node.children[0]
            assert node.child_counts == ts.ChildCounts(total=1, succeeded=0, failed=0, cancelled=0, active=1)
            assert node.children == () if ignore_children else len(node.children[0].children) == 1
        with pytest.raises(ValueError, match="failure"), ts.task("failed"):
            raise ValueError("failure")
        with pytest.raises(asyncio.CancelledError), ts.task("cancelled"):
            raise asyncio.CancelledError
        ts.update(message="done")
        return 42

    @ts.asyncstatus("root", total=1)
    async def work() -> int:
        return await operation()

    assert asyncio.run(tracker.run(work() if nested else operation())) == 42
    snapshot = tracker.snapshot()
    node = root(tracker)
    if nested:
        assert len(node.children) == 1
        node = node.children[0]
    assert node.name == "operation"
    assert node.state == ts.TaskState.SUCCEEDED
    assert node.message == "done"
    assert node.progress == ts.ProgressSnapshot(completed=1, total=3, remaining=2)
    assert node.child_counts == ts.ChildCounts(total=3, succeeded=1, failed=1, cancelled=1, active=0)
    if ignore_children:
        assert node.children == ()
        assert "grandchild" not in snapshot.model_dump_json()
    else:
        assert [child.name for child in node.children] == ["successful", "failed", "cancelled"]
        assert node.children[0].children[0].message == "grandchild"
    assert ts.SessionSnapshot.model_validate_json(snapshot.model_dump_json()) == snapshot


@pytest.mark.parametrize("ignore_children", [None, 0, 1, "true"])
def test_ignore_children_requires_boolean(ignore_children: bool) -> None:
    with pytest.raises(TypeError, match="ignore_children must be a boolean"):
        ts.asyncstatus("operation", ignore_children=ignore_children)


def test_decorator_preserves_call_contract_and_noop_usage() -> None:
    async def original(value: int, *, extra: int = 2) -> int:
        """Original metadata."""
        with ts.task("inline", total=1):
            with ts.task("child"):
                pass
            ts.update(message="done")
            ts.record_attempt()
        return value + extra

    wrapped = ts.asyncstatus("operation")(original)
    assert wrapped.__name__ == original.__name__
    assert wrapped.__doc__ == original.__doc__
    assert inspect.signature(wrapped) == inspect.signature(original)
    assert asyncio.run(wrapped(3, extra=4)) == 7
    ts.update(message="unconfigured")
    ts.set_total(1)
    ts.record_attempt()
    with pytest.raises(ValueError, match="empty"):
        ts.task("")
    assert not hasattr(ts, "advance")
    assert not hasattr(ts.TaskStatus, "advance")
    assert not hasattr(ts, "ProgressMode")


def test_sessions_and_nested_session_restore_context() -> None:
    outer = ts.StatusTracker()
    inner = ts.StatusTracker()
    other = ts.StatusTracker()

    @ts.asyncstatus("independent")
    async def independent(message: str) -> str:
        ts.update(message=message)
        await asyncio.sleep(0)
        return message

    @ts.asyncstatus("outer")
    async def work() -> None:
        handle = ts.get_status()
        assert await inner.run(independent("inner")) == "inner"
        assert ts.get_status() is handle
        ts.update(message="outer")

    async def run() -> None:
        await asyncio.gather(outer.run(work()), other.run(independent("other")))

    asyncio.run(run())
    assert root(outer).message == "outer"
    assert root(outer).children == ()
    assert root(inner).message == "inner"
    assert root(other).message == "other"


def test_context_manager_tracks_work_and_restores_nested_context() -> None:
    outer, inner = ts.StatusTracker(), ts.StatusTracker()
    output = StringIO()

    @ts.asyncstatus("inner")
    async def work() -> None:
        async with asyncio.TaskGroup() as group:
            group.create_task(child())

    @ts.asyncstatus("child")
    async def child() -> None:
        ts.update(message="done")

    async def run() -> None:
        async with outer:
            with ts.task("outer"):
                handle = ts.get_status()
                async with TerminalRenderer(inner, output=output), inner as entered:
                    assert entered is inner
                    assert inner.snapshot().state == ts.TaskState.RUNNING
                    await work()
                assert ts.get_status() is handle

    asyncio.run(run())
    assert outer.snapshot().state == ts.TaskState.SUCCEEDED
    assert inner.snapshot().state == ts.TaskState.SUCCEEDED
    assert root(outer).children == ()
    assert root(inner).children[0].message == "done"
    assert "Session: succeeded" in output.getvalue()


@pytest.mark.parametrize(
    ("error", "state"),
    [(ValueError("failure"), ts.TaskState.FAILED), (asyncio.CancelledError("cancelled"), ts.TaskState.CANCELLED)],
)
def test_context_manager_preserves_errors_and_restores_context(error: BaseException, state: ts.TaskState) -> None:
    tracker = ts.StatusTracker()

    async def run() -> None:
        with ts.task("outside") as previous:
            with pytest.raises(type(error)) as raised:
                async with tracker:
                    with ts.task("root"):
                        raise error
            assert raised.value is error
            assert ts.get_status() is previous

    asyncio.run(run())
    assert tracker.snapshot().state == state
    assert root(tracker).state == state


def test_context_manager_requires_root_and_is_single_use() -> None:
    tracker = ts.StatusTracker()
    nested = ts.StatusTracker()

    async def run() -> None:
        with pytest.raises(ts.TrackingError, match="root"):
            async with tracker:
                pass
        assert tracker.snapshot().state == ts.TaskState.FAILED
        with pytest.raises(ts.TrackingError, match="single-use"):
            async with tracker:
                pass
        async with nested:
            with pytest.raises(ts.TrackingError, match="single-use"):
                async with nested:
                    pass
            with ts.task("root"):
                pass
        assert nested.snapshot().state == ts.TaskState.SUCCEEDED

    asyncio.run(run())


def test_child_progress_validation_and_detached_pydantic_snapshots() -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("root")
    async def work() -> None:
        ts.set_total(2)
        first = tracker.snapshot()
        with ts.task("child"):
            pass
        ts.set_total(1)
        ts.record_attempt(message="attempt")
        assert first.root is not None
        assert first.root.progress.total == 2
        assert first.root.progress.completed == 0
        assert first.root.progress.model_dump() == {"completed": 0, "total": 2, "remaining": 2}
        assert root(tracker).progress.remaining == 0
        with pytest.raises(ValueError, match="registered"):
            ts.set_total(0)
        with pytest.raises(TypeError, match="integer"):
            ts.set_total(True)
        with pytest.raises(ValueError):
            ts.set_total(-1)
        with pytest.raises(ValidationError, match="frozen"):
            first.state = ts.TaskState.FAILED
        assert isinstance(first, ts.SessionSnapshot)

    asyncio.run(tracker.run(work()))
    snapshot = tracker.snapshot()
    assert snapshot.root is not None
    assert snapshot.root.manual_attempts == 1
    encoded = json.dumps(snapshot.to_dict(), allow_nan=False)
    assert ts.SessionSnapshot.model_validate_json(encoded) == snapshot
    assert json.loads(snapshot.model_dump_json()) == snapshot.to_dict()
    assert ts.SessionSnapshot.model_json_schema()["properties"]["schema_version"]["const"] == 2
    payload = snapshot.to_dict()
    payload["root"] = None
    assert tracker.snapshot().root is not None


def test_update_can_set_total_or_leave_it_unchanged() -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("root")
    async def work() -> None:
        ts.update(message="planning", total=2)
        ts.update(message="working")
        assert root(tracker).progress.total == 2
        assert root(tracker).message == "working"

        with ts.task("child"):
            pass
        with pytest.raises(ValueError, match="registered"):
            ts.update(message="invalid", total=0)
        assert root(tracker).message == "working"

        ts.get_status().update(message="unknown", total=None)
        assert root(tracker).progress.total is None

    asyncio.run(tracker.run(work()))


def test_progress_counts_logical_direct_successes_only() -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("root", total=3)
    async def work() -> None:
        with ts.task("successful"), ts.task("grandchild"):
            pass
        try:
            with ts.task("failed"):
                raise LookupError("expected")
        except LookupError:
            pass
        with ts.task("cancelled"):
            raise asyncio.CancelledError

    async def run() -> None:
        with pytest.raises(asyncio.CancelledError):
            await tracker.run(work())

    asyncio.run(run())
    node = root(tracker)
    assert node.progress.completed == 1
    assert node.progress.remaining == 2
    assert node.child_counts == ts.ChildCounts(total=3, succeeded=1, failed=1, cancelled=1, active=0)


def test_child_total_limits_and_zero_total() -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("root", total=0)
    async def work() -> None:
        with pytest.raises(ValueError, match="parent's total"), ts.task("too many"):
            pass
        ts.set_total(None)
        with ts.task("allowed"):
            pass
        with pytest.raises(ValueError, match="registered"):
            ts.set_total(0)

    asyncio.run(tracker.run(work()))
    assert root(tracker).progress.completed == 1
    assert root(tracker).progress.total is None


def test_taskgroup_preserves_failure_group_and_cancels_siblings() -> None:
    tracker = ts.StatusTracker()
    failure = ValueError("boom")
    started = asyncio.Event()

    @ts.asyncstatus("waiting")
    async def waiting() -> None:
        started.set()
        await asyncio.Event().wait()

    @ts.asyncstatus("failing")
    async def failing() -> None:
        await started.wait()
        raise failure

    @ts.asyncstatus("root")
    async def work() -> None:
        async with asyncio.TaskGroup() as group:
            group.create_task(waiting())
            group.create_task(failing())

    with pytest.raises(ExceptionGroup) as raised:
        asyncio.run(tracker.run(work()))
    assert raised.value.exceptions == (failure,)
    node = root(tracker)
    assert node.state == ts.TaskState.FAILED
    assert [child.state for child in node.children] == [ts.TaskState.CANCELLED, ts.TaskState.FAILED]
    assert node.children[1].error == "ValueError: boom"
    ts.update(message="context restored")


@pytest.mark.parametrize("fail_parent", [False, True])
@pytest.mark.parametrize("ignore_children", [False, True])
def test_active_children_diagnostic_preserves_application_failure(fail_parent: bool, ignore_children: bool) -> None:
    tracker = ts.StatusTracker()

    async def run() -> None:
        started = asyncio.Event()
        background: asyncio.Task[None] | None = None
        failure = ValueError("original")

        @ts.asyncstatus("child")
        async def child() -> None:
            started.set()
            await asyncio.Event().wait()

        @ts.asyncstatus("root", ignore_children=ignore_children)
        async def work() -> None:
            nonlocal background
            background = asyncio.create_task(child())
            await started.wait()
            if fail_parent:
                raise failure

        try:
            if fail_parent:
                with pytest.raises(ValueError) as raised:
                    await tracker.run(work())
                assert raised.value is failure
            else:
                with pytest.raises(ts.TrackingError, match="Await all"):
                    await tracker.run(work())
        finally:
            assert background is not None
            background.cancel()
            with suppress(asyncio.CancelledError):
                await background

    asyncio.run(run())


def test_late_child_and_closed_handle_are_rejected() -> None:
    tracker = ts.StatusTracker()

    async def run() -> None:
        gate = asyncio.Event()
        background: asyncio.Task[None] | None = None
        handle: ts.TaskStatus | None = None

        async def late() -> None:
            await gate.wait()
            with ts.task("late"):
                pass

        @ts.asyncstatus("root")
        async def work() -> None:
            nonlocal background, handle
            handle = ts.get_status()
            background = asyncio.create_task(late())

        await tracker.run(work())
        assert handle is not None
        with pytest.raises(ts.TrackingError, match="closed"):
            handle.update(message="too late")
        gate.set()
        assert background is not None
        with pytest.raises(ts.TrackingError, match="closed"):
            await background

    asyncio.run(run())


def test_root_requirements_single_use_and_pending_snapshots() -> None:
    tracker = ts.StatusTracker()
    assert tracker.snapshot().to_dict() == {"schema_version": 2, "state": "pending", "root": None}

    async def empty() -> None:
        pass

    with pytest.raises(ts.TrackingError, match="root"):
        asyncio.run(tracker.run(empty()))
    with pytest.raises(ts.TrackingError, match="single-use"):
        asyncio.run(tracker.run(empty()))

    async def multiple() -> None:
        with ts.task("first"):
            pass
        with ts.task("second"):
            pass

    with pytest.raises(ts.TrackingError, match="multiple"):
        asyncio.run(ts.StatusTracker().run(multiple()))
    scope = ts.task("single-use")
    with scope:
        pass
    with pytest.raises(ts.TrackingError, match="single-use"), scope:
        pass


def test_elapsed_time_uses_one_snapshot_clock_and_overlapping_wall_time(monkeypatch: pytest.MonkeyPatch) -> None:
    class Clock:
        now = 0.0
        calls = 0

        def __call__(self) -> float:
            self.calls += 1
            return self.now

    tracker = ts.StatusTracker()
    clock = Clock()
    monkeypatch.setattr(tracker, "_clock", clock)

    async def run() -> None:
        first_started, second_started = asyncio.Event(), asyncio.Event()
        first_release, second_release = asyncio.Event(), asyncio.Event()

        @ts.asyncstatus("child")
        async def child(started: asyncio.Event, release: asyncio.Event) -> None:
            started.set()
            await release.wait()

        @ts.asyncstatus("root")
        async def work() -> None:
            clock.now = 1.0
            first = asyncio.create_task(child(first_started, first_release))
            await first_started.wait()
            clock.now = 2.0
            second = asyncio.create_task(child(second_started, second_release))
            await second_started.wait()
            clock.now = 4.0
            first_release.set()
            await first
            clock.now = 6.0
            second_release.set()
            await second
            calls = clock.calls
            node = root(tracker)
            assert clock.calls == calls + 1
            assert node.elapsed_seconds == timedelta(seconds=6)
            assert [child.elapsed_seconds for child in node.children] == [timedelta(seconds=3), timedelta(seconds=4)]
            clock.now = 8.0

        await tracker.run(work())

    asyncio.run(run())
    clock.now = 100.0
    assert root(tracker).elapsed_seconds == timedelta(seconds=8)
    assert [child.elapsed_seconds for child in root(tracker).children] == [timedelta(seconds=3), timedelta(seconds=4)]


def test_public_models_require_nonnegative_timedeltas_and_reject_nonfinite_values() -> None:
    fields = {
        "count": 1,
        "failure_count": 0,
        "active": False,
        "latest_state": ts.TaskState.SUCCEEDED,
        "latest_error": None,
        "last_seconds": timedelta(),
    }
    for value in (float("nan"), float("inf"), timedelta(seconds=-1), 0.0):
        with pytest.raises(ValidationError):
            ts.AttemptSummary.model_validate({**fields, "cumulative_seconds": value})
    progress = ts.ProgressSnapshot.model_validate({"completed": 0, "total": None, "remaining": None})
    assert progress.completed == 0
    with pytest.raises(ValidationError):
        ts.ProgressSnapshot.model_validate({"completed": "1", "total": None, "remaining": None})


def test_caught_child_failures_restore_the_parent_scope() -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("root")
    async def work() -> None:
        parent = ts.get_status()
        for error in (ValueError("child"), asyncio.CancelledError()):
            with pytest.raises(type(error)), ts.task("child"):
                raise error
            assert ts.get_status() is parent
        ts.update(message="recovered")

    asyncio.run(tracker.run(work()))
    assert root(tracker).state == ts.TaskState.SUCCEEDED
    assert root(tracker).message == "recovered"


def test_bad_exception_description_does_not_replace_original(caplog: pytest.LogCaptureFixture) -> None:
    class BadError(Exception):
        def __str__(self) -> str:
            raise ValueError("cannot stringify")

    failure = BadError()
    tracker = ts.StatusTracker()

    @ts.asyncstatus("root")
    async def work() -> None:
        raise failure

    with pytest.raises(BadError) as raised:
        asyncio.run(tracker.run(work()))
    assert raised.value is failure
    assert root(tracker).error == "BadError"
    assert "preserving the original exception" in caplog.text


def test_syncstatus_tracks_sync_functions_and_preserves_metadata() -> None:
    tracker = ts.StatusTracker()

    @ts.syncstatus("compute", total=1)
    def compute(value: int, *, extra: int = 0) -> int:
        """Sync metadata."""
        with ts.task("child"):
            pass
        ts.update(message="computed")
        return value + extra

    @ts.syncstatus("failing")
    def failing() -> None:
        raise ValueError("boom")

    @ts.asyncstatus("root", total=2)
    async def work() -> int:
        with suppress(ValueError):
            failing()
        return compute(3, extra=4)

    assert compute.__name__ == "compute"
    assert compute.__doc__ == "Sync metadata."
    assert compute(1) == 1
    assert asyncio.run(tracker.run(work())) == 7
    node = root(tracker)
    failed, computed = node.children
    assert failed.state == ts.TaskState.FAILED and failed.error == "ValueError: boom"
    assert computed.state == ts.TaskState.SUCCEEDED
    assert computed.message == "computed" and computed.progress.completed == 1


def test_sync_status_tracker_tracks_sync_scopes_and_waiter_attempts() -> None:
    tracker = ts.SyncStatusTracker()

    @ts.syncstatus("check")
    def check() -> None:
        pass

    @ts.syncstatus("wait", waiter=True)
    def wait() -> None:
        check()
        check()

    @ts.syncstatus("root", total=2)
    def work() -> None:
        with ts.task("inline"):
            ts.update(message="working")
        wait()

    with tracker as entered:
        assert entered is tracker
        assert tracker.snapshot().state == ts.TaskState.RUNNING
        work()

    snapshot = tracker.snapshot()
    assert snapshot.state == ts.TaskState.SUCCEEDED
    assert snapshot.root is not None
    root_node = snapshot.root
    assert root_node.children[0].message == "working"
    check_node = root_node.children[1].children[0]
    assert check_node.name == "check"
    assert check_node.attempt_summary is not None
    assert check_node.attempt_summary.count == 2


def test_sync_status_tracker_requires_root_preserves_errors_and_is_single_use() -> None:
    empty = ts.SyncStatusTracker()
    with pytest.raises(ts.TrackingError, match="root"), empty:
        pass
    assert empty.snapshot().state == ts.TaskState.FAILED

    with pytest.raises(ts.TrackingError, match="single-use"), empty:
        pass

    tracker = ts.SyncStatusTracker()
    failure = ValueError("boom")

    @ts.syncstatus("root")
    def work() -> None:
        raise failure

    with pytest.raises(ValueError) as raised, tracker:
        work()
    assert raised.value is failure
    assert tracker.snapshot().state == ts.TaskState.FAILED
    root_node = tracker.snapshot().root
    assert root_node is not None
    assert root_node.state == ts.TaskState.FAILED
