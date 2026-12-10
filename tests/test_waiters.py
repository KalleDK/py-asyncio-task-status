import asyncio
from datetime import timedelta

import pytest

import asyncio_task_status as ts


def test_fifty_checks_consolidate_and_replace_attempt_subtrees(monkeypatch: pytest.MonkeyPatch) -> None:
    tracker = ts.StatusTracker()
    now = 0.0
    monkeypatch.setattr(tracker, "_clock", lambda: now)
    group_ids: set[str] = set()
    leaf_ids: set[str] = set()

    @ts.asyncstatus("check")
    async def check() -> bool:
        nonlocal now
        with ts.task("request"):
            now += 0.1
        return False

    @ts.asyncstatus("wait", waiter=True, progress=ts.ProgressMode.CHILDREN, total=1)
    async def wait() -> None:
        nonlocal now
        for _ in range(50):
            assert await check() is False
            snapshot = tracker.snapshot()
            assert snapshot.root is not None
            assert snapshot.root.progress.completed == 0
            group = snapshot.root.children[0]
            assert group.attempt_summary is not None
            assert group.state == ts.TaskState.RUNNING
            assert group.attempt_summary.active is False
            assert len(group.children) == 1
            group_ids.add(group.id)
            leaf_ids.add(group.children[0].id)
            now += 1
        ts.update(message="finished checking")

    asyncio.run(tracker.run(wait()))
    node = tracker.snapshot().root
    assert node is not None
    assert len(group_ids) == 1
    assert len(leaf_ids) == 50
    assert node.progress.completed == 1
    assert node.manual_attempts == 0
    group = node.children[0]
    assert group.state == ts.TaskState.SUCCEEDED
    assert group.elapsed_seconds == timedelta(seconds=55)
    assert group.attempt_summary is not None
    assert group.attempt_summary.count == 50
    assert group.attempt_summary.cumulative_seconds == timedelta(seconds=5)
    assert group.attempt_summary.last_seconds == timedelta(seconds=0.1)


def test_failed_attempt_then_success_keeps_failure_count_and_old_handles_closed() -> None:
    tracker = ts.StatusTracker()
    handles: list[ts.TaskStatus] = []

    @ts.asyncstatus("check")
    async def check(fail: bool) -> None:
        handles.append(ts.get_status())
        if fail:
            ts.update(message="failed attempt")
            raise LookupError("not yet")
        with pytest.raises(ts.TrackingError, match="closed"):
            handles[0].advance()
        ts.update(message="ready")

    @ts.asyncstatus("wait", waiter=True)
    async def wait() -> None:
        with pytest.raises(LookupError):
            await check(True)
        before = tracker.snapshot().root
        assert before is not None
        summary = before.children[0].attempt_summary
        assert summary is not None
        assert summary.failure_count == 1
        assert summary.latest_error == "LookupError: not yet"
        await check(False)

    asyncio.run(tracker.run(wait()))
    node = tracker.snapshot().root
    assert node is not None
    group = node.children[0]
    assert group.message == "ready"
    assert group.error is None
    assert group.attempt_summary is not None
    assert group.attempt_summary.count == 2
    assert group.attempt_summary.failure_count == 1
    assert group.attempt_summary.latest_state == ts.TaskState.SUCCEEDED
    assert group.attempt_summary.latest_error is None
    assert group.state == ts.TaskState.SUCCEEDED


def test_waiter_grouping_separates_tasks_operations_and_inline_scopes() -> None:
    tracker = ts.StatusTracker()
    decorator = ts.asyncstatus("same name")

    @decorator
    async def check() -> None:
        await asyncio.sleep(0)

    @decorator
    async def other() -> None:
        pass

    async def checks() -> None:
        for _ in range(3):
            await check()

    @ts.asyncstatus("wait", waiter=True)
    async def wait() -> None:
        async with asyncio.TaskGroup() as group:
            group.create_task(checks())
            group.create_task(checks())
        await other()
        for _ in range(2):
            with ts.task("inline"):
                pass

    asyncio.run(tracker.run(wait()))
    node = tracker.snapshot().root
    assert node is not None
    assert len(node.children) == 5
    summaries = [child.attempt_summary for child in node.children]
    assert [summary.count if summary else None for summary in summaries] == [3, 3, 1, None, None]


def test_manual_attempts_do_not_infer_loop_iterations() -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("wait", waiter=True)
    async def wait() -> None:
        for _ in range(50):
            ts.record_attempt(message="polling")

    asyncio.run(tracker.run(wait()))
    node = tracker.snapshot().root
    assert node is not None
    assert node.manual_attempts == 50
    assert node.children == ()
    assert node.attempt_summary is None
