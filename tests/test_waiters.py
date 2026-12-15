import asyncio
from datetime import timedelta
from io import StringIO

import pytest
from rich.console import Console

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer, _tree  # pyright: ignore[reportPrivateUsage]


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

    @ts.asyncstatus("wait", waiter=True, total=1)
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
            handles[0].update(message="closed")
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


@pytest.mark.parametrize("last_empty", [False, True])
def test_no_result_waiter_attempts_are_independent(last_empty: bool) -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("check")
    async def check(empty: bool) -> None:
        if empty:
            ts.no_result()

    @ts.asyncstatus("wait", waiter=True, total=1)
    async def wait() -> None:
        await check(not last_empty)
        node = tracker.snapshot().root
        assert node is not None
        assert node.children[0].state == ts.TaskState.RUNNING
        assert node.children[0].attempt_summary is not None
        assert node.children[0].attempt_summary.latest_state == (
            ts.TaskState.SUCCEEDED if last_empty else ts.TaskState.NO_RESULT
        )
        await check(last_empty)

    asyncio.run(tracker.run(wait()))
    node = tracker.snapshot().root
    assert node is not None
    group = node.children[0]
    expected = ts.TaskState.NO_RESULT if last_empty else ts.TaskState.SUCCEEDED
    assert group.state == expected
    assert group.attempt_summary is not None
    assert group.attempt_summary.latest_state == expected
    assert group.attempt_summary.failure_count == 0
    assert node.progress.completed == 1
    assert node.child_counts.succeeded == 1


@pytest.mark.parametrize("stage", ["between", "between_after_failure", "during"])
def test_cancelled_waiter_reports_cancelled_group_and_latest_attempt(stage: str) -> None:
    async def run() -> None:
        tracker = ts.StatusTracker()
        output = StringIO()
        ready = asyncio.Event()
        attempts = 0

        @ts.asyncstatus("check")
        async def check() -> bool:
            nonlocal attempts
            attempts += 1
            if stage == "between_after_failure":
                raise LookupError("not ready")
            if stage == "during" and attempts == 2:
                ready.set()
                await asyncio.Event().wait()
            return False

        @ts.asyncstatus("wait", waiter=True, total=1)
        async def wait() -> None:
            try:
                await check()
            except LookupError:
                pass
            if stage == "during":
                await check()
            ready.set()
            await asyncio.Event().wait()

        async with TerminalRenderer(tracker, output=output):
            job = asyncio.create_task(tracker.run(wait()))
            await ready.wait()
            job.cancel("stop waiting")
            with pytest.raises(asyncio.CancelledError):
                await job

        waiter = tracker.snapshot().root
        assert waiter is not None
        assert waiter.state == ts.TaskState.CANCELLED
        assert waiter.progress.completed == 0
        assert waiter.progress.remaining == 1
        assert waiter.child_counts.cancelled == 1
        group = waiter.children[0]
        assert group.state == ts.TaskState.CANCELLED
        assert group.error == "CancelledError: stop waiting"
        assert group.attempt_summary is not None
        expected = {
            "between": ts.TaskState.SUCCEEDED,
            "between_after_failure": ts.TaskState.FAILED,
            "during": ts.TaskState.CANCELLED,
        }[stage]
        assert group.attempt_summary.latest_state == expected
        assert group.attempt_summary.failure_count == (1 if stage == "between_after_failure" else 0)
        if stage == "between_after_failure":
            assert group.attempt_summary.latest_error == "LookupError: not ready"
        rendered = " ".join(output.getvalue().split())
        assert f"last check: {expected.value}" in rendered
        assert ts.TaskState.CANCELLED.icon in rendered

    asyncio.run(run())


def test_taskgroup_failure_cancels_waiter_between_checks() -> None:
    async def run() -> None:
        tracker = ts.StatusTracker()
        between_checks = asyncio.Event()

        @ts.asyncstatus("check")
        async def check() -> bool:
            return False

        @ts.asyncstatus("wait", waiter=True, total=1)
        async def wait() -> None:
            assert not await check()
            between_checks.set()
            await asyncio.Event().wait()

        @ts.asyncstatus("fail")
        async def fail() -> None:
            await between_checks.wait()
            raise RuntimeError("other server failed")

        @ts.asyncstatus("root")
        async def work() -> None:
            async with asyncio.TaskGroup() as group:
                group.create_task(wait())
                group.create_task(fail())

        with pytest.raises(ExceptionGroup):
            await tracker.run(work())

        root = tracker.snapshot().root
        assert root is not None
        waiter = root.children[0]
        assert waiter.state == ts.TaskState.CANCELLED
        group = waiter.children[0]
        assert group.state == ts.TaskState.CANCELLED
        assert group.attempt_summary is not None
        assert group.attempt_summary.latest_state == ts.TaskState.SUCCEEDED

    asyncio.run(run())


def test_check_finishing_after_waiter_cancellation_preserves_cancellation() -> None:
    async def run() -> None:
        tracker = ts.StatusTracker()
        started = asyncio.Event()
        release = asyncio.Event()
        child: asyncio.Task[None] | None = None

        @ts.asyncstatus("check")
        async def check() -> None:
            started.set()
            await release.wait()

        @ts.asyncstatus("wait", waiter=True, total=1)
        async def wait() -> None:
            nonlocal child
            child = asyncio.create_task(check())
            await asyncio.Event().wait()

        job = asyncio.create_task(tracker.run(wait()))
        await started.wait()
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
        assert child is not None
        release.set()
        await child
        waiter = tracker.snapshot().root
        assert waiter is not None
        group = waiter.children[0]
        assert group.state == ts.TaskState.CANCELLED
        assert group.attempt_summary is not None
        assert group.attempt_summary.latest_state == ts.TaskState.SUCCEEDED

    asyncio.run(run())


def test_waiter_grouping_separates_tasks_operations_and_inline_options() -> None:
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
            with ts.task("inline"):
                pass

    @ts.asyncstatus("wait", waiter=True)
    async def wait() -> None:
        async with asyncio.TaskGroup() as group:
            group.create_task(checks())
            group.create_task(checks())
        await other()
        for _ in range(2):
            with ts.task("inline"):
                pass
        with ts.task("inline", total=1):
            pass
        with ts.task("same name"):
            pass

    asyncio.run(tracker.run(wait()))
    node = tracker.snapshot().root
    assert node is not None
    assert len(node.children) == 8
    counts = sorted(
        (child.name, child.attempt_summary.count) for child in node.children if child.attempt_summary is not None
    )
    assert counts == [
        ("inline", 1),
        ("inline", 2),
        ("inline", 3),
        ("inline", 3),
        ("same name", 1),
        ("same name", 1),
        ("same name", 3),
        ("same name", 3),
    ]


def test_inline_retries_group_and_render_final_success() -> None:
    tracker = ts.StatusTracker()

    @ts.asyncstatus("wait", waiter=True, total=1)
    async def wait() -> None:
        for attempt in range(3):
            try:
                with ts.task("check"):
                    if attempt < 2:
                        raise LookupError("not found")
            except LookupError:
                await asyncio.sleep(0)

    asyncio.run(tracker.run(wait()))
    root = tracker.snapshot().root
    assert root is not None
    assert root.child_counts.total == 1
    assert root.child_counts.succeeded == 1
    assert root.child_counts.failed == 0
    check = root.children[0]
    assert check.state == ts.TaskState.SUCCEEDED
    assert check.attempt_summary is not None
    assert check.attempt_summary.count == 3
    assert check.attempt_summary.failure_count == 2
    assert check.attempt_summary.latest_state == ts.TaskState.SUCCEEDED
    assert check.attempt_summary.latest_error is None
    output = StringIO()
    Console(file=output, width=240).print(_tree(tracker.snapshot(), collapse=True))
    rendered = output.getvalue()
    assert "3 checks, 2 failures, last check: succeeded, finished" in rendered
    assert rendered.count("check (") == 1


def test_sync_inline_retries_and_non_waiter_scopes() -> None:
    tracker = ts.SyncStatusTracker()
    with tracker, ts.task("root"):
        with ts.task("wait", waiter=True):
            for attempt in range(2):
                try:
                    with ts.task("check"):
                        if attempt == 0:
                            raise LookupError("not found")
                except LookupError:
                    pass
        for _ in range(2):
            with ts.task("ordinary"):
                pass

    root = tracker.snapshot().root
    assert root is not None
    waiter, first, second = root.children
    assert first.name == second.name == "ordinary"
    assert first.attempt_summary is second.attempt_summary is None
    assert waiter.child_counts.succeeded == 1
    assert waiter.child_counts.failed == 0
    summary = waiter.children[0].attempt_summary
    assert summary is not None
    assert summary.count == 2
    assert summary.failure_count == 1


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
