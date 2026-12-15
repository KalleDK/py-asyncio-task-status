import asyncio
import re
from datetime import timedelta
from io import StringIO
from typing import cast

import pytest
from rich.console import Console

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer, _label, _tree  # pyright: ignore[reportPrivateUsage]


def test_redirected_output_is_one_literal_final_tree() -> None:
    output = StringIO()
    tracker = ts.StatusTracker()

    @ts.asyncstatus("[red]job[/red]", total=2)
    async def work() -> None:
        with ts.task("child"):
            pass
        ts.update(message="[bold]literal[/bold]")
        ts.record_attempt()

    async def run() -> None:
        async with TerminalRenderer(tracker, output=output):
            await tracker.run(work())
            assert output.getvalue() == ""

    asyncio.run(run())
    rendered = output.getvalue()
    assert rendered.count("Session: succeeded") == 1
    assert "[red]job[/red]" in rendered
    assert "[bold]literal[/bold]" in rendered
    assert "1/2 children" in rendered
    assert "1 remaining" in rendered
    assert "\x1b" not in rendered


def test_no_result_is_dim_labeled_and_collapses_as_success() -> None:
    tracker = ts.StatusTracker()
    snapshots: list[ts.SessionSnapshot] = []

    @ts.asyncstatus("root")
    async def work() -> None:
        with ts.task("branch"), ts.task("empty lookup"):
            ts.no_result()
        with pytest.raises(ValueError), ts.task("failure"):
            raise ValueError("lookup failed")
        snapshots.append(tracker.snapshot())

    asyncio.run(tracker.run(work()))
    snapshot = snapshots[0]
    assert snapshot.root is not None
    empty = snapshot.root.children[0].children[0]
    label = _label(empty)
    assert label.style == "dim"
    assert "○ empty lookup | No result" in label.plain
    output = StringIO()
    Console(file=output, width=240).print(_tree(snapshot, collapse=True))
    assert "1 successful task collapsed" in output.getvalue()
    assert "lookup failed" in output.getvalue()
    output = StringIO()
    Console(file=output, width=240).print(_tree(tracker.snapshot()))
    assert "○ empty lookup | No result" in output.getvalue()


def test_interactive_renderer_cleans_up_refresh_task() -> None:
    output = StringIO()
    tracker = ts.StatusTracker()
    renderer = TerminalRenderer(tracker, output=Console(file=output, force_terminal=True, width=200))

    @ts.asyncstatus("job")
    async def work() -> None:
        await asyncio.sleep(0)

    async def run() -> None:
        async with renderer:
            await tracker.run(work())
        assert not any(task.get_name() == "asyncio-task-status-renderer" for task in asyncio.all_tasks())

    asyncio.run(run())
    assert "Session: succeeded" in output.getvalue()


@pytest.mark.parametrize("failure", [ValueError("assertion failed"), asyncio.CancelledError("cancelled")])
def test_live_tree_collapses_only_finished_successful_branches(failure: BaseException) -> None:
    tracker = ts.StatusTracker()
    snapshots: list[ts.SessionSnapshot] = []

    @ts.asyncstatus("deploy")
    async def work() -> None:
        with ts.task("build"):
            with ts.task("compile"):
                with ts.task("parse"):
                    pass
                with ts.task("link"):
                    pass
            with ts.task("lint"):
                pass
            try:
                with ts.task("test"):
                    snapshots.append(tracker.snapshot())
                    raise failure
            except ValueError, asyncio.CancelledError:
                pass
            snapshots.append(tracker.snapshot())
        with ts.task("publish"):
            snapshots.append(tracker.snapshot())

    async def run() -> None:
        await tracker.run(work())

    asyncio.run(run())

    def render(snapshot: ts.SessionSnapshot, *, collapse: bool = True) -> str:
        output = StringIO()
        Console(file=output, width=240).print(_tree(snapshot, collapse=collapse))
        return output.getvalue()

    running, failed, handled_failure = (render(snapshot) for snapshot in snapshots)
    assert "compile" in running and "2 successful descendants collapsed" in running
    assert "lint" in running and "test" in running
    assert "successful tasks collapsed" not in running
    assert "2 successful tasks collapsed" in failed
    assert "compile" not in failed and "lint" not in failed
    assert "test" in failed and str(failure) in failed
    assert "build" in handled_failure and str(failure) in handled_failure
    assert "publish" in handled_failure
    full = render(snapshots[-1], collapse=False)
    assert all(name in full for name in ("compile", "parse", "link", "lint", "test", "publish"))
    assert "collapsed" not in full


def test_live_tree_collapses_successful_branch_beside_running_sibling() -> None:
    tracker = ts.StatusTracker()
    output = StringIO()

    @ts.asyncstatus("deploy")
    async def work() -> None:
        with ts.task("build"):
            with ts.task("compile"):
                pass
            with ts.task("lint"):
                pass
        with ts.task("publish"):
            Console(file=output, width=240).print(_tree(tracker.snapshot(), collapse=True))

    asyncio.run(tracker.run(work()))
    rendered = output.getvalue()
    assert "build" in rendered and "2 successful descendants collapsed" in rendered
    assert "publish" in rendered
    assert "compile" not in rendered and "lint" not in rendered


def test_live_tree_keeps_completed_leaf_beside_active_sibling() -> None:
    tracker = ts.StatusTracker()
    output = StringIO()

    @ts.asyncstatus("deploy")
    async def work() -> None:
        with ts.task("build"):
            pass
        with ts.task("publish"):
            Console(file=output, width=240).print(_tree(tracker.snapshot(), collapse=True))

    asyncio.run(tracker.run(work()))
    rendered = output.getvalue()
    assert "build" in rendered and "publish" in rendered
    assert "collapsed" not in rendered


@pytest.mark.parametrize("failure", [None, ValueError("not ready"), asyncio.CancelledError("cancelled")])
def test_live_tree_collapses_parent_only_when_hidden_children_succeed(failure: BaseException | None) -> None:
    tracker = ts.StatusTracker()
    snapshots: list[ts.SessionSnapshot] = []

    @ts.asyncstatus("get template versions")
    async def get_versions() -> None:
        snapshots.append(tracker.snapshot())
        if failure is not None:
            raise failure

    @ts.asyncstatus("prepare template", ignore_children=True)
    async def prepare() -> None:
        try:
            await get_versions()
        except ValueError, asyncio.CancelledError:
            pass

    @ts.asyncstatus("deploy")
    async def work() -> None:
        with ts.task("preparing templates"):
            await prepare()
        snapshots.append(tracker.snapshot())

    asyncio.run(tracker.run(work()))
    for index, snapshot in enumerate(snapshots):
        assert snapshot.root is not None
        prepare_node = snapshot.root.children[0].children[0]
        assert prepare_node.children == ()
        assert prepare_node.child_counts.total == 1
        assert prepare_node.child_counts.succeeded == int(index == 1 and failure is None)
        assert prepare_node.child_counts.active == int(index == 0)
        output = StringIO()
        Console(file=output, width=240).print(_tree(snapshot, collapse=True))
        rendered = output.getvalue()
        assert "preparing templates" in rendered
        assert "get template versions" not in rendered
        if index == 1 and failure is None:
            assert "1 successful descendants collapsed" in rendered
            assert "prepare template" not in rendered
        else:
            assert "collapsed" not in rendered
            assert "prepare template" in rendered


def test_live_tree_groups_successful_task_with_hidden_children() -> None:
    tracker = ts.StatusTracker()
    output = StringIO()

    @ts.asyncstatus("prepare template", ignore_children=True)
    async def prepare() -> None:
        with ts.task("get template versions"):
            pass

    @ts.asyncstatus("deploy")
    async def work() -> None:
        await prepare()
        with pytest.raises(ValueError), ts.task("publish"):
            raise ValueError("publish failed")
        Console(file=output, width=240).print(_tree(tracker.snapshot(), collapse=True))

    asyncio.run(tracker.run(work()))
    rendered = output.getvalue()
    assert "1 successful task collapsed" in rendered
    assert "prepare template" not in rendered
    assert "get template versions" not in rendered
    assert "publish failed" in rendered


def test_live_tree_keeps_failed_attempt_history_visible() -> None:
    tracker = ts.StatusTracker()
    output = StringIO()

    @ts.asyncstatus("check")
    async def check(fail: bool) -> None:
        if fail:
            raise ValueError("not ready")

    @ts.asyncstatus("wait", waiter=True)
    async def wait() -> None:
        with pytest.raises(ValueError):
            await check(True)
        await check(False)

    @ts.asyncstatus("job")
    async def work() -> None:
        await wait()
        Console(file=output, width=240).print(_tree(tracker.snapshot(), collapse=True))

    asyncio.run(tracker.run(work()))
    assert "check" in output.getvalue()
    assert "1 failures" in output.getvalue()


@pytest.mark.parametrize("failed", [False, True])
def test_interactive_renderer_collapses_live_and_expands_final_tree(failed: bool) -> None:
    output = StringIO()
    console = Console(file=output, force_terminal=True, width=240, height=4)
    tracker = ts.StatusTracker()
    finish = asyncio.Event()

    @ts.asyncstatus("deploy")
    async def work() -> None:
        with ts.task("build"):
            with ts.task("compile"):
                pass
            with ts.task("lint"):
                pass
        with ts.task("publish"):
            await finish.wait()
        if failed:
            raise ValueError("deploy failed")

    async def run() -> None:
        async with TerminalRenderer(tracker, output=console, refresh_interval=timedelta(milliseconds=10)):
            task = asyncio.create_task(tracker.run(work()))
            async with asyncio.timeout(1):
                while "2 successful descendants collapsed" not in output.getvalue():
                    await asyncio.sleep(0.01)
            assert "compile" not in output.getvalue()
            assert not task.done()
            finish.set()
            if failed:
                with pytest.raises(ValueError, match="deploy failed"):
                    await task
            else:
                await task
            async with asyncio.timeout(1):
                while "compile" not in output.getvalue():
                    await asyncio.sleep(0.01)
            assert "lint" in output.getvalue()
            assert f"Session: {'failed' if failed else 'succeeded'}" in output.getvalue()

    asyncio.run(run())
    assert output.getvalue().count("compile") == 1
    assert output.getvalue().count("lint") == 1


def test_interactive_renderer_prints_already_completed_session_once() -> None:
    output = StringIO()
    tracker = ts.StatusTracker()

    @ts.asyncstatus("job")
    async def work() -> None:
        with ts.task("compile"):
            pass

    async def run() -> None:
        await tracker.run(work())
        async with TerminalRenderer(tracker, output=Console(file=output, force_terminal=True, width=200)):
            assert "compile" in output.getvalue()

    asyncio.run(run())
    assert output.getvalue().count("compile") == 1
    assert "collapsed" not in output.getvalue()


def test_live_overflow_is_clipped_and_final_tree_is_complete() -> None:
    output = StringIO()
    console = Console(file=output, force_terminal=True, width=200, height=4)
    tracker = ts.StatusTracker()
    ready = asyncio.Event()
    finish = asyncio.Event()

    @ts.asyncstatus("job")
    async def work() -> None:
        for index in range(8):
            with ts.task(f"child {index}"):
                pass
        ready.set()
        await finish.wait()

    async def run() -> None:
        async with TerminalRenderer(tracker, output=console, refresh_interval=timedelta(milliseconds=10)):
            task = asyncio.create_task(tracker.run(work()))
            await ready.wait()
            async with asyncio.timeout(1):
                while "child 0" not in output.getvalue():
                    await asyncio.sleep(0.01)
            assert "child 7" not in output.getvalue()
            assert not task.done()
            finish.set()
            await task

    asyncio.run(run())
    assert "child 7" in output.getvalue()
    assert output.getvalue().count("child 7") == 1


def test_live_growth_does_not_push_frames_into_scrollback() -> None:
    output = StringIO()
    console = Console(file=output, force_terminal=True, width=200, height=4)
    tracker = ts.StatusTracker()
    grow = asyncio.Event()
    finish = asyncio.Event()

    @ts.asyncstatus("job")
    async def work() -> None:
        with ts.task("child 0"):
            pass
        await grow.wait()
        for index in range(1, 8):
            with ts.task(f"child {index}"):
                pass
        ts.update(message="grown")
        await finish.wait()

    async def run() -> str:
        async with TerminalRenderer(tracker, output=console, refresh_interval=timedelta(milliseconds=10)):
            task = asyncio.create_task(tracker.run(work()))
            async with asyncio.timeout(1):
                while "child 0" not in output.getvalue():
                    await asyncio.sleep(0.01)
                grow.set()
                while output.getvalue().count("grown") < 2:
                    await asyncio.sleep(0.01)
            live_output = output.getvalue()
            finish.set()
            await task
            return live_output

    live_output = asyncio.run(run())
    rows = [""] * 4
    history: list[str] = []
    row, column = 3, 0
    for token in re.split(r"(\x1b\[[0-9;?]*[a-zA-Z])", live_output):
        if token.startswith("\x1b["):
            code, argument = token[-1], token[2:-1]
            if code == "A":
                row = max(0, row - int(argument or "1"))
            elif code == "G":
                column = max(0, int(argument or "1") - 1)
            elif code == "K":
                rows[row] = ""
            continue
        for char in token:
            if char == "\r":
                column = 0
            elif char == "\n":
                row += 1
                if row == len(rows):
                    history.append(rows.pop(0))
                    rows.append("")
                    row -= 1
                column = 0
            else:
                line = rows[row].ljust(column)
                rows[row] = line[:column] + char + line[column + 1 :]
                column += 1
    assert all("Session:" not in line and "child" not in line for line in history)


def test_supplied_console_is_used_without_reconfiguration() -> None:
    output = StringIO()
    console = Console(file=output, width=200, record=True)

    async def run() -> None:
        async with TerminalRenderer(ts.StatusTracker(), output=console):
            pass

    asyncio.run(run())
    assert "Session: pending" in output.getvalue()
    assert "Session: pending" in console.export_text()


def test_default_output_uses_stdout(capsys: pytest.CaptureFixture[str]) -> None:
    async def run() -> None:
        async with TerminalRenderer(ts.StatusTracker(), output=None):
            pass

    asyncio.run(run())
    assert "Session: pending" in capsys.readouterr().out


@pytest.mark.parametrize("cancelled", [False, True])
def test_renderer_preserves_application_failure_and_final_state(cancelled: bool) -> None:
    tracker = ts.StatusTracker()
    output = StringIO()
    failure = asyncio.CancelledError("cancelled") if cancelled else ValueError("original")

    @ts.asyncstatus("job")
    async def work() -> None:
        raise failure

    async def run() -> None:
        with pytest.raises(type(failure)) as raised:
            async with TerminalRenderer(tracker, output=output):
                await tracker.run(work())
        assert raised.value is failure

    asyncio.run(run())
    assert f"Session: {'cancelled' if cancelled else 'failed'}" in output.getvalue()


def test_rendering_failure_is_not_silenced_or_allowed_to_replace_application_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class BrokenOutput(StringIO):
        def write(self, text: str) -> int:
            raise OSError("broken output")

    async def run() -> None:
        with pytest.raises(OSError, match="broken output"):
            async with TerminalRenderer(ts.StatusTracker(), output=BrokenOutput()):
                pass
        failure = ValueError("original")
        with pytest.raises(ValueError) as raised:
            async with TerminalRenderer(ts.StatusTracker(), output=BrokenOutput()):
                raise failure
        assert raised.value is failure

    asyncio.run(run())
    assert "Could not display the final task status" in caplog.text


def test_background_failure_is_reported_before_context_exit(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def run() -> None:
        renderer = TerminalRenderer(ts.StatusTracker(), output=StringIO())
        monkeypatch.setattr(renderer, "_console", Console(file=StringIO(), force_terminal=True))
        gate = asyncio.Event()
        finished = asyncio.Event()
        failure = OSError("refresh failed")

        async def fail() -> None:
            await gate.wait()
            raise failure

        monkeypatch.setattr(renderer, "_refresh", fail)
        worker: asyncio.Task[None] | None = None
        with pytest.raises(OSError) as raised:
            async with renderer:
                worker = next(task for task in asyncio.all_tasks() if task.get_name() == "asyncio-task-status-renderer")
                worker.add_done_callback(lambda _: finished.set())
                gate.set()
                await finished.wait()
                assert "Task status renderer failed" in caplog.text
        assert raised.value is failure
        assert worker is not None
        assert worker.done()

    asyncio.run(run())


@pytest.mark.parametrize("interval", [0.0, -1.0, float("nan"), float("inf"), True, timedelta(0), -timedelta(seconds=1)])
def test_invalid_refresh_interval(interval: object) -> None:
    with pytest.raises(ValueError, match="positive timedelta"):
        TerminalRenderer(ts.StatusTracker(), refresh_interval=cast(timedelta, interval))


def test_refresh_interval_accepts_timedelta() -> None:
    interval = timedelta(milliseconds=250)
    TerminalRenderer(ts.StatusTracker(), refresh_interval=interval)


def test_real_cancellation_cleans_up_live_renderer(monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        tracker = ts.StatusTracker()
        output = StringIO()
        renderer = TerminalRenderer(tracker, output=output)
        monkeypatch.setattr(renderer, "_console", Console(file=output, force_terminal=True))
        started = asyncio.Event()

        @ts.asyncstatus("job")
        async def work() -> None:
            started.set()
            await asyncio.Event().wait()

        async def display() -> None:
            async with renderer:
                await tracker.run(work())

        application = asyncio.create_task(display())
        await started.wait()
        application.cancel()
        with pytest.raises(asyncio.CancelledError):
            await application
        assert tracker.snapshot().state == ts.TaskState.CANCELLED
        assert "Session: cancelled" in output.getvalue()
        assert not any(task.get_name() == "asyncio-task-status-renderer" for task in asyncio.all_tasks())

    asyncio.run(run())
