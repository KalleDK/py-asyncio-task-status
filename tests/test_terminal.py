import asyncio
from datetime import timedelta
from io import StringIO
from typing import cast

import pytest
from rich.console import Console

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer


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
