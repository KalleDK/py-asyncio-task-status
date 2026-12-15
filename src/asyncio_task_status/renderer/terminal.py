import asyncio
import logging
import sys
from datetime import timedelta
from types import TracebackType
from typing import Literal, Self, TextIO

from rich.console import Console
from rich.live import Live
from rich.text import Text
from rich.tree import Tree

from asyncio_task_status import SessionSnapshot, StatusTracker, TaskSnapshot, TaskState, TrackingError

_logger = logging.getLogger(__name__)
_styles = {
    TaskState.PENDING: "dim",
    TaskState.RUNNING: "cyan",
    TaskState.SUCCEEDED: "green",
    TaskState.NO_RESULT: "dim",
    TaskState.FAILED: "red",
    TaskState.CANCELLED: "yellow",
}


def _label(node: TaskSnapshot) -> Text:
    label = Text(f"{node.state.icon} ", style=_styles[node.state])

    label.append(node.name, style="")

    if node.state == TaskState.NO_RESULT:
        label.append(" | No result", style="")

    if node.message is not None:
        label.append(f" | {node.message}", style="")

    label.append(f" ({node.elapsed_seconds.total_seconds():.2f}s)", style="dim")
    progress = node.progress

    if progress.total is not None:
        label.append(f" | {progress.completed}/{progress.total} children", style="")

    if progress.remaining is not None:
        label.append(f", {progress.remaining} remaining", style="")

    if node.child_counts.total:
        counts = node.child_counts
        label.append(
            f" | children: {counts.succeeded} succeeded, {counts.failed} failed,"
            f" {counts.cancelled} cancelled, {counts.active} active",
            style="",
        )
    if node.manual_attempts:
        label.append(f" | {node.manual_attempts} attempts", style="")
    if node.attempt_summary is not None:
        summary = node.attempt_summary
        label.append(f" | {summary.count} checks, {summary.failure_count} failures", style="")
        latest = summary.latest_state.value if summary.latest_state is not None else "none"
        activity = "checking" if summary.active else "between checks" if not node.state.terminal else "finished"
        label.append(f", last check: {latest}, {activity}", style="")
        label.append(f", {summary.cumulative_seconds.total_seconds():.2f}s in checks", style="")
        if summary.latest_error is not None:
            label.append(f" | last error: {summary.latest_error}", style="red")

    if node.error is not None:
        label.append(f" | {node.error}", style="red")
    return label


def _tree(snapshot: SessionSnapshot, *, collapse: bool = False) -> Tree:
    tree = Tree(Text(f"Session: {snapshot.state.value}"))
    details: dict[str, tuple[bool, bool, int]] = {}

    def inspect(node: TaskSnapshot) -> tuple[bool, bool, int]:
        children = [inspect(child) for child in node.children]
        has_active = not node.state.terminal or node.child_counts.active > 0 or any(active for _, active, _ in children)
        successful = (
            node.state.successful
            and node.child_counts.failed == 0
            and node.child_counts.cancelled == 0
            and not has_active
            and node.child_counts.succeeded == node.child_counts.total
            and (node.attempt_summary is None or node.attempt_summary.failure_count == 0)
            and all(success for success, _, _ in children)
        )
        count = sum(1 + descendants for _, _, descendants in children)
        details[node.id] = successful, has_active, count
        return successful, has_active, count

    def add(parent: Tree, node: TaskSnapshot) -> None:
        label = _label(node)
        if collapse and node.state.terminal and node.children and all(details[item.id][0] for item in node.children):
            count = details[node.id][2]
            label.append(f" | {count} successful descendants collapsed")
            parent.add(label)
            return

        child = parent.add(label)
        group_successes = (
            collapse
            and bool(node.children)
            and not any(details[item.id][1] for item in node.children)
            and not all(details[item.id][0] for item in node.children)
        )
        successes = sum(details[item.id][0] for item in node.children) if group_successes else 0
        for descendant in node.children:
            if group_successes and details[descendant.id][0]:
                if successes:
                    suffix = "task" if successes == 1 else "tasks"
                    child.add(Text(f"✅ {successes} successful {suffix} collapsed", style="green"))
                    successes = 0
                continue
            add(child, descendant)

    if snapshot.root is not None:
        if collapse:
            inspect(snapshot.root)
        add(tree, snapshot.root)
    return tree


def _validate_interval(value: object) -> timedelta:
    if not isinstance(value, timedelta) or value <= timedelta(0):
        raise ValueError("refresh_interval must be a positive timedelta")
    return value


class TerminalRenderer:
    """Display snapshots without owning or controlling application tasks."""

    def __init__(
        self,
        tracker: StatusTracker,
        *,
        output: Console | TextIO | None = None,
        refresh_interval: timedelta = timedelta(seconds=0.1),
    ) -> None:
        self._tracker = tracker
        self._console = (
            output
            if isinstance(output, Console)
            else Console(file=output if output is not None else sys.stdout, markup=False, highlight=False)
        )
        self._interval = _validate_interval(refresh_interval)
        self._live: Live | None = None
        self._worker: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._used = False
        self._finished = False

    async def __aenter__(self) -> Self:
        if self._used:
            raise TrackingError("TerminalRenderer instances are single-use")
        self._used = True
        if self._console.is_terminal:
            snapshot = self._tracker.snapshot()
            self._live = Live(
                _tree(snapshot, collapse=not snapshot.state.terminal),
                console=self._console,
                auto_refresh=False,
                redirect_stdout=False,
                redirect_stderr=False,
            )
            try:
                self._live.start(refresh=not snapshot.state.terminal)
                if snapshot.state.terminal:
                    self._live.stop()
                    self._finished = True
            except BaseException:
                try:
                    self._live.stop()
                except BaseException:
                    _logger.exception("Could not restore the terminal after renderer startup failed")
                raise
            if not self._finished:
                self._worker = asyncio.create_task(self._refresh(), name="asyncio-task-status-renderer")
                self._worker.add_done_callback(self._report_failure)
        return self

    def _report_failure(self, worker: asyncio.Task[None]) -> None:
        if not worker.cancelled():
            error = worker.exception()
            if error is not None:
                _logger.error("Task status renderer failed", exc_info=error)

    async def _refresh(self) -> None:
        while not self._stop.is_set():
            try:
                async with asyncio.timeout(self._interval.total_seconds()):
                    await self._stop.wait()
            except TimeoutError:
                assert self._live is not None
                snapshot = self._tracker.snapshot()
                if snapshot.state.terminal:
                    self._live.update(_tree(snapshot))
                    self._live.stop()
                    self._finished = True
                    return
                self._live.update(_tree(snapshot, collapse=True), refresh=True)

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> Literal[False]:
        self._stop.set()
        errors: list[BaseException] = []
        try:
            if self._worker is not None:
                await self._worker
        except BaseException as error:
            _logger.exception("Could not finish the task status refresh worker")
            errors.append(error)
        try:
            if not self._finished:
                final = _tree(self._tracker.snapshot())
                if self._live is None:
                    self._console.print(final)
                else:
                    self._live.update(final)
        except BaseException as error:
            _logger.exception("Could not display the final task status")
            errors.append(error)
        finally:
            if self._live is not None and not self._finished:
                try:
                    self._live.stop()
                except BaseException as error:
                    _logger.exception("Could not restore the terminal after task status rendering")
                    errors.append(error)
        if errors:
            if exc is None:
                raise errors[0]
            _logger.error("Task status renderer failed while application work was unwinding", exc_info=errors[0])
        return False
