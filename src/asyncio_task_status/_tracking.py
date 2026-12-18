# pyright: reportPrivateUsage=false

import asyncio
import logging
from collections.abc import Callable, Coroutine
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from datetime import timedelta
from functools import wraps
from threading import get_ident
from time import monotonic
from types import TracebackType
from typing import Literal, Self
from weakref import ref

from ._models import (
    AttemptSummary,
    ChildCounts,
    ProgressSnapshot,
    SessionSnapshot,
    TaskSnapshot,
    TaskState,
)

_logger = logging.getLogger(__name__)


class TrackingError(RuntimeError):
    """Invalid tracking scope or session lifetime."""


def _nonnegative(value: object, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool):
        raise TypeError(f"{name} must be an integer")
    if value < 0:
        raise ValueError(f"{name} must be nonnegative")


def _total(value: int | None) -> None:
    if value is not None:
        _nonnegative(value, "total")


class _Unset:
    pass


_UNSET = _Unset()


def _message(value: object) -> None:
    if value is not None and not isinstance(value, str):
        raise TypeError("message must be a string or None")


def _outcome(error: BaseException | None) -> TaskState:
    if error is None:
        return TaskState.SUCCEEDED
    if isinstance(error, asyncio.CancelledError):
        return TaskState.CANCELLED
    return TaskState.FAILED


def _description(error: BaseException | None) -> str | None:
    if error is None:
        return None
    try:
        return f"{type(error).__name__}: {error}"
    except BaseException:
        _logger.exception("Could not format the task exception; preserving the original exception")
        return type(error).__name__


def _validate_node_total(total: int | None, node: _Node) -> None:
    _total(total)
    if total is not None and total < len(node.children):
        raise ValueError("total cannot be below the number of registered children")


def _validate_options(name: object, total: int | None, waiter: object, ignore_children: object) -> None:
    if not isinstance(name, str):
        raise TypeError("name must be a string")
    if not name.strip():
        raise ValueError("name must not be empty")
    _total(total)
    if not isinstance(waiter, bool):
        raise TypeError("waiter must be a boolean")
    if not isinstance(ignore_children, bool):
        raise TypeError("ignore_children must be a boolean")


@dataclass(frozen=True)
class _Options:
    name: str
    total: int | None
    waiter: bool
    ignore_children: bool = False

    def __post_init__(self) -> None:
        _validate_options(self.name, self.total, self.waiter, self.ignore_children)


type _GroupKey = tuple[object, object]


@dataclass
class _Node:
    id: str
    parent: _Node | None
    options: _Options
    started: float
    total: int | None
    state: TaskState = TaskState.RUNNING
    ended: float | None = None
    manual_attempts: int = 0
    message: str | None = None
    error: str | None = None
    active: bool = True
    children: list[_Node] = field(default_factory=list["_Node"])
    groups: dict[_GroupKey, _Node] = field(default_factory=dict[_GroupKey, "_Node"])
    grouped: bool = False
    attempts: int = 0
    failures: int = 0
    latest_state: TaskState | None = None
    latest_error: str | None = None
    cumulative: timedelta = timedelta()
    last_duration: timedelta | None = None
    attempt_started: float = 0.0

    def completed_children(self) -> int:
        return sum(child.state.successful for child in self.children)

    def has_active_descendants(self) -> bool:
        return any(child.active or child.has_active_descendants() for child in self.children)

    def finalize_groups(self, now: float, outcome: TaskState, description: str | None) -> None:
        for child in self.children:
            if child.grouped and not child.active and not child.has_active_descendants():
                assert child.latest_state is not None
                if outcome == TaskState.CANCELLED:
                    child.state = outcome
                    child.error = description
                else:
                    child.state = child.latest_state
                    child.error = child.latest_error
                child.ended = now

    def snapshot(self, now: float) -> TaskSnapshot:
        children = () if self.options.ignore_children else tuple(child.snapshot(now) for child in self.children)
        succeeded = self.completed_children()
        failed = sum(child.state == TaskState.FAILED for child in self.children)
        cancelled = sum(child.state == TaskState.CANCELLED for child in self.children)
        summary = None
        if self.grouped:
            summary = AttemptSummary(
                count=self.attempts,
                failure_count=self.failures,
                active=self.active,
                latest_state=self.latest_state,
                latest_error=self.latest_error,
                cumulative_seconds=self.cumulative
                + (timedelta(seconds=now - self.attempt_started) if self.active else timedelta()),
                last_seconds=self.last_duration,
            )
        return TaskSnapshot(
            id=self.id,
            parent_id=self.parent.id if self.parent is not None else None,
            name=self.options.name,
            state=self.state,
            elapsed_seconds=timedelta(seconds=(self.ended if self.ended is not None else now) - self.started),
            progress=ProgressSnapshot(
                completed=succeeded,
                total=self.total,
                remaining=None if self.total is None else self.total - succeeded,
            ),
            manual_attempts=self.manual_attempts,
            attempt_summary=summary,
            message=self.message,
            error=self.error,
            child_counts=ChildCounts(
                total=len(self.children),
                succeeded=succeeded,
                failed=failed,
                cancelled=cancelled,
                active=len(self.children) - succeeded - failed - cancelled,
            ),
            children=children,
        )


class TaskStatus:
    """A handle for updates to one invocation; closed when that invocation exits."""

    def __init__(self, node: _Node, tracker: _StatusTracker | None) -> None:
        self._node = node
        self._tracker = tracker
        self._open = True
        self._no_result = False

    def _check_open(self) -> None:
        if self._tracker is None:
            return
        if not self._open:
            raise TrackingError("This task invocation has already closed")
        self._tracker._check_access()
        if self._tracker._state != TaskState.RUNNING or self._node.state != TaskState.RUNNING:
            raise TrackingError("The tracking session or task has already closed")

    def update(self, *, message: str | None, total: int | None | _Unset = _UNSET) -> None:
        _message(message)
        if not isinstance(total, _Unset):
            _validate_node_total(total, self._node)
        self._check_open()
        self._node.message = message
        if not isinstance(total, _Unset):
            self._node.total = total

    def set_total(self, total: int | None) -> None:
        node = self._node
        _validate_node_total(total, node)
        self._check_open()
        node.total = total

    def record_attempt(self, *, message: str | None = None) -> None:
        _message(message)
        self._check_open()
        self._node.manual_attempts += 1
        if message is not None:
            self._node.message = message

    def no_result(self) -> None:
        """Mark this invocation as having completed without a result."""
        self._check_open()
        self._no_result = True


@dataclass(frozen=True)
class _Context:
    tracker: _StatusTracker | None
    status: TaskStatus | None


_current: ContextVar[_Context | None] = ContextVar("asyncio_task_status", default=None)


class _StatusTracker:
    _requires_asyncio_task = False

    def __init__(self) -> None:
        self._state = TaskState.PENDING
        self._root: _Node | None = None
        self._next_id = 0
        self._clock: Callable[[], float] = monotonic
        self._thread: int | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._token: Token[_Context | None] | None = None

    def _check_access(self) -> None:
        if self._thread is not None and self._thread != get_ident():
            raise TrackingError("Tracking sessions cannot be accessed across threads")

    def _exit(self, exc: BaseException | None) -> Literal[False]:
        assert self._token is not None
        try:
            if exc is not None:
                self._state = _outcome(exc)
            else:
                if self._root is None:
                    raise TrackingError("The session needs one enclosing instrumented root scope")
                if self._root.active or self._root.has_active_descendants():
                    raise TrackingError("The session ended with active task invocations")
                self._state = TaskState.SUCCEEDED
        except BaseException as error:
            self._state = _outcome(error)
            raise
        finally:
            _current.reset(self._token)
            self._token = None
        return False

    def snapshot(self) -> SessionSnapshot:
        self._check_access()
        now = self._clock()
        return SessionSnapshot(state=self._state, root=self._root.snapshot(now) if self._root is not None else None)

    def _enter(self, options: _Options, operation: object | None, parent: TaskStatus | None) -> _Node:
        self._check_access()
        if self._state != TaskState.RUNNING:
            raise TrackingError("The tracking session has already closed")
        parent_node = None
        group_key = None
        if parent is not None:
            parent._check_open()
            parent_node = parent._node
            if parent_node.options.waiter:
                try:
                    caller = asyncio.current_task()
                except RuntimeError:
                    assert not self._requires_asyncio_task
                    caller = None
                if caller is None:
                    assert not self._requires_asyncio_task
                    caller_key: object = self
                else:
                    caller_key = ref(caller)
                group_key = (operation if operation is not None else options, caller_key)
                existing = parent_node.groups.get(group_key)
                if existing is not None:
                    if existing.active or existing.has_active_descendants():
                        raise TrackingError("A consolidated attempt still has active invocations")
                    existing.children.clear()
                    existing.groups.clear()
                    existing.total = options.total
                    existing.manual_attempts = 0
                    existing.message = None
                    existing.active = True
                    existing.attempts += 1
                    existing.attempt_started = self._clock()
                    return existing
            if parent_node.total is not None and len(parent_node.children) >= parent_node.total:
                raise ValueError("Registering this child would exceed the parent's total")
        elif self._root is not None:
            raise TrackingError("The session needs one enclosing root, not multiple top-level scopes")
        self._next_id += 1
        now = self._clock()
        node = _Node(f"task-{self._next_id}", parent_node, options, now, options.total)
        if parent_node is None:
            self._root = node
        else:
            parent_node.children.append(node)
            if group_key is not None:
                node.grouped = True
                node.attempts = 1
                node.attempt_started = now
                parent_node.groups[group_key] = node
        return node


class StatusTracker(_StatusTracker):
    """An independent, single-use session for one instrumented root operation."""

    _requires_asyncio_task = True

    def _check_access(self) -> None:
        super()._check_access()
        if self._state == TaskState.RUNNING and asyncio.get_running_loop() is not self._loop:
            raise TrackingError("Tracking sessions cannot be accessed across event loops")

    async def run[T](self, coroutine: Coroutine[object, object, T]) -> T:
        if self._state != TaskState.PENDING:
            coroutine.close()
            raise TrackingError("Tracking sessions are single-use")
        async with self:
            return await coroutine

    async def __aenter__(self) -> Self:
        if self._state != TaskState.PENDING:
            raise TrackingError("Tracking sessions are single-use")
        self._thread = get_ident()
        self._loop = asyncio.get_running_loop()
        self._state = TaskState.RUNNING
        self._token = _current.set(_Context(self, None))
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> Literal[False]:
        return self._exit(exc)


class SyncStatusTracker(_StatusTracker):
    """An independent, single-use session for synchronous instrumented work."""

    def __enter__(self) -> Self:
        if self._state != TaskState.PENDING:
            raise TrackingError("Tracking sessions are single-use")
        self._thread = get_ident()
        self._state = TaskState.RUNNING
        self._token = _current.set(_Context(self, None))
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> Literal[False]:
        return self._exit(exc)


class _Scope:
    def __init__(self, options: _Options, operation: object | None = None) -> None:
        self._options = options
        self._operation = operation
        self._used = False
        self._status: TaskStatus | None = None
        self._token: Token[_Context | None] | None = None

    def __enter__(self) -> TaskStatus:
        if self._used:
            raise TrackingError("Task scope instances are single-use")
        self._used = True
        context = _current.get()
        tracker = context.tracker if context is not None else None
        parent = context.status if context is not None else None
        if tracker is None:
            node = _Node("", None, self._options, 0.0, self._options.total)
        else:
            node = tracker._enter(self._options, self._operation, parent)
        self._status = TaskStatus(node, tracker)
        self._token = _current.set(_Context(tracker, self._status))
        return self._status

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> Literal[False]:
        assert self._status is not None and self._token is not None
        status = self._status
        node = status._node
        error = exc
        try:
            if status._tracker is not None:
                now = status._tracker._clock()
                if error is None and node.has_active_descendants():
                    error = TrackingError("Await all child tasks before leaving their parent scope")
                outcome = _outcome(error)
                if outcome == TaskState.SUCCEEDED and status._no_result:
                    outcome = TaskState.NO_RESULT
                description = _description(error)
                node.finalize_groups(now, outcome, description)
                if (
                    outcome == TaskState.SUCCEEDED
                    and node.children
                    and all(child.state == TaskState.NO_RESULT for child in node.children)
                ):
                    outcome = TaskState.NO_RESULT
                node.active = False
                if node.grouped:
                    node.latest_state = outcome
                    node.latest_error = description
                    node.failures += outcome == TaskState.FAILED
                    node.last_duration = timedelta(seconds=now - node.attempt_started)
                    node.cumulative += node.last_duration
                    if node.parent is not None and node.parent.state.terminal:
                        if node.parent.state == TaskState.CANCELLED:
                            node.state, node.error = node.parent.state, node.parent.error
                        else:
                            node.state, node.error = outcome, description
                        node.ended = now
                else:
                    node.state, node.error, node.ended = outcome, description, now
        finally:
            status._open = False
            _current.reset(self._token)
        if exc is None and error is not None:
            raise error
        return False


def task(name: str, *, total: int | None = None, waiter: bool = False) -> _Scope:
    return _Scope(_Options(name, total, waiter))


def asyncstatus[**P, R](
    name: str, *, total: int | None = None, waiter: bool = False, ignore_children: bool = False
) -> Callable[[Callable[P, Coroutine[object, object, R]]], Callable[P, Coroutine[object, object, R]]]:
    options = _Options(name, total, waiter, ignore_children)

    def decorate(function: Callable[P, Coroutine[object, object, R]]) -> Callable[P, Coroutine[object, object, R]]:
        operation = object()

        @wraps(function)
        async def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
            with _Scope(options, operation):
                return await function(*args, **kwargs)

        return wrapped

    return decorate


def syncstatus[**P, R](
    name: str, *, total: int | None = None, waiter: bool = False, ignore_children: bool = False
) -> Callable[[Callable[P, R]], Callable[P, R]]:
    options = _Options(name, total, waiter, ignore_children)

    def decorate(function: Callable[P, R]) -> Callable[P, R]:
        operation = object()

        @wraps(function)
        def wrapped(*args: P.args, **kwargs: P.kwargs) -> R:
            with _Scope(options, operation):
                return function(*args, **kwargs)

        return wrapped

    return decorate


def get_status() -> TaskStatus:
    context = _current.get()
    if context is not None:
        if context.status is not None:
            context.status._check_open()
            return context.status
        raise TrackingError("Updates require an active task scope inside the session")
    return TaskStatus(_Node("", None, _Options("Untracked", None, False), 0.0, None), None)


def update(*, message: str | None, total: int | None | _Unset = _UNSET) -> None:
    get_status().update(message=message, total=total)


def set_total(total: int | None) -> None:
    get_status().set_total(total)


def record_attempt(*, message: str | None = None) -> None:
    get_status().record_attempt(message=message)


def no_result() -> None:
    get_status().no_result()
