import math
from datetime import timedelta
from enum import StrEnum
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, BeforeValidator, ConfigDict, Field, JsonValue, ValidationInfo

type JSONValue = JsonValue


def _duration_from_json(value: object, info: ValidationInfo) -> object:
    if info.mode == "json" and isinstance(value, (int, float)) and not isinstance(value, bool):
        if not math.isfinite(value):
            raise ValueError("duration must be finite")
        return timedelta(seconds=value)
    return value


def _nonnegative_duration(value: timedelta) -> timedelta:
    if value < timedelta(0):
        raise ValueError("duration must be nonnegative")
    return value


type Duration = Annotated[
    timedelta,
    BeforeValidator(_duration_from_json, json_schema_input_type=Annotated[float, Field(ge=0)]),
    AfterValidator(_nonnegative_duration),
]


class TaskState(StrEnum):
    icon: str

    def __new__(cls, value: str, icon: str):
        obj = str.__new__(cls, value)
        obj._value_ = value
        obj.icon = icon
        return obj

    PENDING = "pending", "⏳"
    RUNNING = "running", "⚙️"
    SUCCEEDED = "succeeded", "✅"
    NO_RESULT = "no_result", "○"
    FAILED = "failed", "❌"
    CANCELLED = "cancelled", "⏹️"

    @property
    def terminal(self) -> bool:
        return self not in (TaskState.PENDING, TaskState.RUNNING)

    @property
    def successful(self) -> bool:
        return self in (TaskState.SUCCEEDED, TaskState.NO_RESULT)


class _Snapshot(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", strict=True, allow_inf_nan=False, ser_json_timedelta="float")

    def to_dict(self) -> dict[str, JSONValue]:
        return self.model_dump(mode="json")


class ProgressSnapshot(_Snapshot):
    completed: int = Field(ge=0)
    total: int | None = Field(ge=0)
    remaining: int | None = Field(ge=0)


class ChildCounts(_Snapshot):
    total: int = Field(ge=0)
    succeeded: int = Field(ge=0)
    failed: int = Field(ge=0)
    cancelled: int = Field(ge=0)
    active: int = Field(ge=0)


class AttemptSummary(_Snapshot):
    count: int = Field(ge=1)
    failure_count: int = Field(ge=0)
    active: bool
    latest_state: TaskState | None
    latest_error: str | None
    cumulative_seconds: Duration
    last_seconds: Duration | None


class TaskSnapshot(_Snapshot):
    id: str
    parent_id: str | None
    name: str
    state: TaskState
    elapsed_seconds: Duration
    progress: ProgressSnapshot
    manual_attempts: int = Field(ge=0)
    attempt_summary: AttemptSummary | None
    message: str | None
    error: str | None
    child_counts: ChildCounts
    children: tuple[TaskSnapshot, ...]


class SessionSnapshot(_Snapshot):
    schema_version: Literal[2] = 2
    state: TaskState
    root: TaskSnapshot | None
