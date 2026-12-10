import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest

import asyncio_task_status as ts
from examples.websocket_status import send_status_updates


class Socket:
    def __init__(self, on_send: Callable[[], Awaitable[None]] | None = None) -> None:
        self.messages: list[dict[str, ts.JSONValue]] = []
        self.close_codes: list[int] = []
        self.on_send = on_send

    async def send_json(self, data: dict[str, ts.JSONValue]) -> None:
        self.messages.append(data)
        if self.on_send is not None:
            await self.on_send()

    async def close(self, *, code: int) -> None:
        self.close_codes.append(code)


def test_stream_sends_initial_and_final_snapshots_with_connection_local_sequence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tracker = ts.StatusTracker()
    real_sleep = asyncio.sleep

    @ts.asyncstatus("job")
    async def work() -> None:
        pass

    async def finish_job() -> None:
        if tracker.snapshot().state == ts.TaskState.PENDING:
            await tracker.run(work())

    async def tick(delay: float) -> None:
        assert delay == 0.2
        await real_sleep(0)

    monkeypatch.setattr("examples.websocket_status.asyncio.sleep", tick)
    socket = Socket(finish_job)
    asyncio.run(send_status_updates(socket, tracker, "job-1"))
    assert [message["sequence"] for message in socket.messages] == [1, 2]
    assert socket.messages[0]["status"] == {"schema_version": 2, "state": "pending", "root": None}
    final = socket.messages[-1]["status"]
    assert isinstance(final, dict)
    assert final["state"] == "succeeded"
    assert socket.close_codes == [1000]
    reconnected = Socket()
    asyncio.run(send_status_updates(reconnected, tracker, "job-1"))
    assert len(reconnected.messages) == 1
    assert reconnected.messages[0]["sequence"] == 1
    assert reconnected.close_codes == [1000]


@pytest.mark.parametrize("stop", ["disconnect", "cancel", "timeout"])
def test_blocked_sends_do_not_queue_or_cancel_the_job(stop: str, monkeypatch: pytest.MonkeyPatch) -> None:
    async def run() -> None:
        tracker = ts.StatusTracker()
        job_started, job_release = asyncio.Event(), asyncio.Event()
        send_started, send_release = asyncio.Event(), asyncio.Event()

        @ts.asyncstatus("job")
        async def work() -> None:
            job_started.set()
            await job_release.wait()

        async def blocked_send() -> None:
            send_started.set()
            await send_release.wait()
            if stop == "disconnect":
                raise ConnectionError("client disconnected")

        background = asyncio.create_task(tracker.run(work()))
        await job_started.wait()
        if stop == "timeout":
            real_timeout = asyncio.timeout

            def immediate_timeout(delay: float) -> asyncio.Timeout:
                return real_timeout(0)

            monkeypatch.setattr("examples.websocket_status.asyncio.timeout", immediate_timeout)
        socket = Socket(blocked_send)
        sender = asyncio.create_task(send_status_updates(socket, tracker, "job-1"))
        await send_started.wait()
        assert len(socket.messages) == 1
        assert not background.done()
        if stop == "cancel":
            sender.cancel()
            with pytest.raises(asyncio.CancelledError):
                await sender
        elif stop == "disconnect":
            send_release.set()
            with pytest.raises(ConnectionError, match="disconnected"):
                await sender
        else:
            with pytest.raises(TimeoutError):
                await sender
        assert len(socket.messages) == 1
        assert socket.close_codes == []
        assert not background.done()
        job_release.set()
        await background
        assert tracker.snapshot().state == ts.TaskState.SUCCEEDED

    asyncio.run(run())


def test_documented_json_examples_match_the_public_models() -> None:
    readme = Path("README.md").read_text()
    examples = re.findall(r"```json\n(.*?)\n```", readme, re.DOTALL)
    assert examples
    for example in examples:
        payload = json.loads(example)
        snapshot_payload = payload.get("status", payload)
        snapshot = ts.SessionSnapshot.model_validate_json(json.dumps(snapshot_payload, allow_nan=False))
        assert snapshot.to_dict() == snapshot_payload
