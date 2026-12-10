import asyncio
from typing import Protocol

from asyncio_task_status import JSONValue, StatusTracker


class StatusSocket(Protocol):
    async def send_json(self, data: dict[str, JSONValue]) -> None: ...

    async def close(self, *, code: int) -> None: ...


async def send_status_updates(websocket: StatusSocket, tracker: StatusTracker, job_id: str) -> None:
    """Run inside an authorized connection handler; transport errors propagate."""
    sequence = 0
    while True:
        snapshot = tracker.snapshot()
        sequence += 1
        async with asyncio.timeout(5):
            await websocket.send_json(
                {
                    "type": "status.snapshot",
                    "job_id": job_id,
                    "sequence": sequence,
                    "status": snapshot.to_dict(),
                }
            )
        if snapshot.state.terminal:
            async with asyncio.timeout(5):
                await websocket.close(code=1000)
            return
        await asyncio.sleep(0.2)
