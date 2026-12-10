import argparse
import asyncio

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer


@ts.asyncstatus("Transfer chunk", total=1)
async def detailed_transfer_chunk(number: int) -> None:
    ts.update(message=f"chunk {number}")
    with ts.task("Send bytes"):
        await asyncio.sleep(0.2)


async def compact_transfer_chunks() -> None:
    for number in range(1, 4):
        await compact_transfer_chunk(number)
        ts.update(message=f"Transferred {number}/3 chunks")


@ts.asyncstatus("Transfer chunk", total=1, ignore_children=True)
async def compact_transfer_chunk(number: int) -> None:
    ts.update(message=f"chunk {number}")
    with ts.task("Send bytes"):
        await asyncio.sleep(0.2)


async def detailed_transfer_chunks() -> None:
    for number in range(1, 4):
        await detailed_transfer_chunk(number)
        ts.update(message=f"Transferred {number}/3 chunks")


@ts.asyncstatus("Detailed transfer", total=3)
async def detailed_transfer() -> None:
    await detailed_transfer_chunks()


@ts.asyncstatus("Compact transfer", total=3, ignore_children=True)
async def compact_transfer() -> None:
    await detailed_transfer_chunks()


@ts.asyncstatus("Semi transfer", total=3)
async def semi_compact_transfer() -> None:
    await compact_transfer_chunks()


@ts.asyncstatus("Compare transfer views", total=3)
async def compare_transfers() -> None:
    async with asyncio.TaskGroup() as group:
        group.create_task(detailed_transfer())
        group.create_task(compact_transfer())
        group.create_task(semi_compact_transfer())


async def main(*, json_output: bool) -> None:
    tracker = ts.StatusTracker()
    if json_output:
        await tracker.run(compare_transfers())
        print(tracker.snapshot().model_dump_json(indent=2))
    else:
        async with TerminalRenderer(tracker), tracker:
            await compare_transfers()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Compare visible and hidden child tasks with identical progress.")
    parser.add_argument(
        "--json", action="store_true", help="Print the final snapshot as JSON instead of a terminal tree."
    )
    arguments = parser.parse_args()
    asyncio.run(main(json_output=arguments.json))
