import asyncio
import random

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer


@ts.asyncstatus("Look up catalog")
async def lookup_catalog(name: str) -> None:
    ts.update(message=name)
    await asyncio.sleep(2.5)
    if not random.choice([True, False, False, False]):
        ts.no_result()


@ts.asyncstatus("Search catalog", total=2)
async def search_catalog(name: str) -> None:
    await lookup_catalog(f"{name} primary")
    await lookup_catalog(f"{name} archive")


@ts.asyncstatus("Search catalogs", total=2)
async def search_catalogs() -> None:
    await search_catalog("primary")
    await search_catalog("archive")


async def main() -> None:
    tracker = ts.StatusTracker()
    async with TerminalRenderer(tracker), tracker:
        await search_catalogs()


if __name__ == "__main__":
    asyncio.run(main())
