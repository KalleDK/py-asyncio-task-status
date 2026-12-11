import asyncio

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer


async def populate_tree(duration: float = 30.0) -> None:
    loop = asyncio.get_running_loop()
    start = loop.time()
    widths = (1, 4, 16, 64, 64)
    starts = (0, 1, 5, 21, 85)
    node_count = sum(widths)
    creation_time = duration * 0.9

    async def populate_node(level: int, position: int) -> None:
        child_count = widths[level + 1] // widths[level] if level + 1 < len(widths) else 0
        node_number = starts[level] + position
        with ts.task(f"Node {node_number + 1}", total=child_count):
            async with asyncio.TaskGroup() as group:
                for child in range(child_count):
                    child_position = position + child * widths[level]
                    child_number = starts[level + 1] + child_position
                    await asyncio.sleep(max(0, start + creation_time * child_number / node_count - loop.time()))
                    group.create_task(populate_node(level + 1, child_position))
                if child_count == 0:
                    await asyncio.sleep(duration * (0.04 + 0.02 * (position // 4 % 4)))

    await populate_node(0, 0)


async def main() -> None:
    tracker = ts.StatusTracker()
    async with TerminalRenderer(tracker), tracker:
        await populate_tree()


if __name__ == "__main__":
    asyncio.run(main())
