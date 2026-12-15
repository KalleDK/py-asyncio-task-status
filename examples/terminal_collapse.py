import asyncio

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer


async def stage(name: str, steps: tuple[tuple[str, float], ...]) -> None:
    with ts.task(name, total=len(steps)):
        for step, duration in steps:
            with ts.task(step):
                await asyncio.sleep(duration)


@ts.asyncstatus("Build", total=3)
async def build() -> None:
    async with asyncio.TaskGroup() as group:
        group.create_task(stage("Compile", (("Parse", 1), ("Optimize", 1), ("Link", 1))))
        group.create_task(stage("Lint", (("Style", 1), ("Types", 1), ("Security", 2))))
        group.create_task(stage("Test", (("Unit", 2), ("Integration", 2), ("End-to-end", 3))))


@ts.asyncstatus("Documentation", total=3)
async def documentation() -> None:
    async with asyncio.TaskGroup() as group:
        group.create_task(stage("Guide", (("Generate pages", 2), ("Check examples", 1))))
        group.create_task(stage("API reference", (("Extract symbols", 1), ("Generate reference", 1))))
        group.create_task(stage("Links", (("Internal links", 2), ("External links", 2))))


@ts.asyncstatus("Publish", total=3)
async def publish() -> None:
    await stage("Prepare", (("Configuration", 1), ("Credentials", 1)))
    await stage("Upload", (("Package", 2), ("Assets", 3)))
    await stage("Verify", (("Health", 2), ("Smoke test", 3)))


@ts.asyncstatus("Deploy", total=3)
async def deploy() -> None:
    async with asyncio.TaskGroup() as group:
        group.create_task(build())
        group.create_task(documentation())
        group.create_task(publish())


async def main() -> None:
    tracker = ts.StatusTracker()
    async with TerminalRenderer(tracker), tracker:
        await deploy()


if __name__ == "__main__":
    asyncio.run(main())
