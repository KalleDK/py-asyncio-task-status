import argparse
import asyncio
import json
from dataclasses import dataclass

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer


@dataclass
class Client:
    name: str
    checks_remaining: int
    fails: bool = False

    async def create(self) -> None:
        await asyncio.sleep(0.5)

    async def is_ready(self) -> bool:
        await asyncio.sleep(1)
        self.checks_remaining = max(0, self.checks_remaining - 1)
        if self.fails and self.checks_remaining == 0:
            raise RuntimeError(f"{self.name} failed readiness checks")
        return self.checks_remaining == 0


@ts.asyncstatus("Poll client status")
async def get_client_status(client: Client) -> bool:
    await asyncio.sleep(1)
    return await client.is_ready()


@ts.asyncstatus("Wait for readiness", waiter=True)
async def wait_until_ready(client: Client) -> None:
    while True:
        if await get_client_status(client):
            ts.update(message=f"{client.name}: ready")
            return
        ts.update(message=f"{client.name}: not ready; checking again shortly")
        await asyncio.sleep(0.03)


@ts.asyncstatus("Provision server", total=2)
async def provision_server(client: Client) -> None:

    ts.update(message=client.name)
    with ts.task("Create server"):
        await client.create()
    await wait_until_ready(client)


@ts.asyncstatus("Provision servers")
async def provision_servers(clients: list[Client]) -> None:
    ts.set_total(len(clients))
    async with asyncio.TaskGroup() as group:
        for client in clients:
            group.create_task(provision_server(client))


async def start_provision_all(clients: list[Client]) -> tuple[ts.StatusTracker, asyncio.Task[None]]:
    tracker = ts.StatusTracker()
    background = asyncio.create_task(tracker.run(provision_servers(clients)))
    return tracker, background


async def main(*, json_output: bool) -> None:
    tracker, background = await start_provision_all(
        [Client("server-a", 3), Client("server-b", 7), Client("server-c", 5, fails=True)]
    )
    if json_output:
        await background
        print(json.dumps({"job_id": "example-job", "status": tracker.snapshot().to_dict()}, indent=2, allow_nan=False))
    else:
        async with TerminalRenderer(tracker):
            await background


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Track parallel provisioning and consolidated readiness checks.")
    parser.add_argument(
        "--json", action="store_true", help="Print the final snapshot as JSON instead of a terminal tree."
    )
    arguments = parser.parse_args()
    asyncio.run(main(json_output=arguments.json))
