import asyncio
from dataclasses import dataclass

import asyncio_task_status as ats
from asyncio_task_status.renderer.terminal import TerminalRenderer


@dataclass
class Client:
    name: str
    checks_remaining: int
    fails: bool = False

    async def create(self, config: dict[str, str]) -> None:
        await asyncio.sleep(0.5)

    async def is_ready(self) -> bool:
        await asyncio.sleep(1)
        self.checks_remaining = max(0, self.checks_remaining - 1)
        if self.fails and self.checks_remaining == 0:
            raise RuntimeError(f"{self.name} failed readiness checks")
        return self.checks_remaining == 0


@ats.syncstatus("Build config")
def build_config(client: Client) -> dict[str, str]:
    ats.update(message=f"{client.name}: rendering config")
    return {"hostname": client.name, "image": "debian-13"}


@ats.asyncstatus("Poll client status")
async def get_client_status(client: Client) -> bool:
    await asyncio.sleep(1)
    return await client.is_ready()


@ats.asyncstatus("Wait for readiness", waiter=True)
async def wait_until_ready(client: Client) -> None:
    while True:
        if await get_client_status(client):
            ats.update(message=f"{client.name}: ready")
            return
        ats.update(message=f"{client.name}: not ready; checking again shortly")
        await asyncio.sleep(0.03)


@ats.asyncstatus("Provision server", total=3)
async def provision_server(client: Client) -> None:
    ats.update(message=client.name)
    config = build_config(client)
    with ats.task("Create server"):
        await client.create(config)
    await wait_until_ready(client)


@ats.asyncstatus("Provision servers")
async def provision_servers(clients: list[Client]) -> None:
    ats.set_total(len(clients))
    async with asyncio.TaskGroup() as group:
        for client in clients:
            group.create_task(provision_server(client))


async def main() -> None:
    tracker = ats.StatusTracker()
    async with TerminalRenderer(tracker), tracker:
        await provision_servers([Client("server-a", 3), Client("server-b", 7), Client("server-c", 5, fails=True)])


if __name__ == "__main__":
    asyncio.run(main())
