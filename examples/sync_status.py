import json

import asyncio_task_status as ts


@ts.syncstatus("Build config")
def build_config(server: str) -> dict[str, str]:
    ts.update(message=f"Preparing config for {server}")
    return {"hostname": server, "image": "debian-13"}


@ts.syncstatus("Provision server", total=2)
def provision_server(server: str) -> None:
    config = build_config(server)
    with ts.task("Create server"):
        ts.update(message=f"Creating {config['hostname']}")


@ts.syncstatus("Provision servers")
def provision_servers(servers: list[str]) -> None:
    ts.set_total(len(servers))
    for server in servers:
        provision_server(server)


def main() -> None:
    tracker = ts.SyncStatusTracker()
    with tracker:
        provision_servers(["server-a", "server-b"])
    print(json.dumps(tracker.snapshot().to_dict(), indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
