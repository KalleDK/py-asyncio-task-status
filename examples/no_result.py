import argparse
import asyncio
import json
from dataclasses import dataclass

import asyncio_task_status as ts
from asyncio_task_status.renderer.terminal import TerminalRenderer


@dataclass
class Database:
    name: str
    customers: dict[str, str]
    delay: float

    async def find(self, customer_id: str) -> str | None:
        await asyncio.sleep(self.delay)
        return self.customers.get(customer_id)


@ts.asyncstatus("Look up customer")
async def lookup_customer(database: Database, customer_id: str) -> str | None:
    ts.update(message=database.name)
    customer = await database.find(customer_id)
    if customer is None:
        ts.no_result()
    return customer


@ts.asyncstatus("Search databases")
async def search_databases(databases: list[Database], customer_id: str) -> dict[str, str | None]:
    ts.set_total(len(databases))
    async with asyncio.TaskGroup() as group:
        lookups = {database.name: group.create_task(lookup_customer(database, customer_id)) for database in databases}
    return {name: lookup.result() for name, lookup in lookups.items()}


async def main(*, json_output: bool) -> None:
    databases = [
        Database("Primary", {"customer-1": "Ada"}, 0.2),
        Database("Archive", {}, 0.4),
        Database("Regional", {}, 0.6),
    ]
    tracker = ts.StatusTracker()
    if json_output:
        results = await tracker.run(search_databases(databases, "customer-1"))
        print(json.dumps({"results": results, "status": tracker.snapshot().to_dict()}, indent=2))
    else:
        async with TerminalRenderer(tracker), tracker:
            results = await search_databases(databases, "customer-1")
        print(f"Lookup results: {results}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Show successful and empty results from parallel database lookups.")
    parser.add_argument(
        "--json", action="store_true", help="Print results and the final snapshot as JSON instead of a terminal tree."
    )
    arguments = parser.parse_args()
    asyncio.run(main(json_output=arguments.json))
