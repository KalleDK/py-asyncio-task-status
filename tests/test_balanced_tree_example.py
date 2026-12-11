import asyncio

import asyncio_task_status as ts
from examples.balanced_tree import populate_tree


def nodes(root: ts.TaskSnapshot) -> list[ts.TaskSnapshot]:
    return [root, *(node for child in root.children for node in nodes(child))]


def test_balanced_tree_populates_evenly_and_finishes() -> None:
    async def run() -> None:
        tracker = ts.StatusTracker()
        loop = asyncio.get_running_loop()
        started = loop.time()
        background = asyncio.create_task(tracker.run(populate_tree(duration=1.2)))
        for expected_count in (38, 75, 112):
            await asyncio.sleep(max(0, started + 1.2 * 0.9 * (expected_count - 1) / 149 - loop.time()))
            snapshot = tracker.snapshot()
            assert snapshot.root is not None
            assert abs(len(nodes(snapshot.root)) - expected_count) <= 5
            branch_sizes = [len(nodes(branch)) for branch in snapshot.root.children]
            assert len(branch_sizes) == 4
            assert max(branch_sizes) - min(branch_sizes) <= 1
            assert snapshot.state == ts.TaskState.RUNNING

        earlier_nodes = nodes(snapshot.root)
        assert any(node.state == ts.TaskState.SUCCEEDED for node in earlier_nodes)
        earlier_ids = {node.id for node in earlier_nodes}
        await asyncio.sleep(max(0, started + 1.2 * 0.85 - loop.time()))
        snapshot = tracker.snapshot()
        assert snapshot.root is not None
        later_nodes = nodes(snapshot.root)
        assert any(node.id not in earlier_ids for node in later_nodes)
        assert any(node.state == ts.TaskState.RUNNING for node in later_nodes)

        await background
        elapsed = loop.time() - started
        snapshot = tracker.snapshot()
        assert snapshot.root is not None
        all_nodes = nodes(snapshot.root)
        assert len(all_nodes) == 149
        assert all(len(node.children) <= 4 for node in all_nodes)
        assert all(node.state == ts.TaskState.SUCCEEDED for node in all_nodes)
        assert snapshot.state == ts.TaskState.SUCCEEDED
        assert 1.2 * 0.99 <= elapsed < 2.4

    asyncio.run(run())
