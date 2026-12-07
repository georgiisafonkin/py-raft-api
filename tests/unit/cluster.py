import asyncio
import random

from raft_api.clock import ManualClock
from raft_api.config import Timeouts
from raft_api.raft.messages import StatusQuery
from raft_api.raft.node import NodeStatus, RaftNode
from raft_api.storage.memory import MemoryStore
from raft_api.transport.memory import MemoryNetwork, MemoryTransport

DEFAULT_TIMEOUTS = Timeouts(
    heartbeat_seconds=0.05,
    election_timeout_min_seconds=0.3,
    election_timeout_max_seconds=0.5,
    rpc_timeout_seconds=0.2,
)


async def pump(rounds: int = 50) -> None:
    for _ in range(rounds):
        await asyncio.sleep(0)


async def drive(clock: ManualClock, seconds: float, step: float = 0.01) -> None:
    remaining = seconds
    while remaining > 1e-9:
        tick = min(step, remaining)
        clock.advance(tick)
        remaining -= tick
        await pump()


async def start_cluster(
    node_ids: list[str],
    *,
    clock: ManualClock | None = None,
    seed: int = 0,
    scripted_timeouts: list[float] | None = None,
    active: list[str] | None = None,
    network: MemoryNetwork | None = None,
) -> tuple[ManualClock, dict[str, RaftNode], MemoryNetwork]:
    timeouts = DEFAULT_TIMEOUTS
    shared = clock or ManualClock(
        timeouts,
        rng=random.Random(seed),
        scripted_timeouts=scripted_timeouts,
    )
    network = network or MemoryNetwork()
    running = active if active is not None else node_ids
    nodes: dict[str, RaftNode] = {}
    for node_id in running:
        peers = [peer for peer in node_ids if peer != node_id]
        node = RaftNode(
            node_id,
            peers,
            clock=shared,
            store=MemoryStore(),
            transport=MemoryTransport(network, node_id),
            timeouts=timeouts,
        )
        network.register(node_id, node)
        nodes[node_id] = node
    for node in nodes.values():
        await node.start()
    return shared, nodes, network


async def stop_cluster(nodes: dict[str, RaftNode]) -> None:
    for node in nodes.values():
        await node.stop()


async def statuses(nodes: dict[str, RaftNode]) -> dict[str, NodeStatus]:
    return {node_id: await node.submit(StatusQuery()) for node_id, node in nodes.items()}
