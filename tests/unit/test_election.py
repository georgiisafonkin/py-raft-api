import random

from raft_api.clock import ManualClock
from raft_api.raft.messages import ElectionTimeout, RequestVoteRpc, StatusQuery
from raft_api.raft.node import Role
from raft_api.raft.rpc import RequestVoteArgs
from raft_api.transport.memory import MemoryNetwork
from tests.unit.cluster import (
    DEFAULT_TIMEOUTS,
    drive,
    pump,
    start_cluster,
    statuses,
    stop_cluster,
)


async def test_single_live_node_does_not_become_leader() -> None:
    clock, nodes, _network = await start_cluster(["n1", "n2", "n3"], active=["n1"], seed=1)
    try:
        await drive(clock, 2.0)
        status = await nodes["n1"].submit(StatusQuery())
        assert status.role != Role.leader
        assert status.commit_index == 0
    finally:
        await stop_cluster(nodes)


async def test_three_nodes_elect_one_leader() -> None:
    clock, nodes, _network = await start_cluster(
        ["n1", "n2", "n3"],
        scripted_timeouts=[0.30, 0.55, 0.80],
    )
    try:
        await drive(clock, 1.2)
        current = await statuses(nodes)
        leaders = [item for item in current.values() if item.role == Role.leader]
        assert len(leaders) == 1
        leader = leaders[0]
        assert leader.commit_index == 1
        for item in current.values():
            assert item.leader_id == leader.node_id
            assert item.term == leader.term
    finally:
        await stop_cluster(nodes)


async def test_vote_is_sticky_within_a_term() -> None:
    _, nodes, _network = await start_cluster(["n1", "n2", "n3"], active=["n1"], seed=1)
    node = nodes["n1"]
    try:
        first = await node.submit(
            RequestVoteRpc(
                RequestVoteArgs(term=1, candidate_id="n2", last_log_index=0, last_log_term=0),
            ),
        )
        second = await node.submit(
            RequestVoteRpc(
                RequestVoteArgs(term=1, candidate_id="n3", last_log_index=0, last_log_term=0),
            ),
        )
        assert first.vote_granted is True
        assert second.vote_granted is False
        assert (await node.submit(StatusQuery())).term == 1
    finally:
        await stop_cluster(nodes)


async def test_higher_term_steps_down_leader() -> None:
    clock, nodes, _network = await start_cluster(
        ["n1", "n2", "n3"],
        scripted_timeouts=[0.30, 0.55, 0.80],
    )
    try:
        await drive(clock, 0.6)
        before = await statuses(nodes)
        leader_id = next(item.node_id for item in before.values() if item.role == Role.leader)
        leader = nodes[leader_id]
        reply = await leader.submit(
            RequestVoteRpc(
                RequestVoteArgs(
                    term=before[leader_id].term + 1,
                    candidate_id="n-outsider",
                    last_log_index=0,
                    last_log_term=0,
                ),
            ),
        )
        assert reply.vote_granted is False
        status = await leader.submit(StatusQuery())
        assert status.role == Role.follower
        assert status.term == before[leader_id].term + 1
        assert status.leader_id is None
    finally:
        await stop_cluster(nodes)


async def test_minority_partition_cannot_elect_a_leader() -> None:
    clock = ManualClock(DEFAULT_TIMEOUTS, rng=random.Random(0))
    network = MemoryNetwork()
    from raft_api.raft.node import RaftNode
    from raft_api.storage.memory import MemoryStore
    from raft_api.transport.memory import MemoryTransport

    nodes: dict[str, RaftNode] = {}
    for node_id in ("n1", "n2", "n3"):
        peers = [peer for peer in ("n1", "n2", "n3") if peer != node_id]
        node = RaftNode(
            node_id,
            peers,
            clock=clock,
            store=MemoryStore(),
            transport=MemoryTransport(network, node_id),
            timeouts=DEFAULT_TIMEOUTS,
        )
        network.register(node_id, node)
        nodes[node_id] = node
    network.disconnect("n3", "n1")
    network.disconnect("n3", "n2")
    for node in nodes.values():
        await node.start()
    try:
        await drive(clock, 2.0)
        current = await statuses(nodes)
        assert current["n3"].role != Role.leader
        pair = [current["n1"], current["n2"]]
        leaders = [item for item in pair if item.role == Role.leader]
        assert len(leaders) == 1
        assert pair[0].leader_id == pair[1].leader_id == leaders[0].node_id
    finally:
        await stop_cluster(nodes)


async def test_split_vote_resolves_on_the_next_term() -> None:
    clock = ManualClock(
        DEFAULT_TIMEOUTS,
        rng=random.Random(0),
        scripted_timeouts=[10.0, 10.0, 10.0],
    )
    network = MemoryNetwork()
    network.pause()
    _, nodes, _network = await start_cluster(["n1", "n2", "n3"], clock=clock, network=network)
    try:
        for node in nodes.values():
            await node.submit(ElectionTimeout())
        current = await statuses(nodes)
        assert all(item.role == Role.candidate for item in current.values())
        assert len({item.term for item in current.values()}) == 1

        network.resume()
        await pump()
        current = await statuses(nodes)
        assert all(item.role == Role.candidate for item in current.values())

        await nodes["n1"].submit(ElectionTimeout())
        await pump()
        current = await statuses(nodes)
        leaders = [item for item in current.values() if item.role == Role.leader]
        assert [item.node_id for item in leaders] == ["n1"]
        for item in current.values():
            assert item.leader_id == "n1"
    finally:
        await stop_cluster(nodes)


async def test_randomized_timeouts_elect_a_single_leader() -> None:
    for seed in range(5):
        clock, nodes, _network = await start_cluster(["n1", "n2", "n3"], seed=seed)
        try:
            await drive(clock, 3.0)
            current = await statuses(nodes)
            leaders = [item for item in current.values() if item.role == Role.leader]
            assert len(leaders) == 1
            leader_id = leaders[0].node_id
            for item in current.values():
                assert item.leader_id == leader_id
        finally:
            await stop_cluster(nodes)
