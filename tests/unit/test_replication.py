import pytest

from raft_api.clock import ManualClock
from raft_api.commands import LogEntry, NoopCommand
from raft_api.raft.messages import LogQuery, ProposeCommand, StatusQuery
from raft_api.raft.node import RaftNode, Role
from raft_api.storage.base import PersistedState
from raft_api.storage.memory import MemoryStore
from raft_api.transport.memory import MemoryNetwork, MemoryTransport
from tests.unit.cluster import DEFAULT_TIMEOUTS, drive, start_cluster, stop_cluster


async def test_single_node_commits_its_election_entry() -> None:
    clock, nodes, _ = await start_cluster(["n1"], scripted_timeouts=[0.30])
    try:
        await drive(clock, 0.4)
        node = nodes["n1"]
        status = await node.submit(StatusQuery())
        assert status.role == Role.leader
        assert status.commit_index == 1
        assert await node.submit(LogQuery()) == [
            LogEntry(index=1, term=1, node_id="n1", command=NoopCommand(node_id="n1"))
        ]
    finally:
        await stop_cluster(nodes)


async def test_proposal_remains_uncommitted_until_a_majority_replicates_it() -> None:
    clock, nodes, network = await start_cluster(
        ["n1", "n2", "n3"], scripted_timeouts=[0.30, 0.55, 0.80]
    )
    try:
        await drive(clock, 0.4)
        leader = nodes["n1"]
        assert (await leader.submit(StatusQuery())).role == Role.leader
        [election_entry] = await leader.submit(LogQuery())
        assert (await leader.submit(StatusQuery())).commit_index == election_entry.index == 1
        with pytest.raises(RuntimeError, match="is not the leader"):
            await nodes["n2"].submit(ProposeCommand(NoopCommand()))

        network.disconnect("n1", "n2")
        network.disconnect("n1", "n3")
        entry = await leader.submit(ProposeCommand(NoopCommand()))
        assert entry.node_id == "n1"
        assert entry.command == NoopCommand(node_id="n1")
        await drive(clock, 0.1)
        assert (await leader.submit(StatusQuery())).commit_index == 1
        assert await nodes["n2"].submit(LogQuery()) == [election_entry]

        network.blocked.clear()
        await drive(clock, 0.2)
        for node in nodes.values():
            assert (await node.submit(StatusQuery())).commit_index == entry.index == 2
            assert await node.submit(LogQuery()) == [election_entry, entry]
    finally:
        await stop_cluster(nodes)


async def test_leader_repairs_conflicting_suffix_and_commits_through_current_term() -> None:
    shared = LogEntry(index=1, term=1, command=NoopCommand())
    leader_entry = LogEntry(index=2, term=2, command=NoopCommand())
    conflicting = [LogEntry(index=index, term=1, command=NoopCommand()) for index in (2, 3)]
    stores = {
        "n1": MemoryStore(
            PersistedState(current_term=2, commit_index=1, log=[shared, leader_entry])
        ),
        "n2": MemoryStore(
            PersistedState(current_term=2, commit_index=1, log=[shared, *conflicting])
        ),
    }
    clock = ManualClock(DEFAULT_TIMEOUTS, scripted_timeouts=[0.30, 0.80])
    network = MemoryNetwork()
    nodes = {
        node_id: RaftNode(
            node_id,
            [peer for peer in stores if peer != node_id],
            clock=clock,
            store=store,
            transport=MemoryTransport(network, node_id),
            timeouts=DEFAULT_TIMEOUTS,
        )
        for node_id, store in stores.items()
    }
    for node_id, node in nodes.items():
        network.register(node_id, node)
        await node.start()
    try:
        await drive(clock, 0.4)
        leader = nodes["n1"]
        assert (await leader.submit(StatusQuery())).role == Role.leader
        election_entry = LogEntry(index=3, term=3, node_id="n1", command=NoopCommand(node_id="n1"))
        for store in stores.values():
            state = await store.load()
            assert state.log == [shared, leader_entry, election_entry]
            assert state.commit_index == 3
    finally:
        await stop_cluster(nodes)
