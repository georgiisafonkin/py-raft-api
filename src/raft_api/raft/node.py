import asyncio
import logging
from collections.abc import Coroutine
from enum import StrEnum
from typing import Any

from pydantic import BaseModel

from raft_api.clock import Clock
from raft_api.commands import Command, LogEntry, NoopCommand
from raft_api.config import Timeouts
from raft_api.raft.log import Log
from raft_api.raft.messages import (
    AppendEntriesRpc,
    AppendReplyMsg,
    ElectionTimeout,
    HeartbeatTick,
    LogQuery,
    Message,
    ProposeCommand,
    RequestVoteRpc,
    StatusQuery,
    VoteReplyMsg,
)
from raft_api.raft.rpc import (
    AppendEntriesArgs,
    AppendEntriesReply,
    RequestVoteArgs,
    RequestVoteReply,
)
from raft_api.storage.base import PersistentStore
from raft_api.transport.base import RaftTransport

logger = logging.getLogger(__name__)


class Role(StrEnum):
    follower = "follower"
    candidate = "candidate"
    leader = "leader"


class NotLeaderError(RuntimeError):
    def __init__(self, node_id: str, leader_id: str | None) -> None:
        super().__init__(f"node {node_id} is not the leader (leader={leader_id})")
        self.leader_id = leader_id


class NodeStatus(BaseModel):
    node_id: str
    role: Role
    term: int
    leader_id: str | None
    commit_index: int
    last_applied: int
    last_log_index: int
    peers: list[str]


class RaftNode:
    """Single-threaded Raft actor. Callers only enqueue messages."""

    def __init__(
        self,
        node_id: str,
        peer_ids: list[str],
        *,
        clock: Clock,
        store: PersistentStore,
        transport: RaftTransport,
        timeouts: Timeouts,
    ) -> None:
        self.node_id = node_id
        self.peer_ids = list(peer_ids)
        self._clock = clock
        self._store = store
        self._transport = transport
        self._timeouts = timeouts
        self.role = Role.follower
        self.current_term = 0
        self.voted_for: str | None = None
        self.leader_id: str | None = None
        self.commit_index = 0
        self.last_applied = 0
        self._log = Log()
        self._votes: set[str] = set()
        self._next_index: dict[str, int] = {}
        self._match_index: dict[str, int] = {}
        self._pending_appends: set[str] = set()
        self._rpc_tasks: set[asyncio.Task[None]] = set()
        self._inbox: asyncio.Queue[tuple[Message, asyncio.Future[Any]]] = asyncio.Queue()
        self._run_task: asyncio.Task[None] | None = None
        self._election_task: asyncio.Task[None] | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._stopped = False

    @property
    def quorum(self) -> int:
        return (1 + len(self.peer_ids)) // 2 + 1

    async def start(self) -> None:
        state = await self._store.load()
        self.current_term = state.current_term
        self.voted_for = state.voted_for
        self.commit_index = state.commit_index
        self._log = Log(state.log)
        self._run_task = asyncio.create_task(self._run(), name=f"raft-{self.node_id}")
        self._arm_election()
        self._log_event("NodeStarted")

    async def stop(self) -> None:
        self._stopped = True
        tasks = [*self._rpc_tasks, self._election_task, self._heartbeat_task, self._run_task]
        running = [task for task in tasks if task is not None]
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)
        self._run_task = None
        while not self._inbox.empty():
            _, future = self._inbox.get_nowait()
            future.cancel()
        self._log_event("NodeStopped")

    async def submit(self, message: Message) -> Any:
        if self._stopped:
            raise RuntimeError(f"node {self.node_id} is stopped")
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()
        await self._inbox.put((message, future))
        return await future

    async def _run(self) -> None:
        while True:
            message, future = await self._inbox.get()
            if future.cancelled() and isinstance(message, ElectionTimeout | HeartbeatTick):
                continue
            event = type(message).__name__
            try:
                result = await self._dispatch(message)
            except asyncio.CancelledError:
                future.cancel()
                raise
            except Exception as exc:
                if not future.done():
                    future.set_exception(exc)
                self._log_event(event, level=logging.ERROR, failed=True)
            else:
                self._log_event(event)
                if not future.done():
                    future.set_result(result)

    def _log_event(self, event: str, *, level: int = logging.INFO, failed: bool = False) -> None:
        logger.log(
            level,
            "%-18s | node-id=%s role=%s term=%d leader=%s voted-for=%s "
            "commit=%d applied=%d log-index=%d log-term=%d",
            event,
            self.node_id,
            self.role,
            self.current_term,
            self.leader_id or "-",
            self.voted_for or "-",
            self.commit_index,
            self.last_applied,
            self._log.last_index(),
            self._log.last_term(),
            exc_info=failed,
        )

    async def _dispatch(self, message: Message) -> Any:
        match message:
            case ElectionTimeout():
                await self._on_election_timeout()
                return None
            case HeartbeatTick():
                self._on_heartbeat()
                return None
            case RequestVoteRpc(args):
                return await self._on_request_vote(args)
            case AppendEntriesRpc(args):
                return await self._on_append_entries(args)
            case VoteReplyMsg():
                await self._on_vote_reply(message)
                return None
            case AppendReplyMsg():
                await self._on_append_reply(message)
                return None
            case ProposeCommand(command):
                return await self._on_propose(command)
            case LogQuery():
                return [entry.model_copy(deep=True) for entry in self._log.entries_from(1)]
            case StatusQuery():
                return self._status()

    def _status(self) -> NodeStatus:
        return NodeStatus(
            node_id=self.node_id,
            role=self.role,
            term=self.current_term,
            leader_id=self.leader_id,
            commit_index=self.commit_index,
            last_applied=self.last_applied,
            last_log_index=self._log.last_index(),
            peers=sorted(self.peer_ids),
        )

    async def _on_election_timeout(self) -> None:
        if self.role == Role.leader:
            return
        self.role = Role.candidate
        self.current_term += 1
        self.voted_for = self.node_id
        self.leader_id = None
        self._votes = {self.node_id}
        await self._store.save_hard_state(self.current_term, self.voted_for)
        if len(self._votes) >= self.quorum:
            await self._become_leader()
            return
        args = RequestVoteArgs(
            term=self.current_term,
            candidate_id=self.node_id,
            last_log_index=self._log.last_index(),
            last_log_term=self._log.last_term(),
        )
        term = self.current_term
        for peer_id in self.peer_ids:
            self._start_rpc(self._send_vote(peer_id, term, args), name=f"vote-{peer_id}")

    async def _on_request_vote(self, args: RequestVoteArgs) -> RequestVoteReply:
        if args.term > self.current_term:
            await self._become_follower(args.term, leader_id=None)
        if args.term < self.current_term:
            return RequestVoteReply(term=self.current_term, vote_granted=False)
        if not self._log_is_up_to_date(args.last_log_index, args.last_log_term):
            return RequestVoteReply(term=self.current_term, vote_granted=False)
        if self.voted_for is not None and self.voted_for != args.candidate_id:
            return RequestVoteReply(term=self.current_term, vote_granted=False)
        self.voted_for = args.candidate_id
        await self._store.save_hard_state(self.current_term, self.voted_for)
        self._arm_election()
        return RequestVoteReply(term=self.current_term, vote_granted=True)

    async def _on_vote_reply(self, message: VoteReplyMsg) -> None:
        if message.reply.term > self.current_term:
            await self._become_follower(message.reply.term, leader_id=None)
            return
        if self.role != Role.candidate or message.term != self.current_term:
            return
        if not message.reply.vote_granted:
            return
        self._votes.add(message.peer_id)
        if len(self._votes) >= self.quorum:
            await self._become_leader()

    async def _become_leader(self) -> None:
        # A current-term entry lets the leader commit earlier entries once it reaches a quorum.
        entry = await self._append_command(NoopCommand())
        self.role = Role.leader
        self.leader_id = self.node_id
        self._next_index = dict.fromkeys(self.peer_ids, entry.index)
        self._match_index = dict.fromkeys(self.peer_ids, 0)
        self._pending_appends.clear()
        self._cancel(self._election_task)
        self._election_task = None
        self._arm_heartbeat()
        await self._advance_leader_commit()
        self._send_updates()

    async def _on_propose(self, command: Command) -> LogEntry:
        if self.role != Role.leader:
            raise NotLeaderError(self.node_id, self.leader_id)
        entry = await self._append_command(command.model_copy(deep=True))
        await self._advance_leader_commit()
        self._send_updates()
        return entry.model_copy(deep=True)

    async def _append_command(self, command: Command) -> LogEntry:
        if isinstance(command, NoopCommand):
            command = NoopCommand(node_id=self.node_id)
        entry = LogEntry(
            index=self._log.last_index() + 1,
            term=self.current_term,
            command=command,
            node_id=self.node_id,
        )
        await self._append_to_log([entry])
        return entry

    async def _on_append_entries(self, args: AppendEntriesArgs) -> AppendEntriesReply:
        if args.term > self.current_term:
            await self._become_follower(args.term, leader_id=args.leader_id)
        if args.term < self.current_term:
            return AppendEntriesReply(term=self.current_term, success=False)
        self.role = Role.follower
        self.leader_id = args.leader_id
        self._cancel(self._heartbeat_task)
        self._heartbeat_task = None
        self._arm_election()
        if self._log.term_at(args.prev_log_index) != args.prev_log_term:
            return AppendEntriesReply(term=self.current_term, success=False)
        first_index = args.prev_log_index + 1
        if any(entry.index != first_index + offset for offset, entry in enumerate(args.entries)):
            return AppendEntriesReply(term=self.current_term, success=False)
        for offset, entry in enumerate(args.entries):
            local_term = self._log.term_at(entry.index)
            if local_term == entry.term:
                continue
            if entry.index <= self.commit_index:
                return AppendEntriesReply(term=self.current_term, success=False)
            if local_term is not None:
                await self._store.truncate_from(entry.index)
                self._log.truncate_from(entry.index)
            await self._append_to_log(args.entries[offset:])
            break
        last_received_index = args.prev_log_index + len(args.entries)
        await self._commit_through(min(args.leader_commit, last_received_index))
        return AppendEntriesReply(term=self.current_term, success=True)

    async def _on_append_reply(self, message: AppendReplyMsg) -> None:
        reply = message.reply
        if reply is not None and reply.term > self.current_term:
            await self._become_follower(reply.term, leader_id=None)
            return
        if self.role != Role.leader or message.term != self.current_term:
            return
        peer_id = message.peer_id
        self._pending_appends.discard(peer_id)
        if reply is None:
            return
        if reply.success:
            self._match_index[peer_id] = message.last_sent_index
            self._next_index[peer_id] = message.last_sent_index + 1
            await self._advance_leader_commit()
            if message.last_sent_index < self._log.last_index():
                self._send_update(peer_id)
        elif self._next_index[peer_id] > 1:
            self._next_index[peer_id] -= 1
            self._send_update(peer_id)

    async def _append_to_log(self, entries: list[LogEntry]) -> None:
        await self._store.append(entries)
        for entry in entries:
            self._log.append(entry)

    async def _advance_leader_commit(self) -> None:
        replicated = sorted([self._log.last_index(), *self._match_index.values()], reverse=True)
        majority_index = replicated[self.quorum - 1]
        if self._log.term_at(majority_index) == self.current_term:
            await self._commit_through(majority_index)

    async def _commit_through(self, index: int) -> None:
        if index > self.commit_index:
            await self._store.save_commit_index(index)
            self.commit_index = index

    def _on_heartbeat(self) -> None:
        if self.role == Role.leader:
            self._send_updates()

    def _send_updates(self) -> None:
        for peer_id in self.peer_ids:
            self._send_update(peer_id)

    def _send_update(self, peer_id: str) -> None:
        if peer_id in self._pending_appends:
            return
        next_index = self._next_index[peer_id]
        prev_index = next_index - 1
        prev_term = self._log.term_at(prev_index)
        assert prev_term is not None
        args = AppendEntriesArgs(
            term=self.current_term,
            leader_id=self.node_id,
            prev_log_index=prev_index,
            prev_log_term=prev_term,
            entries=self._log.entries_from(next_index),
            leader_commit=self.commit_index,
        )
        self._pending_appends.add(peer_id)
        self._start_rpc(self._send_append(peer_id, args), name=f"append-{self.node_id}-{peer_id}")

    async def _become_follower(self, term: int, leader_id: str | None) -> None:
        self.current_term = term
        self.role = Role.follower
        self.voted_for = None
        self.leader_id = leader_id
        self._votes = set()
        await self._store.save_hard_state(self.current_term, self.voted_for)
        self._cancel(self._heartbeat_task)
        self._heartbeat_task = None
        self._arm_election()

    def _log_is_up_to_date(self, last_log_index: int, last_log_term: int) -> bool:
        own_term = self._log.last_term()
        if last_log_term != own_term:
            return last_log_term > own_term
        return last_log_index >= self._log.last_index()

    def _start_rpc(self, rpc: Coroutine[Any, Any, None], *, name: str) -> None:
        task = asyncio.create_task(rpc, name=name)
        self._rpc_tasks.add(task)
        task.add_done_callback(self._rpc_tasks.discard)

    async def _send_vote(self, peer_id: str, term: int, args: RequestVoteArgs) -> None:
        try:
            reply = await self._transport.request_vote(peer_id, args)
        except Exception:
            logger.debug("request-vote to %s failed", peer_id, exc_info=True)
            return
        if self._stopped:
            return
        await self.submit(VoteReplyMsg(peer_id=peer_id, term=term, reply=reply))

    async def _send_append(self, peer_id: str, args: AppendEntriesArgs) -> None:
        try:
            reply = await self._transport.append_entries(peer_id, args)
        except Exception:
            logger.debug("append-entries to %s failed", peer_id, exc_info=True)
            reply = None
        if self._stopped:
            return
        await self.submit(
            AppendReplyMsg(
                peer_id=peer_id,
                term=args.term,
                last_sent_index=args.prev_log_index + len(args.entries),
                reply=reply,
            )
        )

    def _arm_election(self) -> None:
        if self._stopped:
            return
        self._cancel(self._election_task)
        self._election_task = asyncio.create_task(
            self._election_loop(),
            name=f"election-{self.node_id}",
        )

    def _arm_heartbeat(self) -> None:
        if self._stopped:
            return
        self._cancel(self._heartbeat_task)
        self._heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(),
            name=f"heartbeat-{self.node_id}",
        )

    async def _election_loop(self) -> None:
        try:
            while not self._stopped:
                await self._clock.sleep(self._clock.election_timeout())
                await self.submit(ElectionTimeout())
        except asyncio.CancelledError:
            return

    async def _heartbeat_loop(self) -> None:
        try:
            while not self._stopped:
                await self._clock.sleep(self._timeouts.heartbeat_seconds)
                await self.submit(HeartbeatTick())
        except asyncio.CancelledError:
            return

    @staticmethod
    def _cancel(task: asyncio.Task[None] | None) -> None:
        if task is not None and not task.done():
            task.cancel()
