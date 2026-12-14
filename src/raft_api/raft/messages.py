from dataclasses import dataclass

from raft_api.commands import Command
from raft_api.raft.rpc import (
    AppendEntriesArgs,
    AppendEntriesReply,
    RequestVoteArgs,
    RequestVoteReply,
)


@dataclass(frozen=True, slots=True)
class ElectionTimeout:
    pass


@dataclass(frozen=True, slots=True)
class HeartbeatTick:
    pass


@dataclass(frozen=True, slots=True)
class RequestVoteRpc:
    args: RequestVoteArgs


@dataclass(frozen=True, slots=True)
class AppendEntriesRpc:
    args: AppendEntriesArgs


@dataclass(frozen=True, slots=True)
class VoteReplyMsg:
    peer_id: str
    term: int
    reply: RequestVoteReply


@dataclass(frozen=True, slots=True)
class AppendReplyMsg:
    peer_id: str
    term: int
    last_sent_index: int
    reply: AppendEntriesReply | None


@dataclass(frozen=True, slots=True)
class ProposeCommand:
    command: Command


@dataclass(frozen=True, slots=True)
class LogQuery:
    pass


@dataclass(frozen=True, slots=True)
class StatusQuery:
    pass


Message = (
    ElectionTimeout
    | HeartbeatTick
    | RequestVoteRpc
    | AppendEntriesRpc
    | VoteReplyMsg
    | AppendReplyMsg
    | ProposeCommand
    | LogQuery
    | StatusQuery
)
