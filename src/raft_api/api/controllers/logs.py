from litestar import Request, get, post
from litestar.exceptions import HTTPException

from raft_api.api.schemas import AddEntryRequest
from raft_api.commands import LogEntry
from raft_api.raft.messages import LogQuery, ProposeCommand
from raft_api.raft.node import NotLeaderError, RaftNode


@get("/logs", tags=["log"])
async def get_logs(request: Request) -> list[LogEntry]:
    node: RaftNode = request.app.state.node
    entries: list[LogEntry] = await node.submit(LogQuery())
    return entries


@post("/add-entry", status_code=202, tags=["log"])
async def add_entry(request: Request, data: AddEntryRequest) -> LogEntry:
    node: RaftNode = request.app.state.node
    try:
        entry: LogEntry = await node.submit(ProposeCommand(data.command))
    except NotLeaderError as exc:
        raise HTTPException(
            status_code=409,
            detail="Send the command to the Raft leader",
            extra={"leader_id": exc.leader_id},
        ) from exc
    return entry
