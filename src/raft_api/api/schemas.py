from pydantic import BaseModel

from raft_api.commands import Command


class HealthResponse(BaseModel):
    status: str
    node_id: str


class AddEntryRequest(BaseModel):
    command: Command
