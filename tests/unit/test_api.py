from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

import httpx

from raft_api.api.app import create_app
from raft_api.clock import ManualClock
from raft_api.config import load_node_config
from raft_api.raft.rpc import RequestVoteArgs, RequestVoteReply
from raft_api.transport.http import HttpTransport
from tests.unit.cluster import drive

CONFIG = Path("configs/cluster.yaml")
PUT_COMMAND = {
    "type": "put",
    "client_id": "c1",
    "request_id": "r1",
    "key": "x",
    "value": "42",
}


@asynccontextmanager
async def _api_client(*, single_node: bool = False) -> AsyncIterator[httpx.AsyncClient]:
    config = load_node_config(CONFIG, "n1")
    if single_node:
        config.peers = {}
    clock = ManualClock(config.timeouts, scripted_timeouts=[0.3])
    app = create_app(config, clock=clock)
    async with app.lifespan(), httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        if single_node:
            await drive(clock, 0.4)
        yield client


async def test_health_and_openapi() -> None:
    async with _api_client() as client:
        health = await client.get("/v1/health")
        assert health.status_code == 200
        assert health.json() == {"status": "ok", "node_id": "n1"}

        status = await client.get("/v1/status")
        assert status.status_code == 200
        body = status.json()
        assert body["node_id"] == "n1"
        assert body["role"] in {"follower", "candidate", "leader"}
        assert body["term"] == 0
        assert body["commit_index"] == 0
        assert body["last_applied"] == 0
        assert body["peers"] == ["n2", "n3"]

        schema = await client.get("/schema/openapi.json")
        assert schema.status_code == 200
        assert "/v1/health" in schema.text
        assert "/v1/status" in schema.text
        assert "/logs" in schema.json()["paths"]
        assert "/add-entry" in schema.json()["paths"]

        swagger = await client.get("/schema/swagger")
        assert swagger.status_code == 200


async def test_request_vote_over_http() -> None:
    async with _api_client() as client:
        response = await client.post(
            "/raft/request-vote",
            json={
                "term": 1,
                "candidate_id": "n2",
                "last_log_index": 0,
                "last_log_term": 0,
            },
        )
        assert response.status_code == 200
        assert response.json() == {"term": 1, "vote_granted": True}

        status = await client.get("/v1/status")
        assert status.json()["term"] == 1


async def test_get_logs_returns_local_entries_without_sentinel() -> None:
    async with _api_client() as client:
        empty = await client.get("/logs")
        assert empty.status_code == 200
        assert empty.json() == []

        entry = {
            "index": 1,
            "term": 2,
            "node_id": "n2",
            "command": {"type": "noop", "node_id": "n2"},
        }
        response = await client.post(
            "/raft/append-entries",
            json={
                "term": 2,
                "leader_id": "n2",
                "prev_log_index": 0,
                "prev_log_term": 0,
                "entries": [entry],
                "leader_commit": 0,
            },
        )
        assert response.status_code == 200
        assert response.json() == {"term": 2, "success": True}

        actual = await client.get("/logs")
        assert actual.status_code == 200
        assert actual.json() == [entry]

        rejected = await client.post("/add-entry", json={"command": PUT_COMMAND})
        assert rejected.status_code == 409
        assert rejected.json()["extra"] == {"leader_id": "n2"}
        assert (await client.get("/logs")).json() == [entry]


async def test_add_entry_uses_leader_metadata_and_appends_to_log() -> None:
    async with _api_client(single_node=True) as client:
        response = await client.post("/add-entry", json={"command": PUT_COMMAND})
        assert response.status_code == 202
        entry = {"index": 2, "term": 1, "node_id": "n1", "command": PUT_COMMAND}
        assert response.json() == entry
        assert (await client.get("/logs")).json()[-1] == entry
        assert (await client.get("/v1/status")).json()["commit_index"] == 2


async def test_http_transport_posts_vote() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/raft/request-vote"
        return httpx.Response(200, json={"term": 4, "vote_granted": True})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    transport = HttpTransport({"n2": "http://n2"}, timeout_seconds=0.2, client=client)
    reply = await transport.request_vote(
        "n2",
        RequestVoteArgs(term=4, candidate_id="n1", last_log_index=0, last_log_term=0),
    )
    assert reply == RequestVoteReply(term=4, vote_granted=True)
    await transport.aclose()
