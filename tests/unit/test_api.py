from pathlib import Path

import httpx

from raft_api.api.app import create_app
from raft_api.clock import ManualClock
from raft_api.config import Timeouts, load_node_config
from raft_api.raft.rpc import RequestVoteArgs, RequestVoteReply
from raft_api.transport.http import HttpTransport

CONFIG = Path("configs/cluster.yaml")


def _app():
    config = load_node_config(CONFIG, "n1")
    clock = ManualClock(Timeouts())
    return create_app(config, clock=clock)


async def test_health_and_openapi() -> None:
    from litestar.testing import AsyncTestClient

    app = _app()
    async with AsyncTestClient(app=app) as client:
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

        swagger = await client.get("/schema/swagger")
        assert swagger.status_code == 200


async def test_request_vote_over_http() -> None:
    from litestar.testing import AsyncTestClient

    app = _app()
    async with AsyncTestClient(app=app) as client:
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
