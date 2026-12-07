from pathlib import Path

import pytest

from raft_api.config import load_cluster_config, load_node_config

CONFIG = Path("configs/cluster.yaml")


def test_yaml_config_resolves_peers() -> None:
    node = load_node_config(CONFIG, "n1")
    assert node.node_id == "n1"
    assert node.url == "http://127.0.0.1:8001"
    assert node.peers == {
        "n2": "http://127.0.0.1:8002",
        "n3": "http://127.0.0.1:8003",
    }
    assert node.timeouts.heartbeat_seconds == 0.05


def test_unknown_node_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown node"):
        load_node_config(CONFIG, "n9")


def test_env_overrides_heartbeat(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RAFT_HEARTBEAT_SECONDS", "0.01")
    cluster = load_cluster_config(CONFIG)
    assert cluster.timeouts.heartbeat_seconds == 0.01
