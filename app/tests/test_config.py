from pathlib import Path
import sys

import pytest

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

import config


NODE_ENV_KEYS = [
    f"{prefix}_{field}"
    for prefix in ("NODE1", "NODE2", "NODE3")
    for field in ("HOST", "PORT", "USER", "PASSWORD", "DB", "LABEL", "CONNECT_TIMEOUT")
]


@pytest.fixture(autouse=True)
def clear_node_env(monkeypatch):
    for key in NODE_ENV_KEYS:
        monkeypatch.delenv(key, raising=False)


def test_local_and_cloud_presets_still_work():
    local_cfg = config.get_node_configs("local")
    assert local_cfg["node1"]["host"] == "103.231.240.136"
    assert local_cfg["node1"]["port"] == 61261
    assert local_cfg["node2"]["port"] == 61262
    assert local_cfg["node3"]["port"] == 61263

    cloud_cfg = config.get_node_configs("cloud")
    assert cloud_cfg["node1"]["host"] == "10.20.201.6"
    assert cloud_cfg["node1"]["port"] == 3306
    assert cloud_cfg["node2"]["host"] == "10.20.201.7"
    assert cloud_cfg["node3"]["host"] == "10.20.201.8"


def test_per_node_env_overrides(monkeypatch):
    monkeypatch.setenv("NODE1_HOST", "127.0.0.1")
    monkeypatch.setenv("NODE1_PORT", "3307")
    monkeypatch.setenv("NODE1_USER", "n1_user")
    monkeypatch.setenv("NODE1_PASSWORD", "n1_pass")
    monkeypatch.setenv("NODE1_DB", "n1_db")
    monkeypatch.setenv("NODE1_CONNECT_TIMEOUT", "7")
    monkeypatch.setenv("NODE2_HOST", "db2.internal")
    monkeypatch.setenv("NODE2_PORT", "3308")

    cfg = config.get_node_configs("local")
    assert cfg["node1"]["host"] == "127.0.0.1"
    assert cfg["node1"]["port"] == 3307
    assert cfg["node1"]["user"] == "n1_user"
    assert cfg["node1"]["password"] == "n1_pass"
    assert cfg["node1"]["database"] == "n1_db"
    assert cfg["node1"]["connection_timeout"] == 7

    assert cfg["node2"]["host"] == "db2.internal"
    assert cfg["node2"]["port"] == 3308

    # Unspecified node3 falls back to preset
    assert cfg["node3"]["host"] == "103.231.240.136"
    assert cfg["node3"]["port"] == 61263


def test_custom_env_requires_hosts_and_ports(monkeypatch):
    with pytest.raises(ValueError, match="Missing host or port"):
        config.get_node_configs("custom")

    monkeypatch.setenv("NODE1_HOST", "127.0.0.1")
    monkeypatch.setenv("NODE1_PORT", "3307")
    monkeypatch.setenv("NODE2_HOST", "127.0.0.1")
    monkeypatch.setenv("NODE2_PORT", "3308")
    monkeypatch.setenv("NODE3_HOST", "127.0.0.1")
    monkeypatch.setenv("NODE3_PORT", "3309")

    cfg = config.get_node_configs("custom")
    assert cfg["node1"]["host"] == "127.0.0.1"
    assert cfg["node1"]["port"] == 3307
    assert cfg["node2"]["port"] == 3308
    assert cfg["node3"]["port"] == 3309


def test_invalid_port_raises(monkeypatch):
    monkeypatch.setenv("NODE1_PORT", "not_a_port")
    with pytest.raises(ValueError, match="Invalid integer for NODE1_PORT"):
        config.get_node_configs("local")


def test_invalid_app_env_raises():
    with pytest.raises(ValueError, match="Unsupported APP_ENV"):
        config.get_node_configs("staging")
