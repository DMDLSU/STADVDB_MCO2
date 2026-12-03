from pathlib import Path
import sys

import pytest

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from sharding.router import ShardRouter


def test_resolve_shard_valid_stores():
    router = ShardRouter()
    assert router.resolve_shard(1) == "node2"
    assert router.resolve_shard(2) == "node3"


def test_resolve_shard_invalid_stores():
    router = ShardRouter()
    for bad_store in (0, 3, -1, 99):
        with pytest.raises(ValueError):
            router.resolve_shard(bad_store)


def test_get_write_targets_deterministic():
    router = ShardRouter()
    for _ in range(5):
        assert router.get_write_targets(1) == ["node1", "node2"]
        assert router.get_write_targets(2) == ["node1", "node3"]


def test_read_plan_from_node1():
    router = ShardRouter()
    assert router.get_read_plan("node1") == ["node1", "node2", "node3"]
    assert router.get_read_plan("node1", store_id=1) == ["node1", "node2"]
    assert router.get_read_plan("node1", store_id=2) == ["node1", "node3"]
    assert router.get_read_groups("node1") == [["node1"], ["node2", "node3"]]


def test_read_plan_local_fragment_hits():
    router = ShardRouter()
    assert router.get_read_plan("node2", store_id=1) == ["node2", "node1"]
    assert router.get_read_groups("node2", store_id=1) == [["node2"], ["node1"]]

    assert router.get_read_plan("node3", store_id=2) == ["node3", "node1"]
    assert router.get_read_groups("node3", store_id=2) == [["node3"], ["node1"]]


def test_read_plan_cross_store_and_full_table_from_fragments():
    router = ShardRouter()
    assert router.get_read_plan("node2", store_id=2) == ["node1", "node3"]
    assert router.get_read_plan("node3", store_id=1) == ["node1", "node2"]
    assert router.get_read_plan("node2", store_id=None) == ["node1", "node2", "node3"]
    assert router.get_read_plan("node3", store_id=None) == ["node1", "node2", "node3"]


def test_read_plan_fallbacks_when_nodes_offline():
    router = ShardRouter()
    assert router.get_read_plan("node1", offline_nodes={"node1"}) == ["node2", "node3"]
    assert router.get_read_plan("node2", store_id=None, offline_nodes={"node1"}) == [
        "node2",
        "node3",
    ]
    assert router.get_read_plan("node2", store_id=1, offline_nodes={"node2"}) == [
        "node1"
    ]
    assert router.get_read_plan("node3", store_id=2, offline_nodes={"node3"}) == [
        "node1"
    ]
    assert router.get_read_plan("node2", store_id=2, offline_nodes={"node1"}) == [
        "node3"
    ]
    assert router.get_read_plan("node3", store_id=1, offline_nodes={"node1"}) == [
        "node2"
    ]


def test_read_plan_invalid_node():
    router = ShardRouter()
    with pytest.raises(ValueError):
        router.get_read_plan("node4")


def test_resolve_partition_for_row():
    router = ShardRouter()
    assert router.resolve_partition_for_row({"payment_id": 1, "store_id": 1}) == "node2"
    assert router.resolve_partition_for_row({"payment_id": 2, "store_id": 2}) == "node3"
    assert router.resolve_partition_for_row({"store_id": "2"}) == "node3"

    with pytest.raises(ValueError):
        router.resolve_partition_for_row({"payment_id": 1})
    with pytest.raises(ValueError):
        router.resolve_partition_for_row({"store_id": 99})


def test_owns_row():
    router = ShardRouter()
    assert router.owns_row("node1", 1) is True
    assert router.owns_row("node1", 2) is True
    assert router.owns_row("node2", 1) is True
    assert router.owns_row("node2", 2) is False
    assert router.owns_row("node3", 2) is True
    assert router.owns_row("node3", 1) is False

    with pytest.raises(ValueError):
        router.owns_row("node4", 1)


def test_primary_write_node_and_replication_targets():
    router = ShardRouter()

    # Writes originating on central node replicate to the owning partition
    assert router.get_primary_write_node("node1", 1) == "node1"
    assert router.get_replication_targets("node1", 1) == ["node2"]
    assert router.get_primary_write_node("node1", 2) == "node1"
    assert router.get_replication_targets("node1", 2) == ["node3"]

    # Writes originating on the owning partition replicate to central node
    assert router.get_primary_write_node("node2", 1) == "node2"
    assert router.get_replication_targets("node2", 1) == ["node1"]
    assert router.get_primary_write_node("node3", 2) == "node3"
    assert router.get_replication_targets("node3", 2) == ["node1"]

    # Cross-partition writes default primary to central and replicate to the owning partition
    assert router.get_primary_write_node("node2", 2) == "node1"
    assert router.get_replication_targets("node2", 2) == ["node1", "node3"]
    assert router.get_primary_write_node("node3", 1) == "node1"
    assert router.get_replication_targets("node3", 1) == ["node1", "node2"]
