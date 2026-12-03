from datetime import datetime
from decimal import Decimal
from pathlib import Path
import sys

import pytest

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services.hooks import RecoveryHook
from services.write_path import WritePath
from sharding.router import ShardRouter


class RecordingCursor:
    def __init__(self, manager, node_id: str, pending_writes: list):
        self.manager = manager
        self.node_id = node_id
        self.pending_writes = pending_writes
        self._result = None

    def execute(self, sql: str, params=None):
        self.manager.events.append((self.node_id, "EXEC", sql.strip()))
        sql_u = sql.strip().upper()
        node_rows = self.manager.store[self.node_id]

        if sql_u.startswith("SELECT") and "FOR UPDATE" in sql_u:
            pid = int(params[0])
            row = node_rows.get(pid)
            self._result = dict(row) if row is not None else None
        elif sql_u.startswith("UPDATE STORE_PAYMENTS"):
            if self.node_id in self.manager.fail_on_write:
                raise RuntimeError(f"Simulated write error on {self.node_id}")
            pid = int(params[2])
            self.pending_writes.append(("UPDATE", pid, params[0], Decimal(str(params[1]))))
        elif sql_u.startswith("DELETE FROM STORE_PAYMENTS"):
            if self.node_id in self.manager.fail_on_write:
                raise RuntimeError(f"Simulated delete error on {self.node_id}")
            pid = int(params[0])
            self.pending_writes.append(("DELETE", pid))

    def fetchone(self):
        return self._result

    def close(self):
        pass


class RecordingConnection:
    def __init__(self, manager, node_id: str):
        self.manager = manager
        self.node_id = node_id
        self.in_transaction = False
        self._pending_writes = []

    def start_transaction(self):
        self.in_transaction = True
        self.manager.events.append((self.node_id, "BEGIN", ""))

    def cursor(self, dictionary: bool = False):
        return RecordingCursor(self.manager, self.node_id, self._pending_writes)

    def commit(self):
        node_rows = self.manager.store[self.node_id]
        for op in self._pending_writes:
            if op[0] == "UPDATE":
                _, pid, name, amt = op
                if pid in node_rows:
                    node_rows[pid]["customer_name"] = name
                    node_rows[pid]["amount"] = amt
            elif op[0] == "DELETE":
                _, pid = op
                node_rows.pop(pid, None)
        self._pending_writes.clear()
        self.in_transaction = False
        self.manager.events.append((self.node_id, "COMMIT", ""))

    def rollback(self):
        self._pending_writes.clear()
        self.in_transaction = False
        self.manager.events.append((self.node_id, "ROLLBACK", ""))

    def close(self):
        pass


class RecordingConnManager:
    def __init__(self):
        self.events = []
        self.offline_nodes = set()
        self.fail_on_write = set()
        self.store = {
            "node1": {
                1: {
                    "payment_id": 1,
                    "customer_name": "STORE1 USER",
                    "store_id": 1,
                    "amount": Decimal("5.00"),
                    "payment_date": datetime(2026, 1, 1, 10, 0, 0),
                },
                2: {
                    "payment_id": 2,
                    "customer_name": "STORE2 USER",
                    "store_id": 2,
                    "amount": Decimal("7.50"),
                    "payment_date": datetime(2026, 1, 1, 11, 0, 0),
                },
            },
            "node2": {
                1: {
                    "payment_id": 1,
                    "customer_name": "STORE1 USER",
                    "store_id": 1,
                    "amount": Decimal("5.00"),
                    "payment_date": datetime(2026, 1, 1, 10, 0, 0),
                },
            },
            "node3": {
                2: {
                    "payment_id": 2,
                    "customer_name": "STORE2 USER",
                    "store_id": 2,
                    "amount": Decimal("7.50"),
                    "payment_date": datetime(2026, 1, 1, 11, 0, 0),
                },
            },
        }

    def get_connection(self, node_id: str, isolation_level: str | None = None):
        if node_id in self.offline_nodes:
            raise ConnectionError(f"{node_id} is offline")
        return RecordingConnection(self, node_id)


class SpyRecoveryHook(RecoveryHook):
    def __init__(self):
        self.failures = []

    def on_write_failure(self, node_id, operation, payload, error):
        self.failures.append((node_id, operation, payload, str(error)))


def test_update_on_node2_locks_commits_local_then_replicates_to_central():
    cm = RecordingConnManager()
    wp = WritePath(cm, ShardRouter(), current_node="node2")

    res = wp.execute_update(1, store_id=1, customer_name="NEW NAME", amount=Decimal("9.99"))

    assert res["primary_node"] == "node2"
    assert res["replication_targets"] == ["node1"]
    assert res["written_nodes"] == ["node2", "node1"]
    assert res["failed_nodes"] == []
    assert cm.store["node2"][1]["customer_name"] == "NEW NAME"
    assert cm.store["node1"][1]["customer_name"] == "NEW NAME"

    # Verify order: node2 BEGIN -> FOR UPDATE -> UPDATE -> COMMIT happens BEFORE node1 BEGIN
    node2_commit_idx = cm.events.index(("node2", "COMMIT", ""))
    node1_begin_idx = cm.events.index(("node1", "BEGIN", ""))
    assert node2_commit_idx < node1_begin_idx
    assert any(n == "node2" and kind == "EXEC" and "FOR UPDATE" in sql for n, kind, sql in cm.events)


def test_update_on_central_locks_commits_central_then_replicates_to_shard():
    cm = RecordingConnManager()
    wp = WritePath(cm, ShardRouter(), current_node="node1")

    res = wp.execute_update(2, store_id=2, customer_name="CENTRAL EDIT", amount=Decimal("15.00"))

    assert res["primary_node"] == "node1"
    assert res["replication_targets"] == ["node3"]
    assert res["written_nodes"] == ["node1", "node3"]
    assert cm.store["node1"][2]["customer_name"] == "CENTRAL EDIT"
    assert cm.store["node3"][2]["customer_name"] == "CENTRAL EDIT"

    node1_commit_idx = cm.events.index(("node1", "COMMIT", ""))
    node3_begin_idx = cm.events.index(("node3", "BEGIN", ""))
    assert node1_commit_idx < node3_begin_idx


def test_cross_partition_delete_forwards_primary_to_central_then_replicates_to_shard():
    cm = RecordingConnManager()
    # Store 2 row deleted via Node 2 -> primary forwarded to node1, replicated to node3
    wp = WritePath(cm, ShardRouter(), current_node="node2")

    res = wp.execute_delete(2, store_id=2)

    assert res["primary_node"] == "node1"
    assert res["replication_targets"] == ["node3"]
    assert res["written_nodes"] == ["node1", "node3"]
    assert 2 not in cm.store["node1"]
    assert 2 not in cm.store["node3"]


def test_async_primary_stays_committed_when_replication_peer_is_offline():
    cm = RecordingConnManager()
    cm.offline_nodes.add("node1")
    recovery = SpyRecoveryHook()
    wp = WritePath(cm, ShardRouter(), current_node="node2", recovery_hook=recovery)

    res = wp.execute_update(1, store_id=1, customer_name="LOCAL ONLY", amount=Decimal("11.11"))

    assert res["primary_node"] == "node2"
    assert res["written_nodes"] == ["node2"]
    assert res["failed_nodes"] == ["node1"]
    # Local commit survived even though node1 was down
    assert cm.store["node2"][1]["customer_name"] == "LOCAL ONLY"
    assert cm.store["node1"][1]["customer_name"] == "STORE1 USER"
    assert len(recovery.failures) == 1
    assert recovery.failures[0][0] == "node1"
    assert recovery.failures[0][1] == "UPDATE"


def test_primary_failure_rolls_back_and_does_not_trigger_replication():
    cm = RecordingConnManager()
    cm.fail_on_write.add("node2")
    wp = WritePath(cm, ShardRouter(), current_node="node2")

    with pytest.raises(RuntimeError, match="Primary UPDATE transaction failed on node2"):
        wp.execute_update(1, store_id=1, customer_name="SHOULD ROLLBACK", amount=Decimal("99.99"))

    assert ("node2", "ROLLBACK", "") in cm.events
    assert ("node2", "COMMIT", "") not in cm.events
    # Replication to node1 must never have started
    assert not any(n == "node1" for n, _, _ in cm.events)
    assert cm.store["node2"][1]["customer_name"] == "STORE1 USER"
    assert cm.store["node1"][1]["customer_name"] == "STORE1 USER"


def test_missing_row_rolls_back_and_raises_lookup_error():
    cm = RecordingConnManager()
    wp = WritePath(cm, ShardRouter(), current_node="node1")

    with pytest.raises(LookupError):
        wp.execute_delete(99999, store_id=1)

    assert ("node1", "ROLLBACK", "") in cm.events
    assert not any(n == "node2" for n, _, _ in cm.events)
