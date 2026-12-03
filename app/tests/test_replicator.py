from datetime import datetime
from decimal import Decimal
from pathlib import Path
import sys

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services.hooks import RecoveryHook
from services.replicator import ReplicationChange, Replicator
from sharding.router import ShardRouter


class FakeRepCursor:
    def __init__(self, manager, node_id: str, pending_ops: list):
        self.manager = manager
        self.node_id = node_id
        self.pending_ops = pending_ops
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
                raise RuntimeError(f"Simulated target write failure on {self.node_id}")
            pid = int(params[2])
            self.pending_ops.append(("UPDATE", pid, params[0], Decimal(str(params[1]))))
        elif sql_u.startswith("DELETE FROM STORE_PAYMENTS"):
            if self.node_id in self.manager.fail_on_write:
                raise RuntimeError(f"Simulated target delete failure on {self.node_id}")
            pid = int(params[0])
            self.pending_ops.append(("DELETE", pid))
        elif sql_u.startswith("INSERT INTO STORE_PAYMENTS"):
            if self.node_id in self.manager.fail_on_write:
                raise RuntimeError(f"Simulated target insert failure on {self.node_id}")
            pid = int(params[0])
            self.pending_ops.append(
                (
                    "INSERT",
                    pid,
                    params[1],
                    int(params[2]),
                    Decimal(str(params[3])),
                    params[4],
                )
            )

    def fetchone(self):
        return self._result

    def close(self):
        pass


class FakeRepConn:
    def __init__(self, manager, node_id: str):
        self.manager = manager
        self.node_id = node_id
        self.in_transaction = False
        self._pending_ops = []

    def start_transaction(self):
        self.in_transaction = True
        self.manager.events.append((self.node_id, "BEGIN", ""))

    def cursor(self, dictionary: bool = False):
        return FakeRepCursor(self.manager, self.node_id, self._pending_ops)

    def commit(self):
        node_rows = self.manager.store[self.node_id]
        for op in self._pending_ops:
            if op[0] == "UPDATE":
                _, pid, name, amt = op
                if pid in node_rows:
                    node_rows[pid]["customer_name"] = name
                    node_rows[pid]["amount"] = amt
            elif op[0] == "DELETE":
                _, pid = op
                node_rows.pop(pid, None)
            elif op[0] == "INSERT":
                _, pid, name, store_id, amt, dt = op
                node_rows[pid] = {
                    "payment_id": pid,
                    "customer_name": name,
                    "store_id": store_id,
                    "amount": amt,
                    "payment_date": dt,
                }
        self._pending_ops.clear()
        self.in_transaction = False
        self.manager.events.append((self.node_id, "COMMIT", ""))

    def rollback(self):
        self._pending_ops.clear()
        self.in_transaction = False
        self.manager.events.append((self.node_id, "ROLLBACK", ""))

    def close(self):
        pass


class FakeRepConnManager:
    def __init__(self):
        self.events = []
        self.offline_nodes = set()
        self.fail_on_write = set()
        self.store = {
            "node1": {
                1: {
                    "payment_id": 1,
                    "customer_name": "INITIAL",
                    "store_id": 1,
                    "amount": Decimal("5.00"),
                    "payment_date": datetime(2026, 1, 1, 10, 0, 0),
                },
            },
            "node2": {
                1: {
                    "payment_id": 1,
                    "customer_name": "INITIAL",
                    "store_id": 1,
                    "amount": Decimal("5.00"),
                    "payment_date": datetime(2026, 1, 1, 10, 0, 0),
                },
            },
            "node3": {},
        }

    def get_connection(self, node_id: str, isolation_level: str | None = None):
        if node_id in self.offline_nodes:
            raise ConnectionError(f"{node_id} unreachable")
        return FakeRepConn(self, node_id)


class SpyRecovery(RecoveryHook):
    def __init__(self):
        self.failures = []

    def on_write_failure(self, node_id, operation, payload, error):
        self.failures.append((node_id, operation, payload, str(error)))


def test_replicator_uses_router_and_locks_target_row():
    cm = FakeRepConnManager()
    rep = Replicator(cm, ShardRouter())

    change = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="UPDATE",
        source_node="node1",
        new_values={"customer_name": "REPLICATED", "amount": 12.34},
        change_id="chg-001",
        timestamp=100.0,
    )

    results = rep.replicate_change(change)
    assert len(results) == 1
    assert results[0].target_node == "node2"
    assert results[0].success is True
    assert results[0].skipped is False
    assert cm.store["node2"][1]["customer_name"] == "REPLICATED"
    assert cm.store["node2"][1]["amount"] == Decimal("12.34")
    assert ("node2", "BEGIN", "") in cm.events
    assert any(
        n == "node2" and kind == "EXEC" and "FOR UPDATE" in sql
        for n, kind, sql in cm.events
    )
    assert ("node2", "COMMIT", "") in cm.events


def test_idempotency_duplicate_change_id_is_skipped():
    cm = FakeRepConnManager()
    rep = Replicator(cm, ShardRouter())

    change = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="UPDATE",
        source_node="node1",
        new_values={"customer_name": "ONCE", "amount": 8.00},
        change_id="dup-123",
        timestamp=200.0,
    )

    r1 = rep.apply_to_node("node2", change)
    assert r1.success is True and r1.skipped is False
    events_after_first = len(cm.events)

    # Re-applying the exact same change must skip DB work and keep the same result
    r2 = rep.apply_to_node("node2", change)
    assert r2.success is True
    assert r2.skipped is True
    assert r2.reason == "duplicate_change_id"
    assert len(cm.events) == events_after_first
    assert cm.store["node2"][1]["customer_name"] == "ONCE"


def test_idempotency_stale_timestamp_does_not_overwrite_newer_change():
    cm = FakeRepConnManager()
    rep = Replicator(cm, ShardRouter())

    newer = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="UPDATE",
        source_node="node1",
        new_values={"customer_name": "NEWER", "amount": 20.00},
        change_id="chg-new",
        timestamp=500.0,
    )
    older = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="UPDATE",
        source_node="node1",
        new_values={"customer_name": "STALE", "amount": 1.00},
        change_id="chg-old",
        timestamp=400.0,
    )

    assert rep.apply_to_node("node2", newer).success is True
    res_old = rep.apply_to_node("node2", older)
    assert res_old.success is True
    assert res_old.skipped is True
    assert res_old.reason == "conflict_lww:older_timestamp"
    assert cm.store["node2"][1]["customer_name"] == "NEWER"
    assert cm.store["node2"][1]["amount"] == Decimal("20.00")


def test_offline_target_does_not_crash_and_succeeds_on_recovery_replay():
    cm = FakeRepConnManager()
    cm.offline_nodes.add("node2")
    recovery = SpyRecovery()
    rep = Replicator(cm, ShardRouter(), recovery_hook=recovery)

    change = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="UPDATE",
        source_node="node1",
        new_values={"customer_name": "AFTER RECOVERY", "amount": 33.33},
        change_id="chg-recover",
        timestamp=600.0,
    )

    # First attempt while node2 is down: returns failure cleanly without crashing
    r_fail = rep.apply_to_node("node2", change)
    assert r_fail.success is False
    assert "unreachable" in (r_fail.error or "")
    assert len(recovery.failures) == 1
    assert cm.store["node2"][1]["customer_name"] == "INITIAL"

    # Node2 recovers -> replaying the exact same change succeeds
    cm.offline_nodes.remove("node2")
    r_ok = rep.apply_to_node("node2", change)
    assert r_ok.success is True
    assert r_ok.skipped is False
    assert cm.store["node2"][1]["customer_name"] == "AFTER RECOVERY"


def test_delete_and_insert_replication_are_idempotent_and_rollback_on_error():
    cm = FakeRepConnManager()
    rep = Replicator(cm, ShardRouter())

    # DELETE row 1 on node2
    del_change = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="DELETE",
        source_node="node1",
        change_id="chg-del-1",
        timestamp=700.0,
    )
    assert rep.apply_to_node("node2", del_change).success is True
    assert 1 not in cm.store["node2"]

    # Second DELETE with a different change_id on an already-deleted row still succeeds
    del_again = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="DELETE",
        source_node="node1",
        change_id="chg-del-2",
        timestamp=701.0,
    )
    assert rep.apply_to_node("node2", del_again).success is True

    # INSERT with ON DUPLICATE KEY UPDATE
    ins_change = ReplicationChange(
        table="store_payments",
        row_key=99,
        store_id=2,
        operation="INSERT",
        source_node="node1",
        new_values={
            "customer_name": "INSERTED",
            "amount": 19.99,
            "payment_date": "2026-12-04 02:30:00",
        },
        change_id="chg-ins-1",
        timestamp=800.0,
    )
    results = rep.replicate_change(ins_change)
    assert results[0].target_node == "node3"
    assert results[0].success is True
    assert cm.store["node3"][99]["customer_name"] == "INSERTED"

    # Target SQL failure rolls back cleanly
    cm.fail_on_write.add("node3")
    fail_upd = ReplicationChange(
        table="store_payments",
        row_key=99,
        store_id=2,
        operation="UPDATE",
        source_node="node1",
        new_values={"customer_name": "BROKEN", "amount": 1.00},
        change_id="chg-fail",
        timestamp=900.0,
    )
    r_err = rep.apply_to_node("node3", fail_upd)
    assert r_err.success is False
    assert ("node3", "ROLLBACK", "") in cm.events
    assert cm.store["node3"][99]["customer_name"] == "INSERTED"
