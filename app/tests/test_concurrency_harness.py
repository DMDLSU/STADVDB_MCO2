from datetime import datetime
from decimal import Decimal
from pathlib import Path
import sys
from threading import Lock
import time

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from scripts.simulate_concurrency import ConcurrencyHarness
from services.replicator import ReplicationChange, Replicator
from sharding.router import ShardRouter


class ThreadSafeCursor:
    def __init__(self, manager, node_id: str, pending_ops: list):
        self.manager = manager
        self.node_id = node_id
        self.pending_ops = pending_ops
        self._one = None
        self.lastrowid = None

    def execute(self, sql: str, params=None):
        sql_u = sql.strip().upper()
        with self.manager.lock:
            node_rows = self.manager.store[self.node_id]
            if sql_u.startswith("SELECT COUNT(*)"):
                self._one = (len(node_rows),)
            elif sql_u.startswith("SELECT PAYMENT_ID"):
                pid = int(params[0])
                row = node_rows.get(pid)
                self._one = dict(row) if row is not None else None
            elif sql_u.startswith("INSERT INTO STORE_PAYMENTS (CUSTOMER_NAME"):
                pid = self.manager.next_id
                self.manager.next_id += 3
                self.lastrowid = pid
                self.pending_ops.append(
                    ("INSERT", pid, params[0], int(params[1]), Decimal(str(params[2])), params[3])
                )
            elif sql_u.startswith("INSERT INTO STORE_PAYMENTS (PAYMENT_ID"):
                pid = int(params[0])
                self.pending_ops.append(
                    ("INSERT", pid, params[1], int(params[2]), Decimal(str(params[3])), params[4])
                )
            elif sql_u.startswith("UPDATE STORE_PAYMENTS"):
                pid = int(params[2])
                self.pending_ops.append(("UPDATE", pid, params[0], Decimal(str(params[1]))))
            elif sql_u.startswith("DELETE FROM STORE_PAYMENTS"):
                pid = int(params[0])
                self.pending_ops.append(("DELETE", pid))

    def fetchone(self):
        return self._one

    def close(self):
        pass


class ThreadSafeConn:
    def __init__(self, manager, node_id: str):
        self.manager = manager
        self.node_id = node_id
        self.in_transaction = False
        self._pending_ops = []

    def start_transaction(self):
        self.in_transaction = True

    def cursor(self, dictionary: bool = False):
        return ThreadSafeCursor(self.manager, self.node_id, self._pending_ops)

    def commit(self):
        with self.manager.lock:
            node_rows = self.manager.store[self.node_id]
            for op in self._pending_ops:
                if op[0] == "INSERT":
                    _, pid, name, store_id, amt, dt = op
                    node_rows[pid] = {
                        "payment_id": pid,
                        "customer_name": name,
                        "store_id": store_id,
                        "amount": amt,
                        "payment_date": dt,
                    }
                elif op[0] == "UPDATE":
                    _, pid, name, amt = op
                    if pid in node_rows:
                        node_rows[pid]["customer_name"] = name
                        node_rows[pid]["amount"] = amt
                elif op[0] == "DELETE":
                    _, pid = op
                    node_rows.pop(pid, None)
            self._pending_ops.clear()
            self.in_transaction = False

    def rollback(self):
        self._pending_ops.clear()
        self.in_transaction = False

    def close(self):
        pass


class ThreadSafeConnManager:
    def __init__(self):
        self.lock = Lock()
        self.next_id = 16051
        self.store = {
            "node1": {
                1: {
                    "payment_id": 1,
                    "customer_name": "MARY SMITH",
                    "store_id": 1,
                    "amount": Decimal("4.99"),
                    "payment_date": datetime(2026, 1, 1, 10, 0, 0),
                },
                2: {
                    "payment_id": 2,
                    "customer_name": "PATRICIA JOHNSON",
                    "store_id": 2,
                    "amount": Decimal("6.99"),
                    "payment_date": datetime(2026, 1, 1, 11, 0, 0),
                },
            },
            "node2": {
                1: {
                    "payment_id": 1,
                    "customer_name": "MARY SMITH",
                    "store_id": 1,
                    "amount": Decimal("4.99"),
                    "payment_date": datetime(2026, 1, 1, 10, 0, 0),
                },
            },
            "node3": {
                2: {
                    "payment_id": 2,
                    "customer_name": "PATRICIA JOHNSON",
                    "store_id": 2,
                    "amount": Decimal("6.99"),
                    "payment_date": datetime(2026, 1, 1, 11, 0, 0),
                },
            },
        }

    def get_connection(self, node_id: str, isolation_level: str | None = None):
        return ThreadSafeConn(self, node_id)


def test_harness_cases_1_2_3a_3b_pass_and_restore_clean_state():
    cm = ThreadSafeConnManager()
    harness = ConcurrencyHarness(cm, ShardRouter())

    # Case 1: concurrent reads
    r1 = harness.run_case_1(payment_id=1, store_id=1, isolation_level="REPEATABLE READ")
    assert r1["passed"] is True
    assert r1["all_readers_equal"] is True
    assert r1["consistency"]["agreed"] is True

    # Case 2: 1 writer (with hold_ms) + readers before & after commit
    t0 = time.perf_counter()
    r2 = harness.run_case_2(payment_id=1, store_id=1, isolation_level="READ COMMITTED", hold_ms=80)
    elapsed_ms = (time.perf_counter() - t0) * 1000
    assert elapsed_ms >= 70
    assert r2["passed"] is True
    assert r2["consistency"]["agreed"] is True
    # Original row restored cleanly after Case 2
    assert cm.store["node1"][1]["customer_name"] == "MARY SMITH"
    assert cm.store["node2"][1]["customer_name"] == "MARY SMITH"

    # Case 3a: concurrent updates from node1 and node2
    r3a = harness.run_case_3a(
        payment_id=1, store_id=1, isolation_level="REPEATABLE READ", hold_ms=30, rep_delay_ms=100
    )
    assert r3a["passed"] is True
    assert r3a["consistency"]["agreed"] is True
    assert len(r3a["conflicts_logged"]) >= 1
    # Restored cleanly
    assert cm.store["node1"][1]["customer_name"] == "MARY SMITH"

    # Case 3b: concurrent update + delete on temp row
    r3b = harness.run_case_3b(
        store_id=1, isolation_level="SERIALIZABLE", hold_ms=30, rep_delay_ms=100
    )
    assert r3b["passed"] is True
    assert r3b["consistency"]["agreed"] is True
    # Temp row cleaned up so counts match original
    assert harness.fetch_counts_direct() == {"node1": 2, "node2": 1, "node3": 1}


def test_replicator_update_upserts_when_winning_over_earlier_delete():
    cm = ThreadSafeConnManager()
    rep = Replicator(cm, ShardRouter())

    # Delete row 1 on node2 at t=100
    del_chg = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="DELETE",
        source_node="node1",
        change_id="del-100",
        timestamp=100.0,
    )
    assert rep.apply_to_node("node2", del_chg).success is True
    assert 1 not in cm.store["node2"]

    # Newer UPDATE at t=200 arrives on node2 -> must upsert row back so nodes converge
    upd_chg = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="UPDATE",
        source_node="node1",
        new_values={
            "customer_name": "REVIVED WINNER",
            "amount": 42.00,
            "payment_date": "2026-01-01 10:00:00",
        },
        change_id="upd-200",
        timestamp=200.0,
    )
    assert rep.apply_to_node("node2", upd_chg).success is True
    assert 1 in cm.store["node2"]
    assert cm.store["node2"][1]["customer_name"] == "REVIVED WINNER"
    assert cm.store["node2"][1]["amount"] == Decimal("42.00")
