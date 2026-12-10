from datetime import datetime
from pathlib import Path
import sys
import threading

import pytest

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services.anomaly_demo import ConcurrencyAnomalyDemo
from services.hooks import ConfigurableReplicationHook


class FakeIsolationCursor:
    def __init__(self, conn, dictionary: bool = False):
        self.conn = conn
        self.dictionary = dictionary
        self.lastrowid = 0
        self._rows = []

    def execute(self, sql: str, params=()):
        q = " ".join(sql.strip().split()).upper()
        db = self.conn.db

        with db.lock:
            if q.startswith("SELECT PAYMENT_ID FROM STORE_PAYMENTS WHERE STORE_ID = %S"):
                store_id = int(params[0])
                matches = sorted(
                    pid for pid, row in db.committed.items() if row["store_id"] == store_id
                )
                self._rows = [(matches[0],)] if matches else []
                return

            if q.startswith("SELECT PAYMENT_ID, CUSTOMER_NAME, STORE_ID, AMOUNT FROM STORE_PAYMENTS WHERE PAYMENT_ID = %S"):
                pid = int(params[0])
                view = self.conn._visible_table()
                row = view.get(pid)
                self._rows = [dict(row)] if row is not None else []
                return

            if q.startswith("SELECT COUNT(*) FROM STORE_PAYMENTS WHERE CUSTOMER_NAME LIKE %S"):
                prefix = str(params[0]).replace("%", "")
                view = self.conn._visible_table()
                count = sum(
                    1 for row in view.values() if row["customer_name"].startswith(prefix)
                )
                self._rows = [(count,)]
                return

            if q.startswith("UPDATE STORE_PAYMENTS SET CUSTOMER_NAME = %S, AMOUNT = %S WHERE PAYMENT_ID = %S"):
                name, amount, pid = str(params[0]), float(params[1]), int(params[2])
                self.conn.pending_updates[pid] = {
                    **db.committed[pid],
                    "customer_name": name,
                    "amount": amount,
                }
                db.uncommitted[pid] = dict(self.conn.pending_updates[pid])
                self._rows = []
                return

            if q.startswith("INSERT INTO STORE_PAYMENTS"):
                name, store_id, amount, pdate = (
                    str(params[0]),
                    int(params[1]),
                    float(params[2]),
                    params[3],
                )
                db.next_id += 1
                pid = db.next_id
                self.lastrowid = pid
                row = {
                    "payment_id": pid,
                    "customer_name": name,
                    "store_id": store_id,
                    "amount": amount,
                    "payment_date": pdate,
                }
                self.conn.pending_inserts[pid] = row
                db.uncommitted[pid] = dict(row)
                self._rows = []
                return

            if q.startswith("DELETE FROM STORE_PAYMENTS WHERE CUSTOMER_NAME LIKE %S"):
                prefix = str(params[0]).replace("%", "")
                for pid in list(db.committed.keys()):
                    if db.committed[pid]["customer_name"].startswith(prefix):
                        del db.committed[pid]
                for pid in list(db.uncommitted.keys()):
                    if db.uncommitted[pid]["customer_name"].startswith(prefix):
                        del db.uncommitted[pid]
                self._rows = []
                return

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def close(self):
        pass


class FakeIsolationConn:
    def __init__(self, db, isolation_level: str):
        self.db = db
        self.isolation_level = isolation_level
        self.in_transaction = False
        self.snapshot = None
        self.pending_updates = {}
        self.pending_inserts = {}

    def start_transaction(self):
        self.in_transaction = True

    def _visible_table(self) -> dict[int, dict]:
        if self.isolation_level == "READ UNCOMMITTED":
            merged = {k: dict(v) for k, v in self.db.committed.items()}
            for k, v in self.db.uncommitted.items():
                merged[k] = dict(v)
            return merged
        if self.isolation_level == "READ COMMITTED":
            return {k: dict(v) for k, v in self.db.committed.items()}
        # REPEATABLE READ / SERIALIZABLE snapshot on first read
        if self.snapshot is None:
            self.snapshot = {k: dict(v) for k, v in self.db.committed.items()}
        return self.snapshot

    def cursor(self, dictionary: bool = False):
        return FakeIsolationCursor(self, dictionary=dictionary)

    def commit(self):
        with self.db.lock:
            for pid, row in self.pending_updates.items():
                self.db.committed[pid] = dict(row)
                self.db.uncommitted.pop(pid, None)
            for pid, row in self.pending_inserts.items():
                self.db.committed[pid] = dict(row)
                self.db.uncommitted.pop(pid, None)
            self.pending_updates.clear()
            self.pending_inserts.clear()
            self.snapshot = None
            self.in_transaction = False

    def rollback(self):
        with self.db.lock:
            for pid in list(self.pending_updates.keys()):
                self.db.uncommitted.pop(pid, None)
            for pid in list(self.pending_inserts.keys()):
                self.db.uncommitted.pop(pid, None)
            self.pending_updates.clear()
            self.pending_inserts.clear()
            self.snapshot = None
            self.in_transaction = False

    def close(self):
        pass


class FakeIsolationDB:
    def __init__(self):
        self.lock = threading.Lock()
        self.next_id = 100
        self.committed = {
            1: {
                "payment_id": 1,
                "customer_name": "MARY SMITH",
                "store_id": 1,
                "amount": 2.99,
                "payment_date": datetime(2026, 1, 1, 12, 0, 0),
            }
        }
        self.uncommitted = {}

    def get_connection(self, node_id: str, isolation_level: str | None = None):
        return FakeIsolationConn(self, (isolation_level or "REPEATABLE READ").upper())


def test_dirty_read_demo_occurs_in_read_uncommitted_and_prevented_in_repeatable_read():
    db = FakeIsolationDB()
    hook = ConfigurableReplicationHook("READ UNCOMMITTED")
    demo = ConcurrencyAnomalyDemo(db, "node1", hook)

    res_dirty = demo.run_dirty_read(isolation_level="READ UNCOMMITTED", hold_ms=120)
    assert res_dirty["anomaly_occurred"] is True
    assert res_dirty["verdict"] == "ANOMALY OCCURRED"
    assert db.committed[1]["customer_name"] == "MARY SMITH"

    res_clean = demo.run_dirty_read(isolation_level="REPEATABLE READ", hold_ms=120)
    assert res_clean["anomaly_occurred"] is False
    assert res_clean["verdict"] == "PREVENTED"
    assert db.committed[1]["customer_name"] == "MARY SMITH"


def test_non_repeatable_read_demo_occurs_in_read_committed_and_prevented_in_repeatable_read():
    db = FakeIsolationDB()
    hook = ConfigurableReplicationHook("READ COMMITTED")
    demo = ConcurrencyAnomalyDemo(db, "node1", hook)

    res_rc = demo.run_non_repeatable_read(isolation_level="READ COMMITTED", wait_ms=200)
    assert res_rc["anomaly_occurred"] is True
    assert res_rc["read1"]["customer_name"] == "MARY SMITH"
    assert res_rc["read2"]["customer_name"] == "MODIFIED_BY_TX_B"
    # Restored in finally
    assert db.committed[1]["customer_name"] == "MARY SMITH"

    res_rr = demo.run_non_repeatable_read(isolation_level="REPEATABLE READ", wait_ms=200)
    assert res_rr["anomaly_occurred"] is False
    assert res_rr["read1"]["customer_name"] == "MARY SMITH"
    assert res_rr["read2"]["customer_name"] == "MARY SMITH"
    assert db.committed[1]["customer_name"] == "MARY SMITH"


def test_phantom_read_demo_occurs_in_read_committed_and_prevented_in_repeatable_read():
    db = FakeIsolationDB()
    hook = ConfigurableReplicationHook("READ COMMITTED")
    demo = ConcurrencyAnomalyDemo(db, "node1", hook)

    res_rc = demo.run_phantom_read(isolation_level="READ COMMITTED", wait_ms=200)
    assert res_rc["anomaly_occurred"] is True
    assert res_rc["count1"] == 0
    assert res_rc["count2"] == 1
    # Cleaned up in finally
    assert all(
        not r["customer_name"].startswith("PHANTOM_DEMO_")
        for r in db.committed.values()
    )

    res_rr = demo.run_phantom_read(isolation_level="REPEATABLE READ", wait_ms=200)
    assert res_rr["anomaly_occurred"] is False
    assert res_rr["count1"] == 0
    assert res_rr["count2"] == 0


def test_invalid_demo_type_raises():
    db = FakeIsolationDB()
    hook = ConfigurableReplicationHook("REPEATABLE READ")
    demo = ConcurrencyAnomalyDemo(db, "node1", hook)
    with pytest.raises(ValueError):
        demo.run("invalid_demo")
