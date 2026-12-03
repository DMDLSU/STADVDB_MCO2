from datetime import datetime
from decimal import Decimal
from pathlib import Path
import sys

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services.replication_log import ReplicationLogStore
from services.replicator import Replicator
from services.write_path import WritePath
from sharding.router import ShardRouter


class LogAwareCursor:
    def __init__(self, manager, node_id: str, dictionary: bool = False):
        self.manager = manager
        self.node_id = node_id
        self.dictionary = dictionary
        self._one = None
        self._many = []
        self.lastrowid = None

    def execute(self, sql: str, params=None):
        sql_s = sql.strip()
        sql_u = sql_s.upper()
        self.manager.events.append((self.node_id, sql_u.split()[0], sql_s))

        if sql_u.startswith("CREATE TABLE IF NOT EXISTS REPLICATION_LOG"):
            self.manager.log_tables.add(self.node_id)
            return

        if "INTO REPLICATION_LOG" in sql_u:
            log_id = self.manager.next_log_id
            self.manager.next_log_id += 1
            self.lastrowid = log_id
            now = datetime(2026, 12, 4, 2, 55, 0)
            self.manager.logs[self.node_id][log_id] = {
                "log_id": log_id,
                "change_id": params[0],
                "source_node": params[1],
                "target_node": params[2],
                "table_name": params[3],
                "row_key": int(params[4]),
                "store_id": int(params[5]),
                "operation": params[6],
                "new_values": params[7],
                "version_ts": float(params[8]),
                "status": "pending",
                "attempt_count": 1,
                "last_error": None,
                "created_at": now,
                "updated_at": now,
            }
            return

        if sql_u.startswith("UPDATE REPLICATION_LOG"):
            if "ATTEMPT_COUNT = ATTEMPT_COUNT + 1" in sql_u:
                log_id = int(params[0])
                entry = self.manager.logs[self.node_id][log_id]
                entry["status"] = "pending"
                entry["attempt_count"] += 1
            elif "SET STATUS = 'SUCCESS'" in sql_u:
                log_id = int(params[0])
                entry = self.manager.logs[self.node_id][log_id]
                entry["status"] = "success"
                entry["last_error"] = None
            elif "SET STATUS = 'FAILED'" in sql_u:
                err, log_id = params[0], int(params[1])
                entry = self.manager.logs[self.node_id][log_id]
                entry["status"] = "failed"
                entry["last_error"] = err
            return

        if "FROM REPLICATION_LOG" in sql_u:
            rows = list(self.manager.logs[self.node_id].values())
            if "WHERE TARGET_NODE = %S" in sql_u:
                target = params[0]
                rows = [
                    r
                    for r in rows
                    if r["target_node"] == target and r["status"] in ("pending", "failed")
                ]
                rows.sort(key=lambda r: (r["version_ts"], r["log_id"]))
            elif "WHERE STATUS IN ('PENDING', 'FAILED')" in sql_u:
                rows = [r for r in rows if r["status"] in ("pending", "failed")]
                rows.sort(key=lambda r: (r["version_ts"], r["log_id"]))
            else:
                rows.sort(key=lambda r: r["log_id"], reverse=True)
                if params:
                    rows = rows[: int(params[0])]
            self._many = [dict(r) for r in rows]
            return

        # store_payments operations
        node_rows = self.manager.store[self.node_id]
        if sql_u.startswith("SELECT PAYMENT_ID"):
            pid = int(params[0])
            row = node_rows.get(pid)
            self._one = dict(row) if row is not None else None
        elif sql_u.startswith("INSERT INTO STORE_PAYMENTS (CUSTOMER_NAME"):
            pid = self.manager.next_payment_id
            self.manager.next_payment_id += 3
            self.lastrowid = pid
            node_rows[pid] = {
                "payment_id": pid,
                "customer_name": params[0],
                "store_id": int(params[1]),
                "amount": Decimal(str(params[2])),
                "payment_date": params[3],
            }
        elif sql_u.startswith("INSERT INTO STORE_PAYMENTS (PAYMENT_ID"):
            pid = int(params[0])
            node_rows[pid] = {
                "payment_id": pid,
                "customer_name": params[1],
                "store_id": int(params[2]),
                "amount": Decimal(str(params[3])),
                "payment_date": params[4],
            }
        elif sql_u.startswith("UPDATE STORE_PAYMENTS"):
            pid = int(params[2])
            if pid in node_rows:
                node_rows[pid]["customer_name"] = params[0]
                node_rows[pid]["amount"] = Decimal(str(params[1]))
        elif sql_u.startswith("DELETE FROM STORE_PAYMENTS"):
            pid = int(params[0])
            node_rows.pop(pid, None)

    def fetchone(self):
        return self._one

    def fetchall(self):
        return self._many

    def close(self):
        pass


class LogAwareConn:
    def __init__(self, manager, node_id: str):
        self.manager = manager
        self.node_id = node_id
        self.in_transaction = False

    def start_transaction(self):
        self.in_transaction = True

    def cursor(self, dictionary: bool = False):
        return LogAwareCursor(self.manager, self.node_id, dictionary=dictionary)

    def commit(self):
        self.in_transaction = False

    def rollback(self):
        self.in_transaction = False

    def close(self):
        pass


class LogAwareConnManager:
    def __init__(self):
        self.events = []
        self.offline_nodes = set()
        self.log_tables = set()
        self.next_log_id = 1
        self.next_payment_id = 16051
        self.logs = {"node1": {}, "node2": {}, "node3": {}}
        self.store = {
            "node1": {
                1: {
                    "payment_id": 1,
                    "customer_name": "ALICE",
                    "store_id": 1,
                    "amount": Decimal("5.00"),
                    "payment_date": datetime(2026, 1, 1, 10, 0, 0),
                },
            },
            "node2": {
                1: {
                    "payment_id": 1,
                    "customer_name": "ALICE",
                    "store_id": 1,
                    "amount": Decimal("5.00"),
                    "payment_date": datetime(2026, 1, 1, 10, 0, 0),
                },
            },
            "node3": {},
        }

    def get_connection(self, node_id: str, isolation_level: str | None = None):
        if node_id in self.offline_nodes:
            raise ConnectionError(f"{node_id} is offline")
        return LogAwareConn(self, node_id)


def test_replication_log_records_pending_then_success_for_insert():
    cm = LogAwareConnManager()
    log_store = ReplicationLogStore(cm)
    rep = Replicator(cm, ShardRouter(), replication_log=log_store)
    wp = WritePath(cm, ShardRouter(), current_node="node1", replicator=rep)

    res = wp.execute_insert(
        customer_name="NEW CUSTOMER",
        store_id=2,
        amount=Decimal("14.99"),
        payment_date=datetime(2026, 12, 4, 2, 55, 0),
    )

    pid = res["payment"]["payment_id"]
    assert res["primary_node"] == "node1"
    assert res["written_nodes"] == ["node1", "node3"]
    assert pid in cm.store["node1"]
    assert pid in cm.store["node3"]

    entries = log_store.list_entries("node1")
    assert len(entries) == 1
    assert entries[0]["source_node"] == "node1"
    assert entries[0]["target_node"] == "node3"
    assert entries[0]["row_key"] == pid
    assert entries[0]["operation"] == "INSERT"
    assert entries[0]["status"] == "success"
    assert entries[0]["attempt_count"] == 1
    assert entries[0]["new_values"]["customer_name"] == "NEW CUSTOMER"


def test_replication_log_tracks_failed_write_and_member3_recovery_replay():
    cm = LogAwareConnManager()
    cm.offline_nodes.add("node1")  # Central node is down!
    log_store = ReplicationLogStore(cm)
    rep = Replicator(cm, ShardRouter(), replication_log=log_store)
    wp = WritePath(cm, ShardRouter(), current_node="node2", replicator=rep)

    # Node 2 commits locally and logs failed replication to node1 in node2's replication_log
    res = wp.execute_update(1, store_id=1, customer_name="EDITED WHILE CENTRAL DOWN", amount=Decimal("22.50"))
    assert res["written_nodes"] == ["node2"]
    assert res["failed_nodes"] == ["node1"]

    incomplete = log_store.get_incomplete_entries("node2", target_node="node1")
    assert len(incomplete) == 1
    entry = incomplete[0]
    assert entry["status"] == "failed"
    assert entry["attempt_count"] == 1
    assert "node1 is offline" in (entry["last_error"] or "")

    # Central node recovers -> Member 3 replays incomplete entries from node2's log
    cm.offline_nodes.remove("node1")
    change = Replicator.change_from_log_entry(entry)
    replay_res = rep.apply_to_node(entry["target_node"], change, log_id=entry["log_id"])

    assert replay_res.success is True
    assert cm.store["node1"][1]["customer_name"] == "EDITED WHILE CENTRAL DOWN"
    assert cm.store["node1"][1]["amount"] == Decimal("22.50")

    # Log entry is now marked success with attempt_count = 2 and no incomplete entries remain
    assert log_store.get_incomplete_entries("node2", target_node="node1") == []
    latest = log_store.list_entries("node2")[0]
    assert latest["status"] == "success"
    assert latest["attempt_count"] == 2
    assert latest["last_error"] is None
