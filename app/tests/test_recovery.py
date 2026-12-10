from datetime import datetime
from decimal import Decimal
import json
from pathlib import Path
import sys

import pytest

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from scripts.simulate_recovery import RecoverySimulationHarness
from services.conflict_resolver import LastWriterWinsResolver
from services.hooks import ConfigurableReplicationHook
from services.payment_service import PaymentService
from services.recovery_service import RecoveryService, SimulatedFailureRecoveryHook
from services.replication_log import ReplicationLogStore
from services.replicator import ReplicationChange, Replicator
from services.tx_event_log import TxEventLogger
from services.write_path import WritePath
from sharding.router import ShardRouter


class InMemoryClusterCursor:
    def __init__(self, conn):
        self.conn = conn
        self.lastrowid = 0
        self._rows = []

    def execute(self, sql: str, params=()):
        q = " ".join(sql.strip().split())
        q_upper = q.upper()
        node = self.conn.node_id
        cm = self.conn.cm

        if q_upper == "SELECT 1":
            self._rows = [(1,)]
            return

        if q_upper.startswith("CREATE TABLE IF NOT EXISTS REPLICATION_LOG"):
            self._rows = []
            return

        # --- replication_log queries ---
        if "FROM REPLICATION_LOG" in q_upper or "INTO REPLICATION_LOG" in q_upper or "UPDATE REPLICATION_LOG" in q_upper:
            logs = cm.logs[node]
            if q_upper.startswith("INSERT INTO REPLICATION_LOG"):
                change_id, source_node, target_node, table_name, row_key, store_id, op, new_vals, version_ts = params
                cm.log_seq[node] += 1
                lid = cm.log_seq[node]
                self.lastrowid = lid
                now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S.000")
                logs[lid] = {
                    "log_id": lid,
                    "change_id": change_id,
                    "source_node": source_node,
                    "target_node": target_node,
                    "table_name": table_name,
                    "row_key": int(row_key),
                    "store_id": int(store_id),
                    "operation": op,
                    "new_values": new_vals,
                    "version_ts": float(version_ts),
                    "status": "pending",
                    "attempt_count": 1,
                    "last_error": None,
                    "created_at": now_str,
                    "updated_at": now_str,
                }
                self._rows = []
                return

            if q_upper.startswith("UPDATE REPLICATION_LOG SET STATUS = 'PENDING'"):
                lid = int(params[0])
                logs[lid]["status"] = "pending"
                logs[lid]["attempt_count"] += 1
                self._rows = []
                return

            if q_upper.startswith("UPDATE REPLICATION_LOG SET STATUS = 'SUCCESS'"):
                lid = int(params[0])
                logs[lid]["status"] = "success"
                logs[lid]["last_error"] = None
                self._rows = []
                return

            if q_upper.startswith("UPDATE REPLICATION_LOG SET STATUS = 'FAILED'"):
                err, lid = params
                logs[int(lid)]["status"] = "failed"
                logs[int(lid)]["last_error"] = err
                self._rows = []
                return

            if q_upper.startswith("SELECT") and "FROM REPLICATION_LOG" in q_upper:
                rows = list(logs.values())
                if "WHERE TARGET_NODE = %S AND STATUS IN ('PENDING', 'FAILED')" in q_upper:
                    target = params[0]
                    rows = [
                        dict(r)
                        for r in rows
                        if r["target_node"] == target and r["status"] in ("pending", "failed")
                    ]
                    rows.sort(key=lambda r: (r["version_ts"], r["log_id"]))
                elif "WHERE STATUS IN ('PENDING', 'FAILED')" in q_upper:
                    rows = [dict(r) for r in rows if r["status"] in ("pending", "failed")]
                    rows.sort(key=lambda r: (r["version_ts"], r["log_id"]))
                else:
                    limit = int(params[0]) if params else 100
                    rows = [dict(r) for r in rows]
                    rows.sort(key=lambda r: r["log_id"], reverse=True)
                    rows = rows[:limit]
                self._rows = rows
                return

        # --- store_payments queries ---
        if q_upper.startswith("SELECT COUNT(*) FROM STORE_PAYMENTS"):
            self._rows = [(len(self.conn.view_store()),)]
            return

        if q_upper.startswith("SELECT PAYMENT_ID FROM STORE_PAYMENTS WHERE STORE_ID = %S"):
            sid = int(params[0])
            pids = sorted(
                pid
                for pid, row in self.conn.view_store().items()
                if int(row["store_id"]) == sid
            )
            self._rows = [(pids[0],)] if pids else []
            return

        if q_upper.startswith("SELECT PAYMENT_ID, CUSTOMER_NAME, STORE_ID, AMOUNT, PAYMENT_DATE FROM STORE_PAYMENTS WHERE PAYMENT_ID = %S"):
            pid = int(params[0])
            row = self.conn.view_store().get(pid)
            self._rows = [dict(row)] if row is not None else []
            return

        if q_upper.startswith("INSERT INTO STORE_PAYMENTS (CUSTOMER_NAME, STORE_ID, AMOUNT, PAYMENT_DATE)"):
            name, sid, amt, dt = params
            pid = cm.next_auto_id(node)
            self.lastrowid = pid
            self.conn.stage_upsert(
                pid,
                {
                    "payment_id": pid,
                    "customer_name": name,
                    "store_id": int(sid),
                    "amount": Decimal(str(amt)),
                    "payment_date": dt.strftime("%Y-%m-%d %H:%M:%S") if isinstance(dt, datetime) else str(dt),
                },
            )
            self._rows = []
            return

        if q_upper.startswith("INSERT INTO STORE_PAYMENTS (PAYMENT_ID, CUSTOMER_NAME, STORE_ID, AMOUNT, PAYMENT_DATE)"):
            pid, name, sid, amt, dt = params
            self.conn.stage_upsert(
                int(pid),
                {
                    "payment_id": int(pid),
                    "customer_name": name,
                    "store_id": int(sid),
                    "amount": Decimal(str(amt)),
                    "payment_date": dt.strftime("%Y-%m-%d %H:%M:%S") if isinstance(dt, datetime) else str(dt),
                },
            )
            self._rows = []
            return

        if q_upper.startswith("UPDATE STORE_PAYMENTS SET CUSTOMER_NAME = %S, AMOUNT = %S WHERE PAYMENT_ID = %S"):
            name, amt, pid = params
            existing = self.conn.view_store().get(int(pid))
            if existing is not None:
                updated = dict(existing)
                updated["customer_name"] = name
                updated["amount"] = Decimal(str(amt))
                self.conn.stage_upsert(int(pid), updated)
            self._rows = []
            return

        if q_upper.startswith("DELETE FROM STORE_PAYMENTS WHERE PAYMENT_ID = %S"):
            self.conn.stage_delete(int(params[0]))
            self._rows = []
            return

        raise AssertionError(f"Unexpected SQL in test fake: {q}")

    def fetchone(self):
        return self._rows.pop(0) if self._rows else None

    def fetchall(self):
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def close(self):
        pass


class InMemoryClusterConn:
    def __init__(self, cm, node_id: str):
        self.cm = cm
        self.node_id = node_id
        self.autocommit = False
        self.in_transaction = False
        # Track row-level staged mutations (mirrors InnoDB row-level commits)
        self._staged_upserts: dict[int, dict] = {}
        self._staged_deletes: set[int] = set()

    def view_store(self) -> dict[int, dict]:
        with self.cm._lock:
            merged = {
                pid: dict(row) for pid, row in self.cm.store[self.node_id].items()
            }
        for pid in self._staged_deletes:
            merged.pop(pid, None)
        for pid, row in self._staged_upserts.items():
            merged[pid] = dict(row)
        return merged

    def stage_upsert(self, pid: int, row: dict) -> None:
        self._staged_deletes.discard(pid)
        self._staged_upserts[pid] = dict(row)

    def stage_delete(self, pid: int) -> None:
        self._staged_upserts.pop(pid, None)
        self._staged_deletes.add(pid)

    def start_transaction(self):
        self.in_transaction = True

    def cursor(self, dictionary: bool = False):
        return InMemoryClusterCursor(self)

    def commit(self):
        with self.cm._lock:
            target = self.cm.store[self.node_id]
            for pid in self._staged_deletes:
                target.pop(pid, None)
            for pid, row in self._staged_upserts.items():
                target[pid] = dict(row)
        self._staged_upserts.clear()
        self._staged_deletes.clear()
        self.in_transaction = False

    def rollback(self):
        self._staged_upserts.clear()
        self._staged_deletes.clear()
        self.in_transaction = False

    def close(self):
        pass


class InMemoryClusterManager:
    """Thread-safe in-memory 3-node MySQL cluster supporting both store_payments and replication_log."""

    def __init__(self):
        from threading import Lock

        self._lock = Lock()
        self.node_configs = {"node1": {}, "node2": {}, "node3": {}}
        self.offline_nodes: set[str] = set()
        self.store = {
            "node1": {
                1: {
                    "payment_id": 1,
                    "customer_name": "MARY SMITH",
                    "store_id": 1,
                    "amount": Decimal("2.99"),
                    "payment_date": "2005-05-25 11:30:37",
                },
                4: {
                    "payment_id": 4,
                    "customer_name": "PATRICIA JOHNSON",
                    "store_id": 2,
                    "amount": Decimal("5.99"),
                    "payment_date": "2005-05-25 12:00:00",
                },
            },
            "node2": {
                1: {
                    "payment_id": 1,
                    "customer_name": "MARY SMITH",
                    "store_id": 1,
                    "amount": Decimal("2.99"),
                    "payment_date": "2005-05-25 11:30:37",
                },
            },
            "node3": {
                4: {
                    "payment_id": 4,
                    "customer_name": "PATRICIA JOHNSON",
                    "store_id": 2,
                    "amount": Decimal("5.99"),
                    "payment_date": "2005-05-25 12:00:00",
                },
            },
        }
        # Staggered auto-increment mirroring real MySQL setup (offsets 1, 2, 3; step 3)
        self._auto_id = {"node1": 16051, "node2": 16052, "node3": 16053}
        self.logs: dict[str, dict[int, dict]] = {"node1": {}, "node2": {}, "node3": {}}
        self.log_seq = {"node1": 0, "node2": 0, "node3": 0}

    def next_auto_id(self, node_id: str) -> int:
        val = self._auto_id[node_id]
        self._auto_id[node_id] += 3
        return val

    def get_connection(self, node_id: str, isolation_level: str | None = None):
        if node_id in self.offline_nodes:
            raise ConnectionError(f"Can't connect to MySQL server on {node_id}")
        return InMemoryClusterConn(self, node_id)


def _build_stack(cm: InMemoryClusterManager, current_node: str = "node1", primary_failover: bool = True):
    router = ShardRouter()
    rep_hook = ConfigurableReplicationHook("REPEATABLE READ")
    rec_hook = SimulatedFailureRecoveryHook()
    resolver = LastWriterWinsResolver()
    rep_log = ReplicationLogStore(cm)
    ev_log = TxEventLogger()
    replicator = Replicator(
        conn_manager=cm,
        router=router,
        recovery_hook=rec_hook,
        conflict_resolver=resolver,
        replication_log=rep_log,
        event_logger=ev_log,
    )
    wp = WritePath(
        conn_manager=cm,
        router=router,
        current_node=current_node,
        replication_hook=rep_hook,
        recovery_hook=rec_hook,
        replicator=replicator,
        event_logger=ev_log,
        primary_failover=primary_failover,
    )
    svc = PaymentService(
        cm,
        router,
        current_node,
        replication_hook=rep_hook,
        recovery_hook=rec_hook,
        write_path=wp,
        event_logger=ev_log,
    )
    recovery_service = RecoveryService(
        conn_manager=cm,
        router=router,
        replicator=replicator,
        replication_log=rep_log,
        recovery_hook=rec_hook,
        replication_hook=rep_hook,
        event_logger=ev_log,
        auto_recovery_enabled=False,
    )
    return {
        "router": router,
        "rep_hook": rep_hook,
        "rec_hook": rec_hook,
        "resolver": resolver,
        "rep_log": rep_log,
        "replicator": replicator,
        "wp": wp,
        "svc": svc,
        "recovery": recovery_service,
    }


def test_step4_cases_1_and_2_harness_end_to_end():
    cm = InMemoryClusterManager()
    harness = RecoverySimulationHarness(cm)

    res = harness.run_cases_1_and_2()
    assert res["case1"]["passed"] is True
    assert res["case1"]["central_missed_insert"] is True
    assert res["case1"]["central_missed_update"] is True
    assert res["case1"]["read_available_during_outage"] is True
    assert res["case2"]["passed"] is True
    assert res["case2"]["remaining_incomplete_node2"] == 0
    assert res["case2"]["remaining_incomplete_node3"] == 0
    assert res["case2"]["consistency"]["passed"] is True
    # Cleanup verified: original seed state restored
    assert cm.store["node1"][4]["customer_name"] == "PATRICIA JOHNSON"
    assert len(cm.store["node1"]) == 2


def test_step4_cases_3_and_4_harness_end_to_end_both_partitions():
    for partition in ("node2", "node3"):
        cm = InMemoryClusterManager()
        harness = RecoverySimulationHarness(cm)

        res = harness.run_cases_3_and_4(partition_node=partition)
        assert res["case3"]["passed"] is True
        assert res["case3"]["shard_missed_insert"] is True
        assert res["case3"]["shard_missed_update"] is True
        assert res["case3"]["read_available_during_outage"] is True
        assert res["case4"]["passed"] is True
        assert res["case4"]["remaining_incomplete_node1"] == 0
        assert res["case4"]["consistency"]["passed"] is True
        assert len(cm.store["node1"]) == 2


def test_primary_write_failover_shields_user_when_central_is_down():
    cm = InMemoryClusterManager()
    stack = _build_stack(cm, current_node="node1", primary_failover=True)
    recovery = stack["recovery"]
    wp = stack["wp"]
    svc = stack["svc"]

    # Central node1 goes offline (simulated)
    recovery.simulate_node_offline("node1", reason="Central outage")

    # User submits INSERT + UPDATE through node1 app -> transparently fails over to node2
    ins = wp.execute_insert(
        customer_name="FAILOVER INSERT",
        store_id=1,
        amount=Decimal("19.99"),
        payment_date=datetime(2026, 1, 15, 10, 0, 0),
    )
    new_pid = ins["payment"]["payment_id"]
    assert ins["primary_node"] == "node2"
    assert ins["failover_from"] == "node1"
    assert ins["written_nodes"] == ["node2"]
    assert ins["failed_nodes"] == ["node1"]

    upd = wp.execute_update(
        payment_id=1,
        store_id=1,
        customer_name="FAILOVER UPDATE",
        amount=Decimal("33.33"),
    )
    assert upd["primary_node"] == "node2"
    assert upd["failover_from"] == "node1"
    assert upd["failed_nodes"] == ["node1"]

    # Reads also remain available via fallback to node2/node3
    fetched = svc.get_payment_by_id(new_pid, log_tx=False)
    assert fetched is not None
    assert fetched["customer_name"] == "FAILOVER INSERT"

    # Bring node1 back online with auto-recovery
    online_res = recovery.simulate_node_online("node1", auto_recover=True)
    assert online_res["recovery"]["success"] is True
    assert online_res["recovery"]["replayed_ok"] == 2
    assert cm.store["node1"][new_pid]["customer_name"] == "FAILOVER INSERT"
    assert cm.store["node1"][1]["customer_name"] == "FAILOVER UPDATE"
    assert recovery.check_consistency()["consistent"] is True


def test_cross_partition_write_failover_when_central_is_down():
    cm = InMemoryClusterManager()
    stack = _build_stack(cm, current_node="node2", primary_failover=True)
    recovery = stack["recovery"]
    wp = stack["wp"]

    recovery.simulate_node_offline("node1", reason="Central outage")

    # Store 2 update submitted on node2 normally routes primary to node1; failover sends it to node3
    upd = wp.execute_update(
        payment_id=4,
        store_id=2,
        customer_name="CROSS PART FAILOVER",
        amount=Decimal("77.00"),
    )
    assert upd["primary_node"] == "node3"
    assert upd["failover_from"] == "node1"
    assert upd["failed_nodes"] == ["node1"]
    assert cm.store["node3"][4]["customer_name"] == "CROSS PART FAILOVER"
    assert cm.store["node1"][4]["customer_name"] == "PATRICIA JOHNSON"

    recovery.simulate_node_online("node1", auto_recover=True)
    assert cm.store["node1"][4]["customer_name"] == "CROSS PART FAILOVER"


def test_recovery_handles_stuck_pending_entries_and_is_idempotent():
    cm = InMemoryClusterManager()
    stack = _build_stack(cm, current_node="node1")
    rep_log = stack["rep_log"]
    recovery = stack["recovery"]

    # Manually plant a mid-flight stuck 'pending' entry on node1 targeting node2
    log_id = rep_log.create_pending(
        change_id="stuck-pending-001",
        source_node="node1",
        target_node="node2",
        table_name="store_payments",
        row_key=1,
        store_id=1,
        operation="UPDATE",
        new_values={
            "payment_id": 1,
            "customer_name": "RECOVERED PENDING",
            "store_id": 1,
            "amount": 12.34,
            "payment_date": "2005-05-25 11:30:37",
        },
        version_ts=2000.0,
    )

    first = recovery.recover_node("node2", trigger="manual")
    assert first.success is True
    assert first.found_entries == 1
    assert first.replayed_ok == 1
    assert cm.store["node2"][1]["customer_name"] == "RECOVERED PENDING"
    assert cm.logs["node1"][log_id]["status"] == "success"

    # Running recovery a second time is safe and idempotent (0 entries left)
    second = recovery.recover_node("node2", trigger="manual")
    assert second.success is True
    assert second.found_entries == 0
    assert second.replayed_ok == 0


def test_recovery_lww_skips_stale_missed_write_without_overwriting_newer_commit():
    cm = InMemoryClusterManager()
    stack = _build_stack(cm, current_node="node1")
    rep_log = stack["rep_log"]
    resolver = stack["resolver"]
    recovery = stack["recovery"]

    # Suppose node2 already committed a newer write at t=5000.0
    cm.store["node2"][1]["customer_name"] = "NEWER ON NODE2"
    resolver.record_commit(
        node_id="node2",
        table="store_payments",
        row_key=1,
        timestamp=5000.0,
        source_node="node2",
        change_id="newer-commit",
        operation="UPDATE",
    )

    # An older failed write from node1 (t=4000.0) is queued for node2
    log_id = rep_log.create_pending(
        change_id="stale-missed-write",
        source_node="node1",
        target_node="node2",
        table_name="store_payments",
        row_key=1,
        store_id=1,
        operation="UPDATE",
        new_values={
            "payment_id": 1,
            "customer_name": "STALE FROM NODE1",
            "store_id": 1,
            "amount": 1.11,
            "payment_date": "2005-05-25 11:30:37",
        },
        version_ts=4000.0,
    )
    rep_log.mark_failed("node1", log_id, "Node2 offline")

    res = recovery.recover_node("node2", trigger="manual")
    assert res.success is True
    assert res.replayed_ok == 0
    assert res.replayed_skipped == 1
    # Newer value preserved and conflict recorded
    assert cm.store["node2"][1]["customer_name"] == "NEWER ON NODE2"
    assert cm.logs["node1"][log_id]["status"] == "success"
    assert len(resolver.list_conflicts()) == 1


def test_recovery_stops_early_if_node_drops_again_mid_replay():
    cm = InMemoryClusterManager()
    stack = _build_stack(cm, current_node="node1")
    rep_log = stack["rep_log"]
    recovery = stack["recovery"]

    for idx in (1, 2):
        lid = rep_log.create_pending(
            change_id=f"mid-drop-{idx}",
            source_node="node1",
            target_node="node2",
            table_name="store_payments",
            row_key=1,
            store_id=1,
            operation="UPDATE",
            new_values={
                "payment_id": 1,
                "customer_name": f"BATCH_{idx}",
                "store_id": 1,
                "amount": float(idx),
                "payment_date": "2005-05-25 11:30:37",
            },
            version_ts=1000.0 + idx,
        )
        rep_log.mark_failed("node1", lid, "Initial outage")

    # Drop node2 right after the first replay succeeds
    orig_apply = stack["replicator"].apply_to_node
    call_count = 0

    def flaky_apply(*args, **kwargs):
        nonlocal call_count
        call_count += 1
        if call_count == 2:
            cm.offline_nodes.add("node2")
        return orig_apply(*args, **kwargs)

    stack["replicator"].apply_to_node = flaky_apply

    partial = recovery.recover_node("node2", trigger="manual")
    assert partial.replayed_ok == 1
    assert partial.replayed_failed == 1
    assert partial.stopped_early is True
    assert partial.success is False

    # Restore node2 and finish remaining replay cleanly
    cm.offline_nodes.discard("node2")
    stack["replicator"].apply_to_node = orig_apply
    final = recovery.recover_node("node2", trigger="manual")
    assert final.success is True
    assert final.found_entries == 1
    assert final.replayed_ok == 1
    assert cm.store["node2"][1]["customer_name"] == "BATCH_2"


def test_poller_detects_real_mysql_recovery_and_respects_pause_toggle():
    cm = InMemoryClusterManager()
    stack = _build_stack(cm, current_node="node1")
    recovery = stack["recovery"]
    wp = stack["wp"]

    # Simulate a REAL MySQL outage (not simulated hook) on node2
    cm.offline_nodes.add("node2")
    wp.execute_update(1, store_id=1, customer_name="REAL OUTAGE EDIT", amount=Decimal("44.44"))
    assert cm.store["node2"][1]["customer_name"] == "MARY SMITH"

    # Poll while node2 is down -> marks node2 as needing recovery
    p1 = recovery.poll_once()
    assert p1["health"]["node2"]["online"] is False
    assert "node2" in recovery.recovery_hook.list_nodes_needing_recovery()

    # Bring real MySQL back up while auto-recovery is PAUSED -> should NOT auto-replay yet
    cm.offline_nodes.discard("node2")
    recovery.set_auto_recovery(False)
    p2 = recovery.poll_once()
    assert p2["health"]["node2"]["online"] is True
    assert p2["triggered_recoveries"] == []
    assert cm.store["node2"][1]["customer_name"] == "MARY SMITH"

    # Resume auto-recovery -> next poll automatically heals node2
    recovery.set_auto_recovery(True)
    p3 = recovery.poll_once()
    assert len(p3["triggered_recoveries"]) == 1
    assert p3["triggered_recoveries"][0]["recovered_node"] == "node2"
    assert p3["triggered_recoveries"][0]["replayed_ok"] == 1
    assert cm.store["node2"][1]["customer_name"] == "REAL OUTAGE EDIT"


def test_isolate_and_reconnect_node_replays_local_writes():
    cm = InMemoryClusterManager()
    stack = _build_stack(cm, current_node="node2")
    recovery = stack["recovery"]
    wp = stack["wp"]

    assert recovery.is_node_isolated("node2") is False

    # Isolate node2 from node1 and node3 while keeping node2 online
    iso = recovery.isolate_node("node2")
    assert iso["isolated"] is True
    assert set(iso["blocked_peers"]) == {"node1", "node3"}
    assert recovery.is_node_isolated("node2") is True

    health = recovery.get_cluster_health()
    assert health["node2"]["online"] is True
    assert health["node1"]["online"] is False
    assert health["node3"]["online"] is False

    # Local write on node2 commits locally and fails replication to node1
    res = wp.execute_update(
        1, store_id=1, customer_name="ISOLATED NODE2 EDIT", amount=Decimal("55.55")
    )
    assert res["written_nodes"] == ["node2"]
    assert res["failed_nodes"] == ["node1"]
    assert cm.store["node2"][1]["customer_name"] == "ISOLATED NODE2 EDIT"
    assert cm.store["node1"][1]["customer_name"] == "MARY SMITH"

    # Reconnect node2 with auto_recover=True -> replays missed write to node1
    rec = recovery.reconnect_node("node2", auto_recover=True)
    assert rec["isolated"] is False
    assert recovery.is_node_isolated("node2") is False
    assert cm.store["node1"][1]["customer_name"] == "ISOLATED NODE2 EDIT"
    assert cm.store["node2"][1]["customer_name"] == "ISOLATED NODE2 EDIT"
