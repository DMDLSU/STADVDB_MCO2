"""Step 4 Global Failure & Recovery Simulation Harness for STADVDB MCO2.

Simulates and verifies all four required Step 4 failure/recovery cases with
concurrent transactions executing across nodes:

  - Case 1: Replication from Node 2 / Node 3 -> Central (Node 1) fails
            during concurrent INSERT & UPDATE transactions while Node 1 is offline.
  - Case 2: Central (Node 1) recovers from failure and replays missed
            INSERT & UPDATE transactions from Node 2 & Node 3 replication_log.
  - Case 3: Replication from Central (Node 1) -> Partition (Node 2 or Node 3)
            fails during concurrent INSERT & UPDATE transactions while the
            partition node is offline.
  - Case 4: Partition (Node 2 or Node 3) recovers from failure and replays
            missed INSERT & UPDATE transactions from Node 1 replication_log.

All temporary rows inserted during simulation are cleaned up and modified seed
rows are restored in `finally` blocks so the cluster returns to its original state.

Usage (from repo root):
  .\\app\\venv\\Scripts\\python.exe app\\scripts\\simulate_recovery.py
  .\\app\\venv\\Scripts\\python.exe app\\scripts\\simulate_recovery.py --runs 3 --log-file logs\\step4_recovery.log
  .\\app\\venv\\Scripts\\python.exe app\\scripts\\simulate_recovery.py --case 1 --case 2
  .\\app\\venv\\Scripts\\python.exe app\\scripts\\simulate_recovery.py --partition-node node3 --runs 3
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import sys
import threading
import time
from typing import Any

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from config import NODE_CONFIGS
from db.connection_manager import NodeConnectionManager
from services.conflict_resolver import LastWriterWinsResolver
from services.hooks import ConfigurableReplicationHook
from services.payment_service import PaymentService
from services.recovery_service import RecoveryService, SimulatedFailureRecoveryHook
from services.replication_log import ReplicationLogStore
from services.replicator import Replicator
from services.tx_event_log import TxEventLogger
from services.write_path import WritePath
from sharding.router import ShardRouter


class RecoverySimulationHarness:
    """Runs Step 4 Cases 1–4 against real or fake NodeConnectionManager instances."""

    def __init__(
        self,
        conn_manager: NodeConnectionManager,
        router: ShardRouter | None = None,
        replication_log: ReplicationLogStore | None = None,
        log_file: str | None = None,
        isolation_level: str = "REPEATABLE READ",
    ):
        self.conn_manager = conn_manager
        self.router = router or ShardRouter()
        self.replication_log = replication_log or ReplicationLogStore(self.conn_manager)
        self.event_logger = TxEventLogger(log_file=log_file)
        self.conflict_resolver = LastWriterWinsResolver()
        self.replication_hook = ConfigurableReplicationHook(isolation_level)
        self.recovery_hook = SimulatedFailureRecoveryHook()
        self.replicator = Replicator(
            conn_manager=self.conn_manager,
            router=self.router,
            recovery_hook=self.recovery_hook,
            conflict_resolver=self.conflict_resolver,
            replication_log=self.replication_log,
            event_logger=self.event_logger,
        )
        self.recovery_service = RecoveryService(
            conn_manager=self.conn_manager,
            router=self.router,
            replicator=self.replicator,
            replication_log=self.replication_log,
            recovery_hook=self.recovery_hook,
            replication_hook=self.replication_hook,
            event_logger=self.event_logger,
            auto_recovery_enabled=False,
        )

    def _make_write_path(
        self, node_id: str, primary_failover: bool = True
    ) -> WritePath:
        return WritePath(
            conn_manager=self.conn_manager,
            router=self.router,
            current_node=node_id,
            replication_hook=self.replication_hook,
            recovery_hook=self.recovery_hook,
            replicator=self.replicator,
            event_logger=self.event_logger,
            primary_failover=primary_failover,
        )

    def _make_service(
        self, node_id: str, primary_failover: bool = True
    ) -> PaymentService:
        return PaymentService(
            conn_manager=self.conn_manager,
            router=self.router,
            current_node=node_id,
            replication_hook=self.replication_hook,
            recovery_hook=self.recovery_hook,
            write_path=self._make_write_path(node_id, primary_failover=primary_failover),
            event_logger=self.event_logger,
        )

    @staticmethod
    def _format_row(row: dict | None) -> dict | None:
        if row is None:
            return None
        dt = row["payment_date"]
        dt_str = dt.strftime("%Y-%m-%d %H:%M:%S") if isinstance(dt, datetime) else str(dt)
        return {
            "payment_id": int(row["payment_id"]),
            "customer_name": row["customer_name"],
            "store_id": int(row["store_id"]),
            "amount": float(row["amount"]),
            "payment_date": dt_str,
        }

    def fetch_row_direct(self, node_id: str, payment_id: int) -> dict | None:
        """Read directly from node_id bypassing simulated-offline hooks (for verification)."""
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(node_id)
            cursor = conn.cursor(dictionary=True)
            cursor.execute(
                "SELECT payment_id, customer_name, store_id, amount, payment_date "
                "FROM store_payments WHERE payment_id = %s",
                (int(payment_id),),
            )
            row = cursor.fetchone()
            conn.commit()
            return self._format_row(row)
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def get_first_payment_id(self, node_id: str, store_id: int) -> int:
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(node_id)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT payment_id FROM store_payments WHERE store_id = %s "
                "ORDER BY payment_id ASC LIMIT 1",
                (int(store_id),),
            )
            row = cursor.fetchone()
            conn.commit()
            if row is None:
                raise LookupError(f"No rows for store_id={store_id} on {node_id}")
            return int(row[0])
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def get_all_row_counts(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for node_id in self.router.VALID_NODES:
            conn = None
            cursor = None
            try:
                conn = self.conn_manager.get_connection(node_id)
                cursor = conn.cursor()
                cursor.execute("SELECT COUNT(*) FROM store_payments")
                counts[node_id] = int(cursor.fetchone()[0])
                conn.commit()
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()
        return counts

    def restore_row_direct(self, row: dict) -> None:
        """Restore a seed row across node1 and its owning partition directly."""
        targets = self.router.get_write_targets(int(row["store_id"]))
        for node_id in targets:
            conn = None
            cursor = None
            try:
                conn = self.conn_manager.get_connection(node_id)
                cursor = conn.cursor()
                cursor.execute(
                    "INSERT INTO store_payments "
                    "(payment_id, customer_name, store_id, amount, payment_date) "
                    "VALUES (%s, %s, %s, %s, %s) "
                    "ON DUPLICATE KEY UPDATE "
                    "customer_name = VALUES(customer_name), "
                    "store_id = VALUES(store_id), "
                    "amount = VALUES(amount), "
                    "payment_date = VALUES(payment_date)",
                    (
                        int(row["payment_id"]),
                        row["customer_name"],
                        int(row["store_id"]),
                        Decimal(str(row["amount"])),
                        row["payment_date"],
                    ),
                )
                conn.commit()
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

    def delete_row_direct(self, payment_id: int, store_id: int) -> None:
        targets = self.router.get_write_targets(int(store_id))
        for node_id in targets:
            conn = None
            cursor = None
            try:
                conn = self.conn_manager.get_connection(node_id)
                cursor = conn.cursor()
                cursor.execute(
                    "DELETE FROM store_payments WHERE payment_id = %s",
                    (int(payment_id),),
                )
                conn.commit()
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

    def verify_3node_consistency(
        self, payment_ids_and_stores: list[tuple[int, int]]
    ) -> dict[str, Any]:
        counts = self.get_all_row_counts()
        counts_match = counts["node1"] == (counts["node2"] + counts["node3"])
        rows_match = True
        row_checks: list[dict[str, Any]] = []

        for pid, store_id in payment_ids_and_stores:
            owner = self.router.resolve_shard(store_id)
            other = "node3" if owner == "node2" else "node2"
            r_central = self.fetch_row_direct("node1", pid)
            r_owner = self.fetch_row_direct(owner, pid)
            r_other = self.fetch_row_direct(other, pid)
            matched = (r_central == r_owner) and (r_other is None)
            if not matched:
                rows_match = False
            row_checks.append(
                {
                    "payment_id": pid,
                    "store_id": store_id,
                    "node1": r_central,
                    owner: r_owner,
                    other: r_other,
                    "matched": matched,
                }
            )

        return {
            "passed": counts_match and rows_match,
            "counts": counts,
            "counts_match": counts_match,
            "rows_match": rows_match,
            "row_checks": row_checks,
        }

    def run_cases_1_and_2(self) -> dict[str, Any]:
        """Simulate Step 4 Case #1 (replication to node1 fails) & Case #2 (node1 recovers).

        Concurrently runs:
          - INSERT on node2 (Store 1) while node1 is offline
          - UPDATE on node3 (Store 2) while node1 is offline
          - READ via node2 while node1 is offline (verifies read availability)
        Then brings node1 back online, replays missed logs from node2 & node3
        concurrently with live reads, and verifies 3-node convergence.
        """
        store2_pid = self.get_first_payment_id("node3", store_id=2)
        orig_store2_row = self.fetch_row_direct("node3", store2_pid)
        assert orig_store2_row is not None

        inserted_pid: int | None = None
        now_dt = datetime.now().replace(microsecond=0)

        try:
            # --- CASE 1: Central (node1) fails ---
            self.recovery_service.simulate_node_offline(
                "node1", reason="Step 4 Case 1 simulated central crash"
            )

            barrier = threading.Barrier(3)

            def tx_insert_node2():
                wp = self._make_write_path("node2")
                barrier.wait()
                return wp.execute_insert(
                    customer_name="STEP4_CASE1_INSERT",
                    store_id=1,
                    amount=Decimal("41.25"),
                    payment_date=now_dt,
                )

            def tx_update_node3():
                wp = self._make_write_path("node3")
                barrier.wait()
                return wp.execute_update(
                    payment_id=store2_pid,
                    store_id=2,
                    customer_name="STEP4_CASE1_UPDATE",
                    amount=Decimal("62.50"),
                )

            def tx_read_during_outage():
                svc = self._make_service("node2")
                barrier.wait()
                return svc.get_payment_by_id(store2_pid, log_tx=False)

            with ThreadPoolExecutor(max_workers=3) as pool:
                f_ins = pool.submit(tx_insert_node2)
                f_upd = pool.submit(tx_update_node3)
                f_read = pool.submit(tx_read_during_outage)
                ins_res = f_ins.result()
                upd_res = f_upd.result()
                read_res = f_read.result()

            inserted_pid = int(ins_res["payment"]["payment_id"])

            # Verify Case 1 state BEFORE recovery
            n2_pending = self.replication_log.get_incomplete_entries("node2", "node1")
            n3_pending = self.replication_log.get_incomplete_entries("node3", "node1")
            central_missed_insert = self.fetch_row_direct("node1", inserted_pid) is None
            central_missed_update = (
                self.fetch_row_direct("node1", store2_pid)["customer_name"]
                != "STEP4_CASE1_UPDATE"
            )

            case1_passed = (
                ins_res["primary_node"] == "node2"
                and ins_res["failed_nodes"] == ["node1"]
                and upd_res["primary_node"] == "node3"
                and upd_res["failed_nodes"] == ["node1"]
                and read_res is not None
                and any(e["change_id"] == ins_res["change_id"] and e["status"] == "failed" for e in n2_pending)
                and any(e["change_id"] == upd_res["change_id"] and e["status"] == "failed" for e in n3_pending)
                and central_missed_insert
                and central_missed_update
            )

            # --- CASE 2: Central (node1) recovers ---
            self.recovery_service.simulate_node_online("node1", auto_recover=False)

            rec_barrier = threading.Barrier(2)

            def do_recover():
                rec_barrier.wait()
                return self.recovery_service.recover_node("node1", trigger="simulation_case2")

            def concurrent_reader_during_recovery():
                svc = self._make_service("node2")
                rec_barrier.wait()
                return svc.get_payment_by_id(inserted_pid, log_tx=False)

            with ThreadPoolExecutor(max_workers=2) as pool:
                f_rec = pool.submit(do_recover)
                f_cread = pool.submit(concurrent_reader_during_recovery)
                rec_res = f_rec.result()
                cread_res = f_cread.result()

            n2_after = self.replication_log.get_incomplete_entries("node2", "node1")
            n3_after = self.replication_log.get_incomplete_entries("node3", "node1")
            consistency = self.verify_3node_consistency(
                [(inserted_pid, 1), (store2_pid, 2)]
            )

            case2_passed = (
                rec_res.success
                and rec_res.replayed_ok >= 2
                and len(n2_after) == 0
                and len(n3_after) == 0
                and cread_res is not None
                and consistency["passed"]
            )

            return {
                "case1": {
                    "passed": case1_passed,
                    "inserted_payment_id": inserted_pid,
                    "updated_payment_id": store2_pid,
                    "insert_failed_nodes": ins_res["failed_nodes"],
                    "update_failed_nodes": upd_res["failed_nodes"],
                    "node2_queued_for_node1": len(n2_pending),
                    "node3_queued_for_node1": len(n3_pending),
                    "central_missed_insert": central_missed_insert,
                    "central_missed_update": central_missed_update,
                    "read_available_during_outage": read_res is not None,
                },
                "case2": {
                    "passed": case2_passed,
                    "recovery": rec_res.to_dict(),
                    "remaining_incomplete_node2": len(n2_after),
                    "remaining_incomplete_node3": len(n3_after),
                    "consistency": consistency,
                },
            }
        finally:
            self.recovery_hook.mark_online("node1")
            if inserted_pid is not None:
                self.delete_row_direct(inserted_pid, store_id=1)
            self.restore_row_direct(orig_store2_row)

    def run_cases_3_and_4(self, partition_node: str = "node2") -> dict[str, Any]:
        """Simulate Step 4 Case #3 (replication from node1 -> shard fails) & Case #4 (shard recovers).

        Concurrently runs:
          - INSERT on node1 targeting `partition_node` while `partition_node` is offline
          - UPDATE on node1 targeting `partition_node` while `partition_node` is offline
          - READ via `node1` while `partition_node` is offline
        Then brings `partition_node` back online, replays missed logs from `node1`
        concurrently with live reads, and verifies 3-node convergence.
        """
        if partition_node not in ("node2", "node3"):
            raise ValueError("partition_node must be 'node2' or 'node3'")

        store_id = 1 if partition_node == "node2" else 2
        target_pid = self.get_first_payment_id(partition_node, store_id=store_id)
        orig_row = self.fetch_row_direct(partition_node, target_pid)
        assert orig_row is not None

        inserted_pid: int | None = None
        now_dt = datetime.now().replace(microsecond=0)

        try:
            # --- CASE 3: Partition node fails ---
            self.recovery_service.simulate_node_offline(
                partition_node, reason=f"Step 4 Case 3 simulated {partition_node} crash"
            )

            barrier = threading.Barrier(3)

            def tx_insert_central():
                wp = self._make_write_path("node1")
                barrier.wait()
                return wp.execute_insert(
                    customer_name="STEP4_CASE3_INSERT",
                    store_id=store_id,
                    amount=Decimal("53.75"),
                    payment_date=now_dt,
                )

            def tx_update_central():
                wp = self._make_write_path("node1")
                barrier.wait()
                return wp.execute_update(
                    payment_id=target_pid,
                    store_id=store_id,
                    customer_name="STEP4_CASE3_UPDATE",
                    amount=Decimal("84.99"),
                )

            def tx_read_during_outage():
                svc = self._make_service("node1")
                barrier.wait()
                return svc.get_payment_by_id(target_pid, log_tx=False)

            with ThreadPoolExecutor(max_workers=3) as pool:
                f_ins = pool.submit(tx_insert_central)
                f_upd = pool.submit(tx_update_central)
                f_read = pool.submit(tx_read_during_outage)
                ins_res = f_ins.result()
                upd_res = f_upd.result()
                read_res = f_read.result()

            inserted_pid = int(ins_res["payment"]["payment_id"])

            # Verify Case 3 state BEFORE recovery
            n1_pending = self.replication_log.get_incomplete_entries(
                "node1", partition_node
            )
            shard_missed_insert = (
                self.fetch_row_direct(partition_node, inserted_pid) is None
            )
            shard_missed_update = (
                self.fetch_row_direct(partition_node, target_pid)["customer_name"]
                != "STEP4_CASE3_UPDATE"
            )

            case3_passed = (
                ins_res["primary_node"] == "node1"
                and ins_res["failed_nodes"] == [partition_node]
                and upd_res["primary_node"] == "node1"
                and upd_res["failed_nodes"] == [partition_node]
                and read_res is not None
                and any(e["change_id"] == ins_res["change_id"] and e["status"] == "failed" for e in n1_pending)
                and any(e["change_id"] == upd_res["change_id"] and e["status"] == "failed" for e in n1_pending)
                and shard_missed_insert
                and shard_missed_update
            )

            # --- CASE 4: Partition node recovers ---
            self.recovery_service.simulate_node_online(
                partition_node, auto_recover=False
            )

            rec_barrier = threading.Barrier(2)

            def do_recover():
                rec_barrier.wait()
                return self.recovery_service.recover_node(
                    partition_node, trigger="simulation_case4"
                )

            def concurrent_reader_during_recovery():
                svc = self._make_service("node1")
                rec_barrier.wait()
                return svc.get_payment_by_id(inserted_pid, log_tx=False)

            with ThreadPoolExecutor(max_workers=2) as pool:
                f_rec = pool.submit(do_recover)
                f_cread = pool.submit(concurrent_reader_during_recovery)
                rec_res = f_rec.result()
                cread_res = f_cread.result()

            n1_after = self.replication_log.get_incomplete_entries(
                "node1", partition_node
            )
            consistency = self.verify_3node_consistency(
                [(inserted_pid, store_id), (target_pid, store_id)]
            )

            case4_passed = (
                rec_res.success
                and rec_res.replayed_ok >= 2
                and len(n1_after) == 0
                and cread_res is not None
                and consistency["passed"]
            )

            return {
                "case3": {
                    "passed": case3_passed,
                    "partition_node": partition_node,
                    "store_id": store_id,
                    "inserted_payment_id": inserted_pid,
                    "updated_payment_id": target_pid,
                    "insert_failed_nodes": ins_res["failed_nodes"],
                    "update_failed_nodes": upd_res["failed_nodes"],
                    "node1_queued_for_partition": len(n1_pending),
                    "shard_missed_insert": shard_missed_insert,
                    "shard_missed_update": shard_missed_update,
                    "read_available_during_outage": read_res is not None,
                },
                "case4": {
                    "passed": case4_passed,
                    "partition_node": partition_node,
                    "recovery": rec_res.to_dict(),
                    "remaining_incomplete_node1": len(n1_after),
                    "consistency": consistency,
                },
            }
        finally:
            self.recovery_hook.mark_online(partition_node)
            if inserted_pid is not None:
                self.delete_row_direct(inserted_pid, store_id=store_id)
            self.restore_row_direct(orig_row)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Simulate Step 4 Global Failure & Recovery Cases 1-4."
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=1,
        help="Number of repetitions per case pair (default: 1; use 3 for report).",
    )
    parser.add_argument(
        "--case",
        action="append",
        choices=["1-2", "3-4", "all"],
        help="Case pair to run: '1-2', '3-4', or 'all' (default: all).",
    )
    parser.add_argument(
        "--partition-node",
        choices=["node2", "node3"],
        default="node2",
        help="Partition node used for Cases 3 & 4 (default: node2).",
    )
    parser.add_argument(
        "--log-file",
        default=None,
        help="Optional path to write structured event logs.",
    )
    args = parser.parse_args()

    selected = set(args.case or ["all"])
    run_12 = "all" in selected or "1-2" in selected
    run_34 = "all" in selected or "3-4" in selected

    cm = NodeConnectionManager(NODE_CONFIGS)
    harness = RecoverySimulationHarness(cm, log_file=args.log_file)

    print("=== Step 4 Global Failure & Recovery Simulation ===")
    print(f"Runs: {args.runs} | Partition Node (Cases 3-4): {args.partition_node}")
    print()

    summary_rows: list[tuple[int, str, str, str]] = []
    all_passed = True

    for run_idx in range(1, args.runs + 1):
        print(f"--- Run {run_idx}/{args.runs} ---")
        if run_12:
            t0 = time.perf_counter()
            res12 = harness.run_cases_1_and_2()
            dt_ms = (time.perf_counter() - t0) * 1000
            c1 = res12["case1"]
            c2 = res12["case2"]
            p1 = "PASS" if c1["passed"] else "FAIL"
            p2 = "PASS" if c2["passed"] else "FAIL"
            all_passed = all_passed and c1["passed"] and c2["passed"]
            print(
                f"  Case 1 (Node2/3 -> Node1 fail): {p1} | "
                f"queued n2={c1['node2_queued_for_node1']} n3={c1['node3_queued_for_node1']}"
            )
            print(
                f"  Case 2 (Node1 recovers):        {p2} | "
                f"replayed_ok={c2['recovery']['replayed_ok']} "
                f"duration={c2['recovery']['duration_ms']:.2f}ms "
                f"counts={c2['consistency']['counts']}"
            )
            summary_rows.append(
                (run_idx, "Case 1 (Peer -> Central Fail)", p1, f"n2={c1['node2_queued_for_node1']}, n3={c1['node3_queued_for_node1']} queued")
            )
            summary_rows.append(
                (run_idx, "Case 2 (Central Recovery)", p2, f"{c2['recovery']['replayed_ok']} replayed ({c2['recovery']['duration_ms']:.1f}ms), {dt_ms:.1f}ms total")
            )

        if run_34:
            t0 = time.perf_counter()
            res34 = harness.run_cases_3_and_4(partition_node=args.partition_node)
            dt_ms = (time.perf_counter() - t0) * 1000
            c3 = res34["case3"]
            c4 = res34["case4"]
            p3 = "PASS" if c3["passed"] else "FAIL"
            p4 = "PASS" if c4["passed"] else "FAIL"
            all_passed = all_passed and c3["passed"] and c4["passed"]
            print(
                f"  Case 3 (Node1 -> {args.partition_node} fail): {p3} | "
                f"queued n1={c3['node1_queued_for_partition']}"
            )
            print(
                f"  Case 4 ({args.partition_node} recovers):       {p4} | "
                f"replayed_ok={c4['recovery']['replayed_ok']} "
                f"duration={c4['recovery']['duration_ms']:.2f}ms "
                f"counts={c4['consistency']['counts']}"
            )
            summary_rows.append(
                (run_idx, f"Case 3 (Central -> {args.partition_node} Fail)", p3, f"n1={c3['node1_queued_for_partition']} queued")
            )
            summary_rows.append(
                (run_idx, f"Case 4 ({args.partition_node} Recovery)", p4, f"{c4['recovery']['replayed_ok']} replayed ({c4['recovery']['duration_ms']:.1f}ms), {dt_ms:.1f}ms total")
            )
        print()

    print("| Run | Step 4 Case | Result | Details |")
    print("| :---: | :--- | :---: | :--- |")
    for run_idx, case_name, status, detail in summary_rows:
        print(f"| {run_idx} | {case_name} | {status} | {detail} |")

    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
