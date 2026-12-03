"""Step 3 Concurrency Simulation Harness for STADVDB MCO2.

Runs the three concurrency cases across configurable isolation levels:
  - Case 1: Concurrent reads of the same row from 2+ nodes.
  - Case 2: One writer (with controllable pre-commit hold) + readers before & after commit.
  - Case 3a: Concurrent UPDATEs to the same row from 2+ nodes (LWW conflict resolution).
  - Case 3b: Concurrent UPDATE + DELETE to the same row from 2+ nodes (LWW convergence).

After every run, queries all 3 nodes directly to verify that Central (node1)
matches the union of Node 2 and Node 3 for the affected row and total row counts.

Usage (from repo root):
  .\\app\\venv\\Scripts\\python.exe app\\scripts\\simulate_concurrency.py
  .\\app\\venv\\Scripts\\python.exe app\\scripts\\simulate_concurrency.py --isolation "REPEATABLE READ" --runs 3
  .\\app\\venv\\Scripts\\python.exe app\\scripts\\simulate_concurrency.py --case 2 --hold-ms 500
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

from config import NODE_CONFIGS, VALID_ISOLATION_LEVELS
from db.connection_manager import NodeConnectionManager
from services.conflict_resolver import LastWriterWinsResolver
from services.hooks import ConfigurableReplicationHook
from services.payment_service import PaymentService
from services.replication_log import ReplicationLogStore
from services.replicator import Replicator
from services.tx_event_log import TxEventLogger
from services.write_path import WritePath
from sharding.router import ShardRouter


class ConcurrencyHarness:
    def __init__(
        self,
        conn_manager: NodeConnectionManager,
        router: ShardRouter | None = None,
        replication_log: ReplicationLogStore | None = None,
        log_file: str | None = None,
    ):
        self.conn_manager = conn_manager
        self.router = router or ShardRouter()
        self.replication_log = replication_log
        self.event_logger = TxEventLogger(log_file=log_file)
        self.conflict_resolver = LastWriterWinsResolver()
        self.replication_hook = ConfigurableReplicationHook("REPEATABLE READ")
        self.replicator = Replicator(
            conn_manager=self.conn_manager,
            router=self.router,
            conflict_resolver=self.conflict_resolver,
            replication_log=self.replication_log,
            event_logger=self.event_logger,
        )

    def _make_write_path(self, node_id: str) -> WritePath:
        return WritePath(
            conn_manager=self.conn_manager,
            router=self.router,
            current_node=node_id,
            replication_hook=self.replication_hook,
            replicator=self.replicator,
            event_logger=self.event_logger,
        )

    def _make_service(self, node_id: str) -> PaymentService:
        return PaymentService(
            conn_manager=self.conn_manager,
            router=self.router,
            current_node=node_id,
            replication_hook=self.replication_hook,
            write_path=self._make_write_path(node_id),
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

    def fetch_row_direct(
        self,
        node_id: str,
        payment_id: int,
        isolation_level: str | None = None,
    ) -> dict | None:
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(node_id, isolation_level)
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

    def fetch_counts_direct(self) -> dict[str, int]:
        counts = {}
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

    def restore_row(self, original: dict) -> None:
        """Restore a row back to its exact original values on node1 + owning shard."""
        pid = int(original["payment_id"])
        store_id = int(original["store_id"])
        targets = self.router.get_write_targets(store_id)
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
                        pid,
                        original["customer_name"],
                        store_id,
                        Decimal(str(original["amount"])),
                        original["payment_date"],
                    ),
                )
                conn.commit()
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

    def cleanup_row(self, payment_id: int, store_id: int) -> None:
        """Remove a temporary test row from node1 + owning shard."""
        for node_id in self.router.get_write_targets(store_id):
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

    def verify_three_node_consistency(
        self, payment_id: int, store_id: int
    ) -> dict[str, Any]:
        """Query all 3 nodes and confirm Central == Node2 U Node3 for payment_id and counts."""
        owning_shard = self.router.resolve_shard(store_id)
        other_shard = "node3" if owning_shard == "node2" else "node2"

        rows = {
            node_id: self.fetch_row_direct(node_id, payment_id)
            for node_id in self.router.VALID_NODES
        }
        counts = self.fetch_counts_direct()

        row_match = rows["node1"] == rows[owning_shard]
        no_misplaced_row = rows[other_shard] is None
        counts_match = counts["node1"] == (counts["node2"] + counts["node3"])
        agreed = row_match and no_misplaced_row and counts_match

        reasons = []
        if not row_match:
            reasons.append(
                f"node1 ({rows['node1']}) != {owning_shard} ({rows[owning_shard]})"
            )
        if not no_misplaced_row:
            reasons.append(f"unexpected row on {other_shard}: {rows[other_shard]}")
        if not counts_match:
            reasons.append(
                f"counts mismatch: node1={counts['node1']} vs "
                f"node2+node3={counts['node2'] + counts['node3']}"
            )

        return {
            "agreed": agreed,
            "payment_id": payment_id,
            "owning_shard": owning_shard,
            "rows": rows,
            "counts": counts,
            "details": "OK (central == node2 U node3)" if agreed else "; ".join(reasons),
        }

    # ------------------------------------------------------------------
    # Case 1: Concurrent reads of the same item from 2+ nodes
    # ------------------------------------------------------------------
    def run_case_1(self, payment_id: int, store_id: int, isolation_level: str) -> dict[str, Any]:
        self.replication_hook.set_isolation_level(isolation_level)
        self.event_logger.clear()
        owning_shard = self.router.resolve_shard(store_id)
        reader_nodes = ["node1", owning_shard, "node1"]
        barrier = threading.Barrier(len(reader_nodes))

        def do_read(idx: int, node_id: str) -> dict[str, Any]:
            svc = self._make_service(node_id)
            barrier.wait()
            t0 = time.perf_counter()
            row = svc.get_payment_by_id(payment_id)
            return {
                "reader": f"R{idx + 1}({node_id})",
                "node": node_id,
                "row": row,
                "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
            }

        with ThreadPoolExecutor(max_workers=len(reader_nodes)) as pool:
            futs = [pool.submit(do_read, i, n) for i, n in enumerate(reader_nodes)]
            reads = [f.result() for f in futs]

        first_row = reads[0]["row"]
        all_equal = all(r["row"] == first_row for r in reads) and first_row is not None
        consistency = self.verify_three_node_consistency(payment_id, store_id)

        return {
            "case": "Case 1 (Concurrent Reads)",
            "isolation_level": isolation_level,
            "passed": all_equal and consistency["agreed"],
            "all_readers_equal": all_equal,
            "reads": reads,
            "consistency": consistency,
            "events": self.event_logger.list_lines(),
        }

    # ------------------------------------------------------------------
    # Case 2: One writer + readers before and after commit
    # ------------------------------------------------------------------
    def run_case_2(
        self,
        payment_id: int,
        store_id: int,
        isolation_level: str,
        hold_ms: int = 400,
    ) -> dict[str, Any]:
        self.replication_hook.set_isolation_level(isolation_level)
        self.event_logger.clear()
        owning_shard = self.router.resolve_shard(store_id)
        original = self.fetch_row_direct("node1", payment_id)
        if original is None:
            raise LookupError(f"Payment #{payment_id} not found on node1.")

        new_name = f"CASE2_{isolation_level.replace(' ', '_')}"[:100]
        new_amount = Decimal("77.77")
        writer_started = threading.Event()

        def do_write():
            wp = self._make_write_path("node1")
            writer_started.set()
            return wp.execute_update(
                payment_id=payment_id,
                store_id=store_id,
                customer_name=new_name,
                amount=new_amount,
                hold_ms=hold_ms,
            )

        def do_reader_during(node_id: str) -> dict[str, Any]:
            writer_started.wait()
            # Sleep briefly so writer has acquired lock & executed UPDATE, but not committed yet
            time.sleep(min(hold_ms / 3.0, 120.0) / 1000.0)
            t0 = time.perf_counter()
            row = self.fetch_row_direct(node_id, payment_id, isolation_level=isolation_level)
            return {
                "node": node_id,
                "row": row,
                "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
            }

        try:
            with ThreadPoolExecutor(max_workers=3) as pool:
                f_write = pool.submit(do_write)
                f_read_same = pool.submit(do_reader_during, "node1")
                f_read_peer = pool.submit(do_reader_during, owning_shard)

                write_res = f_write.result()
                during_same = f_read_same.result()
                during_peer = f_read_peer.result()

            after_node1 = self.fetch_row_direct("node1", payment_id, isolation_level=isolation_level)
            after_shard = self.fetch_row_direct(owning_shard, payment_id, isolation_level=isolation_level)
            consistency = self.verify_three_node_consistency(payment_id, store_id)

            after_ok = (
                after_node1 is not None
                and after_node1["customer_name"] == new_name
                and after_shard == after_node1
            )
            saw_dirty = (
                during_same["row"] is not None
                and during_same["row"]["customer_name"] == new_name
                and during_same["elapsed_ms"] < (hold_ms * 0.75)
            )

            return {
                "case": "Case 2 (1 Writer + Readers)",
                "isolation_level": isolation_level,
                "passed": after_ok and consistency["agreed"],
                "original": original,
                "written_name": new_name,
                "during_commit_same_node": during_same,
                "during_commit_peer_node": during_peer,
                "after_commit_node1": after_node1,
                "after_commit_shard": after_shard,
                "saw_dirty_read": saw_dirty,
                "write_result": {
                    "primary_node": write_res["primary_node"],
                    "written_nodes": write_res["written_nodes"],
                },
                "consistency": consistency,
                "events": self.event_logger.list_lines(),
            }
        finally:
            self.restore_row(original)

    # ------------------------------------------------------------------
    # Case 3a: Concurrent UPDATEs to the same item from 2 nodes
    # ------------------------------------------------------------------
    def run_case_3a(
        self,
        payment_id: int,
        store_id: int,
        isolation_level: str,
        hold_ms: int = 250,
        rep_delay_ms: int = 150,
    ) -> dict[str, Any]:
        self.replication_hook.set_isolation_level(isolation_level)
        self.event_logger.clear()
        self.conflict_resolver.clear_conflicts()
        owning_shard = self.router.resolve_shard(store_id)
        original = self.fetch_row_direct("node1", payment_id)
        if original is None:
            raise LookupError(f"Payment #{payment_id} not found on node1.")

        barrier = threading.Barrier(2)

        def write_from(node_id: str, label: str, amt: Decimal, extra_hold: int):
            wp = self._make_write_path(node_id)
            barrier.wait()
            return wp.execute_update(
                payment_id=payment_id,
                store_id=store_id,
                customer_name=label,
                amount=amt,
                hold_ms=hold_ms + extra_hold,
                replication_delay_ms=rep_delay_ms,
            )

        extra_hold = min(30, max(10, rep_delay_ms // 3)) if rep_delay_ms > 0 else 0

        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(write_from, "node1", "CONC_FROM_NODE1", Decimal("11.11"), 0)
                f2 = pool.submit(write_from, owning_shard, f"CONC_FROM_{owning_shard.upper()}", Decimal("22.22"), extra_hold)
                res1 = f1.result()
                res2 = f2.result()

            consistency = self.verify_three_node_consistency(payment_id, store_id)
            final_row = consistency["rows"]["node1"]
            valid_winner = (
                final_row is not None
                and final_row["customer_name"]
                in ("CONC_FROM_NODE1", f"CONC_FROM_{owning_shard.upper()}")
            )

            return {
                "case": "Case 3a (Concurrent Updates)",
                "isolation_level": isolation_level,
                "passed": valid_winner and consistency["agreed"],
                "writer1_nodes": res1["written_nodes"],
                "writer2_nodes": res2["written_nodes"],
                "final_row": final_row,
                "conflicts_logged": self.conflict_resolver.list_conflicts(),
                "consistency": consistency,
                "events": self.event_logger.list_lines(),
            }
        finally:
            self.restore_row(original)

    # ------------------------------------------------------------------
    # Case 3b: Concurrent UPDATE + DELETE to the same item from 2 nodes
    # ------------------------------------------------------------------
    def run_case_3b(
        self,
        store_id: int,
        isolation_level: str,
        hold_ms: int = 250,
        rep_delay_ms: int = 150,
    ) -> dict[str, Any]:
        self.replication_hook.set_isolation_level(isolation_level)
        self.event_logger.clear()
        self.conflict_resolver.clear_conflicts()
        owning_shard = self.router.resolve_shard(store_id)

        # Insert a disposable row so we never delete a real Sakila payment
        setup_wp = self._make_write_path("node1")
        ins = setup_wp.execute_insert(
            customer_name="TEMP_CASE3B",
            store_id=store_id,
            amount=Decimal("5.55"),
            payment_date=datetime.now().replace(microsecond=0),
        )
        temp_pid = ins["payment"]["payment_id"]
        self.event_logger.clear()
        self.conflict_resolver.clear_conflicts()

        extra_hold = min(30, max(10, rep_delay_ms // 3)) if rep_delay_ms > 0 else 0
        barrier = threading.Barrier(2)

        def do_update():
            wp = self._make_write_path("node1")
            barrier.wait()
            try:
                return wp.execute_update(
                    payment_id=temp_pid,
                    store_id=store_id,
                    customer_name="CASE3B_UPDATED",
                    amount=Decimal("88.88"),
                    hold_ms=hold_ms + extra_hold,
                    replication_delay_ms=rep_delay_ms,
                )
            except LookupError as exc:
                return {"error": str(exc)}

        def do_delete():
            wp = self._make_write_path(owning_shard)
            barrier.wait()
            try:
                return wp.execute_delete(
                    payment_id=temp_pid,
                    store_id=store_id,
                    hold_ms=hold_ms,
                    replication_delay_ms=rep_delay_ms,
                )
            except LookupError as exc:
                return {"error": str(exc)}

        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                f_upd = pool.submit(do_update)
                f_del = pool.submit(do_delete)
                upd_res = f_upd.result()
                del_res = f_del.result()

            consistency = self.verify_three_node_consistency(temp_pid, store_id)
            return {
                "case": "Case 3b (Concurrent Update + Delete)",
                "isolation_level": isolation_level,
                "passed": consistency["agreed"],
                "temp_payment_id": temp_pid,
                "update_outcome": upd_res.get("written_nodes", upd_res.get("error")),
                "delete_outcome": del_res.get("written_nodes", del_res.get("error")),
                "final_row": consistency["rows"]["node1"],
                "conflicts_logged": self.conflict_resolver.list_conflicts(),
                "consistency": consistency,
                "events": self.event_logger.list_lines(),
            }
        finally:
            self.cleanup_row(temp_pid, store_id)


def _print_result(res: dict[str, Any]) -> None:
    status = "PASS" if res["passed"] else "FAIL"
    print(f"\n[{status}] {res['case']} | Isolation: {res['isolation_level']}")
    print(f"  3-Node Check: {res['consistency']['details']} | Counts: {res['consistency']['counts']}")

    if "reads" in res:
        for r in res["reads"]:
            print(f"  {r['reader']}: {r['row']['customer_name']} (${r['row']['amount']:.2f}) in {r['elapsed_ms']} ms")
    elif "during_commit_same_node" in res:
        d_same = res["during_commit_same_node"]
        d_peer = res["during_commit_peer_node"]
        a_n1 = res["after_commit_node1"]
        a_sh = res["after_commit_shard"]
        print(f"  Original:           {res['original']['customer_name']} (${res['original']['amount']:.2f})")
        print(f"  During (same node): {d_same['row']['customer_name']} in {d_same['elapsed_ms']} ms (dirty_read={res['saw_dirty_read']})")
        print(f"  During (peer node): {d_peer['row']['customer_name']} in {d_peer['elapsed_ms']} ms")
        print(f"  After  (node1):     {a_n1['customer_name']} (${a_n1['amount']:.2f})")
        print(f"  After  (shard):     {a_sh['customer_name']} (${a_sh['amount']:.2f})")
    else:
        print(f"  Final row on node1: {res['final_row']}")
        print(f"  LWW conflicts logged: {len(res['conflicts_logged'])}")

    print("  Interleaving events:")
    for line in res["events"]:
        print(f"    {line}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Step 3 concurrency simulations.")
    parser.add_argument(
        "--isolation",
        default="all",
        help="Isolation level ('all' or one of READ UNCOMMITTED, READ COMMITTED, REPEATABLE READ, SERIALIZABLE).",
    )
    parser.add_argument(
        "--case",
        default="all",
        choices=("all", "1", "2", "3"),
        help="Which concurrency case to run (default: all).",
    )
    parser.add_argument("--payment-id", type=int, default=1, help="Payment ID to test (default: 1).")
    parser.add_argument("--hold-ms", type=int, default=400, help="Pre-commit hold in ms (default: 400).")
    parser.add_argument("--rep-delay-ms", type=int, default=150, help="Pre-replication delay in ms (default: 150).")
    parser.add_argument("--runs", type=int, default=1, help="Number of repetitions per isolation level (default: 1).")
    parser.add_argument("--log-file", default="", help="Optional file path to append interleaving events.")
    args = parser.parse_args()

    if args.isolation.strip().lower() == "all":
        levels = list(VALID_ISOLATION_LEVELS)
    else:
        lvl = args.isolation.strip().upper()
        if lvl not in VALID_ISOLATION_LEVELS:
            print(f"Invalid isolation level: {lvl}", file=sys.stderr)
            return 2
        levels = [lvl]

    conn_manager = NodeConnectionManager(NODE_CONFIGS)
    router = ShardRouter()
    rep_log = ReplicationLogStore(conn_manager)
    harness = ConcurrencyHarness(
        conn_manager=conn_manager,
        router=router,
        replication_log=rep_log,
        log_file=args.log_file or None,
    )

    seed_row = harness.fetch_row_direct("node1", args.payment_id)
    if seed_row is None:
        print(f"Payment #{args.payment_id} not found on node1.", file=sys.stderr)
        return 1
    store_id = int(seed_row["store_id"])

    all_results: list[dict[str, Any]] = []
    for run_idx in range(1, args.runs + 1):
        print(f"\n================ RUN {run_idx}/{args.runs} (payment_id={args.payment_id}, store_id={store_id}) ================")
        for lvl in levels:
            if args.case in ("all", "1"):
                res = harness.run_case_1(args.payment_id, store_id, lvl)
                all_results.append(res)
                _print_result(res)
            if args.case in ("all", "2"):
                res = harness.run_case_2(args.payment_id, store_id, lvl, hold_ms=args.hold_ms)
                all_results.append(res)
                _print_result(res)
            if args.case in ("all", "3"):
                res3a = harness.run_case_3a(
                    args.payment_id,
                    store_id,
                    lvl,
                    hold_ms=args.hold_ms,
                    rep_delay_ms=args.rep_delay_ms,
                )
                all_results.append(res3a)
                _print_result(res3a)

                res3b = harness.run_case_3b(
                    store_id,
                    lvl,
                    hold_ms=args.hold_ms,
                    rep_delay_ms=args.rep_delay_ms,
                )
                all_results.append(res3b)
                _print_result(res3b)

    passed = sum(1 for r in all_results if r["passed"])
    total = len(all_results)
    print(f"\n================ SUMMARY: {passed}/{total} PASSED ================")
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
