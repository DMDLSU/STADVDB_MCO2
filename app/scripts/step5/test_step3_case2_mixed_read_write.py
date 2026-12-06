"""Step 5 Test Script — Step 3, Case #2: Concurrent Writer (UPDATE / DELETE) + Readers.

MCO2 Specification Reference (Step 3, Case #2 & Isolation Level Note):
  "Case #2: At least one transaction in the three nodes is writing (update / delete)
   and the other concurrent transactions are reading the same data item."
  "Set the isolation level to one that can best support the highest volume of
   concurrent transactions while leaving the database in a consistent state."

Test Design:
  - Subcase 2A (UPDATE + Concurrent Readers across Central & Owning Shard):
      * Pre-opens reader sessions so TCP/TLS/session setup over WAN does not skew
        query-level timing.
      * Writer on `node1` locks `payment_id` with `SELECT ... FOR UPDATE`, updates
        `customer_name` and `amount`, holds transaction open for `hold_ms`, commits,
        and replicates to `node2`.
      * Same-node Reader (`node1`) and Peer-node Reader (`node2`) execute `SELECT`
        inside the open uncommitted transaction window (after `LOCK_ACQUIRED` and
        before `COMMIT`), and Post-Commit Readers read *after* commit + replication.
      * Evaluates isolation behavior empirically across all 4 levels:
          - `READ UNCOMMITTED`: dirty read observed before writer commits.
          - `READ COMMITTED` / `REPEATABLE READ`: dirty read prevented, non-blocking MVCC read.
          - `SERIALIZABLE`: same-node reader blocks behind `FOR UPDATE` until writer commits.
  - Subcase 2B (DELETE + Concurrent Readers across Owning Shard & Central):
      * Inserts a temporary Store 1 payment (`node1` + `node2`), then Writer on `node2`
        locks and executes `DELETE`, holds `hold_ms`, commits on `node2`, and replicates
        `DELETE` to `node1` while concurrent readers on `node2` & `node1` read *during*
        and *after* commit.
  - All seed rows are restored and temporary rows cleaned up in `finally` blocks.

Usage (from repository root):
  python app/scripts/step5/test_step3_case2_mixed_read_write.py --runs 3
  python app/scripts/step5/test_step3_case2_mixed_read_write.py --runs 3 --mode live --hold-ms 600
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

SCRIPT_DIR = Path(__file__).resolve().parent
APP_DIR = SCRIPT_DIR.parents[1]
for p in (str(APP_DIR), str(SCRIPT_DIR.parent)):
    if p not in sys.path:
        sys.path.insert(0, p)

from step5.cluster_env import (
    ClusterTestContext,
    DEFAULT_LOG_DIR,
    Step5Logger,
    VALID_ISOLATION_LEVELS,
    build_cluster_context,
)


def _wait_for_lock_acquired(
    ctx: ClusterTestContext, writer_node: str, op: str, timeout_s: float = 5.0
) -> None:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        events = ctx.event_logger.list_events()
        if any(
            e["node"] == writer_node and e["operation"] == op and e["event"] == "LOCK_ACQUIRED"
            for e in events
        ):
            return
        time.sleep(0.005)


def _has_writer_committed(ctx: ClusterTestContext, writer_node: str, op: str) -> bool:
    events = ctx.event_logger.list_events()
    return any(
        e["node"] == writer_node and e["operation"] == op and e["event"] == "COMMIT"
        for e in events
    )


def _run_subcase_2a_update_plus_readers(
    ctx: ClusterTestContext,
    payment_id: int,
    store_id: int,
    isolation_level: str,
    hold_ms: int,
) -> dict[str, Any]:
    ctx.set_isolation_level(isolation_level)
    ctx.event_logger.clear()
    owning_shard = ctx.router.resolve_shard(store_id)
    original = ctx.fetch_row_direct("node1", payment_id)
    if original is None:
        raise LookupError(f"Seed row payment_id={payment_id} missing on node1")

    new_name = f"S3C2_UPD_{isolation_level.replace(' ', '_')}"[:100]
    new_amount = Decimal("77.77")
    ready_barrier = threading.Barrier(3)
    post_lock_delay_s = min(hold_ms * 0.28, 160.0) / 1000.0

    def writer_task() -> dict[str, Any]:
        wp = ctx.make_write_path("node1")
        ready_barrier.wait()
        return wp.execute_update(
            payment_id=payment_id,
            store_id=store_id,
            customer_name=new_name,
            amount=new_amount,
            hold_ms=hold_ms,
        )

    def during_reader_task(node_id: str) -> dict[str, Any]:
        # Pre-open connection + SET SESSION ISOLATION LEVEL before starting race
        conn = ctx.conn_manager.get_connection(node_id, isolation_level)
        cursor = None
        try:
            ready_barrier.wait()
            _wait_for_lock_acquired(ctx, "node1", "UPDATE")
            time.sleep(post_lock_delay_s)

            cursor = conn.cursor(dictionary=True)
            t0 = time.perf_counter()
            cursor.execute(
                "SELECT payment_id, customer_name, store_id, amount, payment_date "
                "FROM store_payments WHERE payment_id = %s",
                (int(payment_id),),
            )
            raw_row = cursor.fetchone()
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)

            # Brief settle check to detect whether writer had to COMMIT before SELECT unblocked
            time.sleep(0.015)
            writer_committed_first = _has_writer_committed(ctx, "node1", "UPDATE")
            conn.commit()
            return {
                "node": node_id,
                "row": ctx.format_row(raw_row),
                "elapsed_ms": elapsed_ms,
                "writer_committed_before_return": writer_committed_first,
            }
        finally:
            if cursor is not None:
                cursor.close()
            conn.close()

    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_writer = pool.submit(writer_task)
            f_same = pool.submit(during_reader_task, "node1")
            f_peer = pool.submit(during_reader_task, owning_shard)
            write_res = f_writer.result()
            during_same = f_same.result()
            during_peer = f_peer.result()

        after_n1 = ctx.fetch_row_direct("node1", payment_id, isolation_level=isolation_level)
        after_shard = ctx.fetch_row_direct(owning_shard, payment_id, isolation_level=isolation_level)
        consistency = ctx.verify_three_node_consistency([(payment_id, store_id)])

        saw_dirty_read = (
            during_same["row"] is not None
            and during_same["row"]["customer_name"] == new_name
            and not during_same["writer_committed_before_return"]
        )
        reader_blocked = bool(during_same["writer_committed_before_return"])
        after_converged = (
            after_n1 is not None
            and after_n1["customer_name"] == new_name
            and after_n1 == after_shard
        )

        iso_behavior_valid = True
        if isolation_level in ("READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"):
            iso_behavior_valid = not saw_dirty_read

        return {
            "subcase": "2A: UPDATE(node1) + Concurrent Readers(node1, node2)",
            "isolation_level": isolation_level,
            "passed": after_converged and consistency["passed"] and iso_behavior_valid,
            "original_name": original["customer_name"],
            "written_name": new_name,
            "during_same_node": during_same,
            "during_peer_node": during_peer,
            "after_node1": after_n1,
            "after_shard": after_shard,
            "saw_dirty_read": saw_dirty_read,
            "reader_blocked_on_lock": reader_blocked,
            "written_nodes": write_res["written_nodes"],
            "consistency": consistency,
            "events": ctx.event_logger.list_lines(),
        }
    finally:
        ctx.restore_row_direct(original)


def _run_subcase_2b_delete_plus_readers(
    ctx: ClusterTestContext,
    store_id: int,
    isolation_level: str,
    hold_ms: int,
) -> dict[str, Any]:
    ctx.set_isolation_level(isolation_level)
    owning_shard = ctx.router.resolve_shard(store_id)

    setup_wp = ctx.make_write_path("node1")
    ins = setup_wp.execute_insert(
        customer_name="S3C2_TEMP_DELETE_TARGET",
        store_id=store_id,
        amount=Decimal("19.95"),
        payment_date=datetime.now().replace(microsecond=0),
    )
    temp_pid = int(ins["payment"]["payment_id"])
    ctx.event_logger.clear()

    ready_barrier = threading.Barrier(3)
    post_lock_delay_s = min(hold_ms * 0.28, 160.0) / 1000.0

    def deleter_task() -> dict[str, Any]:
        wp = ctx.make_write_path(owning_shard)
        ready_barrier.wait()
        return wp.execute_delete(
            payment_id=temp_pid,
            store_id=store_id,
            hold_ms=hold_ms,
        )

    def during_reader_task(node_id: str) -> dict[str, Any]:
        conn = ctx.conn_manager.get_connection(node_id, isolation_level)
        cursor = None
        try:
            ready_barrier.wait()
            _wait_for_lock_acquired(ctx, owning_shard, "DELETE")
            time.sleep(post_lock_delay_s)

            cursor = conn.cursor(dictionary=True)
            t0 = time.perf_counter()
            cursor.execute(
                "SELECT payment_id, customer_name, store_id, amount, payment_date "
                "FROM store_payments WHERE payment_id = %s",
                (int(temp_pid),),
            )
            raw_row = cursor.fetchone()
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)

            time.sleep(0.015)
            writer_committed_first = _has_writer_committed(ctx, owning_shard, "DELETE")
            conn.commit()
            return {
                "node": node_id,
                "row": ctx.format_row(raw_row),
                "elapsed_ms": elapsed_ms,
                "writer_committed_before_return": writer_committed_first,
            }
        finally:
            if cursor is not None:
                cursor.close()
            conn.close()

    try:
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_del = pool.submit(deleter_task)
            f_same = pool.submit(during_reader_task, owning_shard)
            f_peer = pool.submit(during_reader_task, "node1")
            del_res = f_del.result()
            during_same = f_same.result()
            during_peer = f_peer.result()

        after_n1 = ctx.fetch_row_direct("node1", temp_pid, isolation_level=isolation_level)
        after_shard = ctx.fetch_row_direct(owning_shard, temp_pid, isolation_level=isolation_level)
        consistency = ctx.verify_three_node_consistency([(temp_pid, store_id)])

        saw_dirty_delete = (
            during_same["row"] is None
            and not during_same["writer_committed_before_return"]
        )
        both_deleted_after = after_n1 is None and after_shard is None
        iso_behavior_valid = True
        if isolation_level in ("READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"):
            iso_behavior_valid = not saw_dirty_delete

        return {
            "subcase": f"2B: DELETE({owning_shard}) + Concurrent Readers({owning_shard}, node1)",
            "isolation_level": isolation_level,
            "temp_payment_id": temp_pid,
            "passed": both_deleted_after and consistency["passed"] and iso_behavior_valid,
            "during_same_node": during_same,
            "during_peer_node": during_peer,
            "after_node1": after_n1,
            "after_shard": after_shard,
            "saw_dirty_delete": saw_dirty_delete,
            "written_nodes": del_res["written_nodes"],
            "consistency": consistency,
            "events": ctx.event_logger.list_lines(),
        }
    finally:
        ctx.delete_row_direct(temp_pid, store_id)


def run_step3_case2(
    ctx: ClusterTestContext,
    runs: int = 3,
    hold_ms: int = 300,
    isolation_levels: list[str] | None = None,
    logger: Step5Logger | None = None,
) -> dict[str, Any]:
    levels = isolation_levels or list(VALID_ISOLATION_LEVELS)
    store1_pid = ctx.get_first_payment_id("node2", store_id=1)

    if logger:
        logger.banner(
            f"STEP 3 — CASE #2: Writer (UPDATE / DELETE) + Concurrent Readers "
            f"(mode={ctx.mode}, runs={runs}, hold_ms={hold_ms})"
        )

    iterations: list[dict[str, Any]] = []
    for run_idx in range(1, runs + 1):
        for iso in levels:
            res_2a = _run_subcase_2a_update_plus_readers(
                ctx, store1_pid, store_id=1, isolation_level=iso, hold_ms=hold_ms
            )
            res_2b = _run_subcase_2b_delete_plus_readers(
                ctx, store_id=1, isolation_level=iso, hold_ms=hold_ms
            )
            iter_passed = res_2a["passed"] and res_2b["passed"]
            iterations.append(
                {
                    "run": run_idx,
                    "isolation_level": iso,
                    "passed": iter_passed,
                    "subcase_2a": res_2a,
                    "subcase_2b": res_2b,
                }
            )

            if logger:
                status = "PASS" if iter_passed else "FAIL"
                d_same = res_2a["during_same_node"]
                d_name = d_same["row"]["customer_name"] if d_same["row"] else "None"
                del_same = res_2b["during_same_node"]
                if del_same["row"] is not None:
                    del_vis = "VISIBLE"
                elif res_2b["saw_dirty_delete"]:
                    del_vis = "DELETED(dirty)"
                else:
                    del_vis = "DELETED(after_lock_wait)"
                logger.log(f"\n[Run {run_idx}/{runs}] [{status}] Isolation: {iso}")
                logger.log(
                    f"  {res_2a['subcase']} -> during_same={d_name} ({d_same['elapsed_ms']}ms, "
                    f"dirty_read={res_2a['saw_dirty_read']}, blocked={res_2a['reader_blocked_on_lock']}), "
                    f"3-node={res_2a['consistency']['summary']}"
                )
                for ev in res_2a["events"]:
                    logger.log(f"      {ev}")
                logger.log(
                    f"  {res_2b['subcase']} -> during_same={del_vis} ({del_same['elapsed_ms']}ms, "
                    f"dirty_delete={res_2b['saw_dirty_delete']}), after_deleted={res_2b['after_node1'] is None}, "
                    f"3-node={res_2b['consistency']['summary']}"
                )
                for ev in res_2b["events"]:
                    logger.log(f"      {ev}")

    passed_count = sum(1 for it in iterations if it["passed"])
    overall_passed = passed_count == len(iterations)
    if logger:
        logger.log(
            f"\nStep 3 Case #2 Summary: {passed_count}/{len(iterations)} isolation-run(s) PASSED."
        )

    return {
        "test_id": "TC-S3-02",
        "name": "Step 3 Case #2 — Concurrent Writer (UPDATE/DELETE) + Readers",
        "mode": ctx.mode,
        "runs": runs,
        "hold_ms": hold_ms,
        "isolation_levels": levels,
        "passed": overall_passed,
        "passed_iterations": passed_count,
        "total_iterations": len(iterations),
        "iterations": iterations,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Step 5 Test Script: Step 3 Case #2 (Writer UPDATE/DELETE + Concurrent Readers)."
    )
    parser.add_argument("--mode", choices=("auto", "live", "simulated"), default="auto")
    parser.add_argument("--runs", type=int, default=3, help="Repetitions (default: 3).")
    parser.add_argument("--hold-ms", type=int, default=500, help="Writer pre-commit hold in ms.")
    parser.add_argument(
        "--isolation",
        default="all",
        help="Isolation level or 'all' (default: all 4 levels).",
    )
    parser.add_argument(
        "--log-file",
        default=str(DEFAULT_LOG_DIR / "step3_case2_mixed_read_write.log"),
    )
    args = parser.parse_args()

    if args.isolation.strip().lower() == "all":
        levels = list(VALID_ISOLATION_LEVELS)
    else:
        lvl = args.isolation.strip().upper()
        if lvl not in VALID_ISOLATION_LEVELS:
            print(f"Invalid isolation level: {lvl}", file=sys.stderr)
            return 2
        levels = [lvl]

    logger = Step5Logger(args.log_file)
    ctx = build_cluster_context(mode=args.mode)
    result = run_step3_case2(
        ctx, runs=args.runs, hold_ms=args.hold_ms, isolation_levels=levels, logger=logger
    )
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
