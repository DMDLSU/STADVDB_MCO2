"""Step 5 Test Script — Step 4, Case #3: Replication Failure from Central to Partition (Node 1 -> Node 2/3).

MCO2 Specification Reference (Step 4, Case #3):
  "When attempting to replicate the transaction from central node to either
   Node 2 or Node 3, the transaction fails in writing (insert / update) to
   Node 2 or Node 3."

Test Design:
  - Exercises BOTH partition failure targets in every repetition:
      * Subcase 3A (`node2` Store 1 Fragment offline): Concurrent `INSERT` (Store 1)
        on `node1`, `UPDATE` (Store 1) on `node1`, and `READ` via `node2` (demonstrating
        transparent read failover from offline `node2` to `node1`).
      * Subcase 3B (`node3` Store 2 Fragment offline): Concurrent `INSERT` (Store 2)
        on `node1`, `UPDATE` (Store 2) on `node1`, and `READ` via `node3` (demonstrating
        transparent read failover from offline `node3` to `node1`).
  - Verifies:
      * Primary `INSERT` and `UPDATE` transactions commit on `node1` with
        `failed_nodes == [partition_node]`.
      * `node1` persists `status = 'failed'` entries in `replication_log` targeting
        the downed partition node.
      * The downed partition node does NOT yet contain the inserted or updated rows.
      * Users connected to the downed partition node remain shielded via `node1` failover.

Usage (from repository root):
  python app/scripts/step5/test_step4_case3_partition_replication_failure.py --runs 3
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import sys
import threading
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
    build_cluster_context,
)


def _run_partition_failure_subcase(
    ctx: ClusterTestContext,
    run_idx: int,
    partition_node: str,
    target_pid: int,
) -> dict[str, Any]:
    store_id = 1 if partition_node == "node2" else 2
    ctx.set_isolation_level("REPEATABLE READ")
    ctx.event_logger.clear()
    orig_row = ctx.fetch_row_direct(partition_node, target_pid)
    assert orig_row is not None

    inserted_pid: int | None = None
    now_dt = datetime.now().replace(microsecond=0)
    ins_label = f"S4C3_INS_{partition_node.upper()}_R{run_idx}"
    upd_label = f"S4C3_UPD_{partition_node.upper()}_R{run_idx}"

    try:
        ctx.recovery_service.simulate_node_offline(
            partition_node, reason=f"Step 4 Case 3 run {run_idx} {partition_node} crash"
        )
        barrier = threading.Barrier(3)

        def tx_insert_central() -> dict[str, Any]:
            wp = ctx.make_write_path("node1")
            barrier.wait()
            return wp.execute_insert(
                customer_name=ins_label,
                store_id=store_id,
                amount=Decimal("48.25"),
                payment_date=now_dt,
            )

        def tx_update_central() -> dict[str, Any]:
            wp = ctx.make_write_path("node1")
            barrier.wait()
            return wp.execute_update(
                payment_id=target_pid,
                store_id=store_id,
                customer_name=upd_label,
                amount=Decimal("79.99"),
            )

        def tx_read_from_downed_shard() -> dict[str, Any] | None:
            # User hits downed shard's service -> shields user by falling back to node1
            svc = ctx.make_service(partition_node)
            barrier.wait()
            return svc.get_payment_by_id(target_pid, log_tx=False)

        with ThreadPoolExecutor(max_workers=3) as pool:
            f_ins = pool.submit(tx_insert_central)
            f_upd = pool.submit(tx_update_central)
            f_read = pool.submit(tx_read_from_downed_shard)
            ins_res = f_ins.result()
            upd_res = f_upd.result()
            read_res = f_read.result()

        inserted_pid = int(ins_res["payment"]["payment_id"])

        n1_queued = ctx.replication_log.get_incomplete_entries("node1", partition_node)
        shard_missed_insert = ctx.fetch_row_direct(partition_node, inserted_pid) is None
        shard_missed_update = (
            ctx.fetch_row_direct(partition_node, target_pid)["customer_name"] != upd_label
        )
        central_committed_both = (
            ctx.fetch_row_direct("node1", inserted_pid) is not None
            and ctx.fetch_row_direct("node1", target_pid)["customer_name"] == upd_label
        )
        expected_cids = {ins_res["change_id"], upd_res["change_id"]}
        logs_recorded_failed = expected_cids.issubset(
            {e["change_id"] for e in n1_queued if e["status"] == "failed"}
        )

        passed = (
            ins_res["primary_node"] == "node1"
            and ins_res["failed_nodes"] == [partition_node]
            and upd_res["primary_node"] == "node1"
            and upd_res["failed_nodes"] == [partition_node]
            and central_committed_both
            and shard_missed_insert
            and shard_missed_update
            and logs_recorded_failed
            and read_res is not None
        )

        return {
            "partition_node": partition_node,
            "store_id": store_id,
            "passed": passed,
            "central_committed_both": central_committed_both,
            "shard_missed_insert": shard_missed_insert,
            "shard_missed_update": shard_missed_update,
            "node1_failed_log_count": len(n1_queued),
            "read_failover_available": read_res is not None,
            "inserted_payment_id": inserted_pid,
            "updated_payment_id": target_pid,
            "events": ctx.event_logger.list_lines(),
        }
    finally:
        ctx.recovery_hook.mark_online(partition_node)
        if inserted_pid is not None:
            ctx.delete_row_direct(inserted_pid, store_id=store_id)
        ctx.restore_row_direct(orig_row)
        ctx.mark_incomplete_logs_resolved_for_cleanup(("node1",))


def run_step4_case3(
    ctx: ClusterTestContext,
    runs: int = 3,
    logger: Step5Logger | None = None,
) -> dict[str, Any]:
    store1_pid = ctx.get_first_payment_id("node2", store_id=1)
    store2_pid = ctx.get_first_payment_id("node3", store_id=2)

    if logger:
        logger.banner(
            f"STEP 4 — CASE #3: Replication Failure from Central Node 1 -> Node 2 / Node 3 "
            f"(mode={ctx.mode}, runs={runs})"
        )

    iterations: list[dict[str, Any]] = []
    for run_idx in range(1, runs + 1):
        sub_n2 = _run_partition_failure_subcase(ctx, run_idx, "node2", store1_pid)
        sub_n3 = _run_partition_failure_subcase(ctx, run_idx, "node3", store2_pid)
        clean_check = ctx.verify_three_node_consistency([(store1_pid, 1), (store2_pid, 2)])
        iter_passed = sub_n2["passed"] and sub_n3["passed"] and clean_check["passed"]

        entry = {
            "run": run_idx,
            "passed": iter_passed,
            "subcase_node2": sub_n2,
            "subcase_node3": sub_n3,
            "post_cleanup_3node_clean": clean_check["passed"],
        }
        iterations.append(entry)

        if logger:
            status = "PASS" if iter_passed else "FAIL"
            logger.log(f"\n[Run {run_idx}/{runs}] [{status}]")
            for sub in (sub_n2, sub_n3):
                pnode = sub["partition_node"]
                logger.log(
                    f"  Central -> {pnode} (store_id={sub['store_id']}): "
                    f"central_committed={sub['central_committed_both']}, "
                    f"missed_ins={sub['shard_missed_insert']}, missed_upd={sub['shard_missed_update']}, "
                    f"node1_failed_logs={sub['node1_failed_log_count']}, "
                    f"read_failover={sub['read_failover_available']}"
                )
                for ev in sub["events"]:
                    logger.log(f"    {ev}")

    passed_count = sum(1 for it in iterations if it["passed"])
    overall_passed = passed_count == len(iterations)
    if logger:
        logger.log(
            f"\nStep 4 Case #3 Summary: {passed_count}/{len(iterations)} run(s) PASSED."
        )

    return {
        "test_id": "TC-S4-03",
        "name": "Step 4 Case #3 — Central (Node 1) to Partition (Node 2 / Node 3) Replication Failure",
        "mode": ctx.mode,
        "runs": runs,
        "passed": overall_passed,
        "passed_iterations": passed_count,
        "total_iterations": len(iterations),
        "iterations": iterations,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Step 5 Test Script: Step 4 Case #3 (Central -> Partition Replication Failure)."
    )
    parser.add_argument("--mode", choices=("auto", "live", "simulated"), default="auto")
    parser.add_argument("--runs", type=int, default=3, help="Repetitions (default: 3).")
    parser.add_argument(
        "--log-file",
        default=str(DEFAULT_LOG_DIR / "step4_case3_partition_replication_failure.log"),
    )
    args = parser.parse_args()

    logger = Step5Logger(args.log_file)
    ctx = build_cluster_context(mode=args.mode)
    result = run_step4_case3(ctx, runs=args.runs, logger=logger)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
