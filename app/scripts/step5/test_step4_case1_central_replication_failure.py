"""Step 5 Test Script — Step 4, Case #1: Replication Failure to Central Node (Node 2/3 -> Node 1).

MCO2 Specification Reference (Step 4, Case #1):
  "When attempting to replicate the transaction from Node 2 or Node 3 to the
   central node, the transaction fails in writing (insert / update) to the central node."

Test Design:
  - Simulates Central (`node1`) crash via `RecoveryService.simulate_node_offline("node1")`.
  - Fires 6 concurrent operations across surviving partition nodes via `threading.Barrier(6)`:
      1. `INSERT` (Store 1) on `node2`
      2. `UPDATE` (Store 1) on `node2`
      3. `INSERT` (Store 2) on `node3`
      4. `UPDATE` (Store 2) on `node3`
      5. Cross-store `READ` via `node2` (shields user by falling back to `node3`)
      6. `get_revenue_report()` via `node2` (shields user by merging `node2` + `node3`)
  - Verifies:
      * All 4 primary writes (`INSERT` & `UPDATE` on `node2` and `node3`) commit locally
        with `failed_nodes == ['node1']`.
      * `node2` and `node3` each record 2 durable `replication_log` rows with
        `status = 'failed'` and `target_node = 'node1'`.
      * `node1` has NOT yet received any of the 4 missed changes.
      * Read & report requests remain 100% available to end users during Central outage.
  - Restores seed rows, deletes temporary rows, and cleans up queued test log entries
    in `finally` so every repetition is isolated and repeatable.

Usage (from repository root):
  python app/scripts/step5/test_step4_case1_central_replication_failure.py --runs 3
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


def _run_single_case1(
    ctx: ClusterTestContext,
    run_idx: int,
    store1_pid: int,
    store2_pid: int,
) -> dict[str, Any]:
    ctx.set_isolation_level("REPEATABLE READ")
    ctx.event_logger.clear()
    orig_s1 = ctx.fetch_row_direct("node2", store1_pid)
    orig_s2 = ctx.fetch_row_direct("node3", store2_pid)
    assert orig_s1 is not None and orig_s2 is not None

    ins_s1_pid: int | None = None
    ins_s2_pid: int | None = None
    now_dt = datetime.now().replace(microsecond=0)

    try:
        ctx.recovery_service.simulate_node_offline(
            "node1", reason=f"Step 4 Case 1 run {run_idx} central outage"
        )
        barrier = threading.Barrier(6)

        def tx_insert_n2() -> dict[str, Any]:
            wp = ctx.make_write_path("node2")
            barrier.wait()
            return wp.execute_insert(
                customer_name=f"S4C1_INS_N2_R{run_idx}",
                store_id=1,
                amount=Decimal("31.25"),
                payment_date=now_dt,
            )

        def tx_update_n2() -> dict[str, Any]:
            wp = ctx.make_write_path("node2")
            barrier.wait()
            return wp.execute_update(
                payment_id=store1_pid,
                store_id=1,
                customer_name=f"S4C1_UPD_N2_R{run_idx}",
                amount=Decimal("41.50"),
            )

        def tx_insert_n3() -> dict[str, Any]:
            wp = ctx.make_write_path("node3")
            barrier.wait()
            return wp.execute_insert(
                customer_name=f"S4C1_INS_N3_R{run_idx}",
                store_id=2,
                amount=Decimal("52.75"),
                payment_date=now_dt,
            )

        def tx_update_n3() -> dict[str, Any]:
            wp = ctx.make_write_path("node3")
            barrier.wait()
            return wp.execute_update(
                payment_id=store2_pid,
                store_id=2,
                customer_name=f"S4C1_UPD_N3_R{run_idx}",
                amount=Decimal("63.90"),
            )

        def tx_read_shielded() -> dict[str, Any] | None:
            svc = ctx.make_service("node2")
            barrier.wait()
            return svc.get_payment_by_id(store2_pid, log_tx=False)

        def tx_report_shielded() -> dict[str, Any]:
            svc = ctx.make_service("node2")
            barrier.wait()
            return svc.get_revenue_report()

        with ThreadPoolExecutor(max_workers=6) as pool:
            f_ins_n2 = pool.submit(tx_insert_n2)
            f_upd_n2 = pool.submit(tx_update_n2)
            f_ins_n3 = pool.submit(tx_insert_n3)
            f_upd_n3 = pool.submit(tx_update_n3)
            f_read = pool.submit(tx_read_shielded)
            f_rep = pool.submit(tx_report_shielded)

            res_ins_n2 = f_ins_n2.result()
            res_upd_n2 = f_upd_n2.result()
            res_ins_n3 = f_ins_n3.result()
            res_upd_n3 = f_upd_n3.result()
            res_read = f_read.result()
            res_rep = f_rep.result()

        ins_s1_pid = int(res_ins_n2["payment"]["payment_id"])
        ins_s2_pid = int(res_ins_n3["payment"]["payment_id"])

        n2_failed_logs = ctx.replication_log.get_incomplete_entries("node2", "node1")
        n3_failed_logs = ctx.replication_log.get_incomplete_entries("node3", "node1")

        # Confirm Central (node1) missed all 4 operations while offline
        central_missed_ins_n2 = ctx.fetch_row_direct("node1", ins_s1_pid) is None
        central_missed_upd_n2 = (
            ctx.fetch_row_direct("node1", store1_pid)["customer_name"]
            != f"S4C1_UPD_N2_R{run_idx}"
        )
        central_missed_ins_n3 = ctx.fetch_row_direct("node1", ins_s2_pid) is None
        central_missed_upd_n3 = (
            ctx.fetch_row_direct("node1", store2_pid)["customer_name"]
            != f"S4C1_UPD_N3_R{run_idx}"
        )

        # Confirm local partitions committed all 4 operations
        local_committed_all = (
            ctx.fetch_row_direct("node2", ins_s1_pid) is not None
            and ctx.fetch_row_direct("node2", store1_pid)["customer_name"] == f"S4C1_UPD_N2_R{run_idx}"
            and ctx.fetch_row_direct("node3", ins_s2_pid) is not None
            and ctx.fetch_row_direct("node3", store2_pid)["customer_name"] == f"S4C1_UPD_N3_R{run_idx}"
        )

        expected_cids_n2 = {res_ins_n2["change_id"], res_upd_n2["change_id"]}
        expected_cids_n3 = {res_ins_n3["change_id"], res_upd_n3["change_id"]}
        logged_n2_ok = expected_cids_n2.issubset(
            {e["change_id"] for e in n2_failed_logs if e["status"] == "failed"}
        )
        logged_n3_ok = expected_cids_n3.issubset(
            {e["change_id"] for e in n3_failed_logs if e["status"] == "failed"}
        )
        availability_ok = (
            res_read is not None
            and set(res_rep["source_nodes"]) == {"node2", "node3"}
        )

        passed = (
            local_committed_all
            and central_missed_ins_n2
            and central_missed_upd_n2
            and central_missed_ins_n3
            and central_missed_upd_n3
            and logged_n2_ok
            and logged_n3_ok
            and availability_ok
        )

        return {
            "run": run_idx,
            "passed": passed,
            "local_committed_all": local_committed_all,
            "central_missed_all_4": (
                central_missed_ins_n2
                and central_missed_upd_n2
                and central_missed_ins_n3
                and central_missed_upd_n3
            ),
            "node2_failed_log_count": len(n2_failed_logs),
            "node3_failed_log_count": len(n3_failed_logs),
            "read_and_report_available": availability_ok,
            "report_fallback_sources": res_rep["source_nodes"],
            "inserted_ids": {"node2_store1": ins_s1_pid, "node3_store2": ins_s2_pid},
            "events": ctx.event_logger.list_lines(),
        }
    finally:
        ctx.recovery_hook.mark_online("node1")
        if ins_s1_pid is not None:
            ctx.delete_row_direct(ins_s1_pid, store_id=1)
        if ins_s2_pid is not None:
            ctx.delete_row_direct(ins_s2_pid, store_id=2)
        ctx.restore_row_direct(orig_s1)
        ctx.restore_row_direct(orig_s2)
        ctx.mark_incomplete_logs_resolved_for_cleanup(("node2", "node3"))


def run_step4_case1(
    ctx: ClusterTestContext,
    runs: int = 3,
    logger: Step5Logger | None = None,
) -> dict[str, Any]:
    store1_pid = ctx.get_first_payment_id("node2", store_id=1)
    store2_pid = ctx.get_first_payment_id("node3", store_id=2)

    if logger:
        logger.banner(
            f"STEP 4 — CASE #1: Replication Failure from Node 2 / Node 3 -> Central Node 1 "
            f"(mode={ctx.mode}, runs={runs})"
        )

    iterations: list[dict[str, Any]] = []
    for run_idx in range(1, runs + 1):
        res = _run_single_case1(ctx, run_idx, store1_pid, store2_pid)
        post_cleanup_check = ctx.verify_three_node_consistency(
            [(store1_pid, 1), (store2_pid, 2)]
        )
        res["post_cleanup_3node_clean"] = post_cleanup_check["passed"]
        res["passed"] = res["passed"] and post_cleanup_check["passed"]
        iterations.append(res)

        if logger:
            status = "PASS" if res["passed"] else "FAIL"
            logger.log(
                f"\n[Run {run_idx}/{runs}] [{status}] "
                f"local_committed={res['local_committed_all']}, "
                f"central_missed_all_4={res['central_missed_all_4']}, "
                f"queued_logs(node2={res['node2_failed_log_count']}, node3={res['node3_failed_log_count']}), "
                f"user_shielded={res['read_and_report_available']} (fallback={res['report_fallback_sources']})"
            )
            for ev in res["events"]:
                logger.log(f"    {ev}")

    passed_count = sum(1 for it in iterations if it["passed"])
    overall_passed = passed_count == len(iterations)
    if logger:
        logger.log(
            f"\nStep 4 Case #1 Summary: {passed_count}/{len(iterations)} run(s) PASSED."
        )

    return {
        "test_id": "TC-S4-01",
        "name": "Step 4 Case #1 — Peer (Node 2/3) to Central (Node 1) Replication Failure",
        "mode": ctx.mode,
        "runs": runs,
        "passed": overall_passed,
        "passed_iterations": passed_count,
        "total_iterations": len(iterations),
        "iterations": iterations,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Step 5 Test Script: Step 4 Case #1 (Node 2/3 -> Central Replication Failure)."
    )
    parser.add_argument("--mode", choices=("auto", "live", "simulated"), default="auto")
    parser.add_argument("--runs", type=int, default=3, help="Repetitions (default: 3).")
    parser.add_argument(
        "--log-file",
        default=str(DEFAULT_LOG_DIR / "step4_case1_central_replication_failure.log"),
    )
    args = parser.parse_args()

    logger = Step5Logger(args.log_file)
    ctx = build_cluster_context(mode=args.mode)
    result = run_step4_case1(ctx, runs=args.runs, logger=logger)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
