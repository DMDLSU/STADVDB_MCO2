"""Step 5 Test Script — Step 4, Case #4: Partition Node (Node 2 / Node 3) Recovery & Catch-Up.

MCO2 Specification Reference (Step 4, Case #4):
  "Node 2 or Node 3 is eventually recovers from failure (i.e., comes back online)
   and missed certain write (insert / update) transactions."

Test Design:
  - Exercises BOTH partition recoveries in every repetition:
      * Subcase 4A (`node2` Store 1 Fragment recovery): Simulates `node2` offline,
        executes concurrent Store 1 `INSERT` + `UPDATE` on `node1`, confirms `node2`
        missed both writes, brings `node2` online, and executes
        `RecoveryService.recover_node("node2")` concurrently with live reads.
      * Subcase 4B (`node3` Store 2 Fragment recovery): Simulates `node3` offline,
        executes concurrent Store 2 `INSERT` + `UPDATE` on `node1`, confirms `node3`
        missed both writes, brings `node3` online, and executes
        `RecoveryService.recover_node("node3")` concurrently with live reads.
  - Verifies idempotent re-execution (`0` entries on second recovery pass), `0`
    remaining incomplete entries in `node1` `replication_log`, and full 3-node
    convergence (`COUNT(node1) == COUNT(node2) + COUNT(node3)` and exact row match).

Usage (from repository root):
  python app/scripts/step5/test_step4_case4_partition_recovery.py --runs 3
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


def _run_partition_recovery_subcase(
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
    ins_label = f"S4C4_REC_INS_{partition_node.upper()}_R{run_idx}"
    upd_label = f"S4C4_REC_UPD_{partition_node.upper()}_R{run_idx}"

    try:
        # Phase 1: Partition offline while Central commits concurrent INSERT + UPDATE
        ctx.recovery_service.simulate_node_offline(
            partition_node, reason=f"Step 4 Case 4 run {run_idx} {partition_node} outage"
        )
        outage_barrier = threading.Barrier(2)

        def tx_ins() -> dict[str, Any]:
            wp = ctx.make_write_path("node1")
            outage_barrier.wait()
            return wp.execute_insert(
                customer_name=ins_label,
                store_id=store_id,
                amount=Decimal("58.40"),
                payment_date=now_dt,
            )

        def tx_upd() -> dict[str, Any]:
            wp = ctx.make_write_path("node1")
            outage_barrier.wait()
            return wp.execute_update(
                payment_id=target_pid,
                store_id=store_id,
                customer_name=upd_label,
                amount=Decimal("89.95"),
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_ins = pool.submit(tx_ins)
            f_upd = pool.submit(tx_upd)
            ins_res = f_ins.result()
            f_upd.result()

        inserted_pid = int(ins_res["payment"]["payment_id"])
        missed_before = (
            ctx.fetch_row_direct(partition_node, inserted_pid) is None
            and ctx.fetch_row_direct(partition_node, target_pid)["customer_name"] != upd_label
        )

        # Phase 2: Bring partition node back online & recover concurrently with live reads
        ctx.recovery_service.simulate_node_online(partition_node, auto_recover=False)
        rec_barrier = threading.Barrier(2)

        def do_recover():
            rec_barrier.wait()
            return ctx.recovery_service.recover_node(
                partition_node, trigger=f"step4_case4_{partition_node}_r{run_idx}"
            )

        def do_concurrent_read():
            svc = ctx.make_service("node1")
            rec_barrier.wait()
            return svc.get_payment_by_id(inserted_pid, log_tx=False)

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_rec = pool.submit(do_recover)
            f_rd = pool.submit(do_concurrent_read)
            rec_res = f_rec.result()
            live_read = f_rd.result()

        # Phase 3: Idempotency check + 3-node consistency check
        second_pass = ctx.recovery_service.recover_node(
            partition_node, trigger="idempotency_check"
        )
        rem_logs = ctx.replication_log.get_incomplete_entries("node1", partition_node)
        consistency = ctx.verify_three_node_consistency(
            [(inserted_pid, store_id), (target_pid, store_id)]
        )

        passed = (
            missed_before
            and rec_res.success
            and rec_res.replayed_ok >= 2
            and second_pass.success
            and second_pass.found_entries == 0
            and len(rem_logs) == 0
            and live_read is not None
            and consistency["passed"]
        )

        return {
            "partition_node": partition_node,
            "store_id": store_id,
            "passed": passed,
            "missed_before_recovery": missed_before,
            "replayed_ok": rec_res.replayed_ok,
            "replayed_skipped": rec_res.replayed_skipped,
            "replayed_failed": rec_res.replayed_failed,
            "recovery_duration_ms": rec_res.duration_ms,
            "idempotent_second_pass_found": second_pass.found_entries,
            "remaining_incomplete_logs": len(rem_logs),
            "consistency": consistency,
            "events": ctx.event_logger.list_lines(),
        }
    finally:
        ctx.recovery_hook.mark_online(partition_node)
        if inserted_pid is not None:
            ctx.delete_row_direct(inserted_pid, store_id=store_id)
        ctx.restore_row_direct(orig_row)


def run_step4_case4(
    ctx: ClusterTestContext,
    runs: int = 3,
    logger: Step5Logger | None = None,
) -> dict[str, Any]:
    store1_pid = ctx.get_first_payment_id("node2", store_id=1)
    store2_pid = ctx.get_first_payment_id("node3", store_id=2)

    if logger:
        logger.banner(
            f"STEP 4 — CASE #4: Partition Node (Node 2 & Node 3) Recovery & Catch-Up "
            f"(mode={ctx.mode}, runs={runs})"
        )

    iterations: list[dict[str, Any]] = []
    for run_idx in range(1, runs + 1):
        sub_n2 = _run_partition_recovery_subcase(ctx, run_idx, "node2", store1_pid)
        sub_n3 = _run_partition_recovery_subcase(ctx, run_idx, "node3", store2_pid)
        iter_passed = sub_n2["passed"] and sub_n3["passed"]

        iterations.append(
            {
                "run": run_idx,
                "passed": iter_passed,
                "subcase_node2": sub_n2,
                "subcase_node3": sub_n3,
            }
        )

        if logger:
            status = "PASS" if iter_passed else "FAIL"
            logger.log(f"\n[Run {run_idx}/{runs}] [{status}]")
            for sub in (sub_n2, sub_n3):
                logger.log(
                    f"  {sub['partition_node']} Recovery (store_id={sub['store_id']}): "
                    f"replayed_ok={sub['replayed_ok']} in {sub['recovery_duration_ms']}ms, "
                    f"remaining_incomplete={sub['remaining_incomplete_logs']}, "
                    f"idempotent_recheck_found={sub['idempotent_second_pass_found']}, "
                    f"3-node={sub['consistency']['summary']}"
                )
                for ev in sub["events"]:
                    logger.log(f"    {ev}")

    passed_count = sum(1 for it in iterations if it["passed"])
    overall_passed = passed_count == len(iterations)
    if logger:
        logger.log(
            f"\nStep 4 Case #4 Summary: {passed_count}/{len(iterations)} run(s) PASSED."
        )

    return {
        "test_id": "TC-S4-04",
        "name": "Step 4 Case #4 — Partition Node (Node 2 / Node 3) Recovery & Missed Write Replay",
        "mode": ctx.mode,
        "runs": runs,
        "passed": overall_passed,
        "passed_iterations": passed_count,
        "total_iterations": len(iterations),
        "iterations": iterations,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Step 5 Test Script: Step 4 Case #4 (Partition Node Recovery)."
    )
    parser.add_argument("--mode", choices=("auto", "live", "simulated"), default="auto")
    parser.add_argument("--runs", type=int, default=3, help="Repetitions (default: 3).")
    parser.add_argument(
        "--log-file",
        default=str(DEFAULT_LOG_DIR / "step4_case4_partition_recovery.log"),
    )
    args = parser.parse_args()

    logger = Step5Logger(args.log_file)
    ctx = build_cluster_context(mode=args.mode)
    result = run_step4_case4(ctx, runs=args.runs, logger=logger)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
