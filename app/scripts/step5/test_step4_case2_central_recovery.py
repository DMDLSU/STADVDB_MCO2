"""Step 5 Test Script — Step 4, Case #2: Central Node Recovery & Missed Write Replay.

MCO2 Specification Reference (Step 4, Case #2):
  "The central node eventually recovers from failure (i.e., comes back online)
   and missed certain write (insert / update) transactions."

Test Design:
  - Phase 1 (Outage): Simulates `node1` crash and executes 4 concurrent write
    transactions across `node2` (`INSERT` + `UPDATE` for Store 1) and `node3`
    (`INSERT` + `UPDATE` for Store 2), confirming `node1` missed all 4 writes.
  - Phase 2 (Concurrent Recovery): Brings `node1` back online and runs
    `RecoveryService.recover_node("node1")` concurrently via `threading.Barrier`
    alongside live `READ` requests on `node1` and `node2`.
  - Phase 3 (Idempotency & 3-Node Convergence): Runs a second recovery pass to
    prove idempotent replay (`found_entries == 0`), verifies `0` incomplete rows
    remain in `node2` and `node3` `replication_log` tables, and asserts full
    3-node convergence (`COUNT(node1) == COUNT(node2) + COUNT(node3)` and exact
    row-level equality across all 4 affected rows).

Usage (from repository root):
  python app/scripts/step5/test_step4_case2_central_recovery.py --runs 3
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


def _run_single_case2(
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
        # Phase 1: Central (node1) offline while node2 & node3 commit INSERT + UPDATE
        ctx.recovery_service.simulate_node_offline(
            "node1", reason=f"Step 4 Case 2 run {run_idx} central outage"
        )
        outage_barrier = threading.Barrier(4)

        def ins_n2() -> dict[str, Any]:
            wp = ctx.make_write_path("node2")
            outage_barrier.wait()
            return wp.execute_insert(
                customer_name=f"S4C2_REC_INS_N2_R{run_idx}",
                store_id=1,
                amount=Decimal("24.50"),
                payment_date=now_dt,
            )

        def upd_n2() -> dict[str, Any]:
            wp = ctx.make_write_path("node2")
            outage_barrier.wait()
            return wp.execute_update(
                payment_id=store1_pid,
                store_id=1,
                customer_name=f"S4C2_REC_UPD_N2_R{run_idx}",
                amount=Decimal("34.50"),
            )

        def ins_n3() -> dict[str, Any]:
            wp = ctx.make_write_path("node3")
            outage_barrier.wait()
            return wp.execute_insert(
                customer_name=f"S4C2_REC_INS_N3_R{run_idx}",
                store_id=2,
                amount=Decimal("44.50"),
                payment_date=now_dt,
            )

        def upd_n3() -> dict[str, Any]:
            wp = ctx.make_write_path("node3")
            outage_barrier.wait()
            return wp.execute_update(
                payment_id=store2_pid,
                store_id=2,
                customer_name=f"S4C2_REC_UPD_N3_R{run_idx}",
                amount=Decimal("54.50"),
            )

        with ThreadPoolExecutor(max_workers=4) as pool:
            f1 = pool.submit(ins_n2)
            f2 = pool.submit(upd_n2)
            f3 = pool.submit(ins_n3)
            f4 = pool.submit(upd_n3)
            r_ins_n2 = f1.result()
            f2.result()
            r_ins_n3 = f3.result()
            f4.result()

        ins_s1_pid = int(r_ins_n2["payment"]["payment_id"])
        ins_s2_pid = int(r_ins_n3["payment"]["payment_id"])

        missed_before_recovery = (
            ctx.fetch_row_direct("node1", ins_s1_pid) is None
            and ctx.fetch_row_direct("node1", ins_s2_pid) is None
        )

        # Phase 2: Bring node1 online and recover concurrently with live reads
        ctx.recovery_service.simulate_node_online("node1", auto_recover=False)
        rec_barrier = threading.Barrier(3)

        def run_recovery():
            rec_barrier.wait()
            return ctx.recovery_service.recover_node("node1", trigger=f"step4_case2_r{run_idx}")

        def reader_n2():
            svc = ctx.make_service("node2")
            rec_barrier.wait()
            return svc.get_payment_by_id(ins_s1_pid, log_tx=False)

        def reader_n3():
            svc = ctx.make_service("node3")
            rec_barrier.wait()
            return svc.get_payment_by_id(ins_s2_pid, log_tx=False)

        with ThreadPoolExecutor(max_workers=3) as pool:
            f_rec = pool.submit(run_recovery)
            f_rn2 = pool.submit(reader_n2)
            f_rn3 = pool.submit(reader_n3)
            rec_res = f_rec.result()
            live_r1 = f_rn2.result()
            live_r2 = f_rn3.result()

        # Phase 3: Idempotent second pass + 3-node consistency check
        second_pass = ctx.recovery_service.recover_node("node1", trigger="idempotency_check")
        rem_n2 = ctx.replication_log.get_incomplete_entries("node2", "node1")
        rem_n3 = ctx.replication_log.get_incomplete_entries("node3", "node1")

        consistency = ctx.verify_three_node_consistency(
            [
                (ins_s1_pid, 1),
                (store1_pid, 1),
                (ins_s2_pid, 2),
                (store2_pid, 2),
            ]
        )

        passed = (
            missed_before_recovery
            and rec_res.success
            and rec_res.replayed_ok >= 4
            and second_pass.success
            and second_pass.found_entries == 0
            and len(rem_n2) == 0
            and len(rem_n3) == 0
            and live_r1 is not None
            and live_r2 is not None
            and consistency["passed"]
        )

        return {
            "run": run_idx,
            "passed": passed,
            "missed_before_recovery": missed_before_recovery,
            "replayed_ok": rec_res.replayed_ok,
            "replayed_skipped": rec_res.replayed_skipped,
            "replayed_failed": rec_res.replayed_failed,
            "recovery_duration_ms": rec_res.duration_ms,
            "idempotent_second_pass_found": second_pass.found_entries,
            "remaining_incomplete_logs": len(rem_n2) + len(rem_n3),
            "consistency": consistency,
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


def run_step4_case2(
    ctx: ClusterTestContext,
    runs: int = 3,
    logger: Step5Logger | None = None,
) -> dict[str, Any]:
    store1_pid = ctx.get_first_payment_id("node2", store_id=1)
    store2_pid = ctx.get_first_payment_id("node3", store_id=2)

    if logger:
        logger.banner(
            f"STEP 4 — CASE #2: Central Node 1 Recovery & Missed Write Catch-Up "
            f"(mode={ctx.mode}, runs={runs})"
        )

    iterations: list[dict[str, Any]] = []
    for run_idx in range(1, runs + 1):
        res = _run_single_case2(ctx, run_idx, store1_pid, store2_pid)
        iterations.append(res)

        if logger:
            status = "PASS" if res["passed"] else "FAIL"
            logger.log(
                f"\n[Run {run_idx}/{runs}] [{status}] "
                f"replayed_ok={res['replayed_ok']} in {res['recovery_duration_ms']}ms, "
                f"remaining_incomplete={res['remaining_incomplete_logs']}, "
                f"idempotent_recheck_found={res['idempotent_second_pass_found']}, "
                f"3-node={res['consistency']['summary']}"
            )
            for ev in res["events"]:
                logger.log(f"    {ev}")

    passed_count = sum(1 for it in iterations if it["passed"])
    overall_passed = passed_count == len(iterations)
    if logger:
        logger.log(
            f"\nStep 4 Case #2 Summary: {passed_count}/{len(iterations)} run(s) PASSED."
        )

    return {
        "test_id": "TC-S4-02",
        "name": "Step 4 Case #2 — Central Node (Node 1) Recovery & Missed Write Replay",
        "mode": ctx.mode,
        "runs": runs,
        "passed": overall_passed,
        "passed_iterations": passed_count,
        "total_iterations": len(iterations),
        "iterations": iterations,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Step 5 Test Script: Step 4 Case #2 (Central Node Recovery)."
    )
    parser.add_argument("--mode", choices=("auto", "live", "simulated"), default="auto")
    parser.add_argument("--runs", type=int, default=3, help="Repetitions (default: 3).")
    parser.add_argument(
        "--log-file",
        default=str(DEFAULT_LOG_DIR / "step4_case2_central_recovery.log"),
    )
    args = parser.parse_args()

    logger = Step5Logger(args.log_file)
    ctx = build_cluster_context(mode=args.mode)
    result = run_step4_case2(ctx, runs=args.runs, logger=logger)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
