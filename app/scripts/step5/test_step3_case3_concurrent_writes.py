"""Step 5 Test Script — Step 3, Case #3: Concurrent Multi-Node Writes (UPDATE / DELETE).

MCO2 Specification Reference (Step 3, Case #3):
  "Concurrent transactions in two or more nodes are writing (update / delete)
   the same data item."

Test Design:
  - Subcase 3A (Concurrent UPDATE + UPDATE on Store 1 row across `node1` & `node2`):
      * Two threads synchronized via `threading.Barrier` simultaneously update the
        same Store 1 `payment_id` on `node1` and `node2` with pre-commit hold and
        replication delay so both commit locally before peer replication arrives.
      * Verifies `LastWriterWinsResolver` (`(timestamp, NODE_PRIORITY)`) deterministically
        converges `node1` and `node2` to the exact same winning value and logs the
        conflict event, while `node3` remains untouched.
  - Subcase 3B (Concurrent UPDATE + DELETE on Store 2 row across `node1` & `node3`):
      * Inserts a disposable Store 2 row (`node1` + `node3`), then fires simultaneous
        `UPDATE` on `node1` and `DELETE` on `node3` via `threading.Barrier`.
      * Verifies deterministic LWW convergence across all 3 nodes (either both `node1`
        and `node3` hold the updated row via `ON DUPLICATE KEY UPDATE` upsert, or both
        deleted the row cleanly).
  - Subcase 3C (Concurrent DELETE + DELETE across `node1` & `node2`):
      * Inserts a disposable Store 1 row, then fires simultaneous `DELETE` transactions
        on `node1` and `node2`; verifies idempotent deletion and 3-node consistency.

Usage (from repository root):
  python app/scripts/step5/test_step3_case3_concurrent_writes.py --runs 3
  python app/scripts/step5/test_step3_case3_concurrent_writes.py --runs 3 --isolation all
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
    VALID_ISOLATION_LEVELS,
    build_cluster_context,
)


def _run_subcase_3a_concurrent_updates(
    ctx: ClusterTestContext,
    payment_id: int,
    store_id: int,
    isolation_level: str,
    hold_ms: int,
    rep_delay_ms: int,
) -> dict[str, Any]:
    ctx.set_isolation_level(isolation_level)
    ctx.event_logger.clear()
    ctx.conflict_resolver.clear_conflicts()
    owning_shard = ctx.router.resolve_shard(store_id)
    original = ctx.fetch_row_direct("node1", payment_id)
    if original is None:
        raise LookupError(f"Seed row payment_id={payment_id} missing on node1")

    barrier = threading.Barrier(2)
    extra_hold = min(35, max(15, rep_delay_ms // 3)) if rep_delay_ms > 0 else 0

    def update_from(node_id: str, name: str, amt: Decimal, add_hold: int) -> dict[str, Any]:
        wp = ctx.make_write_path(node_id)
        barrier.wait()
        return wp.execute_update(
            payment_id=payment_id,
            store_id=store_id,
            customer_name=name,
            amount=amt,
            hold_ms=hold_ms + add_hold,
            replication_delay_ms=rep_delay_ms,
        )

    label_n1 = "S3C3A_WRITER_NODE1"
    label_sh = f"S3C3A_WRITER_{owning_shard.upper()}"

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(update_from, "node1", label_n1, Decimal("11.11"), 0)
            f2 = pool.submit(update_from, owning_shard, label_sh, Decimal("22.22"), extra_hold)
            res1 = f1.result()
            res2 = f2.result()

        consistency = ctx.verify_three_node_consistency([(payment_id, store_id)])
        final_row = ctx.fetch_row_direct("node1", payment_id)
        conflicts = ctx.conflict_resolver.list_conflicts()
        valid_winner = (
            final_row is not None
            and final_row["customer_name"] in (label_n1, label_sh)
        )

        return {
            "subcase": f"3A: Concurrent UPDATE(node1) + UPDATE({owning_shard})",
            "isolation_level": isolation_level,
            "passed": valid_winner and consistency["passed"] and len(conflicts) >= 1,
            "winner_row": final_row,
            "conflicts_count": len(conflicts),
            "conflicts": conflicts,
            "writer1_written_nodes": res1["written_nodes"],
            "writer2_written_nodes": res2["written_nodes"],
            "consistency": consistency,
            "events": ctx.event_logger.list_lines(),
        }
    finally:
        ctx.restore_row_direct(original)


def _run_subcase_3b_concurrent_update_and_delete(
    ctx: ClusterTestContext,
    store_id: int,
    isolation_level: str,
    hold_ms: int,
    rep_delay_ms: int,
) -> dict[str, Any]:
    ctx.set_isolation_level(isolation_level)
    owning_shard = ctx.router.resolve_shard(store_id)

    setup_wp = ctx.make_write_path("node1")
    ins = setup_wp.execute_insert(
        customer_name="S3C3B_TEMP_ROW",
        store_id=store_id,
        amount=Decimal("9.50"),
        payment_date=datetime.now().replace(microsecond=0),
    )
    temp_pid = int(ins["payment"]["payment_id"])
    ctx.event_logger.clear()
    ctx.conflict_resolver.clear_conflicts()

    barrier = threading.Barrier(2)
    extra_hold = min(35, max(15, rep_delay_ms // 3)) if rep_delay_ms > 0 else 0

    def writer_update() -> dict[str, Any]:
        wp = ctx.make_write_path("node1")
        barrier.wait()
        try:
            return wp.execute_update(
                payment_id=temp_pid,
                store_id=store_id,
                customer_name="S3C3B_UPDATED_WINNER",
                amount=Decimal("88.88"),
                hold_ms=hold_ms + extra_hold,
                replication_delay_ms=rep_delay_ms,
            )
        except LookupError as exc:
            return {"error": str(exc)}

    def writer_delete() -> dict[str, Any]:
        wp = ctx.make_write_path(owning_shard)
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
            f_upd = pool.submit(writer_update)
            f_del = pool.submit(writer_delete)
            upd_res = f_upd.result()
            del_res = f_del.result()

        consistency = ctx.verify_three_node_consistency([(temp_pid, store_id)])
        final_row = ctx.fetch_row_direct("node1", temp_pid)
        conflicts = ctx.conflict_resolver.list_conflicts()

        return {
            "subcase": f"3B: Concurrent UPDATE(node1) + DELETE({owning_shard})",
            "isolation_level": isolation_level,
            "temp_payment_id": temp_pid,
            "passed": consistency["passed"],
            "final_row": final_row,
            "converged_state": "UPDATED_SURVIVED" if final_row is not None else "DELETED",
            "conflicts_count": len(conflicts),
            "update_result": upd_res.get("written_nodes", upd_res.get("error")),
            "delete_result": del_res.get("written_nodes", del_res.get("error")),
            "consistency": consistency,
            "events": ctx.event_logger.list_lines(),
        }
    finally:
        ctx.delete_row_direct(temp_pid, store_id)


def _run_subcase_3c_concurrent_deletes(
    ctx: ClusterTestContext,
    store_id: int,
    isolation_level: str,
    hold_ms: int,
    rep_delay_ms: int,
) -> dict[str, Any]:
    ctx.set_isolation_level(isolation_level)
    owning_shard = ctx.router.resolve_shard(store_id)

    setup_wp = ctx.make_write_path("node1")
    ins = setup_wp.execute_insert(
        customer_name="S3C3C_TEMP_DUAL_DEL",
        store_id=store_id,
        amount=Decimal("14.25"),
        payment_date=datetime.now().replace(microsecond=0),
    )
    temp_pid = int(ins["payment"]["payment_id"])
    ctx.event_logger.clear()
    ctx.conflict_resolver.clear_conflicts()

    barrier = threading.Barrier(2)

    def delete_from(node_id: str) -> dict[str, Any]:
        wp = ctx.make_write_path(node_id)
        barrier.wait()
        try:
            return wp.execute_delete(
                payment_id=temp_pid,
                store_id=store_id,
                hold_ms=hold_ms,
                replication_delay_ms=rep_delay_ms,
            )
        except LookupError as exc:
            return {"lookup_error": str(exc)}

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(delete_from, "node1")
            f2 = pool.submit(delete_from, owning_shard)
            r1 = f1.result()
            r2 = f2.result()

        consistency = ctx.verify_three_node_consistency([(temp_pid, store_id)])
        absent_everywhere = (
            ctx.fetch_row_direct("node1", temp_pid) is None
            and ctx.fetch_row_direct(owning_shard, temp_pid) is None
        )

        return {
            "subcase": f"3C: Concurrent DELETE(node1) + DELETE({owning_shard})",
            "isolation_level": isolation_level,
            "temp_payment_id": temp_pid,
            "passed": absent_everywhere and consistency["passed"],
            "absent_everywhere": absent_everywhere,
            "writer1_outcome": r1.get("written_nodes", r1.get("lookup_error")),
            "writer2_outcome": r2.get("written_nodes", r2.get("lookup_error")),
            "consistency": consistency,
            "events": ctx.event_logger.list_lines(),
        }
    finally:
        ctx.delete_row_direct(temp_pid, store_id)


def run_step3_case3(
    ctx: ClusterTestContext,
    runs: int = 3,
    hold_ms: int = 200,
    rep_delay_ms: int = 120,
    isolation_levels: list[str] | None = None,
    logger: Step5Logger | None = None,
) -> dict[str, Any]:
    levels = isolation_levels or ["REPEATABLE READ"]
    store1_pid = ctx.get_first_payment_id("node2", store_id=1)

    if logger:
        logger.banner(
            f"STEP 3 — CASE #3: Concurrent Multi-Node Writes (mode={ctx.mode}, runs={runs})"
        )

    iterations: list[dict[str, Any]] = []
    for run_idx in range(1, runs + 1):
        for iso in levels:
            res_3a = _run_subcase_3a_concurrent_updates(
                ctx,
                payment_id=store1_pid,
                store_id=1,
                isolation_level=iso,
                hold_ms=hold_ms,
                rep_delay_ms=rep_delay_ms,
            )
            res_3b = _run_subcase_3b_concurrent_update_and_delete(
                ctx,
                store_id=2,  # Exercises Store 2 shard (node3) + Central (node1)
                isolation_level=iso,
                hold_ms=hold_ms,
                rep_delay_ms=rep_delay_ms,
            )
            res_3c = _run_subcase_3c_concurrent_deletes(
                ctx,
                store_id=1,
                isolation_level=iso,
                hold_ms=hold_ms,
                rep_delay_ms=rep_delay_ms,
            )
            iter_passed = res_3a["passed"] and res_3b["passed"] and res_3c["passed"]
            iterations.append(
                {
                    "run": run_idx,
                    "isolation_level": iso,
                    "passed": iter_passed,
                    "subcase_3a": res_3a,
                    "subcase_3b": res_3b,
                    "subcase_3c": res_3c,
                }
            )

            if logger:
                status = "PASS" if iter_passed else "FAIL"
                w_name = res_3a["winner_row"]["customer_name"] if res_3a["winner_row"] else "None"
                logger.log(f"\n[Run {run_idx}/{runs}] [{status}] Isolation: {iso}")
                logger.log(
                    f"  {res_3a['subcase']} -> winner={w_name}, "
                    f"conflicts={res_3a['conflicts_count']}, 3-node={res_3a['consistency']['summary']}"
                )
                for ev in res_3a["events"]:
                    logger.log(f"      {ev}")
                logger.log(
                    f"  {res_3b['subcase']} -> converged={res_3b['converged_state']}, "
                    f"conflicts={res_3b['conflicts_count']}, 3-node={res_3b['consistency']['summary']}"
                )
                for ev in res_3b["events"]:
                    logger.log(f"      {ev}")
                logger.log(
                    f"  {res_3c['subcase']} -> absent_everywhere={res_3c['absent_everywhere']}, "
                    f"3-node={res_3c['consistency']['summary']}"
                )
                for ev in res_3c["events"]:
                    logger.log(f"      {ev}")

    passed_count = sum(1 for it in iterations if it["passed"])
    overall_passed = passed_count == len(iterations)
    if logger:
        logger.log(
            f"\nStep 3 Case #3 Summary: {passed_count}/{len(iterations)} run(s) PASSED."
        )

    return {
        "test_id": "TC-S3-03",
        "name": "Step 3 Case #3 — Concurrent Multi-Node Writes (UPDATE/DELETE)",
        "mode": ctx.mode,
        "runs": runs,
        "hold_ms": hold_ms,
        "rep_delay_ms": rep_delay_ms,
        "isolation_levels": levels,
        "passed": overall_passed,
        "passed_iterations": passed_count,
        "total_iterations": len(iterations),
        "iterations": iterations,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Step 5 Test Script: Step 3 Case #3 (Concurrent Multi-Node Writes)."
    )
    parser.add_argument("--mode", choices=("auto", "live", "simulated"), default="auto")
    parser.add_argument("--runs", type=int, default=3, help="Repetitions (default: 3).")
    parser.add_argument("--hold-ms", type=int, default=200)
    parser.add_argument("--rep-delay-ms", type=int, default=120)
    parser.add_argument(
        "--isolation",
        default="REPEATABLE READ",
        help="Isolation level or 'all' (default: REPEATABLE READ).",
    )
    parser.add_argument(
        "--log-file",
        default=str(DEFAULT_LOG_DIR / "step3_case3_concurrent_writes.log"),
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
    result = run_step3_case3(
        ctx,
        runs=args.runs,
        hold_ms=args.hold_ms,
        rep_delay_ms=args.rep_delay_ms,
        isolation_levels=levels,
        logger=logger,
    )
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
