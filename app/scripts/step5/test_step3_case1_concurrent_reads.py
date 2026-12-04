"""Step 5 Test Script — Step 3, Case #1: Concurrent Multi-Node Reads.

MCO2 Specification Reference (Step 3, Case #1):
  "Concurrent transactions in two or more nodes are reading the same data item."

Test Design:
  - Subcase 1A (Store 1 row): 3 concurrent reader threads synchronized via
    `threading.Barrier` execute `PaymentService.get_payment_by_id()` simultaneously
    across `node1` (Central), `node2` (Store 1 Fragment), and `node3` (cross-shard
    transparent read routed to `node1`).
  - Subcase 1B (Store 2 row): 3 concurrent reader threads synchronized via
    `threading.Barrier` execute `PaymentService.get_payment_by_id()` simultaneously
    across `node1` (Central), `node3` (Store 2 Fragment), and `node2` (cross-shard
    transparent read routed to `node1`).
  - Post-Run Verification: Queries all 3 nodes directly to verify
    `node1[pid] == owning_shard[pid]`, `other_shard[pid] is None`, and
    `COUNT(node1) == COUNT(node2) + COUNT(node3)`.

Usage (from repository root):
  python app/scripts/step5/test_step3_case1_concurrent_reads.py --runs 3
  python app/scripts/step5/test_step3_case1_concurrent_reads.py --runs 3 --isolation all --mode live
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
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


def _run_concurrent_read_group(
    ctx: ClusterTestContext,
    label: str,
    payment_id: int,
    store_id: int,
    reader_nodes: list[str],
    isolation_level: str,
) -> dict[str, Any]:
    ctx.set_isolation_level(isolation_level)
    ctx.event_logger.clear()
    barrier = threading.Barrier(len(reader_nodes))

    def reader_worker(idx: int, node_id: str) -> dict[str, Any]:
        svc = ctx.make_service(node_id)
        barrier.wait()
        t0 = time.perf_counter()
        row = svc.get_payment_by_id(payment_id, log_tx=True)
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        return {
            "reader": f"T_READ_{idx + 1}({node_id})",
            "coordinator_node": node_id,
            "row": row,
            "elapsed_ms": elapsed_ms,
        }

    with ThreadPoolExecutor(max_workers=len(reader_nodes)) as pool:
        futures = [
            pool.submit(reader_worker, idx, node_id)
            for idx, node_id in enumerate(reader_nodes)
        ]
        reads = [f.result() for f in futures]

    baseline = reads[0]["row"]
    all_identical = baseline is not None and all(r["row"] == baseline for r in reads)
    avg_ms = round(sum(r["elapsed_ms"] for r in reads) / len(reads), 2)
    consistency = ctx.verify_three_node_consistency([(payment_id, store_id)])

    return {
        "subcase": label,
        "payment_id": payment_id,
        "store_id": store_id,
        "isolation_level": isolation_level,
        "passed": all_identical and consistency["passed"],
        "all_readers_identical": all_identical,
        "avg_read_ms": avg_ms,
        "reads": reads,
        "consistency": consistency,
        "events": ctx.event_logger.list_lines(),
    }


def run_step3_case1(
    ctx: ClusterTestContext,
    runs: int = 3,
    isolation_levels: list[str] | None = None,
    logger: Step5Logger | None = None,
) -> dict[str, Any]:
    levels = isolation_levels or ["REPEATABLE READ"]
    store1_pid = ctx.get_first_payment_id("node2", store_id=1)
    store2_pid = ctx.get_first_payment_id("node3", store_id=2)

    if logger:
        logger.banner(
            f"STEP 3 — CASE #1: Concurrent Multi-Node Reads (mode={ctx.mode}, runs={runs})"
        )
        logger.log(
            f"Target Data Items: payment_id={store1_pid} (store_id=1) & payment_id={store2_pid} (store_id=2)"
        )

    iterations: list[dict[str, Any]] = []
    for run_idx in range(1, runs + 1):
        for iso in levels:
            sub_1a = _run_concurrent_read_group(
                ctx,
                label="1A: Store 1 Concurrent Reads (node1, node2, node3)",
                payment_id=store1_pid,
                store_id=1,
                reader_nodes=["node1", "node2", "node3"],
                isolation_level=iso,
            )
            sub_1b = _run_concurrent_read_group(
                ctx,
                label="1B: Store 2 Concurrent Reads (node1, node3, node2)",
                payment_id=store2_pid,
                store_id=2,
                reader_nodes=["node1", "node3", "node2"],
                isolation_level=iso,
            )
            iter_passed = sub_1a["passed"] and sub_1b["passed"]
            entry = {
                "run": run_idx,
                "isolation_level": iso,
                "passed": iter_passed,
                "subcase_1a": sub_1a,
                "subcase_1b": sub_1b,
            }
            iterations.append(entry)

            if logger:
                status = "PASS" if iter_passed else "FAIL"
                logger.log(f"\n[Run {run_idx}/{runs}] [{status}] Isolation: {iso}")
                for sub in (sub_1a, sub_1b):
                    logger.log(
                        f"  {sub['subcase']} -> identical={sub['all_readers_identical']}, "
                        f"avg={sub['avg_read_ms']}ms, 3-node={sub['consistency']['summary']}"
                    )
                    for r in sub["reads"]:
                        row = r["row"]
                        desc = (
                            f"#{row['payment_id']} {row['customer_name']} (${row['amount']:.2f})"
                            if row
                            else "None"
                        )
                        logger.log(f"    {r['reader']}: {desc} in {r['elapsed_ms']}ms")
                    for ev in sub["events"]:
                        logger.log(f"      {ev}")

    passed_count = sum(1 for it in iterations if it["passed"])
    overall_passed = passed_count == len(iterations)
    if logger:
        logger.log(
            f"\nStep 3 Case #1 Summary: {passed_count}/{len(iterations)} run(s) PASSED."
        )

    return {
        "test_id": "TC-S3-01",
        "name": "Step 3 Case #1 — Concurrent Multi-Node Reads",
        "mode": ctx.mode,
        "runs": runs,
        "isolation_levels": levels,
        "passed": overall_passed,
        "passed_iterations": passed_count,
        "total_iterations": len(iterations),
        "iterations": iterations,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Step 5 Test Script: Step 3 Case #1 (Concurrent Reads Across 2+ Nodes)."
    )
    parser.add_argument("--mode", choices=("auto", "live", "simulated"), default="auto")
    parser.add_argument("--runs", type=int, default=3, help="Repetitions (default: 3).")
    parser.add_argument(
        "--isolation",
        default="REPEATABLE READ",
        help="Isolation level or 'all' (default: REPEATABLE READ).",
    )
    parser.add_argument(
        "--log-file",
        default=str(DEFAULT_LOG_DIR / "step3_case1_concurrent_reads.log"),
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
    result = run_step3_case1(ctx, runs=args.runs, isolation_levels=levels, logger=logger)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
