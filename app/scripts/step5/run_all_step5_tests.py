"""Master Step 5 Evaluation Runner for STADVDB MCO2.

MCO2 Specification Reference (Step 5 — Evaluation):
  "Write a test script for each of the test cases described in Steps 3 and 4.
   Execute each of your test cases at least 3 times and log the results.
   Notes:
     - Remember that testing should be efficient and effective.
     - The test script should be submitted as part of the Appendix of your Technical Report."

Executes all 7 test cases (Step 3 Cases #1–#3 across all 4 isolation levels and
Step 4 Cases #1–#4 across Central & Partition nodes) for `--runs` repetitions
(default: 3, minimum recommended: 3), writing:
  - Per-case log files in `logs/step5/`
  - Combined transcript in `logs/step5/step5_full_evaluation.log`
  - Structured JSON metrics in `logs/step5/step5_summary.json`

Usage (from repository root):
  python app/scripts/step5/run_all_step5_tests.py --runs 3
  python app/scripts/step5/run_all_step5_tests.py --runs 3 --mode live
  python app/scripts/step5/run_all_step5_tests.py --runs 3 --mode simulated
"""

from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path
import statistics
import sys
import time
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
APP_DIR = SCRIPT_DIR.parents[1]
for p in (str(APP_DIR), str(SCRIPT_DIR.parent)):
    if p not in sys.path:
        sys.path.insert(0, p)

from step5.cluster_env import (
    DEFAULT_LOG_DIR,
    Step5Logger,
    VALID_ISOLATION_LEVELS,
    build_cluster_context,
)
from step5.test_step3_case1_concurrent_reads import run_step3_case1
from step5.test_step3_case2_mixed_read_write import run_step3_case2
from step5.test_step3_case3_concurrent_writes import run_step3_case3
from step5.test_step4_case1_central_replication_failure import run_step4_case1
from step5.test_step4_case2_central_recovery import run_step4_case2
from step5.test_step4_case3_partition_replication_failure import run_step4_case3
from step5.test_step4_case4_partition_recovery import run_step4_case4


class _TeeStep5Logger(Step5Logger):
    """Writes simultaneously to a per-case log file and the master evaluation log."""

    def __init__(self, case_log_path: Path, master_logger: Step5Logger) -> None:
        super().__init__(case_log_path, overwrite=True)
        self.master = master_logger

    def log(self, line: str = "") -> None:
        print(line)
        with self.log_path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
        with self.master.log_path.open("a", encoding="utf-8") as mfh:
            mfh.write(line + "\n")


def _compute_isolation_summary(
    res_c1: dict[str, Any],
    res_c2: dict[str, Any],
    res_c3: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    summary: dict[str, dict[str, Any]] = {}
    for iso in VALID_ISOLATION_LEVELS:
        c1_iters = [i for i in res_c1["iterations"] if i["isolation_level"] == iso]
        c2_iters = [i for i in res_c2["iterations"] if i["isolation_level"] == iso]
        c3_iters = [i for i in res_c3["iterations"] if i["isolation_level"] == iso]

        c1_ms = [
            (i["subcase_1a"]["avg_read_ms"] + i["subcase_1b"]["avg_read_ms"]) / 2.0
            for i in c1_iters
        ]
        c2_same_ms = [i["subcase_2a"]["during_same_node"]["elapsed_ms"] for i in c2_iters]
        c2_dirty = any(i["subcase_2a"]["saw_dirty_read"] for i in c2_iters)
        c2_dirty_del = any(i["subcase_2b"]["saw_dirty_delete"] for i in c2_iters)
        c2_blocked = any(i["subcase_2a"]["reader_blocked_on_lock"] for i in c2_iters)
        c3a_conflicts = sum(i["subcase_3a"]["conflicts_count"] for i in c3_iters)
        all_ok = (
            all(i["passed"] for i in c1_iters)
            and all(i["passed"] for i in c2_iters)
            and all(i["passed"] for i in c3_iters)
        )

        summary[iso] = {
            "case1_avg_read_ms": round(statistics.mean(c1_ms), 2) if c1_ms else None,
            "case2_during_write_read_ms": round(statistics.mean(c2_same_ms), 2) if c2_same_ms else None,
            "dirty_read_observed": c2_dirty,
            "dirty_delete_observed": c2_dirty_del,
            "reader_blocked_behind_writer": c2_blocked,
            "case3a_total_lww_conflicts": c3a_conflicts,
            "all_consistent": all_ok,
        }
    return summary


def run_full_step5_evaluation(
    mode: str = "auto",
    runs: int = 3,
    hold_ms: int = 250,
    rep_delay_ms: int = 110,
    log_dir: Path = DEFAULT_LOG_DIR,
) -> dict[str, Any]:
    log_dir.mkdir(parents=True, exist_ok=True)
    master_log_path = log_dir / "step5_full_evaluation.log"
    summary_json_path = log_dir / "step5_summary.json"
    master_logger = Step5Logger(master_log_path, overwrite=True)

    ctx = build_cluster_context(mode=mode)
    effective_hold_ms = 500 if (ctx.mode == "live" and hold_ms == 250) else hold_ms
    started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    t_start = time.perf_counter()

    master_logger.banner(
        f"STADVDB MCO2 — STEP 5 FULL EVALUATION SUITE (mode={ctx.mode}, runs={runs})"
    )
    initial_counts = ctx.fetch_counts_direct()
    master_logger.log(f"Initial 3-Node Row Counts: {initial_counts}\n")

    all_levels = list(VALID_ISOLATION_LEVELS)

    res_s3c1 = run_step3_case1(
        ctx,
        runs=runs,
        isolation_levels=all_levels,
        logger=_TeeStep5Logger(log_dir / "step3_case1_concurrent_reads.log", master_logger),
    )
    res_s3c2 = run_step3_case2(
        ctx,
        runs=runs,
        hold_ms=effective_hold_ms,
        isolation_levels=all_levels,
        logger=_TeeStep5Logger(log_dir / "step3_case2_mixed_read_write.log", master_logger),
    )
    res_s3c3 = run_step3_case3(
        ctx,
        runs=runs,
        hold_ms=max(120, hold_ms // 2),
        rep_delay_ms=rep_delay_ms,
        isolation_levels=all_levels,
        logger=_TeeStep5Logger(log_dir / "step3_case3_concurrent_writes.log", master_logger),
    )
    res_s4c1 = run_step4_case1(
        ctx,
        runs=runs,
        logger=_TeeStep5Logger(log_dir / "step4_case1_central_replication_failure.log", master_logger),
    )
    res_s4c2 = run_step4_case2(
        ctx,
        runs=runs,
        logger=_TeeStep5Logger(log_dir / "step4_case2_central_recovery.log", master_logger),
    )
    res_s4c3 = run_step4_case3(
        ctx,
        runs=runs,
        logger=_TeeStep5Logger(log_dir / "step4_case3_partition_replication_failure.log", master_logger),
    )
    res_s4c4 = run_step4_case4(
        ctx,
        runs=runs,
        logger=_TeeStep5Logger(log_dir / "step4_case4_partition_recovery.log", master_logger),
    )

    total_elapsed_s = round(time.perf_counter() - t_start, 2)
    final_counts = ctx.fetch_counts_direct()
    cluster_restored_clean = initial_counts == final_counts

    case_results = [
        res_s3c1,
        res_s3c2,
        res_s3c3,
        res_s4c1,
        res_s4c2,
        res_s4c3,
        res_s4c4,
    ]
    iso_summary = _compute_isolation_summary(res_s3c1, res_s3c2, res_s3c3)
    overall_passed = all(r["passed"] for r in case_results) and cluster_restored_clean

    # Print Markdown Summary Tables into master transcript
    master_logger.log("\n" + "=" * 84)
    master_logger.log("STEP 5 AGGREGATE EVALUATION SUMMARY")
    master_logger.log("=" * 84)
    master_logger.log(
        "| Test ID | MCO2 Step & Case | Repetitions | Iterations Passed | Status |"
    )
    master_logger.log("| :--- | :--- | :---: | :---: | :---: |")
    for r in case_results:
        st = "PASS" if r["passed"] else "FAIL"
        master_logger.log(
            f"| {r['test_id']} | {r['name']} | {r['runs']}x | "
            f"{r['passed_iterations']}/{r['total_iterations']} | **{st}** |"
        )

    master_logger.log("\n### Step 3 Isolation Level Comparison Matrix")
    master_logger.log(
        "| Isolation Level | Case 1 Avg Read (ms) | Case 2 Same-Node Read During Write (ms) | "
        "Dirty Read? | Dirty Delete? | Reader Blocked? | Case 3a LWW Conflicts | 3-Node Consistent? |"
    )
    master_logger.log("| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |")
    for iso, m in iso_summary.items():
        master_logger.log(
            f"| {iso} | {m['case1_avg_read_ms']} | {m['case2_during_write_read_ms']} | "
            f"{m['dirty_read_observed']} | {m['dirty_delete_observed']} | "
            f"{m['reader_blocked_behind_writer']} | {m['case3a_total_lww_conflicts']} | "
            f"{'PASS' if m['all_consistent'] else 'FAIL'} |"
        )

    master_logger.log(
        f"\nFinal 3-Node Row Counts: {final_counts} (Clean Seed Restored: {cluster_restored_clean})"
    )
    master_logger.log(
        f"Total Elapsed Time: {total_elapsed_s}s | Overall Verdict: {'PASS' if overall_passed else 'FAIL'}"
    )

    summary_payload = {
        "started_at": started_at,
        "mode": ctx.mode,
        "runs_per_case": runs,
        "hold_ms": hold_ms,
        "rep_delay_ms": rep_delay_ms,
        "total_elapsed_seconds": total_elapsed_s,
        "initial_counts": initial_counts,
        "final_counts": final_counts,
        "cluster_restored_clean": cluster_restored_clean,
        "overall_passed": overall_passed,
        "isolation_matrix": iso_summary,
        "cases": [
            {
                "test_id": r["test_id"],
                "name": r["name"],
                "runs": r["runs"],
                "passed_iterations": r["passed_iterations"],
                "total_iterations": r["total_iterations"],
                "passed": r["passed"],
            }
            for r in case_results
        ],
        "detailed_results": {r["test_id"]: r for r in case_results},
    }
    master_logger.write_json(summary_json_path, summary_payload)
    return summary_payload


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run all 7 Step 3 & Step 4 MCO2 test cases (>= 3 runs each) and log results."
    )
    parser.add_argument("--mode", choices=("auto", "live", "simulated"), default="auto")
    parser.add_argument(
        "--runs",
        type=int,
        default=3,
        help="Number of repetitions per test case (default: 3; MCO2 requires >= 3).",
    )
    parser.add_argument("--hold-ms", type=int, default=250, help="Pre-commit hold in ms.")
    parser.add_argument("--rep-delay-ms", type=int, default=110, help="Replication delay in ms.")
    parser.add_argument("--log-dir", default=str(DEFAULT_LOG_DIR), help="Directory for output logs.")
    args = parser.parse_args()

    if args.runs < 1:
        print("--runs must be >= 1", file=sys.stderr)
        return 2

    summary = run_full_step5_evaluation(
        mode=args.mode,
        runs=args.runs,
        hold_ms=args.hold_ms,
        rep_delay_ms=args.rep_delay_ms,
        log_dir=Path(args.log_dir),
    )
    return 0 if summary["overall_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
