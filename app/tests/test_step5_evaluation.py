"""Pytest Test Suite for MCO2 Step 5 Evaluation (Steps 3 & 4 Test Cases).

Verifies:
  1. SimulatedInnoDBClusterManager faithfully enforces MySQL 8+ InnoDB isolation
     semantics (`READ UNCOMMITTED` dirty reads, `READ COMMITTED` / `REPEATABLE READ`
     non-blocking MVCC snapshots, `SERIALIZABLE` shared-lock blocking behind `FOR UPDATE`).
  2. All 3 Step 3 Concurrency & Consistency test cases (`TC-S3-01`, `TC-S3-02`, `TC-S3-03`)
     pass across >= 3 runs and preserve 3-node consistency (`node1 == node2 U node3`).
  3. All 4 Step 4 Global Failure & Recovery test cases (`TC-S4-01`..`TC-S4-04`)
     pass across >= 3 runs, shielding users during node failures and replaying
     missed `INSERT` & `UPDATE` writes idempotently upon recovery.
"""

from __future__ import annotations

from pathlib import Path
import sys

APP_DIR = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = APP_DIR / "scripts"
for p in (str(APP_DIR), str(SCRIPTS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from step5.cluster_env import build_cluster_context
from step5.test_step3_case1_concurrent_reads import run_step3_case1
from step5.test_step3_case2_mixed_read_write import run_step3_case2
from step5.test_step3_case3_concurrent_writes import run_step3_case3
from step5.test_step4_case1_central_replication_failure import run_step4_case1
from step5.test_step4_case2_central_recovery import run_step4_case2
from step5.test_step4_case3_partition_replication_failure import run_step4_case3
from step5.test_step4_case4_partition_recovery import run_step4_case4


def test_step3_case1_concurrent_reads_3_runs():
    ctx = build_cluster_context(mode="simulated")
    initial_counts = ctx.fetch_counts_direct()
    res = run_step3_case1(ctx, runs=3, isolation_levels=["REPEATABLE READ"])
    assert res["passed"] is True
    assert res["passed_iterations"] == 3
    assert ctx.fetch_counts_direct() == initial_counts


def test_step3_case2_mixed_read_write_all_four_isolation_levels():
    ctx = build_cluster_context(mode="simulated")
    initial_counts = ctx.fetch_counts_direct()
    res = run_step3_case2(
        ctx,
        runs=1,
        hold_ms=160,
        isolation_levels=[
            "READ UNCOMMITTED",
            "READ COMMITTED",
            "REPEATABLE READ",
            "SERIALIZABLE",
        ],
    )
    assert res["passed"] is True
    by_iso = {it["isolation_level"]: it for it in res["iterations"]}

    # READ UNCOMMITTED must expose uncommitted write & delete
    assert by_iso["READ UNCOMMITTED"]["subcase_2a"]["saw_dirty_read"] is True
    assert by_iso["READ UNCOMMITTED"]["subcase_2b"]["saw_dirty_delete"] is True

    # READ COMMITTED & REPEATABLE READ prevent dirty reads without blocking behind FOR UPDATE
    for iso in ("READ COMMITTED", "REPEATABLE READ"):
        assert by_iso[iso]["subcase_2a"]["saw_dirty_read"] is False
        assert by_iso[iso]["subcase_2b"]["saw_dirty_delete"] is False
        assert by_iso[iso]["subcase_2a"]["reader_blocked_on_lock"] is False

    # SERIALIZABLE prevents dirty reads AND blocks same-node reader behind FOR UPDATE lock
    assert by_iso["SERIALIZABLE"]["subcase_2a"]["saw_dirty_read"] is False
    assert by_iso["SERIALIZABLE"]["subcase_2a"]["reader_blocked_on_lock"] is True

    assert ctx.fetch_counts_direct() == initial_counts


def test_step3_case3_concurrent_writes_3_runs():
    ctx = build_cluster_context(mode="simulated")
    initial_counts = ctx.fetch_counts_direct()
    res = run_step3_case3(
        ctx,
        runs=3,
        hold_ms=60,
        rep_delay_ms=50,
        isolation_levels=["REPEATABLE READ"],
    )
    assert res["passed"] is True
    assert res["passed_iterations"] == 3
    for it in res["iterations"]:
        assert it["subcase_3a"]["conflicts_count"] >= 1
        assert it["subcase_3c"]["absent_everywhere"] is True
    assert ctx.fetch_counts_direct() == initial_counts


def test_step4_case1_central_replication_failure_3_runs():
    ctx = build_cluster_context(mode="simulated")
    initial_counts = ctx.fetch_counts_direct()
    res = run_step4_case1(ctx, runs=3)
    assert res["passed"] is True
    assert res["passed_iterations"] == 3
    for it in res["iterations"]:
        assert it["local_committed_all"] is True
        assert it["central_missed_all_4"] is True
        assert it["read_and_report_available"] is True
    assert ctx.fetch_counts_direct() == initial_counts


def test_step4_case2_central_recovery_3_runs():
    ctx = build_cluster_context(mode="simulated")
    initial_counts = ctx.fetch_counts_direct()
    res = run_step4_case2(ctx, runs=3)
    assert res["passed"] is True
    assert res["passed_iterations"] == 3
    for it in res["iterations"]:
        assert it["replayed_ok"] >= 4
        assert it["remaining_incomplete_logs"] == 0
        assert it["idempotent_second_pass_found"] == 0
    assert ctx.fetch_counts_direct() == initial_counts


def test_step4_case3_partition_replication_failure_3_runs():
    ctx = build_cluster_context(mode="simulated")
    initial_counts = ctx.fetch_counts_direct()
    res = run_step4_case3(ctx, runs=3)
    assert res["passed"] is True
    assert res["passed_iterations"] == 3
    for it in res["iterations"]:
        assert it["subcase_node2"]["passed"] is True
        assert it["subcase_node3"]["passed"] is True
    assert ctx.fetch_counts_direct() == initial_counts


def test_step4_case4_partition_recovery_3_runs():
    ctx = build_cluster_context(mode="simulated")
    initial_counts = ctx.fetch_counts_direct()
    res = run_step4_case4(ctx, runs=3)
    assert res["passed"] is True
    assert res["passed_iterations"] == 3
    for it in res["iterations"]:
        assert it["subcase_node2"]["replayed_ok"] >= 2
        assert it["subcase_node3"]["replayed_ok"] >= 2
        assert it["subcase_node2"]["remaining_incomplete_logs"] == 0
        assert it["subcase_node3"]["remaining_incomplete_logs"] == 0
    assert ctx.fetch_counts_direct() == initial_counts
