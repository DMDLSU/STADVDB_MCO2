from datetime import datetime
from decimal import Decimal
from pathlib import Path
import sys

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services.conflict_resolver import LastWriterWinsResolver
from services.replicator import ReplicationChange, Replicator
from sharding.router import ShardRouter
from tests.test_replicator import FakeRepConnManager


def test_lww_newer_timestamp_wins_and_older_is_skipped_and_logged():
    resolver = LastWriterWinsResolver()
    resolver.record_commit(
        node_id="node1",
        table="store_payments",
        row_key=1,
        timestamp=200.0,
        source_node="node1",
        change_id="chg-win",
        operation="UPDATE",
    )

    should_apply, conflict = resolver.evaluate(
        target_node="node1",
        table="store_payments",
        row_key=1,
        incoming_timestamp=150.0,
        incoming_source_node="node2",
        incoming_change_id="chg-lose",
        incoming_operation="UPDATE",
    )

    assert should_apply is False
    assert conflict is not None
    assert conflict.resolution == "SKIPPED_LOSER"
    assert conflict.reason == "older_timestamp"
    assert conflict.winner_source_node == "node1"
    assert conflict.incoming_source_node == "node2"

    logged = resolver.list_conflicts()
    assert len(logged) == 1
    assert logged[0]["incoming_change_id"] == "chg-lose"
    assert logged[0]["winner_change_id"] == "chg-win"


def test_lww_equal_timestamp_tie_breaker_node1_beats_node2_beats_node3():
    resolver = LastWriterWinsResolver()
    resolver.record_commit(
        node_id="node1",
        table="store_payments",
        row_key=1,
        timestamp=300.0,
        source_node="node1",
        change_id="chg-n1",
        operation="UPDATE",
    )

    # Equal timestamp from node2 loses to node1
    should_apply, conflict = resolver.evaluate(
        target_node="node1",
        table="store_payments",
        row_key=1,
        incoming_timestamp=300.0,
        incoming_source_node="node2",
        incoming_change_id="chg-n2",
        incoming_operation="UPDATE",
    )
    assert should_apply is False
    assert conflict.reason == "tie_breaker_lost"

    # Equal timestamp from node2 beats node3
    resolver.record_commit(
        node_id="node3",
        table="store_payments",
        row_key=2,
        timestamp=300.0,
        source_node="node3",
        change_id="chg-n3",
        operation="UPDATE",
    )
    should_apply_n2, conflict_n2 = resolver.evaluate(
        target_node="node3",
        table="store_payments",
        row_key=2,
        incoming_timestamp=300.0,
        incoming_source_node="node2",
        incoming_change_id="chg-n2-win",
        incoming_operation="UPDATE",
    )
    assert should_apply_n2 is True
    assert conflict_n2 is None


def test_replicator_runs_lww_under_lock_and_skips_loser_on_target():
    cm = FakeRepConnManager()
    resolver = LastWriterWinsResolver()
    rep = Replicator(cm, ShardRouter(), conflict_resolver=resolver)

    # Simulate node1 already having committed a write at t=500.0
    cm.store["node1"][1]["customer_name"] = "CENTRAL WINNER"
    cm.store["node1"][1]["amount"] = Decimal("50.00")
    resolver.record_commit(
        node_id="node1",
        table="store_payments",
        row_key=1,
        timestamp=500.0,
        source_node="node1",
        change_id="chg-central",
        operation="UPDATE",
    )

    # Concurrent write from node2 at t=500.0 arrives at node1 (loses tie-breaker)
    loser = ReplicationChange(
        table="store_payments",
        row_key=1,
        store_id=1,
        operation="UPDATE",
        source_node="node2",
        new_values={"customer_name": "NODE2 LOSER", "amount": 10.00},
        change_id="chg-node2",
        timestamp=500.0,
    )

    res = rep.apply_to_node("node1", loser)
    assert res.success is True
    assert res.skipped is True
    assert res.reason == "conflict_lww:tie_breaker_lost"
    # Locked row and rolled back without overwriting the winning value
    assert any(
        n == "node1" and kind == "EXEC" and "FOR UPDATE" in sql
        for n, kind, sql in cm.events
    )
    assert ("node1", "ROLLBACK", "") in cm.events
    assert cm.store["node1"][1]["customer_name"] == "CENTRAL WINNER"
    assert cm.store["node1"][1]["amount"] == Decimal("50.00")

    conflicts = resolver.list_conflicts()
    assert len(conflicts) == 1
    assert conflicts[0]["target_node"] == "node1"
    assert conflicts[0]["reason"] == "tie_breaker_lost"
