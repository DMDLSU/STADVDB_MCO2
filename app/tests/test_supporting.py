from decimal import Decimal
from pathlib import Path
import sys

import pytest

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services.hooks import ConfigurableReplicationHook, VALID_ISOLATION_LEVELS
from services.replicator import Replicator
from services.tx_event_log import TxEventLogger
from services.write_path import WritePath
from sharding.router import ShardRouter
from tests.test_write_path import RecordingConnManager


def test_configurable_replication_hook_switches_isolation_level():
    hook = ConfigurableReplicationHook("REPEATABLE READ")
    assert hook.get_isolation_level("READ") == "REPEATABLE READ"
    assert hook.get_isolation_level("WRITE") == "REPEATABLE READ"

    for lvl in VALID_ISOLATION_LEVELS:
        assert hook.set_isolation_level(lvl.lower()) == lvl
        assert hook.get_isolation_level("WRITE") == lvl

    with pytest.raises(ValueError, match="Invalid isolation level"):
        hook.set_isolation_level("SNAPSHOT")


def test_tx_event_logger_writes_to_file_and_ring_buffer(tmp_path):
    log_file = tmp_path / "logs" / "tx_events.log"
    logger = TxEventLogger(log_file=str(log_file))

    ref = logger.next_tx_ref()
    assert ref == "T0001"
    logger.emit(
        node="node2",
        tx_ref=ref,
        operation="UPDATE",
        event="TX_START",
        row_key=42,
        isolation_level="SERIALIZABLE",
    )
    logger.emit(
        node="node2",
        tx_ref=ref,
        operation="UPDATE",
        event="COMMIT",
        row_key=42,
        isolation_level="SERIALIZABLE",
    )

    lines = logger.list_lines()
    assert len(lines) == 2
    assert "node2 | tx=T0001 | op=UPDATE | row=42 | iso=SERIALIZABLE | TX_START" in lines[0]
    assert "COMMIT" in lines[1]

    file_content = log_file.read_text(encoding="utf-8")
    assert "TX_START" in file_content
    assert "COMMIT" in file_content

    logger.clear()
    assert logger.list_events() == []


def test_write_path_and_replicator_emit_full_interleaving_sequence():
    cm = RecordingConnManager()
    hook = ConfigurableReplicationHook("READ COMMITTED")
    event_logger = TxEventLogger()
    rep = Replicator(cm, ShardRouter(), event_logger=event_logger)
    wp = WritePath(
        cm,
        ShardRouter(),
        current_node="node2",
        replication_hook=hook,
        replicator=rep,
        event_logger=event_logger,
    )

    wp.execute_update(1, store_id=1, customer_name="LOGGED", amount=Decimal("12.34"))

    events = event_logger.list_events()
    names = [(e["node"], e["event"], e["isolation_level"]) for e in events]
    assert names == [
        ("node2", "TX_START", "READ COMMITTED"),
        ("node2", "LOCK_ACQUIRED", "READ COMMITTED"),
        ("node2", "COMMIT", "READ COMMITTED"),
        ("node1", "REPLICATE_OK", "READ COMMITTED"),
    ]
    # All 4 lifecycle lines share the same tx_ref
    assert len({e["tx_ref"] for e in events}) == 1
