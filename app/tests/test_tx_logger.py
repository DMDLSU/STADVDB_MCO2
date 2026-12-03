from datetime import datetime
from decimal import Decimal
from pathlib import Path
import sys

from fastapi.templating import Jinja2Templates

APP_DIR = Path(__file__).resolve().parent.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

from services.payment_service import PaymentService
from services.tx_logger import TransactionLogger
from sharding.router import ShardRouter


class FakeCursor:
    def __init__(self, store: dict, node_id: str, dictionary: bool = False):
        self.store = store
        self.node_id = node_id
        self.dictionary = dictionary
        self._result = None
        self.lastrowid = None

    def execute(self, sql: str, params=None):
        sql_u = sql.strip().upper()
        node_rows = self.store[self.node_id]

        if sql_u.startswith("SELECT PAYMENT_ID"):
            pid = int(params[0])
            row = node_rows.get(pid)
            self._result = dict(row) if row is not None else None
        elif sql_u.startswith("INSERT INTO STORE_PAYMENTS (CUSTOMER_NAME"):
            pid = self.store["next_id"]
            self.store["next_id"] += 3
            self.lastrowid = pid
            node_rows[pid] = {
                "payment_id": pid,
                "customer_name": params[0],
                "store_id": int(params[1]),
                "amount": Decimal(str(params[2])),
                "payment_date": params[3],
            }
        elif sql_u.startswith("INSERT INTO STORE_PAYMENTS (PAYMENT_ID"):
            pid = int(params[0])
            node_rows[pid] = {
                "payment_id": pid,
                "customer_name": params[1],
                "store_id": int(params[2]),
                "amount": Decimal(str(params[3])),
                "payment_date": params[4],
            }
        elif sql_u.startswith("UPDATE STORE_PAYMENTS"):
            pid = int(params[2])
            if pid in node_rows:
                node_rows[pid]["customer_name"] = params[0]
                node_rows[pid]["amount"] = Decimal(str(params[1]))
        elif sql_u.startswith("DELETE FROM STORE_PAYMENTS"):
            pid = int(params[0])
            node_rows.pop(pid, None)

    def fetchone(self):
        return self._result

    def close(self):
        pass


class FakeConnection:
    def __init__(self, store: dict, node_id: str):
        self.store = store
        self.node_id = node_id
        self.committed = False
        self.rolled_back = False

    def cursor(self, dictionary: bool = False):
        return FakeCursor(self.store, self.node_id, dictionary=dictionary)

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        pass


class FakeConnManager:
    def __init__(self):
        self.store = {
            "next_id": 16051,
            "node1": {},
            "node2": {},
            "node3": {},
        }

    def get_connection(self, node_id: str, isolation_level: str | None = None):
        return FakeConnection(self.store, node_id)


def test_tx_logger_ordering_and_clear():
    logger = TransactionLogger(max_entries=2)
    e1 = logger.record(
        coordinator_node="node1",
        operation="READ",
        payment_id=1,
        nodes_executed=["node1"],
        status="COMMITTED",
        started_at="2026-12-04 02:00:00.000",
        ended_at="2026-12-04 02:00:00.010",
        duration_ms=10.0,
        before_data={"payment_id": 1},
        after_data={"payment_id": 1},
    )
    e2 = logger.record(
        coordinator_node="node1",
        operation="UPDATE",
        payment_id=1,
        nodes_executed=["node1", "node2"],
        status="COMMITTED",
        started_at="2026-12-04 02:00:01.000",
        ended_at="2026-12-04 02:00:01.020",
        duration_ms=20.0,
        before_data={"payment_id": 1, "amount": 5.0},
        after_data={"payment_id": 1, "amount": 9.99},
    )
    e3 = logger.record(
        coordinator_node="node1",
        operation="DELETE",
        payment_id=1,
        nodes_executed=["node1", "node2"],
        status="COMMITTED",
        started_at="2026-12-04 02:00:02.000",
        ended_at="2026-12-04 02:00:02.015",
        duration_ms=15.0,
        before_data={"payment_id": 1, "amount": 9.99},
        after_data=None,
    )

    entries = logger.list_entries()
    assert [e["tx_id"] for e in entries] == [e3["tx_id"], e2["tx_id"]]
    assert logger.get_latest()["tx_id"] == e3["tx_id"]
    assert e1["tx_id"] == "TX-0001"

    logger.clear()
    assert logger.list_entries() == []
    assert logger.get_latest() is None


def test_payment_service_logs_insert_read_update_delete():
    cm = FakeConnManager()
    logger = TransactionLogger()
    svc = PaymentService(cm, ShardRouter(), current_node="node2", tx_logger=logger)

    # 1. INSERT
    ins = svc.insert_payment(
        customer_name="ALICE",
        store_id=1,
        amount="12.50",
        payment_date=datetime(2026, 12, 4, 2, 0, 0),
    )
    pid = ins["payment"]["payment_id"]
    tx_ins = logger.get_latest()
    assert tx_ins["operation"] == "INSERT"
    assert tx_ins["coordinator_node"] == "node2"
    assert tx_ins["nodes_executed"] == ["node2", "node1"]
    assert tx_ins["before_data"] is None
    assert tx_ins["after_data"]["customer_name"] == "ALICE"
    assert tx_ins["after_data"]["amount"] == 12.5
    assert tx_ins["started_at"] <= tx_ins["ended_at"]

    # 2. READ
    row = svc.get_payment_by_id(pid)
    assert row is not None
    tx_read = logger.get_latest()
    assert tx_read["operation"] == "READ"
    assert tx_read["nodes_executed"] == ["node2"]
    assert tx_read["before_data"] == row
    assert tx_read["after_data"] == row

    # 3. UPDATE (should NOT log an extra internal READ)
    svc.update_payment(pid, customer_name="ALICE UPDATED", amount="25.00")
    entries = logger.list_entries()
    assert len(entries) == 3
    tx_upd = entries[0]
    assert tx_upd["operation"] == "UPDATE"
    assert tx_upd["before_data"]["customer_name"] == "ALICE"
    assert tx_upd["before_data"]["amount"] == 12.5
    assert tx_upd["after_data"]["customer_name"] == "ALICE UPDATED"
    assert tx_upd["after_data"]["amount"] == 25.0

    # 4. DELETE (should NOT log an extra internal READ)
    svc.delete_payment(pid)
    entries = logger.list_entries()
    assert len(entries) == 4
    tx_del = entries[0]
    assert tx_del["operation"] == "DELETE"
    assert tx_del["before_data"]["customer_name"] == "ALICE UPDATED"
    assert tx_del["after_data"] is None


def test_transactions_template_renders():
    templates = Jinja2Templates(directory=str(APP_DIR / "templates"))
    sample_tx = {
        "tx_id": "TX-0001",
        "coordinator_node": "node1",
        "operation": "UPDATE",
        "payment_id": 42,
        "nodes_executed": ["node1", "node2"],
        "failed_nodes": [],
        "status": "COMMITTED",
        "started_at": "2026-12-04 02:20:00.100",
        "ended_at": "2026-12-04 02:20:00.145",
        "duration_ms": 45.0,
        "before_data": {
            "payment_id": 42,
            "customer_name": "OLD NAME",
            "store_id": 1,
            "amount": 4.99,
            "payment_date": "2026-01-01 00:00:00",
        },
        "after_data": {
            "payment_id": 42,
            "customer_name": "NEW NAME",
            "store_id": 1,
            "amount": 9.99,
            "payment_date": "2026-01-01 00:00:00",
        },
        "error": None,
    }
    html = templates.get_template("transactions.html").render(
        current_node="node1",
        current_node_label="Central (Full)",
        app_env="local",
        node_health={"node1": {"online": True, "error": None}},
        tx_logs=[sample_tx],
        latest_tx=sample_tx,
        tx_events=["2026-12-04 02:20:00.100 | node1 | tx=T0001 | op=UPDATE | row=42 | iso=REPEATABLE READ | TX_START"],
        isolation_level="REPEATABLE READ",
        valid_isolation_levels=(
            "READ UNCOMMITTED",
            "READ COMMITTED",
            "REPEATABLE READ",
            "SERIALIZABLE",
        ),
        msg="UPDATE committed.",
        error="",
    )
    assert "TX-0001" in html
    assert "2026-12-04 02:20:00.100" in html
    assert "2026-12-04 02:20:00.145" in html
    assert "OLD NAME" in html
    assert "NEW NAME" in html
