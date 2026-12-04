"""Dual-Mode 3-Node Cluster Test Engine & Logging Utilities for Step 5 Evaluation.

Supports two execution modes using the exact same application stack
(`ShardRouter`, `WritePath`, `Replicator`, `LastWriterWinsResolver`,
`ReplicationLogStore`, `RecoveryService`, `PaymentService`):

  - `live`:      Connects to the 3 deployed MySQL 8+ nodes configured in `app/.env`
                 (`node1` Central, `node2` Store 1 Fragment, `node3` Store 2 Fragment).
  - `simulated`: Uses `SimulatedInnoDBClusterManager`, a thread-safe 3-node in-memory
                 engine that models MySQL 8+ InnoDB row-level locks (`FOR UPDATE`),
                 isolation levels (`READ UNCOMMITTED` dirty reads, `READ COMMITTED`
                 & `REPEATABLE READ` non-blocking MVCC snapshots, `SERIALIZABLE`
                 shared-lock blocking), staggered `AUTO_INCREMENT` IDs, and per-node
                 `replication_log` tables.
  - `auto`:      Uses `live` when `app/.env` (or `DB_PASSWORD`) is configured and all
                 3 MySQL nodes pass connectivity checks; otherwise falls back cleanly
                 to `simulated`.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import sys
import threading
import time
import types
from typing import Any

APP_DIR = Path(__file__).resolve().parents[2]
REPO_ROOT = APP_DIR.parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))


def _install_optional_fallbacks() -> None:
    """Allow simulated mode to run even in bare Python environments without pip packages."""
    try:
        import dotenv  # noqa: F401
    except ModuleNotFoundError:
        shim = types.ModuleType("dotenv")

        def _load_dotenv(dotenv_path: Path | str | None = None, **_kwargs: Any) -> bool:
            p = Path(dotenv_path) if dotenv_path else Path(".env")
            if not p.is_file():
                return False
            for raw in p.read_text(encoding="utf-8").splitlines():
                line = raw.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip("'\""))
            return True

        shim.load_dotenv = _load_dotenv  # type: ignore[attr-defined]
        sys.modules["dotenv"] = shim

    try:
        import mysql.connector  # noqa: F401
    except ModuleNotFoundError:
        mysql_mod = types.ModuleType("mysql")
        conn_mod = types.ModuleType("mysql.connector")
        pool_mod = types.ModuleType("mysql.connector.pooling")

        class _MysqlError(Exception):
            pass

        class _MissingPool:
            def __init__(self, **_kwargs: Any) -> None:
                raise _MysqlError(
                    "mysql-connector-python is not installed in this Python interpreter."
                )

        conn_mod.Error = _MysqlError  # type: ignore[attr-defined]
        pool_mod.MySQLConnectionPool = _MissingPool  # type: ignore[attr-defined]
        mysql_mod.connector = conn_mod  # type: ignore[attr-defined]
        sys.modules.setdefault("mysql", mysql_mod)
        sys.modules["mysql.connector"] = conn_mod
        sys.modules["mysql.connector.pooling"] = pool_mod


_install_optional_fallbacks()

from config import NODE_CONFIGS, VALID_ISOLATION_LEVELS
from db.connection_manager import NodeConnectionManager
from services.conflict_resolver import LastWriterWinsResolver
from services.hooks import ConfigurableReplicationHook
from services.payment_service import PaymentService
from services.recovery_service import RecoveryService, SimulatedFailureRecoveryHook
from services.replication_log import ReplicationLogStore
from services.replicator import Replicator
from services.tx_event_log import TxEventLogger
from services.tx_logger import TransactionLogger
from services.write_path import WritePath
from sharding.router import ShardRouter

DEFAULT_LOG_DIR = REPO_ROOT / "logs" / "step5"


# ---------------------------------------------------------------------------
# Realistic Sakila Seed Subset (mirrors Proxmox node1 = node2 U node3 layout)
#   Store 1 IDs start at 1 (on node1 & node2)
#   Store 2 IDs start at 4 (on node1 & node3, matching Sakila seed)
# ---------------------------------------------------------------------------
SAKILA_SEED_ROWS: list[dict[str, Any]] = [
    # Store 1 rows (owned by node1 + node2)
    {"payment_id": 1, "customer_name": "MARY SMITH", "store_id": 1, "amount": Decimal("2.99"), "payment_date": "2005-05-25 11:30:37"},
    {"payment_id": 2, "customer_name": "MARY SMITH", "store_id": 1, "amount": Decimal("0.99"), "payment_date": "2005-05-28 10:35:23"},
    {"payment_id": 3, "customer_name": "MARY SMITH", "store_id": 1, "amount": Decimal("5.99"), "payment_date": "2005-06-15 00:54:12"},
    {"payment_id": 7, "customer_name": "LINDA WILLIAMS", "store_id": 1, "amount": Decimal("4.99"), "payment_date": "2005-06-17 11:18:22"},
    {"payment_id": 8, "customer_name": "BARBARA JONES", "store_id": 1, "amount": Decimal("3.99"), "payment_date": "2005-06-18 08:41:09"},
    {"payment_id": 10, "customer_name": "ELIZABETH BROWN", "store_id": 1, "amount": Decimal("7.99"), "payment_date": "2005-06-19 14:22:01"},
    {"payment_id": 13, "customer_name": "MARIA MILLER", "store_id": 1, "amount": Decimal("1.99"), "payment_date": "2005-06-20 16:05:44"},
    {"payment_id": 16, "customer_name": "SUSAN DAVIS", "store_id": 1, "amount": Decimal("6.99"), "payment_date": "2005-06-21 09:12:30"},
    {"payment_id": 19, "customer_name": "MARGARET GARCIA", "store_id": 1, "amount": Decimal("2.99"), "payment_date": "2005-07-06 12:50:15"},
    {"payment_id": 22, "customer_name": "DOROTHY RODRIGUEZ", "store_id": 1, "amount": Decimal("8.99"), "payment_date": "2005-07-08 18:33:50"},
    # Store 2 rows (owned by node1 + node3)
    {"payment_id": 4, "customer_name": "PATRICIA JOHNSON", "store_id": 2, "amount": Decimal("5.99"), "payment_date": "2005-05-25 12:00:00"},
    {"payment_id": 5, "customer_name": "PATRICIA JOHNSON", "store_id": 2, "amount": Decimal("9.99"), "payment_date": "2005-05-29 14:10:11"},
    {"payment_id": 6, "customer_name": "JENNIFER DAVIS", "store_id": 2, "amount": Decimal("4.99"), "payment_date": "2005-06-16 09:20:05"},
    {"payment_id": 9, "customer_name": "LISA WILSON", "store_id": 2, "amount": Decimal("2.99"), "payment_date": "2005-06-18 15:44:19"},
    {"payment_id": 11, "customer_name": "NANCY ANDERSON", "store_id": 2, "amount": Decimal("6.99"), "payment_date": "2005-06-19 19:01:33"},
    {"payment_id": 14, "customer_name": "KAREN THOMAS", "store_id": 2, "amount": Decimal("3.99"), "payment_date": "2005-06-20 20:15:08"},
    {"payment_id": 17, "customer_name": "BETTY TAYLOR", "store_id": 2, "amount": Decimal("1.99"), "payment_date": "2005-06-22 11:04:55"},
    {"payment_id": 20, "customer_name": "HELEN MOORE", "store_id": 2, "amount": Decimal("5.99"), "payment_date": "2005-07-07 13:27:40"},
    {"payment_id": 23, "customer_name": "SANDRA JACKSON", "store_id": 2, "amount": Decimal("7.99"), "payment_date": "2005-07-09 17:48:12"},
    {"payment_id": 26, "customer_name": "DONNA WHITE", "store_id": 2, "amount": Decimal("4.99"), "payment_date": "2005-07-10 21:09:27"},
]


class _RowLockEntry:
    def __init__(self) -> None:
        self.exclusive_owner: int | None = None
        self.shared_owners: set[int] = set()


class SimulatedInnoDBCursor:
    """Cursor implementing store_payments + replication_log SQL with InnoDB isolation & locking."""

    def __init__(self, conn: "SimulatedInnoDBConnection", dictionary: bool = False):
        self.conn = conn
        self.dictionary = dictionary
        self.lastrowid: int = 0
        self._rows: list[Any] = []

    def _wrap_scalar(self, col_name: str, value: Any) -> Any:
        return {col_name: value} if self.dictionary else (value,)

    def _wrap_row(self, row: dict[str, Any]) -> Any:
        copied = dict(row)
        if self.dictionary:
            return copied
        return tuple(copied.values())

    @staticmethod
    def _matches_where(row: dict[str, Any], where_upper: str, params: list[Any]) -> bool:
        if not where_upper:
            return True
        idx = 0
        if "STORE_ID = %S" in where_upper:
            if int(row["store_id"]) != int(params[idx]):
                return False
            idx += 1
        if "(PAYMENT_ID = %S OR CUSTOMER_NAME LIKE %S)" in where_upper:
            pid_target = int(params[idx])
            like_pat = str(params[idx + 1]).strip("%").upper()
            if int(row["payment_id"]) != pid_target and like_pat not in str(row["customer_name"]).upper():
                return False
        elif "CUSTOMER_NAME LIKE %S" in where_upper:
            like_pat = str(params[idx]).strip("%").upper()
            if like_pat not in str(row["customer_name"]).upper():
                return False
        return True

    def execute(self, sql: str, params: tuple | list = ()) -> None:
        q = " ".join(sql.strip().split())
        q_upper = q.upper()
        node = self.conn.node_id
        cm = self.conn.cm
        plist = list(params) if params else []

        # Health check query
        if q_upper == "SELECT 1":
            self._rows = [self._wrap_scalar("1", 1)]
            return

        # DDL for replication_log
        if q_upper.startswith("CREATE TABLE IF NOT EXISTS REPLICATION_LOG"):
            self._rows = []
            return

        # --- replication_log operations ---
        if "REPLICATION_LOG" in q_upper:
            with cm._data_lock:
                logs = cm.logs[node]
                if q_upper.startswith("INSERT INTO REPLICATION_LOG"):
                    (
                        change_id,
                        source_node,
                        target_node,
                        table_name,
                        row_key,
                        store_id,
                        op,
                        new_vals,
                        version_ts,
                    ) = plist
                    cm.log_seq[node] += 1
                    lid = cm.log_seq[node]
                    self.lastrowid = lid
                    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                    logs[lid] = {
                        "log_id": lid,
                        "change_id": str(change_id),
                        "source_node": str(source_node),
                        "target_node": str(target_node),
                        "table_name": str(table_name),
                        "row_key": int(row_key),
                        "store_id": int(store_id),
                        "operation": str(op).upper(),
                        "new_values": new_vals,
                        "version_ts": float(version_ts),
                        "status": "pending",
                        "attempt_count": 1,
                        "last_error": None,
                        "created_at": now_str,
                        "updated_at": now_str,
                    }
                    self._rows = []
                    return

                if q_upper.startswith("UPDATE REPLICATION_LOG SET STATUS = 'PENDING'"):
                    lid = int(plist[0])
                    if lid in logs:
                        logs[lid]["status"] = "pending"
                        logs[lid]["attempt_count"] += 1
                        logs[lid]["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                    self._rows = []
                    return

                if q_upper.startswith("UPDATE REPLICATION_LOG SET STATUS = 'SUCCESS'"):
                    lid = int(plist[0])
                    if lid in logs:
                        logs[lid]["status"] = "success"
                        logs[lid]["last_error"] = None
                        logs[lid]["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                    self._rows = []
                    return

                if q_upper.startswith("UPDATE REPLICATION_LOG SET STATUS = 'FAILED'"):
                    err, lid = plist[0], int(plist[1])
                    if lid in logs:
                        logs[lid]["status"] = "failed"
                        logs[lid]["last_error"] = str(err)
                        logs[lid]["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                    self._rows = []
                    return

                if q_upper.startswith("SELECT") and "FROM REPLICATION_LOG" in q_upper:
                    rows = [dict(r) for r in logs.values()]
                    if "WHERE TARGET_NODE = %S AND STATUS IN ('PENDING', 'FAILED')" in q_upper:
                        target = str(plist[0])
                        rows = [
                            r
                            for r in rows
                            if r["target_node"] == target and r["status"] in ("pending", "failed")
                        ]
                        rows.sort(key=lambda r: (r["version_ts"], r["log_id"]))
                    elif "WHERE STATUS IN ('PENDING', 'FAILED')" in q_upper:
                        rows = [r for r in rows if r["status"] in ("pending", "failed")]
                        rows.sort(key=lambda r: (r["version_ts"], r["log_id"]))
                    else:
                        limit = int(plist[0]) if plist else 100
                        rows.sort(key=lambda r: r["log_id"], reverse=True)
                        rows = rows[:limit]
                    self._rows = [self._wrap_row(r) for r in rows]
                    return

        # --- store_payments queries ---
        if q_upper == "SELECT COUNT(*) FROM STORE_PAYMENTS":
            visible = self.conn.read_table_view()
            self._rows = [self._wrap_scalar("COUNT(*)", len(visible))]
            return

        if q_upper.startswith("SELECT COUNT(*) AS TOTAL FROM STORE_PAYMENTS"):
            where_part = ""
            if "WHERE " in q_upper:
                where_part = q_upper.split("WHERE ", 1)[1]
            visible = self.conn.read_table_view()
            matched = [
                r for r in visible.values() if self._matches_where(r, where_part, plist)
            ]
            self._rows = [self._wrap_scalar("total", len(matched))]
            return

        if q_upper.startswith("SELECT PAYMENT_ID FROM STORE_PAYMENTS WHERE STORE_ID = %S"):
            sid = int(plist[0])
            visible = self.conn.read_table_view()
            pids = sorted(
                pid for pid, row in visible.items() if int(row["store_id"]) == sid
            )
            self._rows = [self._wrap_scalar("payment_id", pids[0])] if pids else []
            return

        # Locking point-read: SELECT ... WHERE payment_id = %s FOR UPDATE
        if (
            q_upper.startswith("SELECT PAYMENT_ID, CUSTOMER_NAME, STORE_ID, AMOUNT, PAYMENT_DATE FROM STORE_PAYMENTS WHERE PAYMENT_ID = %S")
            and "FOR UPDATE" in q_upper
        ):
            pid = int(plist[0])
            cm.acquire_exclusive(node, pid, self.conn.conn_id)
            row = self.conn.read_row_current(pid)
            self._rows = [self._wrap_row(row)] if row is not None else []
            return

        # Plain point-read: SELECT ... WHERE payment_id = %s (isolation-level aware!)
        if q_upper == "SELECT PAYMENT_ID, CUSTOMER_NAME, STORE_ID, AMOUNT, PAYMENT_DATE FROM STORE_PAYMENTS WHERE PAYMENT_ID = %S":
            pid = int(plist[0])
            iso = self.conn.isolation_level
            if iso == "SERIALIZABLE":
                # InnoDB converts plain SELECT under SERIALIZABLE to LOCK IN SHARE MODE
                cm.acquire_shared(node, pid, self.conn.conn_id)
                row = self.conn.read_row_current(pid)
            elif iso == "READ UNCOMMITTED":
                row = self.conn.read_row_uncommitted(pid)
            elif iso == "READ COMMITTED":
                row = self.conn.read_row_current(pid)
            else:
                # REPEATABLE READ (default): consistent snapshot
                row = self.conn.read_row_snapshot(pid)
            self._rows = [self._wrap_row(row)] if row is not None else []
            return

        # Revenue report aggregation: GROUP BY store_id
        if "GROUP BY STORE_ID" in q_upper and "FROM STORE_PAYMENTS" in q_upper:
            visible = self.conn.read_table_view()
            by_store: dict[int, list[dict[str, Any]]] = {}
            for row in visible.values():
                by_store.setdefault(int(row["store_id"]), []).append(row)
            agg_rows = []
            for sid in sorted(by_store.keys()):
                srows = by_store[sid]
                total_rev = sum((Decimal(str(r["amount"])) for r in srows), Decimal("0.00"))
                avg_amt = total_rev / Decimal(len(srows)) if srows else Decimal("0.00")
                dates = [str(r["payment_date"]) for r in srows if r.get("payment_date")]
                agg_rows.append(
                    {
                        "store_id": sid,
                        "transaction_count": len(srows),
                        "total_revenue": total_rev,
                        "avg_amount": avg_amt,
                        "min_payment_date": min(dates) if dates else None,
                        "max_payment_date": max(dates) if dates else None,
                    }
                )
            self._rows = [self._wrap_row(r) for r in agg_rows]
            return

        # Search / paginated list query
        if q_upper.startswith("SELECT PAYMENT_ID, CUSTOMER_NAME, STORE_ID, AMOUNT, PAYMENT_DATE FROM STORE_PAYMENTS"):
            visible = self.conn.read_table_view()
            has_limit = "ORDER BY PAYMENT_ID DESC LIMIT %S OFFSET %S" in q_upper
            filter_params = plist[:-2] if has_limit else plist
            where_part = ""
            if "WHERE " in q_upper:
                after_where = q_upper.split("WHERE ", 1)[1]
                where_part = after_where.split("ORDER BY", 1)[0].strip()

            matched = [
                r for r in visible.values() if self._matches_where(r, where_part, filter_params)
            ]
            matched.sort(key=lambda r: int(r["payment_id"]), reverse=True)
            if has_limit:
                limit = int(plist[-2])
                offset = int(plist[-1])
                matched = matched[offset : offset + limit]
            self._rows = [self._wrap_row(r) for r in matched]
            return

        # Primary auto-increment INSERT
        if q_upper.startswith("INSERT INTO STORE_PAYMENTS (CUSTOMER_NAME, STORE_ID, AMOUNT, PAYMENT_DATE)"):
            name, sid, amt, dt = plist
            pid = cm.next_auto_id(node)
            self.lastrowid = pid
            cm.acquire_exclusive(node, pid, self.conn.conn_id)
            dt_str = dt.strftime("%Y-%m-%d %H:%M:%S") if isinstance(dt, datetime) else str(dt)
            self.conn.stage_upsert(
                pid,
                {
                    "payment_id": pid,
                    "customer_name": str(name),
                    "store_id": int(sid),
                    "amount": Decimal(str(amt)),
                    "payment_date": dt_str,
                },
            )
            self._rows = []
            return

        # Explicit-ID INSERT / ON DUPLICATE KEY UPDATE
        if q_upper.startswith("INSERT INTO STORE_PAYMENTS (PAYMENT_ID, CUSTOMER_NAME, STORE_ID, AMOUNT, PAYMENT_DATE)"):
            pid, name, sid, amt, dt = plist
            pid_int = int(pid)
            self.lastrowid = pid_int
            cm.acquire_exclusive(node, pid_int, self.conn.conn_id)
            dt_str = dt.strftime("%Y-%m-%d %H:%M:%S") if isinstance(dt, datetime) else str(dt)
            self.conn.stage_upsert(
                pid_int,
                {
                    "payment_id": pid_int,
                    "customer_name": str(name),
                    "store_id": int(sid),
                    "amount": Decimal(str(amt)),
                    "payment_date": dt_str,
                },
            )
            self._rows = []
            return

        # UPDATE by payment_id
        if q_upper.startswith("UPDATE STORE_PAYMENTS SET CUSTOMER_NAME = %S, AMOUNT = %S WHERE PAYMENT_ID = %S"):
            name, amt, pid = plist
            pid_int = int(pid)
            cm.acquire_exclusive(node, pid_int, self.conn.conn_id)
            existing = self.conn.read_row_current(pid_int)
            if existing is not None:
                updated = dict(existing)
                updated["customer_name"] = str(name)
                updated["amount"] = Decimal(str(amt))
                self.conn.stage_upsert(pid_int, updated)
            self._rows = []
            return

        # DELETE by payment_id
        if q_upper.startswith("DELETE FROM STORE_PAYMENTS WHERE PAYMENT_ID = %S"):
            pid_int = int(plist[0])
            cm.acquire_exclusive(node, pid_int, self.conn.conn_id)
            self.conn.stage_delete(pid_int)
            self._rows = []
            return

        raise AssertionError(f"Unsupported SQL in SimulatedInnoDBCursor: {q}")

    def fetchone(self) -> Any:
        return self._rows.pop(0) if self._rows else None

    def fetchall(self) -> list[Any]:
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def close(self) -> None:
        pass


class SimulatedInnoDBConnection:
    """Per-session connection with InnoDB MVCC snapshot & staged uncommitted buffer."""

    def __init__(
        self,
        cm: "SimulatedInnoDBClusterManager",
        node_id: str,
        conn_id: int,
        isolation_level: str,
    ):
        self.cm = cm
        self.node_id = node_id
        self.conn_id = conn_id
        self.isolation_level = isolation_level
        self.autocommit = False
        self.in_transaction = False
        self._snapshot: dict[int, dict[str, Any]] | None = None
        self._staged_upserts: dict[int, dict[str, Any]] = {}
        self._staged_deletes: set[int] = set()

    def start_transaction(self) -> None:
        self.in_transaction = True

    def cursor(self, dictionary: bool = False) -> SimulatedInnoDBCursor:
        if not self.in_transaction:
            self.in_transaction = True
        return SimulatedInnoDBCursor(self, dictionary=dictionary)

    def _ensure_snapshot(self) -> dict[int, dict[str, Any]]:
        if self._snapshot is None:
            with self.cm._data_lock:
                self._snapshot = {
                    pid: dict(r) for pid, r in self.cm.store[self.node_id].items()
                }
        return self._snapshot

    def read_row_current(self, pid: int) -> dict[str, Any] | None:
        """Read latest committed row overlaid with own staged mutations."""
        if pid in self._staged_deletes:
            return None
        if pid in self._staged_upserts:
            return dict(self._staged_upserts[pid])
        with self.cm._data_lock:
            row = self.cm.store[self.node_id].get(pid)
            return dict(row) if row is not None else None

    def read_row_snapshot(self, pid: int) -> dict[str, Any] | None:
        """Read REPEATABLE READ transaction snapshot overlaid with own staged mutations."""
        if pid in self._staged_deletes:
            return None
        if pid in self._staged_upserts:
            return dict(self._staged_upserts[pid])
        snap = self._ensure_snapshot()
        row = snap.get(pid)
        return dict(row) if row is not None else None

    def read_row_uncommitted(self, pid: int) -> dict[str, Any] | None:
        """Read including uncommitted changes staged by ANY active tx on this node (dirty read)."""
        if pid in self._staged_deletes:
            return None
        if pid in self._staged_upserts:
            return dict(self._staged_upserts[pid])
        with self.cm._data_lock:
            dirty_state = self.cm.dirty_buffers[self.node_id].get(pid)
            if dirty_state is not None:
                kind, dirty_row = dirty_state
                if kind == "DELETE":
                    return None
                return dict(dirty_row)
            row = self.cm.store[self.node_id].get(pid)
            return dict(row) if row is not None else None

    def read_table_view(self) -> dict[int, dict[str, Any]]:
        """Read full table according to session isolation level."""
        if self.isolation_level == "REPEATABLE READ":
            base = {pid: dict(r) for pid, r in self._ensure_snapshot().items()}
        else:
            with self.cm._data_lock:
                base = {pid: dict(r) for pid, r in self.cm.store[self.node_id].items()}
                if self.isolation_level == "READ UNCOMMITTED":
                    for pid, (kind, drow) in self.cm.dirty_buffers[self.node_id].items():
                        if kind == "DELETE":
                            base.pop(pid, None)
                        else:
                            base[pid] = dict(drow)
        for pid in self._staged_deletes:
            base.pop(pid, None)
        for pid, row in self._staged_upserts.items():
            base[pid] = dict(row)
        return base

    def stage_upsert(self, pid: int, row: dict[str, Any]) -> None:
        self._staged_deletes.discard(pid)
        self._staged_upserts[pid] = dict(row)
        with self.cm._data_lock:
            self.cm.dirty_buffers[self.node_id][pid] = ("UPSERT", dict(row), self.conn_id)

    def stage_delete(self, pid: int) -> None:
        self._staged_upserts.pop(pid, None)
        self._staged_deletes.add(pid)
        with self.cm._data_lock:
            self.cm.dirty_buffers[self.node_id][pid] = ("DELETE", None, self.conn_id)

    def _clear_dirty_entries_locked(self) -> None:
        node_dirty = self.cm.dirty_buffers[self.node_id]
        to_remove = [
            pid
            for pid, entry in node_dirty.items()
            if len(entry) == 3 and entry[2] == self.conn_id
        ]
        for pid in to_remove:
            node_dirty.pop(pid, None)

    def commit(self) -> None:
        with self.cm._data_lock:
            target = self.cm.store[self.node_id]
            for pid in self._staged_deletes:
                target.pop(pid, None)
            for pid, row in self._staged_upserts.items():
                target[pid] = dict(row)
            self._clear_dirty_entries_locked()
        self._staged_upserts.clear()
        self._staged_deletes.clear()
        self._snapshot = None
        self.in_transaction = False
        self.cm.release_all_locks(self.conn_id)

    def rollback(self) -> None:
        with self.cm._data_lock:
            self._clear_dirty_entries_locked()
        self._staged_upserts.clear()
        self._staged_deletes.clear()
        self._snapshot = None
        self.in_transaction = False
        self.cm.release_all_locks(self.conn_id)

    def close(self) -> None:
        if self._staged_upserts or self._staged_deletes:
            self.rollback()
        else:
            self.cm.release_all_locks(self.conn_id)


class SimulatedInnoDBClusterManager:
    """Thread-safe 3-node InnoDB-faithful cluster manager matching NodeConnectionManager."""

    def __init__(self, lock_timeout_sec: float = 5.0) -> None:
        self._data_lock = threading.Lock()
        self._lock_cond = threading.Condition()
        self._conn_seq = 0
        self.lock_timeout_sec = lock_timeout_sec
        self.default_isolation_level = "REPEATABLE READ"
        self.offline_nodes: set[str] = set()
        self.node_configs = {
            "node1": {"label": "Central (Full)"},
            "node2": {"label": "Store 1 Fragment"},
            "node3": {"label": "Store 2 Fragment"},
        }

        self.store: dict[str, dict[int, dict[str, Any]]] = {
            "node1": {},
            "node2": {},
            "node3": {},
        }
        # Map pid -> (kind, row_or_none[, conn_id]) for READ UNCOMMITTED visibility
        self.dirty_buffers: dict[str, dict[int, tuple]] = {
            "node1": {},
            "node2": {},
            "node3": {},
        }
        self._row_locks: dict[tuple[str, int], _RowLockEntry] = {}
        self._auto_id = {"node1": 16051, "node2": 16052, "node3": 16053}
        self.logs: dict[str, dict[int, dict[str, Any]]] = {
            "node1": {},
            "node2": {},
            "node3": {},
        }
        self.log_seq = {"node1": 0, "node2": 0, "node3": 0}
        self.reset_seed_data()

    def reset_seed_data(self) -> None:
        with self._data_lock:
            self.store["node1"].clear()
            self.store["node2"].clear()
            self.store["node3"].clear()
            for node_buf in self.dirty_buffers.values():
                node_buf.clear()
            for row in SAKILA_SEED_ROWS:
                pid = int(row["payment_id"])
                sid = int(row["store_id"])
                self.store["node1"][pid] = dict(row)
                if sid == 1:
                    self.store["node2"][pid] = dict(row)
                else:
                    self.store["node3"][pid] = dict(row)

    def next_auto_id(self, node_id: str) -> int:
        with self._data_lock:
            val = self._auto_id[node_id]
            self._auto_id[node_id] += 3
            return val

    def acquire_shared(self, node_id: str, pid: int, conn_id: int) -> None:
        key = (node_id, int(pid))
        deadline = time.monotonic() + self.lock_timeout_sec
        with self._lock_cond:
            entry = self._row_locks.setdefault(key, _RowLockEntry())
            while entry.exclusive_owner is not None and entry.exclusive_owner != conn_id:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"InnoDB lock wait timeout exceeded acquiring S-lock on {node_id} row {pid}"
                    )
                self._lock_cond.wait(timeout=remaining)
            entry.shared_owners.add(conn_id)

    def acquire_exclusive(self, node_id: str, pid: int, conn_id: int) -> None:
        key = (node_id, int(pid))
        deadline = time.monotonic() + self.lock_timeout_sec
        with self._lock_cond:
            entry = self._row_locks.setdefault(key, _RowLockEntry())
            while (
                entry.exclusive_owner is not None and entry.exclusive_owner != conn_id
            ) or bool(entry.shared_owners - {conn_id}):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"InnoDB lock wait timeout exceeded acquiring X-lock on {node_id} row {pid}"
                    )
                self._lock_cond.wait(timeout=remaining)
            entry.shared_owners.discard(conn_id)
            entry.exclusive_owner = conn_id

    def release_all_locks(self, conn_id: int) -> None:
        with self._lock_cond:
            changed = False
            for entry in self._row_locks.values():
                if entry.exclusive_owner == conn_id:
                    entry.exclusive_owner = None
                    changed = True
                if conn_id in entry.shared_owners:
                    entry.shared_owners.discard(conn_id)
                    changed = True
            if changed:
                self._lock_cond.notify_all()

    def get_connection(
        self, node_id: str, isolation_level: str | None = None
    ) -> SimulatedInnoDBConnection:
        if node_id not in self.store:
            raise ValueError(f"Unknown node_id: {node_id}")
        if node_id in self.offline_nodes:
            raise ConnectionError(f"Can't connect to MySQL server on {node_id}")
        iso = (isolation_level or self.default_isolation_level).strip().upper()
        if iso not in VALID_ISOLATION_LEVELS:
            raise ValueError(f"Invalid isolation level: {iso}")
        with self._data_lock:
            self._conn_seq += 1
            cid = self._conn_seq
        conn = SimulatedInnoDBConnection(self, node_id, cid, iso)
        # Normalizing dirty buffer format for READ UNCOMMITTED readers
        return conn


# Fix read_row_uncommitted / read_table_view tuple unpacking cleanly on SimulatedInnoDBConnection
def _patch_dirty_unpack() -> None:
    def read_row_uncommitted(self: SimulatedInnoDBConnection, pid: int) -> dict[str, Any] | None:
        if pid in self._staged_deletes:
            return None
        if pid in self._staged_upserts:
            return dict(self._staged_upserts[pid])
        with self.cm._data_lock:
            dirty_state = self.cm.dirty_buffers[self.node_id].get(pid)
            if dirty_state is not None:
                kind, dirty_row = dirty_state[0], dirty_state[1]
                if kind == "DELETE":
                    return None
                return dict(dirty_row)
            row = self.cm.store[self.node_id].get(pid)
            return dict(row) if row is not None else None

    def read_table_view(self: SimulatedInnoDBConnection) -> dict[int, dict[str, Any]]:
        if self.isolation_level == "REPEATABLE READ":
            base = {pid: dict(r) for pid, r in self._ensure_snapshot().items()}
        else:
            with self.cm._data_lock:
                base = {pid: dict(r) for pid, r in self.cm.store[self.node_id].items()}
                if self.isolation_level == "READ UNCOMMITTED":
                    for pid, entry in self.cm.dirty_buffers[self.node_id].items():
                        kind, drow = entry[0], entry[1]
                        if kind == "DELETE":
                            base.pop(pid, None)
                        else:
                            base[pid] = dict(drow)
        for pid in self._staged_deletes:
            base.pop(pid, None)
        for pid, row in self._staged_upserts.items():
            base[pid] = dict(row)
        return base

    SimulatedInnoDBConnection.read_row_uncommitted = read_row_uncommitted  # type: ignore[method-assign]
    SimulatedInnoDBConnection.read_table_view = read_table_view  # type: ignore[method-assign]


_patch_dirty_unpack()


# ---------------------------------------------------------------------------
# Cluster Test Context & Helpers
# ---------------------------------------------------------------------------

class ClusterTestContext:
    """Wires the full application stack on top of either live MySQL or simulated InnoDB."""

    def __init__(
        self,
        conn_manager: Any,
        mode: str,
        log_file: str | None = None,
        isolation_level: str = "REPEATABLE READ",
    ):
        self.conn_manager = conn_manager
        self.mode = mode
        self.router = ShardRouter()
        self.replication_log = ReplicationLogStore(self.conn_manager)
        self.event_logger = TxEventLogger(log_file=log_file)
        self.tx_logger = TransactionLogger(max_entries=500)
        self.conflict_resolver = LastWriterWinsResolver(max_conflicts=500)
        self.replication_hook = ConfigurableReplicationHook(isolation_level)
        self.recovery_hook = SimulatedFailureRecoveryHook()
        self.replicator = Replicator(
            conn_manager=self.conn_manager,
            router=self.router,
            recovery_hook=self.recovery_hook,
            conflict_resolver=self.conflict_resolver,
            replication_log=self.replication_log,
            event_logger=self.event_logger,
        )
        self.recovery_service = RecoveryService(
            conn_manager=self.conn_manager,
            router=self.router,
            replicator=self.replicator,
            replication_log=self.replication_log,
            recovery_hook=self.recovery_hook,
            replication_hook=self.replication_hook,
            event_logger=self.event_logger,
            auto_recovery_enabled=False,
        )

    def set_isolation_level(self, level: str) -> str:
        updated = self.replication_hook.set_isolation_level(level)
        if hasattr(self.conn_manager, "default_isolation_level"):
            self.conn_manager.default_isolation_level = updated
        return updated

    def make_write_path(
        self, node_id: str, primary_failover: bool = True
    ) -> WritePath:
        return WritePath(
            conn_manager=self.conn_manager,
            router=self.router,
            current_node=node_id,
            replication_hook=self.replication_hook,
            recovery_hook=self.recovery_hook,
            replicator=self.replicator,
            event_logger=self.event_logger,
            primary_failover=primary_failover,
        )

    def make_service(
        self, node_id: str, primary_failover: bool = True
    ) -> PaymentService:
        return PaymentService(
            conn_manager=self.conn_manager,
            router=self.router,
            current_node=node_id,
            replication_hook=self.replication_hook,
            recovery_hook=self.recovery_hook,
            tx_logger=self.tx_logger,
            write_path=self.make_write_path(node_id, primary_failover=primary_failover),
            event_logger=self.event_logger,
        )

    @staticmethod
    def format_row(row: dict | None) -> dict | None:
        if row is None:
            return None
        dt = row["payment_date"]
        dt_str = dt.strftime("%Y-%m-%d %H:%M:%S") if isinstance(dt, datetime) else str(dt)
        return {
            "payment_id": int(row["payment_id"]),
            "customer_name": str(row["customer_name"]),
            "store_id": int(row["store_id"]),
            "amount": float(row["amount"]),
            "payment_date": dt_str,
        }

    def fetch_row_direct(
        self,
        node_id: str,
        payment_id: int,
        isolation_level: str | None = None,
    ) -> dict | None:
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(node_id, isolation_level)
            cursor = conn.cursor(dictionary=True)
            cursor.execute(
                "SELECT payment_id, customer_name, store_id, amount, payment_date "
                "FROM store_payments WHERE payment_id = %s",
                (int(payment_id),),
            )
            row = cursor.fetchone()
            conn.commit()
            return self.format_row(row)
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def get_first_payment_id(self, node_id: str, store_id: int) -> int:
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(node_id)
            cursor = conn.cursor()
            cursor.execute(
                "SELECT payment_id FROM store_payments WHERE store_id = %s "
                "ORDER BY payment_id ASC LIMIT 1",
                (int(store_id),),
            )
            row = cursor.fetchone()
            conn.commit()
            if row is None:
                raise LookupError(f"No seed rows found for store_id={store_id} on {node_id}")
            return int(row[0] if not isinstance(row, dict) else row["payment_id"])
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def fetch_counts_direct(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        for node_id in self.router.VALID_NODES:
            conn = None
            cursor = None
            try:
                conn = self.conn_manager.get_connection(node_id)
                cursor = conn.cursor()
                cursor.execute("SELECT COUNT(*) FROM store_payments")
                raw = cursor.fetchone()
                val = raw[0] if not isinstance(raw, dict) else next(iter(raw.values()))
                counts[node_id] = int(val)
                conn.commit()
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()
        return counts

    def restore_row_direct(self, original: dict[str, Any]) -> None:
        pid = int(original["payment_id"])
        sid = int(original["store_id"])
        for node_id in self.router.get_write_targets(sid):
            conn = None
            cursor = None
            try:
                conn = self.conn_manager.get_connection(node_id)
                cursor = conn.cursor()
                cursor.execute(
                    "INSERT INTO store_payments "
                    "(payment_id, customer_name, store_id, amount, payment_date) "
                    "VALUES (%s, %s, %s, %s, %s) "
                    "ON DUPLICATE KEY UPDATE "
                    "customer_name = VALUES(customer_name), "
                    "store_id = VALUES(store_id), "
                    "amount = VALUES(amount), "
                    "payment_date = VALUES(payment_date)",
                    (
                        pid,
                        original["customer_name"],
                        sid,
                        Decimal(str(original["amount"])),
                        original["payment_date"],
                    ),
                )
                conn.commit()
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

    def delete_row_direct(self, payment_id: int, store_id: int) -> None:
        for node_id in self.router.get_write_targets(int(store_id)):
            conn = None
            cursor = None
            try:
                conn = self.conn_manager.get_connection(node_id)
                cursor = conn.cursor()
                cursor.execute(
                    "DELETE FROM store_payments WHERE payment_id = %s",
                    (int(payment_id),),
                )
                conn.commit()
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

    def mark_incomplete_logs_resolved_for_cleanup(self, source_nodes: tuple[str, ...] = ("node1", "node2", "node3")) -> None:
        """Ensure isolated failure-only tests (Cases 1 & 3) leave clean replication_log state."""
        for src in source_nodes:
            try:
                incomplete = self.replication_log.get_incomplete_entries(src)
                for entry in incomplete:
                    self.replication_log.mark_success(src, int(entry["log_id"]))
            except Exception:
                pass

    def verify_three_node_consistency(
        self, tracked_rows: list[tuple[int, int]]
    ) -> dict[str, Any]:
        """Verify COUNT(node1) == COUNT(node2) + COUNT(node3) and fragment row agreement."""
        counts = self.fetch_counts_direct()
        counts_match = counts["node1"] == (counts["node2"] + counts["node3"])
        row_checks = []
        all_rows_match = True

        for pid, store_id in tracked_rows:
            owning_shard = self.router.resolve_shard(store_id)
            other_shard = "node3" if owning_shard == "node2" else "node2"
            r_n1 = self.fetch_row_direct("node1", pid)
            r_own = self.fetch_row_direct(owning_shard, pid)
            r_oth = self.fetch_row_direct(other_shard, pid)
            matched = (r_n1 == r_own) and (r_oth is None)
            if not matched:
                all_rows_match = False
            row_checks.append(
                {
                    "payment_id": pid,
                    "store_id": store_id,
                    "owning_shard": owning_shard,
                    "node1": r_n1,
                    owning_shard: r_own,
                    other_shard: r_oth,
                    "matched": matched,
                }
            )

        passed = counts_match and all_rows_match
        return {
            "passed": passed,
            "counts": counts,
            "counts_match": counts_match,
            "all_rows_match": all_rows_match,
            "row_checks": row_checks,
            "summary": (
                f"OK (node1={counts['node1']} == node2={counts['node2']} + node3={counts['node3']})"
                if passed
                else f"MISMATCH (counts={counts}, rows_match={all_rows_match})"
            ),
        }


def build_cluster_context(
    mode: str = "auto",
    log_file: str | None = None,
    isolation_level: str = "REPEATABLE READ",
) -> ClusterTestContext:
    """Create a `ClusterTestContext` in `live`, `simulated`, or `auto` mode."""
    clean_mode = mode.strip().lower()
    if clean_mode not in ("auto", "live", "simulated"):
        raise ValueError(f"Unsupported mode: {mode!r}. Expected 'auto', 'live', or 'simulated'.")

    if clean_mode == "simulated":
        return ClusterTestContext(
            SimulatedInnoDBClusterManager(),
            mode="simulated",
            log_file=log_file,
            isolation_level=isolation_level,
        )

    # Probe live MySQL connectivity
    env_file = APP_DIR / ".env"
    has_creds = env_file.exists() or bool(os.getenv("DB_PASSWORD", "").strip())
    if clean_mode == "auto" and not has_creds:
        return ClusterTestContext(
            SimulatedInnoDBClusterManager(),
            mode="simulated",
            log_file=log_file,
            isolation_level=isolation_level,
        )

    live_cm = NodeConnectionManager(NODE_CONFIGS)
    try:
        for node_id in ("node1", "node2", "node3"):
            conn = live_cm.get_connection(node_id)
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetchone()
            conn.commit()
            cur.close()
            conn.close()
        return ClusterTestContext(
            live_cm,
            mode="live",
            log_file=log_file,
            isolation_level=isolation_level,
        )
    except Exception as exc:
        if clean_mode == "live":
            raise RuntimeError(
                f"Live 3-node MySQL cluster is unreachable ({exc}). "
                f"Configure app/.env or pass --mode simulated."
            ) from exc
        return ClusterTestContext(
            SimulatedInnoDBClusterManager(),
            mode="simulated",
            log_file=log_file,
            isolation_level=isolation_level,
        )


class Step5Logger:
    """Dual stdout + file logger for Step 5 evaluation transcripts."""

    def __init__(self, log_path: Path | str, overwrite: bool = True) -> None:
        self.log_path = Path(log_path)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        if overwrite and self.log_path.exists():
            self.log_path.unlink()

    def log(self, line: str = "") -> None:
        print(line)
        with self.log_path.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")

    def banner(self, title: str) -> None:
        sep = "=" * 84
        self.log(sep)
        self.log(f"{title}")
        self.log(f"Timestamp: {datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}")
        self.log(sep)

    def write_json(self, json_path: Path | str, payload: dict[str, Any]) -> None:
        p = Path(json_path)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")
