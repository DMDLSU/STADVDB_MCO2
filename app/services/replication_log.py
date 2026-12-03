from datetime import datetime
import json
from threading import Lock
from typing import Any

from db.connection_manager import NodeConnectionManager


REPLICATION_LOG_DDL = """
CREATE TABLE IF NOT EXISTS replication_log (
    log_id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    change_id VARCHAR(64) NOT NULL,
    source_node VARCHAR(16) NOT NULL,
    target_node VARCHAR(16) NOT NULL,
    table_name VARCHAR(64) NOT NULL DEFAULT 'store_payments',
    row_key INT NOT NULL,
    store_id TINYINT NOT NULL,
    operation VARCHAR(16) NOT NULL,
    new_values JSON NULL,
    version_ts DOUBLE NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'pending',
    attempt_count INT NOT NULL DEFAULT 0,
    last_error TEXT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uq_change_target (change_id, target_node),
    KEY idx_target_status (target_node, status, created_at)
) ENGINE=InnoDB
""".strip()


class ReplicationLogStore:
    """Persists replication attempts in each node's MySQL `replication_log` table.

    Each entry is written on `source_node` BEFORE the replication attempt as
    status='pending', then updated to 'success' or 'failed'. Member 3's recovery
    job scans source nodes for rows with status IN ('pending', 'failed') targeting
    a recovered node and replays them via Replicator.apply_to_node(..., log_id=...).
    """

    def __init__(self, conn_manager: NodeConnectionManager):
        self.conn_manager = conn_manager
        self._lock = Lock()
        self._initialized_nodes: set[str] = set()

    @staticmethod
    def _format_dt(val) -> str | None:
        if val is None:
            return None
        if isinstance(val, datetime):
            return val.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        return str(val)

    @staticmethod
    def _parse_json(val) -> dict[str, Any] | None:
        if val is None:
            return None
        if isinstance(val, dict):
            return val
        if isinstance(val, (bytes, bytearray)):
            val = val.decode("utf-8")
        return json.loads(val)

    def ensure_table(self, node_id: str) -> None:
        with self._lock:
            if node_id in self._initialized_nodes:
                return

        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(node_id)
            cursor = conn.cursor()
            cursor.execute(REPLICATION_LOG_DDL)
            conn.commit()
            with self._lock:
                self._initialized_nodes.add(node_id)
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def create_pending(
        self,
        *,
        change_id: str,
        source_node: str,
        target_node: str,
        table_name: str,
        row_key: int,
        store_id: int,
        operation: str,
        new_values: dict[str, Any] | None,
        version_ts: float,
    ) -> int:
        """Write a 'pending' entry on source_node before attempting replication."""
        self.ensure_table(source_node)
        values_json = json.dumps(new_values, default=str) if new_values is not None else None

        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(source_node)
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO replication_log "
                "(change_id, source_node, target_node, table_name, row_key, store_id, "
                "operation, new_values, version_ts, status, attempt_count) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'pending', 1)",
                (
                    change_id,
                    source_node,
                    target_node,
                    table_name,
                    int(row_key),
                    int(store_id),
                    operation.upper(),
                    values_json,
                    float(version_ts),
                ),
            )
            log_id = int(cursor.lastrowid)
            conn.commit()
            return log_id
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def increment_attempt(self, source_node: str, log_id: int) -> None:
        """Increment attempt_count and set status='pending' before a retry/replay."""
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(source_node)
            cursor = conn.cursor()
            cursor.execute(
                "UPDATE replication_log "
                "SET status = 'pending', attempt_count = attempt_count + 1 "
                "WHERE log_id = %s",
                (int(log_id),),
            )
            conn.commit()
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def mark_success(self, source_node: str, log_id: int) -> None:
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(source_node)
            cursor = conn.cursor()
            cursor.execute(
                "UPDATE replication_log "
                "SET status = 'success', last_error = NULL "
                "WHERE log_id = %s",
                (int(log_id),),
            )
            conn.commit()
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def mark_failed(self, source_node: str, log_id: int, error: str) -> None:
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(source_node)
            cursor = conn.cursor()
            cursor.execute(
                "UPDATE replication_log "
                "SET status = 'failed', last_error = %s "
                "WHERE log_id = %s",
                (str(error), int(log_id)),
            )
            conn.commit()
        except Exception:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def _format_entry(self, row: dict) -> dict[str, Any]:
        return {
            "log_id": int(row["log_id"]),
            "change_id": row["change_id"],
            "source_node": row["source_node"],
            "target_node": row["target_node"],
            "table_name": row["table_name"],
            "row_key": int(row["row_key"]),
            "store_id": int(row["store_id"]),
            "operation": row["operation"],
            "new_values": self._parse_json(row.get("new_values")),
            "version_ts": float(row["version_ts"]),
            "status": row["status"],
            "attempt_count": int(row["attempt_count"]),
            "last_error": row.get("last_error"),
            "created_at": self._format_dt(row.get("created_at")),
            "updated_at": self._format_dt(row.get("updated_at")),
        }

    def get_incomplete_entries(
        self, source_node: str, target_node: str | None = None
    ) -> list[dict[str, Any]]:
        """Fetch all pending/failed entries on source_node in replay order (oldest first)."""
        self.ensure_table(source_node)
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(source_node)
            cursor = conn.cursor(dictionary=True)
            if target_node is not None:
                cursor.execute(
                    "SELECT log_id, change_id, source_node, target_node, table_name, "
                    "row_key, store_id, operation, new_values, version_ts, status, "
                    "attempt_count, last_error, created_at, updated_at "
                    "FROM replication_log "
                    "WHERE target_node = %s AND status IN ('pending', 'failed') "
                    "ORDER BY version_ts ASC, log_id ASC",
                    (target_node,),
                )
            else:
                cursor.execute(
                    "SELECT log_id, change_id, source_node, target_node, table_name, "
                    "row_key, store_id, operation, new_values, version_ts, status, "
                    "attempt_count, last_error, created_at, updated_at "
                    "FROM replication_log "
                    "WHERE status IN ('pending', 'failed') "
                    "ORDER BY version_ts ASC, log_id ASC"
                )
            rows = [self._format_entry(r) for r in cursor.fetchall()]
            conn.commit()
            return rows
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def list_entries(self, source_node: str, limit: int = 100) -> list[dict[str, Any]]:
        """Return recent replication_log entries on source_node (newest first)."""
        self.ensure_table(source_node)
        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(source_node)
            cursor = conn.cursor(dictionary=True)
            cursor.execute(
                "SELECT log_id, change_id, source_node, target_node, table_name, "
                "row_key, store_id, operation, new_values, version_ts, status, "
                "attempt_count, last_error, created_at, updated_at "
                "FROM replication_log "
                "ORDER BY log_id DESC LIMIT %s",
                (int(limit),),
            )
            rows = [self._format_entry(r) for r in cursor.fetchall()]
            conn.commit()
            return rows
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()
