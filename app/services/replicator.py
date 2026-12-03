from dataclasses import dataclass, field
from decimal import Decimal
from threading import Lock
import time
from typing import Any
from uuid import uuid4

from db.connection_manager import NodeConnectionManager
from services.conflict_resolver import LastWriterWinsResolver
from services.hooks import RecoveryHook
from services.replication_log import ReplicationLogStore
from services.tx_event_log import TxEventLogger
from sharding.router import ShardRouter


@dataclass(frozen=True)
class ReplicationChange:
    """Represents a single row-level change to replicate to a peer node."""

    table: str
    row_key: int
    store_id: int
    operation: str
    source_node: str
    new_values: dict[str, Any] | None = None
    change_id: str = field(default_factory=lambda: uuid4().hex)
    timestamp: float = field(default_factory=time.time)

    def to_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "change_id": self.change_id,
            "table": self.table,
            "payment_id": self.row_key,
            "store_id": self.store_id,
            "timestamp": self.timestamp,
            "source_node": self.source_node,
        }
        if self.new_values:
            payload.update(self.new_values)
        return payload


@dataclass(frozen=True)
class ReplicationResult:
    """Structured outcome of applying a ReplicationChange on one target node."""

    target_node: str
    change_id: str
    success: bool
    skipped: bool = False
    reason: str | None = None
    error: str | None = None
    log_id: int | None = None


class Replicator:
    """Applies committed changes to peer nodes inside locked transactions.

    Guarantees:
      - Reuses ShardRouter to resolve target nodes when not explicitly provided.
      - Runs inside an explicit transaction on the target node using the same
        SELECT ... FOR UPDATE row-locking rule as WritePath.
      - Never crashes the caller when a target node is down; returns structured
        ReplicationResult(success=False, error=...) and notifies RecoveryHook.
      - Idempotent across retries and recovery replays via:
          1. Per-node applied change_id tracking
          2. Per-(node, table, row_key) timestamp/version guard against stale replays
          3. Naturally idempotent SQL (ON DUPLICATE KEY UPDATE / absolute UPDATE / safe DELETE)
    """

    ALLOWED_TABLES = ("store_payments",)

    def __init__(
        self,
        conn_manager: NodeConnectionManager,
        router: ShardRouter,
        recovery_hook: RecoveryHook | None = None,
        conflict_resolver: LastWriterWinsResolver | None = None,
        replication_log: ReplicationLogStore | None = None,
        event_logger: TxEventLogger | None = None,
    ):
        self.conn_manager = conn_manager
        self.router = router
        self.recovery_hook = recovery_hook or RecoveryHook()
        self.conflict_resolver = conflict_resolver or LastWriterWinsResolver()
        self.replication_log = replication_log
        self.event_logger = event_logger
        self._lock = Lock()
        # target_node -> set of applied change_ids
        self._applied_changes: dict[str, set[str]] = {}

    @staticmethod
    def change_from_log_entry(entry: dict[str, Any]) -> ReplicationChange:
        """Build a ReplicationChange from a row returned by ReplicationLogStore."""
        return ReplicationChange(
            table=entry["table_name"],
            row_key=int(entry["row_key"]),
            store_id=int(entry["store_id"]),
            operation=str(entry["operation"]).upper(),
            source_node=entry["source_node"],
            new_values=entry.get("new_values"),
            change_id=entry["change_id"],
            timestamp=float(entry["version_ts"]),
        )

    @staticmethod
    def _begin_transaction(conn) -> None:
        start_tx = getattr(conn, "start_transaction", None)
        if callable(start_tx):
            in_tx = getattr(conn, "in_transaction", False)
            if not in_tx:
                start_tx()

    def _is_duplicate_change(self, target_node: str, change_id: str) -> bool:
        with self._lock:
            applied = self._applied_changes.get(target_node)
            return bool(applied and change_id in applied)

    def _mark_applied(self, target_node: str, change: ReplicationChange) -> None:
        with self._lock:
            self._applied_changes.setdefault(target_node, set()).add(change.change_id)
        self.conflict_resolver.record_commit(
            node_id=target_node,
            table=change.table,
            row_key=change.row_key,
            timestamp=change.timestamp,
            source_node=change.source_node,
            change_id=change.change_id,
            operation=change.operation,
        )

    def _safe_log_start(
        self, target_node: str, change: ReplicationChange, log_id: int | None
    ) -> int | None:
        if self.replication_log is None:
            return log_id
        try:
            if log_id is None:
                return self.replication_log.create_pending(
                    change_id=change.change_id,
                    source_node=change.source_node,
                    target_node=target_node,
                    table_name=change.table,
                    row_key=change.row_key,
                    store_id=change.store_id,
                    operation=change.operation,
                    new_values=change.new_values,
                    version_ts=change.timestamp,
                )
            self.replication_log.increment_attempt(change.source_node, log_id)
            return log_id
        except Exception:
            return log_id

    def _safe_log_finish(
        self,
        source_node: str,
        log_id: int | None,
        success: bool,
        error: str | None = None,
    ) -> None:
        if self.replication_log is None or log_id is None:
            return
        try:
            if success:
                self.replication_log.mark_success(source_node, log_id)
            else:
                self.replication_log.mark_failed(source_node, log_id, error or "Unknown error")
        except Exception:
            pass

    def _emit_event(
        self,
        *,
        node: str,
        tx_ref: str,
        operation: str,
        event: str,
        row_key: int,
        isolation_level: str | None,
        detail: str | None = None,
    ) -> None:
        if self.event_logger is not None:
            self.event_logger.emit(
                node=node,
                tx_ref=tx_ref,
                operation=operation,
                event=event,
                row_key=row_key,
                isolation_level=isolation_level,
                detail=detail,
            )

    def apply_to_node(
        self,
        target_node: str,
        change: ReplicationChange,
        isolation_level: str | None = None,
        log_id: int | None = None,
        tx_ref: str | None = None,
    ) -> ReplicationResult:
        """Apply a single ReplicationChange on target_node. Never raises on DB failure."""
        ref = tx_ref or change.change_id[:8]
        if change.table not in self.ALLOWED_TABLES:
            return ReplicationResult(
                target_node=target_node,
                change_id=change.change_id,
                success=False,
                error=f"Unsupported table: {change.table}",
                log_id=log_id,
            )

        log_id = self._safe_log_start(target_node, change, log_id)

        if self._is_duplicate_change(target_node, change.change_id):
            self._safe_log_finish(change.source_node, log_id, success=True)
            self._emit_event(
                node=target_node,
                tx_ref=ref,
                operation=change.operation,
                event="REPLICATE_SKIPPED",
                row_key=change.row_key,
                isolation_level=isolation_level,
                detail="reason=duplicate_change_id",
            )
            return ReplicationResult(
                target_node=target_node,
                change_id=change.change_id,
                success=True,
                skipped=True,
                reason="duplicate_change_id",
                log_id=log_id,
            )

        op = change.operation.upper()
        payload = change.to_payload()
        conn = None
        cursor = None

        try:
            self.recovery_hook.before_node_operation(target_node, op, payload)
            conn = self.conn_manager.get_connection(target_node, isolation_level)
            self._begin_transaction(conn)
            cursor = conn.cursor(dictionary=True)

            # Lock the target row before evaluating LWW conflict resolution
            cursor.execute(
                "SELECT payment_id, customer_name, store_id, amount, payment_date "
                "FROM store_payments WHERE payment_id = %s FOR UPDATE",
                (change.row_key,),
            )
            existing = cursor.fetchone()

            should_apply, conflict = self.conflict_resolver.evaluate(
                target_node=target_node,
                table=change.table,
                row_key=change.row_key,
                incoming_timestamp=change.timestamp,
                incoming_source_node=change.source_node,
                incoming_change_id=change.change_id,
                incoming_operation=op,
            )
            if not should_apply:
                conn.rollback()
                self._safe_log_finish(change.source_node, log_id, success=True)
                reason = f"conflict_lww:{conflict.reason}"
                self._emit_event(
                    node=target_node,
                    tx_ref=ref,
                    operation=op,
                    event="REPLICATE_SKIPPED",
                    row_key=change.row_key,
                    isolation_level=isolation_level,
                    detail=f"reason={reason}",
                )
                return ReplicationResult(
                    target_node=target_node,
                    change_id=change.change_id,
                    success=True,
                    skipped=True,
                    reason=reason,
                    log_id=log_id,
                )

            if op == "UPDATE":
                if not change.new_values:
                    raise ValueError("UPDATE replication requires new_values.")
                if existing is not None:
                    cursor.execute(
                        "UPDATE store_payments SET customer_name = %s, amount = %s "
                        "WHERE payment_id = %s",
                        (
                            change.new_values["customer_name"],
                            Decimal(str(change.new_values["amount"])),
                            change.row_key,
                        ),
                    )
                elif "payment_date" in change.new_values:
                    # Upsert if a winning UPDATE arrives after a losing DELETE removed the row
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
                            change.row_key,
                            change.new_values["customer_name"],
                            int(change.store_id),
                            Decimal(str(change.new_values["amount"])),
                            change.new_values["payment_date"],
                        ),
                    )
            elif op == "DELETE":
                cursor.execute(
                    "DELETE FROM store_payments WHERE payment_id = %s",
                    (change.row_key,),
                )
            elif op == "INSERT":
                if not change.new_values:
                    raise ValueError("INSERT replication requires new_values.")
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
                        change.row_key,
                        change.new_values["customer_name"],
                        int(change.store_id),
                        Decimal(str(change.new_values["amount"])),
                        change.new_values["payment_date"],
                    ),
                )
            else:
                raise ValueError(f"Unsupported replication operation: {op}")

            conn.commit()
            self._mark_applied(target_node, change)
            self._safe_log_finish(change.source_node, log_id, success=True)
            self._emit_event(
                node=target_node,
                tx_ref=ref,
                operation=op,
                event="REPLICATE_OK",
                row_key=change.row_key,
                isolation_level=isolation_level,
                detail=f"from={change.source_node}",
            )
            return ReplicationResult(
                target_node=target_node,
                change_id=change.change_id,
                success=True,
                skipped=False,
                log_id=log_id,
            )
        except Exception as exc:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            self._safe_log_finish(change.source_node, log_id, success=False, error=str(exc))
            self.recovery_hook.on_write_failure(target_node, op, payload, exc)
            self._emit_event(
                node=target_node,
                tx_ref=ref,
                operation=op,
                event="REPLICATE_FAILED",
                row_key=change.row_key,
                isolation_level=isolation_level,
                detail=f"error={exc}",
            )
            return ReplicationResult(
                target_node=target_node,
                change_id=change.change_id,
                success=False,
                error=str(exc),
                log_id=log_id,
            )
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def replicate_change(
        self,
        change: ReplicationChange,
        target_nodes: list[str] | None = None,
        isolation_level: str | None = None,
        tx_ref: str | None = None,
    ) -> list[ReplicationResult]:
        """Replicate a ReplicationChange to its router-resolved (or explicit) target nodes."""
        targets = (
            list(target_nodes)
            if target_nodes is not None
            else self.router.get_replication_targets(
                change.source_node, change.store_id
            )
        )
        return [
            self.apply_to_node(
                node_id,
                change,
                isolation_level=isolation_level,
                tx_ref=tx_ref,
            )
            for node_id in targets
        ]

    def replicate(
        self,
        *,
        source_node: str,
        target_nodes: list[str] | None,
        operation: str,
        payload: dict[str, Any],
        isolation_level: str | None = None,
        change_id: str | None = None,
        timestamp: float | None = None,
        table: str = "store_payments",
    ) -> tuple[list[str], list[str]]:
        """Convenience wrapper returning (replicated_nodes, failed_nodes) for WritePath."""
        change = ReplicationChange(
            table=table,
            row_key=int(payload["payment_id"]),
            store_id=int(payload["store_id"]),
            operation=operation.upper(),
            source_node=source_node,
            new_values=dict(payload) if operation.upper() != "DELETE" else None,
            change_id=change_id or uuid4().hex,
            timestamp=timestamp if timestamp is not None else time.time(),
        )
        results = self.replicate_change(
            change, target_nodes=target_nodes, isolation_level=isolation_level
        )
        replicated_nodes = [r.target_node for r in results if r.success]
        failed_nodes = [r.target_node for r in results if not r.success]
        return replicated_nodes, failed_nodes
