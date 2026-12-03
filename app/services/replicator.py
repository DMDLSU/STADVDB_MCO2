from dataclasses import dataclass, field
from decimal import Decimal
from threading import Lock
import time
from typing import Any
from uuid import uuid4

from db.connection_manager import NodeConnectionManager
from services.hooks import RecoveryHook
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
    ):
        self.conn_manager = conn_manager
        self.router = router
        self.recovery_hook = recovery_hook or RecoveryHook()
        self._lock = Lock()
        # target_node -> set of applied change_ids
        self._applied_changes: dict[str, set[str]] = {}
        # (target_node, table, row_key) -> latest applied timestamp
        self._latest_row_ts: dict[tuple[str, str, int], float] = {}

    @staticmethod
    def _begin_transaction(conn) -> None:
        start_tx = getattr(conn, "start_transaction", None)
        if callable(start_tx):
            in_tx = getattr(conn, "in_transaction", False)
            if not in_tx:
                start_tx()

    def _check_idempotency(
        self, target_node: str, change: ReplicationChange
    ) -> str | None:
        """Return skip reason if duplicate or stale, else None."""
        with self._lock:
            applied = self._applied_changes.get(target_node)
            if applied and change.change_id in applied:
                return "duplicate_change_id"

            row_token = (target_node, change.table, change.row_key)
            latest_ts = self._latest_row_ts.get(row_token)
            if latest_ts is not None and change.timestamp < latest_ts:
                return "stale_timestamp"
        return None

    def _mark_applied(self, target_node: str, change: ReplicationChange) -> None:
        with self._lock:
            self._applied_changes.setdefault(target_node, set()).add(change.change_id)
            row_token = (target_node, change.table, change.row_key)
            prev_ts = self._latest_row_ts.get(row_token)
            if prev_ts is None or change.timestamp >= prev_ts:
                self._latest_row_ts[row_token] = change.timestamp

    def apply_to_node(
        self,
        target_node: str,
        change: ReplicationChange,
        isolation_level: str | None = None,
    ) -> ReplicationResult:
        """Apply a single ReplicationChange on target_node. Never raises on DB failure."""
        if change.table not in self.ALLOWED_TABLES:
            return ReplicationResult(
                target_node=target_node,
                change_id=change.change_id,
                success=False,
                error=f"Unsupported table: {change.table}",
            )

        skip_reason = self._check_idempotency(target_node, change)
        if skip_reason is not None:
            return ReplicationResult(
                target_node=target_node,
                change_id=change.change_id,
                success=True,
                skipped=True,
                reason=skip_reason,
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

            if op == "UPDATE":
                if not change.new_values:
                    raise ValueError("UPDATE replication requires new_values.")
                # Lock target row with the same FOR UPDATE rule as the source
                cursor.execute(
                    "SELECT payment_id, customer_name, store_id, amount, payment_date "
                    "FROM store_payments WHERE payment_id = %s FOR UPDATE",
                    (change.row_key,),
                )
                existing = cursor.fetchone()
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
            elif op == "DELETE":
                # Lock target row if present, then delete (0 rows affected is idempotent)
                cursor.execute(
                    "SELECT payment_id FROM store_payments WHERE payment_id = %s FOR UPDATE",
                    (change.row_key,),
                )
                cursor.fetchone()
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
            return ReplicationResult(
                target_node=target_node,
                change_id=change.change_id,
                success=True,
                skipped=False,
            )
        except Exception as exc:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            self.recovery_hook.on_write_failure(target_node, op, payload, exc)
            return ReplicationResult(
                target_node=target_node,
                change_id=change.change_id,
                success=False,
                error=str(exc),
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
            self.apply_to_node(node_id, change, isolation_level=isolation_level)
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
