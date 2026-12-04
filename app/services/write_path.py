from datetime import datetime
from decimal import Decimal
import time
from uuid import uuid4

from db.connection_manager import NodeConnectionManager
from services.hooks import RecoveryHook, ReplicationHook
from services.replicator import ReplicationChange, Replicator
from services.tx_event_log import TxEventLogger
from sharding.router import ShardRouter


class _NodeUnreachableError(RuntimeError):
    """Internal error raised when a node cannot be reached before SQL execution."""


class WritePath:
    """Async commit-first write path for INSERT, UPDATE, and DELETE transactions.

    Flow:
      1. Use ShardRouter to pick primary_node:
         - Central (node1) request -> primary = node1, replicate to owning shard (node2/node3).
         - Owning partition (node2 for Store 1, node3 for Store 2) -> primary = local, replicate to node1.
         - Cross-partition request (e.g. Store 2 on node2) -> primary = node1, replicate to owning shard.
      2. Open a transaction on primary_node, lock the row (SELECT ... FOR UPDATE),
         apply the INSERT/UPDATE/DELETE, and COMMIT. Roll back and abort if any step fails.
         When `primary_failover=True` and `primary_node` is unreachable before a transaction
         starts, transparently fail over the primary write to the surviving peer replica
         and queue replication back to the downed node via `replication_log`.
      3. After primary commit succeeds, trigger async replication via Replicator.
         If a peer is offline or fails, primary stays committed and the failure is recorded.
    """

    def __init__(
        self,
        conn_manager: NodeConnectionManager,
        router: ShardRouter,
        current_node: str,
        replication_hook: ReplicationHook | None = None,
        recovery_hook: RecoveryHook | None = None,
        replicator: Replicator | None = None,
        event_logger: TxEventLogger | None = None,
        primary_failover: bool = False,
    ):
        self.conn_manager = conn_manager
        self.router = router
        self.current_node = current_node
        self.replication_hook = replication_hook or ReplicationHook()
        self.recovery_hook = recovery_hook or RecoveryHook()
        self.event_logger = event_logger
        self.primary_failover = bool(primary_failover)
        self.replicator = replicator or Replicator(
            conn_manager=self.conn_manager,
            router=self.router,
            recovery_hook=self.recovery_hook,
            event_logger=self.event_logger,
        )

    def _next_tx_ref(self) -> str:
        if self.event_logger is not None:
            return self.event_logger.next_tx_ref()
        return uuid4().hex[:8]

    def _emit_event(
        self,
        *,
        node: str,
        tx_ref: str,
        operation: str,
        event: str,
        row_key: int | None,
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

    @staticmethod
    def _format_row(row: dict) -> dict:
        payment_date = row["payment_date"]
        if isinstance(payment_date, datetime):
            date_str = payment_date.strftime("%Y-%m-%d %H:%M:%S")
        else:
            date_str = str(payment_date)
        return {
            "payment_id": int(row["payment_id"]),
            "customer_name": row["customer_name"],
            "store_id": int(row["store_id"]),
            "amount": float(row["amount"]),
            "payment_date": date_str,
        }

    @staticmethod
    def _begin_transaction(conn) -> None:
        start_tx = getattr(conn, "start_transaction", None)
        if callable(start_tx):
            in_tx = getattr(conn, "in_transaction", False)
            if not in_tx:
                start_tx()

    def _apply_primary_tx(
        self,
        primary_node: str,
        operation: str,
        payment_id: int,
        iso_level: str | None,
        tx_ref: str,
        customer_name: str | None = None,
        amount: Decimal | None = None,
        hold_ms: int = 0,
    ) -> tuple[dict, dict | None]:
        """Open tx on primary_node, lock row with FOR UPDATE, apply change, commit (or rollback)."""
        conn = None
        cursor = None
        try:
            try:
                self.recovery_hook.before_node_operation(
                    primary_node, operation, {"payment_id": payment_id}
                )
                conn = self.conn_manager.get_connection(primary_node, iso_level)
            except Exception as exc:
                self._emit_event(
                    node=primary_node,
                    tx_ref=tx_ref,
                    operation=operation,
                    event="ROLLBACK",
                    row_key=payment_id,
                    isolation_level=iso_level,
                    detail=f"unreachable={exc}",
                )
                raise _NodeUnreachableError(
                    f"Primary {operation} transaction failed on {primary_node}: {exc}"
                ) from exc

            self._begin_transaction(conn)
            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation=operation,
                event="TX_START",
                row_key=payment_id,
                isolation_level=iso_level,
            )
            cursor = conn.cursor(dictionary=True)

            # Lock the target row inside the transaction before modifying it
            cursor.execute(
                "SELECT payment_id, customer_name, store_id, amount, payment_date "
                "FROM store_payments WHERE payment_id = %s FOR UPDATE",
                (payment_id,),
            )
            locked_row = cursor.fetchone()
            if locked_row is None:
                conn.rollback()
                self._emit_event(
                    node=primary_node,
                    tx_ref=tx_ref,
                    operation=operation,
                    event="ROLLBACK",
                    row_key=payment_id,
                    isolation_level=iso_level,
                    detail="not_found",
                )
                raise LookupError(f"Payment {payment_id} not found on {primary_node}.")

            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation=operation,
                event="LOCK_ACQUIRED",
                row_key=payment_id,
                isolation_level=iso_level,
            )
            before_data = self._format_row(locked_row)

            if operation == "UPDATE":
                cursor.execute(
                    "UPDATE store_payments SET customer_name = %s, amount = %s "
                    "WHERE payment_id = %s",
                    (customer_name, amount, payment_id),
                )
                after_data = {
                    **before_data,
                    "customer_name": customer_name,
                    "amount": float(amount),
                }
            elif operation == "DELETE":
                cursor.execute(
                    "DELETE FROM store_payments WHERE payment_id = %s",
                    (payment_id,),
                )
                after_data = None
            else:
                raise ValueError(f"Unsupported write operation: {operation}")

            # Optional pre-commit hold to force transaction overlaps in concurrency tests
            if hold_ms > 0:
                time.sleep(hold_ms / 1000.0)

            # Async commit-first: commit primary before triggering replication
            conn.commit()
            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation=operation,
                event="COMMIT",
                row_key=payment_id,
                isolation_level=iso_level,
            )
            return before_data, after_data
        except (LookupError, _NodeUnreachableError):
            raise
        except Exception as exc:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation=operation,
                event="ROLLBACK",
                row_key=payment_id,
                isolation_level=iso_level,
                detail=f"error={exc}",
            )
            raise RuntimeError(
                f"Primary {operation} transaction failed on {primary_node}: {exc}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def _record_primary_commit(
        self,
        primary_node: str,
        operation: str,
        payment_id: int,
    ) -> tuple[str, float]:
        """Generate (change_id, commit_ts) and record primary commit immediately at commit time."""
        change_id = uuid4().hex
        commit_ts = time.time()
        self.replicator.conflict_resolver.record_commit(
            node_id=primary_node,
            table="store_payments",
            row_key=int(payment_id),
            timestamp=commit_ts,
            source_node=primary_node,
            change_id=change_id,
            operation=operation.upper(),
        )
        return change_id, commit_ts

    def _trigger_replication(
        self,
        primary_node: str,
        replication_targets: list[str],
        operation: str,
        payload: dict,
        iso_level: str | None,
        tx_ref: str,
        change_id: str,
        commit_ts: float,
    ) -> tuple[list[str], list[str], str]:
        """Delegate committed change to Replicator."""
        change = ReplicationChange(
            table="store_payments",
            row_key=int(payload["payment_id"]),
            store_id=int(payload["store_id"]),
            operation=operation.upper(),
            source_node=primary_node,
            new_values=dict(payload) if operation.upper() != "DELETE" else None,
            change_id=change_id,
            timestamp=commit_ts,
        )
        results = self.replicator.replicate_change(
            change,
            target_nodes=replication_targets,
            isolation_level=iso_level,
            tx_ref=tx_ref,
        )
        replicated_nodes = [r.target_node for r in results if r.success]
        failed_nodes = [r.target_node for r in results if not r.success]
        return replicated_nodes, failed_nodes, change.change_id

    def _apply_primary_insert(
        self,
        primary_node: str,
        customer_name: str,
        store_id: int,
        amount: Decimal,
        payment_date: datetime,
        pre_payload: dict,
        iso_level: str | None,
        tx_ref: str,
    ) -> int:
        conn = None
        cursor = None
        try:
            try:
                self.recovery_hook.before_node_operation(
                    primary_node, "INSERT", pre_payload
                )
                conn = self.conn_manager.get_connection(primary_node, iso_level)
            except Exception as exc:
                self._emit_event(
                    node=primary_node,
                    tx_ref=tx_ref,
                    operation="INSERT",
                    event="ROLLBACK",
                    row_key=None,
                    isolation_level=iso_level,
                    detail=f"unreachable={exc}",
                )
                raise _NodeUnreachableError(
                    f"Primary INSERT transaction failed on {primary_node}: {exc}"
                ) from exc

            self._begin_transaction(conn)
            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation="INSERT",
                event="TX_START",
                row_key=None,
                isolation_level=iso_level,
            )
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO store_payments (customer_name, store_id, amount, payment_date) "
                "VALUES (%s, %s, %s, %s)",
                (customer_name, store_id, amount, payment_date),
            )
            payment_id = int(cursor.lastrowid)
            conn.commit()
            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation="INSERT",
                event="COMMIT",
                row_key=payment_id,
                isolation_level=iso_level,
            )
            return payment_id
        except _NodeUnreachableError:
            raise
        except Exception as exc:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation="INSERT",
                event="ROLLBACK",
                row_key=None,
                isolation_level=iso_level,
                detail=f"error={exc}",
            )
            raise RuntimeError(
                f"Primary INSERT transaction failed on {primary_node}: {exc}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def execute_insert(
        self,
        customer_name: str,
        store_id: int,
        amount: Decimal,
        payment_date: datetime,
    ) -> dict:
        primary_node = self.router.get_primary_write_node(self.current_node, store_id)
        replication_targets = self.router.get_replication_targets(
            primary_node, store_id
        )
        all_targets = [primary_node, *replication_targets]

        date_str = payment_date.strftime("%Y-%m-%d %H:%M:%S")
        pre_payload = {
            "customer_name": customer_name,
            "store_id": store_id,
            "amount": float(amount),
            "payment_date": date_str,
        }
        self.replication_hook.before_write("INSERT", all_targets, pre_payload)
        iso_level = self.replication_hook.get_isolation_level("WRITE")
        tx_ref = self._next_tx_ref()

        failover_from: str | None = None
        try:
            payment_id = self._apply_primary_insert(
                primary_node=primary_node,
                customer_name=customer_name,
                store_id=store_id,
                amount=amount,
                payment_date=payment_date,
                pre_payload=pre_payload,
                iso_level=iso_level,
                tx_ref=tx_ref,
            )
        except _NodeUnreachableError as exc:
            if not self.primary_failover or not replication_targets:
                raise
            fallback_node = replication_targets[0]
            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation="INSERT",
                event="TX_FAILOVER",
                row_key=None,
                isolation_level=iso_level,
                detail=f"fallback={fallback_node};reason={exc}",
            )
            payment_id = self._apply_primary_insert(
                primary_node=fallback_node,
                customer_name=customer_name,
                store_id=store_id,
                amount=amount,
                payment_date=payment_date,
                pre_payload=pre_payload,
                iso_level=iso_level,
                tx_ref=tx_ref,
            )
            failover_from = primary_node
            primary_node = fallback_node
            replication_targets = [failover_from]

        after_data = {
            "payment_id": payment_id,
            "customer_name": customer_name,
            "store_id": store_id,
            "amount": float(amount),
            "payment_date": date_str,
        }
        change_id, commit_ts = self._record_primary_commit(
            primary_node, "INSERT", payment_id
        )

        replicated_nodes, failed_nodes, change_id = self._trigger_replication(
            primary_node=primary_node,
            replication_targets=replication_targets,
            operation="INSERT",
            payload=dict(after_data),
            iso_level=iso_level,
            tx_ref=tx_ref,
            change_id=change_id,
            commit_ts=commit_ts,
        )

        written_nodes = [primary_node, *replicated_nodes]
        self.replication_hook.after_write(
            "INSERT", written_nodes, failed_nodes, dict(after_data)
        )
        return {
            "operation": "INSERT",
            "tx_ref": tx_ref,
            "change_id": change_id,
            "primary_node": primary_node,
            "failover_from": failover_from,
            "replication_targets": replication_targets,
            "written_nodes": written_nodes,
            "replicated_nodes": replicated_nodes,
            "failed_nodes": failed_nodes,
            "before_data": None,
            "after_data": after_data,
            "payment": dict(after_data),
        }

    def execute_update(
        self,
        payment_id: int,
        store_id: int,
        customer_name: str,
        amount: Decimal,
        hold_ms: int = 0,
        replication_delay_ms: int = 0,
    ) -> dict:
        primary_node = self.router.get_primary_write_node(self.current_node, store_id)
        replication_targets = self.router.get_replication_targets(
            primary_node, store_id
        )
        all_targets = [primary_node, *replication_targets]

        pre_payload = {
            "payment_id": payment_id,
            "store_id": store_id,
            "customer_name": customer_name,
            "amount": float(amount),
        }
        self.replication_hook.before_write("UPDATE", all_targets, pre_payload)
        iso_level = self.replication_hook.get_isolation_level("WRITE")
        tx_ref = self._next_tx_ref()

        failover_from: str | None = None
        try:
            before_data, after_data = self._apply_primary_tx(
                primary_node=primary_node,
                operation="UPDATE",
                payment_id=payment_id,
                iso_level=iso_level,
                tx_ref=tx_ref,
                customer_name=customer_name,
                amount=amount,
                hold_ms=hold_ms,
            )
        except _NodeUnreachableError as exc:
            if not self.primary_failover or not replication_targets:
                raise
            fallback_node = replication_targets[0]
            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation="UPDATE",
                event="TX_FAILOVER",
                row_key=payment_id,
                isolation_level=iso_level,
                detail=f"fallback={fallback_node};reason={exc}",
            )
            before_data, after_data = self._apply_primary_tx(
                primary_node=fallback_node,
                operation="UPDATE",
                payment_id=payment_id,
                iso_level=iso_level,
                tx_ref=tx_ref,
                customer_name=customer_name,
                amount=amount,
                hold_ms=hold_ms,
            )
            failover_from = primary_node
            primary_node = fallback_node
            replication_targets = [failover_from]

        change_id, commit_ts = self._record_primary_commit(
            primary_node, "UPDATE", payment_id
        )

        if replication_delay_ms > 0:
            time.sleep(replication_delay_ms / 1000.0)

        replicated_nodes, failed_nodes, change_id = self._trigger_replication(
            primary_node=primary_node,
            replication_targets=replication_targets,
            operation="UPDATE",
            payload=dict(after_data),
            iso_level=iso_level,
            tx_ref=tx_ref,
            change_id=change_id,
            commit_ts=commit_ts,
        )

        written_nodes = [primary_node, *replicated_nodes]
        self.replication_hook.after_write(
            "UPDATE", written_nodes, failed_nodes, dict(after_data)
        )
        return {
            "operation": "UPDATE",
            "tx_ref": tx_ref,
            "change_id": change_id,
            "primary_node": primary_node,
            "failover_from": failover_from,
            "replication_targets": replication_targets,
            "written_nodes": written_nodes,
            "replicated_nodes": replicated_nodes,
            "failed_nodes": failed_nodes,
            "before_data": before_data,
            "after_data": after_data,
            "payment": dict(after_data),
        }

    def execute_delete(
        self,
        payment_id: int,
        store_id: int,
        hold_ms: int = 0,
        replication_delay_ms: int = 0,
    ) -> dict:
        primary_node = self.router.get_primary_write_node(self.current_node, store_id)
        replication_targets = self.router.get_replication_targets(
            primary_node, store_id
        )
        all_targets = [primary_node, *replication_targets]

        payload = {
            "payment_id": payment_id,
            "store_id": store_id,
        }
        self.replication_hook.before_write("DELETE", all_targets, payload)
        iso_level = self.replication_hook.get_isolation_level("WRITE")
        tx_ref = self._next_tx_ref()

        failover_from: str | None = None
        try:
            before_data, _ = self._apply_primary_tx(
                primary_node=primary_node,
                operation="DELETE",
                payment_id=payment_id,
                iso_level=iso_level,
                tx_ref=tx_ref,
                hold_ms=hold_ms,
            )
        except _NodeUnreachableError as exc:
            if not self.primary_failover or not replication_targets:
                raise
            fallback_node = replication_targets[0]
            self._emit_event(
                node=primary_node,
                tx_ref=tx_ref,
                operation="DELETE",
                event="TX_FAILOVER",
                row_key=payment_id,
                isolation_level=iso_level,
                detail=f"fallback={fallback_node};reason={exc}",
            )
            before_data, _ = self._apply_primary_tx(
                primary_node=fallback_node,
                operation="DELETE",
                payment_id=payment_id,
                iso_level=iso_level,
                tx_ref=tx_ref,
                hold_ms=hold_ms,
            )
            failover_from = primary_node
            primary_node = fallback_node
            replication_targets = [failover_from]

        change_id, commit_ts = self._record_primary_commit(
            primary_node, "DELETE", payment_id
        )

        if replication_delay_ms > 0:
            time.sleep(replication_delay_ms / 1000.0)

        replicated_nodes, failed_nodes, change_id = self._trigger_replication(
            primary_node=primary_node,
            replication_targets=replication_targets,
            operation="DELETE",
            payload=dict(payload),
            iso_level=iso_level,
            tx_ref=tx_ref,
            change_id=change_id,
            commit_ts=commit_ts,
        )

        written_nodes = [primary_node, *replicated_nodes]
        self.replication_hook.after_write(
            "DELETE", written_nodes, failed_nodes, dict(payload)
        )
        return {
            "operation": "DELETE",
            "tx_ref": tx_ref,
            "change_id": change_id,
            "primary_node": primary_node,
            "failover_from": failover_from,
            "replication_targets": replication_targets,
            "written_nodes": written_nodes,
            "replicated_nodes": replicated_nodes,
            "failed_nodes": failed_nodes,
            "before_data": before_data,
            "after_data": None,
            "payment_id": payment_id,
            "store_id": store_id,
        }
