from datetime import datetime
from decimal import Decimal
from typing import Any

from db.connection_manager import NodeConnectionManager
from services.hooks import RecoveryHook, ReplicationHook
from sharding.router import ShardRouter


class WritePath:
    """Async commit-first write path for UPDATE and DELETE transactions.

    Flow:
      1. Use ShardRouter to pick primary_node:
         - Central (node1) request -> primary = node1, replicate to owning shard (node2/node3).
         - Owning partition (node2 for Store 1, node3 for Store 2) -> primary = local, replicate to node1.
         - Cross-partition request (e.g. Store 2 on node2) -> primary = node1, replicate to owning shard.
      2. Open a transaction on primary_node, lock the row (SELECT ... FOR UPDATE),
         apply the UPDATE/DELETE, and COMMIT. Roll back and abort if any step fails.
      3. After primary commit succeeds, trigger async replication to the peer target(s).
         If a peer is offline or fails, primary stays committed and the failure is recorded.
    """

    def __init__(
        self,
        conn_manager: NodeConnectionManager,
        router: ShardRouter,
        current_node: str,
        replication_hook: ReplicationHook | None = None,
        recovery_hook: RecoveryHook | None = None,
        replicator: Any = None,
    ):
        self.conn_manager = conn_manager
        self.router = router
        self.current_node = current_node
        self.replication_hook = replication_hook or ReplicationHook()
        self.recovery_hook = recovery_hook or RecoveryHook()
        self.replicator = replicator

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
        customer_name: str | None = None,
        amount: Decimal | None = None,
    ) -> tuple[dict, dict | None]:
        """Open tx on primary_node, lock row with FOR UPDATE, apply change, commit (or rollback)."""
        conn = None
        cursor = None
        try:
            self.recovery_hook.before_node_operation(
                primary_node, operation, {"payment_id": payment_id}
            )
            conn = self.conn_manager.get_connection(primary_node, iso_level)
            self._begin_transaction(conn)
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
                raise LookupError(f"Payment {payment_id} not found on {primary_node}.")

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

            # Async commit-first: commit primary before triggering replication
            conn.commit()
            return before_data, after_data
        except LookupError:
            raise
        except Exception as exc:
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise RuntimeError(
                f"Primary {operation} transaction failed on {primary_node}: {exc}"
            ) from exc
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def _trigger_replication(
        self,
        primary_node: str,
        replication_targets: list[str],
        operation: str,
        payload: dict,
        iso_level: str | None,
    ) -> tuple[list[str], list[str]]:
        """Delegate to injected replicator if provided, otherwise apply directly to peer targets."""
        if self.replicator is not None:
            return self.replicator.replicate(
                source_node=primary_node,
                target_nodes=replication_targets,
                operation=operation,
                payload=payload,
                isolation_level=iso_level,
            )

        replicated_nodes: list[str] = []
        failed_nodes: list[str] = []

        for node_id in replication_targets:
            conn = None
            cursor = None
            try:
                self.recovery_hook.before_node_operation(node_id, operation, payload)
                conn = self.conn_manager.get_connection(node_id, iso_level)
                self._begin_transaction(conn)
                cursor = conn.cursor()

                if operation == "UPDATE":
                    cursor.execute(
                        "UPDATE store_payments SET customer_name = %s, amount = %s "
                        "WHERE payment_id = %s",
                        (
                            payload["customer_name"],
                            Decimal(str(payload["amount"])),
                            payload["payment_id"],
                        ),
                    )
                elif operation == "DELETE":
                    cursor.execute(
                        "DELETE FROM store_payments WHERE payment_id = %s",
                        (payload["payment_id"],),
                    )

                conn.commit()
                replicated_nodes.append(node_id)
            except Exception as exc:
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                failed_nodes.append(node_id)
                self.recovery_hook.on_write_failure(
                    node_id, operation, dict(payload), exc
                )
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

        return replicated_nodes, failed_nodes

    def execute_update(
        self,
        payment_id: int,
        store_id: int,
        customer_name: str,
        amount: Decimal,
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

        before_data, after_data = self._apply_primary_tx(
            primary_node=primary_node,
            operation="UPDATE",
            payment_id=payment_id,
            iso_level=iso_level,
            customer_name=customer_name,
            amount=amount,
        )

        replicated_nodes, failed_nodes = self._trigger_replication(
            primary_node=primary_node,
            replication_targets=replication_targets,
            operation="UPDATE",
            payload=dict(after_data),
            iso_level=iso_level,
        )

        written_nodes = [primary_node, *replicated_nodes]
        self.replication_hook.after_write(
            "UPDATE", written_nodes, failed_nodes, dict(after_data)
        )
        return {
            "operation": "UPDATE",
            "primary_node": primary_node,
            "replication_targets": replication_targets,
            "written_nodes": written_nodes,
            "replicated_nodes": replicated_nodes,
            "failed_nodes": failed_nodes,
            "before_data": before_data,
            "after_data": after_data,
            "payment": dict(after_data),
        }

    def execute_delete(self, payment_id: int, store_id: int) -> dict:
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

        before_data, _ = self._apply_primary_tx(
            primary_node=primary_node,
            operation="DELETE",
            payment_id=payment_id,
            iso_level=iso_level,
        )

        replicated_nodes, failed_nodes = self._trigger_replication(
            primary_node=primary_node,
            replication_targets=replication_targets,
            operation="DELETE",
            payload=dict(payload),
            iso_level=iso_level,
        )

        written_nodes = [primary_node, *replicated_nodes]
        self.replication_hook.after_write(
            "DELETE", written_nodes, failed_nodes, dict(payload)
        )
        return {
            "operation": "DELETE",
            "primary_node": primary_node,
            "replication_targets": replication_targets,
            "written_nodes": written_nodes,
            "replicated_nodes": replicated_nodes,
            "failed_nodes": failed_nodes,
            "before_data": before_data,
            "after_data": None,
            "payment_id": payment_id,
            "store_id": store_id,
        }
