from datetime import datetime
from decimal import Decimal, InvalidOperation
import math
import time

from db.connection_manager import NodeConnectionManager
from services.hooks import RecoveryHook, ReplicationHook
from services.tx_logger import TransactionLogger, now_timestamp
from sharding.router import ShardRouter


class PaymentService:
    def __init__(
        self,
        conn_manager: NodeConnectionManager,
        router: ShardRouter,
        current_node: str,
        replication_hook: ReplicationHook | None = None,
        recovery_hook: RecoveryHook | None = None,
        tx_logger: TransactionLogger | None = None,
    ):
        self.conn_manager = conn_manager
        self.router = router
        self.current_node = current_node
        self.replication_hook = replication_hook or ReplicationHook()
        self.recovery_hook = recovery_hook or RecoveryHook()
        self.tx_logger = tx_logger or TransactionLogger()

    def _format_row(self, row: dict) -> dict:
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

    def _parse_amount(self, amount) -> Decimal:
        try:
            value = Decimal(str(amount)).quantize(Decimal("0.01"))
        except (InvalidOperation, ValueError):
            raise ValueError("Invalid payment amount.")
        if value < Decimal("0.00") or value > Decimal("999.99"):
            raise ValueError("Amount must be between 0.00 and 999.99.")
        return value

    def _parse_payment_date(self, payment_date) -> datetime:
        if isinstance(payment_date, datetime):
            return payment_date.replace(microsecond=0)
        if payment_date is None or str(payment_date).strip() == "":
            return datetime.now().replace(microsecond=0)

        text = str(payment_date).strip()
        formats = (
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%dT%H:%M",
            "%Y-%m-%d %H:%M",
            "%Y-%m-%d",
        )
        for fmt in formats:
            try:
                return datetime.strptime(text, fmt)
            except ValueError:
                continue
        raise ValueError("Invalid payment_date format.")

    def _build_where_clause(
        self, query: str | None, store_id: int | None
    ) -> tuple[str, list]:
        conditions = []
        params = []

        if store_id is not None:
            conditions.append("store_id = %s")
            params.append(int(store_id))

        if query is not None and query.strip() != "":
            q = query.strip()
            if q.isdigit():
                conditions.append("(payment_id = %s OR customer_name LIKE %s)")
                params.extend([int(q), f"%{q}%"])
            else:
                conditions.append("customer_name LIKE %s")
                params.append(f"%{q}%")

        where_sql = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        return where_sql, params

    def search_payments(
        self,
        query: str | None = None,
        store_id: int | None = None,
        page: int = 1,
        page_size: int = 25,
    ) -> dict:
        page = max(1, int(page))
        page_size = max(1, min(100, int(page_size)))
        offset = (page - 1) * page_size

        if store_id is not None:
            store_id = int(store_id)
            self.router.resolve_shard(store_id)

        where_sql, params = self._build_where_clause(query, store_id)
        groups = self.router.get_read_groups(self.current_node, store_id)
        iso_level = self.replication_hook.get_isolation_level("READ")

        for group in groups:
            if len(group) == 1:
                node_id = group[0]
                conn = None
                cursor = None
                try:
                    self.recovery_hook.before_node_operation(node_id, "READ")
                    conn = self.conn_manager.get_connection(node_id, iso_level)
                    cursor = conn.cursor(dictionary=True)

                    cursor.execute(
                        f"SELECT COUNT(*) AS total FROM store_payments {where_sql}",
                        params,
                    )
                    total = int(cursor.fetchone()["total"])

                    cursor.execute(
                        f"SELECT payment_id, customer_name, store_id, amount, payment_date "
                        f"FROM store_payments {where_sql} "
                        f"ORDER BY payment_id DESC LIMIT %s OFFSET %s",
                        params + [page_size, offset],
                    )
                    rows = [self._format_row(r) for r in cursor.fetchall()]
                    conn.commit()
                    total_pages = max(1, math.ceil(total / page_size))
                    return {
                        "items": rows,
                        "total": total,
                        "page": page,
                        "page_size": page_size,
                        "total_pages": total_pages,
                        "source_nodes": [node_id],
                    }
                except Exception:
                    continue
                finally:
                    if cursor is not None:
                        cursor.close()
                    if conn is not None:
                        conn.close()
            else:
                merged = {}
                source_nodes = []
                for node_id in group:
                    conn = None
                    cursor = None
                    try:
                        self.recovery_hook.before_node_operation(node_id, "READ")
                        conn = self.conn_manager.get_connection(node_id, iso_level)
                        cursor = conn.cursor(dictionary=True)
                        cursor.execute(
                            f"SELECT payment_id, customer_name, store_id, amount, payment_date "
                            f"FROM store_payments {where_sql}",
                            params,
                        )
                        for r in cursor.fetchall():
                            formatted = self._format_row(r)
                            merged[formatted["payment_id"]] = formatted
                        conn.commit()
                        source_nodes.append(node_id)
                    except Exception:
                        continue
                    finally:
                        if cursor is not None:
                            cursor.close()
                        if conn is not None:
                            conn.close()

                if source_nodes:
                    all_rows = sorted(
                        merged.values(), key=lambda x: x["payment_id"], reverse=True
                    )
                    total = len(all_rows)
                    total_pages = max(1, math.ceil(total / page_size))
                    return {
                        "items": all_rows[offset : offset + page_size],
                        "total": total,
                        "page": page,
                        "page_size": page_size,
                        "total_pages": total_pages,
                        "source_nodes": source_nodes,
                    }

        raise RuntimeError("All database nodes are currently unreachable.")

    def get_payment_by_id(self, payment_id: int, log_tx: bool = True) -> dict | None:
        payment_id = int(payment_id)
        started_at = now_timestamp()
        t0 = time.perf_counter()

        candidates = [self.current_node]
        for node_id in self.router.get_read_plan(self.current_node, None):
            if node_id not in candidates:
                candidates.append(node_id)

        iso_level = self.replication_hook.get_isolation_level("READ")
        any_reachable = False
        nodes_tried_ok = []
        failed_nodes = []

        for node_id in candidates:
            conn = None
            cursor = None
            try:
                self.recovery_hook.before_node_operation(node_id, "READ")
                conn = self.conn_manager.get_connection(node_id, iso_level)
                cursor = conn.cursor(dictionary=True)
                cursor.execute(
                    "SELECT payment_id, customer_name, store_id, amount, payment_date "
                    "FROM store_payments WHERE payment_id = %s",
                    (payment_id,),
                )
                row = cursor.fetchone()
                conn.commit()
                any_reachable = True
                nodes_tried_ok.append(node_id)
                if row is not None:
                    formatted = self._format_row(row)
                    if log_tx:
                        self.tx_logger.record(
                            coordinator_node=self.current_node,
                            operation="READ",
                            payment_id=payment_id,
                            nodes_executed=[node_id],
                            failed_nodes=failed_nodes,
                            status="COMMITTED",
                            started_at=started_at,
                            ended_at=now_timestamp(),
                            duration_ms=(time.perf_counter() - t0) * 1000,
                            before_data=formatted,
                            after_data=formatted,
                        )
                    return formatted
                if node_id == "node1":
                    if log_tx:
                        self.tx_logger.record(
                            coordinator_node=self.current_node,
                            operation="READ",
                            payment_id=payment_id,
                            nodes_executed=nodes_tried_ok,
                            failed_nodes=failed_nodes,
                            status="NOT_FOUND",
                            started_at=started_at,
                            ended_at=now_timestamp(),
                            duration_ms=(time.perf_counter() - t0) * 1000,
                            before_data=None,
                            after_data=None,
                        )
                    return None
            except Exception:
                failed_nodes.append(node_id)
                continue
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

        if not any_reachable:
            err = "All database nodes are currently unreachable."
            if log_tx:
                self.tx_logger.record(
                    coordinator_node=self.current_node,
                    operation="READ",
                    payment_id=payment_id,
                    nodes_executed=[],
                    failed_nodes=failed_nodes,
                    status="FAILED",
                    started_at=started_at,
                    ended_at=now_timestamp(),
                    duration_ms=(time.perf_counter() - t0) * 1000,
                    before_data=None,
                    after_data=None,
                    error=err,
                )
            raise RuntimeError(err)

        if log_tx:
            self.tx_logger.record(
                coordinator_node=self.current_node,
                operation="READ",
                payment_id=payment_id,
                nodes_executed=nodes_tried_ok,
                failed_nodes=failed_nodes,
                status="NOT_FOUND",
                started_at=started_at,
                ended_at=now_timestamp(),
                duration_ms=(time.perf_counter() - t0) * 1000,
                before_data=None,
                after_data=None,
            )
        return None

    def insert_payment(
        self,
        customer_name: str,
        store_id: int,
        amount,
        payment_date=None,
    ) -> dict:
        clean_name = customer_name.strip()
        if not clean_name:
            raise ValueError("Customer name is required.")

        store_id = int(store_id)
        targets = self.router.get_write_targets(store_id)
        parsed_amount = self._parse_amount(amount)
        parsed_date = self._parse_payment_date(payment_date)

        ordered_targets = self.replication_hook.order_write_targets(
            self.current_node, targets
        )
        payload = {
            "customer_name": clean_name,
            "store_id": store_id,
            "amount": float(parsed_amount),
            "payment_date": parsed_date.strftime("%Y-%m-%d %H:%M:%S"),
        }

        self.replication_hook.before_write("INSERT", ordered_targets, payload)
        iso_level = self.replication_hook.get_isolation_level("WRITE")

        started_at = now_timestamp()
        t0 = time.perf_counter()

        payment_id = None
        written_nodes = []
        failed_nodes = []
        deferred_failures = []

        for node_id in ordered_targets:
            conn = None
            cursor = None
            try:
                self.recovery_hook.before_node_operation(node_id, "INSERT", payload)
                conn = self.conn_manager.get_connection(node_id, iso_level)
                cursor = conn.cursor()

                if payment_id is None:
                    cursor.execute(
                        "INSERT INTO store_payments (customer_name, store_id, amount, payment_date) "
                        "VALUES (%s, %s, %s, %s)",
                        (clean_name, store_id, parsed_amount, parsed_date),
                    )
                    payment_id = int(cursor.lastrowid)
                    payload["payment_id"] = payment_id
                else:
                    cursor.execute(
                        "INSERT INTO store_payments (payment_id, customer_name, store_id, amount, payment_date) "
                        "VALUES (%s, %s, %s, %s, %s)",
                        (payment_id, clean_name, store_id, parsed_amount, parsed_date),
                    )

                conn.commit()
                written_nodes.append(node_id)
            except Exception as exc:
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                failed_nodes.append(node_id)
                if payment_id is None:
                    deferred_failures.append((node_id, exc))
                else:
                    self.recovery_hook.on_write_failure(
                        node_id, "INSERT", dict(payload), exc
                    )
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

        for node_id, exc in deferred_failures:
            self.recovery_hook.on_write_failure(node_id, "INSERT", dict(payload), exc)

        ended_at = now_timestamp()
        duration_ms = (time.perf_counter() - t0) * 1000

        if not written_nodes:
            err = "Failed to insert payment on all target nodes."
            self.tx_logger.record(
                coordinator_node=self.current_node,
                operation="INSERT",
                payment_id=payment_id,
                nodes_executed=[],
                failed_nodes=failed_nodes,
                status="FAILED",
                started_at=started_at,
                ended_at=ended_at,
                duration_ms=duration_ms,
                before_data=None,
                after_data=None,
                error=err,
            )
            raise RuntimeError(err)

        tx_entry = self.tx_logger.record(
            coordinator_node=self.current_node,
            operation="INSERT",
            payment_id=payment_id,
            nodes_executed=written_nodes,
            failed_nodes=failed_nodes,
            status="PARTIAL" if failed_nodes else "COMMITTED",
            started_at=started_at,
            ended_at=ended_at,
            duration_ms=duration_ms,
            before_data=None,
            after_data=dict(payload),
        )

        self.replication_hook.after_write("INSERT", written_nodes, failed_nodes, payload)
        return {
            "payment": dict(payload),
            "written_nodes": written_nodes,
            "failed_nodes": failed_nodes,
            "tx": tx_entry,
        }

    def update_payment(self, payment_id: int, customer_name: str, amount) -> dict:
        payment_id = int(payment_id)
        started_at = now_timestamp()
        t0 = time.perf_counter()

        existing = self.get_payment_by_id(payment_id, log_tx=False)
        if existing is None:
            err = f"Payment {payment_id} not found."
            self.tx_logger.record(
                coordinator_node=self.current_node,
                operation="UPDATE",
                payment_id=payment_id,
                nodes_executed=[],
                failed_nodes=[],
                status="NOT_FOUND",
                started_at=started_at,
                ended_at=now_timestamp(),
                duration_ms=(time.perf_counter() - t0) * 1000,
                before_data=None,
                after_data=None,
                error=err,
            )
            raise LookupError(err)

        clean_name = customer_name.strip()
        if not clean_name:
            raise ValueError("Customer name is required.")
        parsed_amount = self._parse_amount(amount)

        store_id = existing["store_id"]
        targets = self.router.get_write_targets(store_id)
        ordered_targets = self.replication_hook.order_write_targets(
            self.current_node, targets
        )
        payload = {
            "payment_id": payment_id,
            "customer_name": clean_name,
            "store_id": store_id,
            "amount": float(parsed_amount),
            "payment_date": existing["payment_date"],
        }

        self.replication_hook.before_write("UPDATE", ordered_targets, payload)
        iso_level = self.replication_hook.get_isolation_level("WRITE")

        written_nodes = []
        failed_nodes = []

        for node_id in ordered_targets:
            conn = None
            cursor = None
            try:
                self.recovery_hook.before_node_operation(node_id, "UPDATE", payload)
                conn = self.conn_manager.get_connection(node_id, iso_level)
                cursor = conn.cursor()
                cursor.execute(
                    "UPDATE store_payments SET customer_name = %s, amount = %s "
                    "WHERE payment_id = %s",
                    (clean_name, parsed_amount, payment_id),
                )
                conn.commit()
                written_nodes.append(node_id)
            except Exception as exc:
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                failed_nodes.append(node_id)
                self.recovery_hook.on_write_failure(
                    node_id, "UPDATE", dict(payload), exc
                )
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

        ended_at = now_timestamp()
        duration_ms = (time.perf_counter() - t0) * 1000

        if not written_nodes:
            err = "Failed to update payment on all target nodes."
            self.tx_logger.record(
                coordinator_node=self.current_node,
                operation="UPDATE",
                payment_id=payment_id,
                nodes_executed=[],
                failed_nodes=failed_nodes,
                status="FAILED",
                started_at=started_at,
                ended_at=ended_at,
                duration_ms=duration_ms,
                before_data=existing,
                after_data=existing,
                error=err,
            )
            raise RuntimeError(err)

        tx_entry = self.tx_logger.record(
            coordinator_node=self.current_node,
            operation="UPDATE",
            payment_id=payment_id,
            nodes_executed=written_nodes,
            failed_nodes=failed_nodes,
            status="PARTIAL" if failed_nodes else "COMMITTED",
            started_at=started_at,
            ended_at=ended_at,
            duration_ms=duration_ms,
            before_data=existing,
            after_data=dict(payload),
        )

        self.replication_hook.after_write("UPDATE", written_nodes, failed_nodes, payload)
        return {
            "payment": dict(payload),
            "written_nodes": written_nodes,
            "failed_nodes": failed_nodes,
            "tx": tx_entry,
        }

    def delete_payment(self, payment_id: int) -> dict:
        payment_id = int(payment_id)
        started_at = now_timestamp()
        t0 = time.perf_counter()

        existing = self.get_payment_by_id(payment_id, log_tx=False)
        if existing is None:
            err = f"Payment {payment_id} not found."
            self.tx_logger.record(
                coordinator_node=self.current_node,
                operation="DELETE",
                payment_id=payment_id,
                nodes_executed=[],
                failed_nodes=[],
                status="NOT_FOUND",
                started_at=started_at,
                ended_at=now_timestamp(),
                duration_ms=(time.perf_counter() - t0) * 1000,
                before_data=None,
                after_data=None,
                error=err,
            )
            raise LookupError(err)

        store_id = existing["store_id"]
        targets = self.router.get_write_targets(store_id)
        ordered_targets = self.replication_hook.order_write_targets(
            self.current_node, targets
        )
        payload = {
            "payment_id": payment_id,
            "store_id": store_id,
        }

        self.replication_hook.before_write("DELETE", ordered_targets, payload)
        iso_level = self.replication_hook.get_isolation_level("WRITE")

        written_nodes = []
        failed_nodes = []

        for node_id in ordered_targets:
            conn = None
            cursor = None
            try:
                self.recovery_hook.before_node_operation(node_id, "DELETE", payload)
                conn = self.conn_manager.get_connection(node_id, iso_level)
                cursor = conn.cursor()
                cursor.execute(
                    "DELETE FROM store_payments WHERE payment_id = %s",
                    (payment_id,),
                )
                conn.commit()
                written_nodes.append(node_id)
            except Exception as exc:
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                failed_nodes.append(node_id)
                self.recovery_hook.on_write_failure(
                    node_id, "DELETE", dict(payload), exc
                )
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

        ended_at = now_timestamp()
        duration_ms = (time.perf_counter() - t0) * 1000

        if not written_nodes:
            err = "Failed to delete payment on all target nodes."
            self.tx_logger.record(
                coordinator_node=self.current_node,
                operation="DELETE",
                payment_id=payment_id,
                nodes_executed=[],
                failed_nodes=failed_nodes,
                status="FAILED",
                started_at=started_at,
                ended_at=ended_at,
                duration_ms=duration_ms,
                before_data=existing,
                after_data=existing,
                error=err,
            )
            raise RuntimeError(err)

        tx_entry = self.tx_logger.record(
            coordinator_node=self.current_node,
            operation="DELETE",
            payment_id=payment_id,
            nodes_executed=written_nodes,
            failed_nodes=failed_nodes,
            status="PARTIAL" if failed_nodes else "COMMITTED",
            started_at=started_at,
            ended_at=ended_at,
            duration_ms=duration_ms,
            before_data=existing,
            after_data=None,
        )

        self.replication_hook.after_write("DELETE", written_nodes, failed_nodes, payload)
        return {
            "payment_id": payment_id,
            "store_id": store_id,
            "written_nodes": written_nodes,
            "failed_nodes": failed_nodes,
            "tx": tx_entry,
        }

    def get_revenue_report(self) -> dict:
        sql = (
            "SELECT store_id, "
            "COUNT(*) AS transaction_count, "
            "COALESCE(SUM(amount), 0) AS total_revenue, "
            "COALESCE(AVG(amount), 0) AS avg_amount, "
            "MIN(payment_date) AS min_payment_date, "
            "MAX(payment_date) AS max_payment_date "
            "FROM store_payments "
            "GROUP BY store_id "
            "ORDER BY store_id ASC"
        )
        groups = self.router.get_read_groups(self.current_node, None)
        iso_level = self.replication_hook.get_isolation_level("READ")

        for group in groups:
            store_rows = []
            source_nodes = []

            for node_id in group:
                conn = None
                cursor = None
                try:
                    self.recovery_hook.before_node_operation(node_id, "READ")
                    conn = self.conn_manager.get_connection(node_id, iso_level)
                    cursor = conn.cursor(dictionary=True)
                    cursor.execute(sql)
                    rows = cursor.fetchall()
                    conn.commit()
                    source_nodes.append(node_id)
                    for r in rows:
                        min_dt = r["min_payment_date"]
                        max_dt = r["max_payment_date"]
                        store_rows.append(
                            {
                                "store_id": int(r["store_id"]),
                                "transaction_count": int(r["transaction_count"]),
                                "total_revenue": round(float(r["total_revenue"]), 2),
                                "avg_amount": round(float(r["avg_amount"]), 2),
                                "min_payment_date": min_dt.strftime("%Y-%m-%d %H:%M:%S")
                                if isinstance(min_dt, datetime)
                                else (str(min_dt) if min_dt else None),
                                "max_payment_date": max_dt.strftime("%Y-%m-%d %H:%M:%S")
                                if isinstance(max_dt, datetime)
                                else (str(max_dt) if max_dt else None),
                            }
                        )
                except Exception:
                    continue
                finally:
                    if cursor is not None:
                        cursor.close()
                    if conn is not None:
                        conn.close()

            if source_nodes:
                store_rows.sort(key=lambda x: x["store_id"])
                total_tx = sum(s["transaction_count"] for s in store_rows)
                total_rev = round(sum(s["total_revenue"] for s in store_rows), 2)
                avg_amt = round(total_rev / total_tx, 2) if total_tx > 0 else 0.0
                min_dates = [
                    s["min_payment_date"] for s in store_rows if s["min_payment_date"]
                ]
                max_dates = [
                    s["max_payment_date"] for s in store_rows if s["max_payment_date"]
                ]
                return {
                    "stores": store_rows,
                    "overall": {
                        "transaction_count": total_tx,
                        "total_revenue": total_rev,
                        "avg_amount": avg_amt,
                        "min_payment_date": min(min_dates) if min_dates else None,
                        "max_payment_date": max(max_dates) if max_dates else None,
                    },
                    "source_nodes": source_nodes,
                }

        raise RuntimeError("All database nodes are currently unreachable.")
