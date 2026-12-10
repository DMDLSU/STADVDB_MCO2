from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import threading
import time
from typing import Any

from db.connection_manager import NodeConnectionManager
from services.hooks import ReplicationHook
from services.tx_event_log import TxEventLogger


class ConcurrencyAnomalyDemo:
    """Live MySQL InnoDB demos for Dirty Read, Non-Repeatable Read, and Phantom Read.

    Each demo runs two concurrent DB connections (Transaction A and Transaction B)
    under the active isolation level on a single owning node, records exact steps
    and timing, detects whether the anomaly occurred, and restores the DB cleanly
    in a ``finally`` block.
    """

    def __init__(
        self,
        conn_manager: NodeConnectionManager,
        current_node: str,
        replication_hook: ReplicationHook,
        event_logger: TxEventLogger | None = None,
    ):
        self.conn_manager = conn_manager
        self.current_node = current_node
        self.replication_hook = replication_hook
        self.event_logger = event_logger

    def _get_isolation_level(self, override: str | None = None) -> str:
        if override:
            return override.strip().upper()
        return (
            self.replication_hook.get_isolation_level("READ") or "REPEATABLE READ"
        ).strip().upper()

    def _target_node_and_store(self) -> tuple[str, int]:
        """Pick a node that owns the demo row (prefer CURRENT_NODE)."""
        if self.current_node == "node3":
            return "node3", 2
        if self.current_node == "node2":
            return "node2", 1
        return "node1", 1

    def _pick_sample_payment_id(self, node_id: str, store_id: int) -> int:
        conn = self.conn_manager.get_connection(node_id)
        cursor = conn.cursor()
        try:
            cursor.execute(
                "SELECT payment_id FROM store_payments WHERE store_id = %s "
                "ORDER BY payment_id ASC LIMIT 1",
                (store_id,),
            )
            row = cursor.fetchone()
            conn.commit()
            if row is None:
                raise RuntimeError(
                    f"No rows found in store_payments on {node_id} for store_id={store_id}."
                )
            return int(row[0])
        finally:
            cursor.close()
            conn.close()

    def _read_row(self, conn, payment_id: int) -> dict[str, Any] | None:
        cursor = conn.cursor(dictionary=True)
        try:
            cursor.execute(
                "SELECT payment_id, customer_name, store_id, amount "
                "FROM store_payments WHERE payment_id = %s",
                (payment_id,),
            )
            row = cursor.fetchone()
            if row is None:
                return None
            return {
                "payment_id": int(row["payment_id"]),
                "customer_name": str(row["customer_name"]),
                "store_id": int(row["store_id"]),
                "amount": float(row["amount"]),
            }
        finally:
            cursor.close()

    def _emit(
        self,
        *,
        node: str,
        tx_ref: str,
        operation: str,
        event: str,
        row_key: int | None,
        iso_level: str,
        detail: str,
    ) -> None:
        if self.event_logger is not None:
            self.event_logger.emit(
                node=node,
                tx_ref=tx_ref,
                operation=operation,
                event=event,
                row_key=row_key,
                isolation_level=iso_level,
                detail=detail,
            )

    @staticmethod
    def _begin(conn) -> None:
        start_tx = getattr(conn, "start_transaction", None)
        if callable(start_tx) and not getattr(conn, "in_transaction", False):
            start_tx()

    def run_dirty_read(
        self,
        isolation_level: str | None = None,
        hold_ms: int = 350,
    ) -> dict[str, Any]:
        """Demo 1: Tx A updates a row without committing, Tx B reads it, then Tx A rolls back."""
        iso = self._get_isolation_level(isolation_level)
        node_id, store_id = self._target_node_and_store()
        pid = self._pick_sample_payment_id(node_id, store_id)
        tx_ref = self.event_logger.next_tx_ref() if self.event_logger else "dirty"

        dirty_name = "DIRTY_UNCOMMITTED"
        dirty_amount = Decimal("99.99")
        writer_updated = threading.Event()
        steps: list[dict[str, Any]] = []
        steps_lock = threading.Lock()
        t0 = time.perf_counter()

        def log_step(actor: str, action: str, detail: str) -> None:
            with steps_lock:
                steps.append(
                    {
                        "offset_ms": round((time.perf_counter() - t0) * 1000, 1),
                        "actor": actor,
                        "action": action,
                        "detail": detail,
                    }
                )

        # Fetch clean baseline before starting
        base_conn = self.conn_manager.get_connection(node_id)
        try:
            original = self._read_row(base_conn, pid)
            base_conn.commit()
        finally:
            base_conn.close()

        reader_out: dict[str, Any] = {"row": None, "duration_ms": 0.0, "error": None}
        writer_out: dict[str, Any] = {"error": None}

        def writer_fn() -> None:
            conn = None
            cursor = None
            try:
                conn = self.conn_manager.get_connection(node_id, iso)
                self._begin(conn)
                cursor = conn.cursor()
                cursor.execute(
                    "UPDATE store_payments SET customer_name = %s, amount = %s "
                    "WHERE payment_id = %s",
                    (dirty_name, dirty_amount, pid),
                )
                log_step(
                    "Tx A (Writer)",
                    "UPDATE (uncommitted)",
                    f"Set payment #{pid} -> '{dirty_name}' ($99.99); holding lock {hold_ms}ms",
                )
                self._emit(
                    node=node_id,
                    tx_ref=tx_ref,
                    operation="DEMO_DIRTY",
                    event="TX_START",
                    row_key=pid,
                    iso_level=iso,
                    detail="writer_uncommitted_update",
                )
                writer_updated.set()
                time.sleep(hold_ms / 1000.0)
                conn.rollback()
                log_step(
                    "Tx A (Writer)",
                    "ROLLBACK",
                    f"Rolled back uncommitted edit on payment #{pid}",
                )
                self._emit(
                    node=node_id,
                    tx_ref=tx_ref,
                    operation="DEMO_DIRTY",
                    event="ROLLBACK",
                    row_key=pid,
                    iso_level=iso,
                    detail="writer_rolled_back",
                )
            except Exception as exc:
                writer_out["error"] = str(exc)
                writer_updated.set()
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

        def reader_fn() -> None:
            conn = None
            try:
                writer_updated.wait(timeout=2.0)
                time.sleep(0.05)
                r0 = time.perf_counter()
                conn = self.conn_manager.get_connection(node_id, iso)
                self._begin(conn)
                row = self._read_row(conn, pid)
                conn.commit()
                dur = round((time.perf_counter() - r0) * 1000, 1)
                reader_out["row"] = row
                reader_out["duration_ms"] = dur
                seen = (
                    f"'{row['customer_name']}' (${row['amount']:.2f})"
                    if row
                    else "None"
                )
                log_step(
                    "Tx B (Reader)",
                    f"SELECT ({dur} ms)",
                    f"Read payment #{pid} -> {seen}",
                )
            except Exception as exc:
                reader_out["error"] = str(exc)
            finally:
                if conn is not None:
                    conn.close()

        tw = threading.Thread(target=writer_fn)
        tr = threading.Thread(target=reader_fn)
        tw.start()
        tr.start()
        tw.join()
        tr.join()

        steps.sort(key=lambda s: s["offset_ms"])
        observed_row = reader_out["row"]
        anomaly_occurred = bool(
            observed_row and observed_row["customer_name"] == dirty_name
        )
        blocked_on_lock = (not anomaly_occurred) and reader_out["duration_ms"] >= (
            hold_ms * 0.6
        )

        if anomaly_occurred:
            summary = (
                f"DIRTY READ OCCURRED under {iso}: Tx B read uncommitted value "
                f"'{dirty_name}' ($99.99) before Tx A rolled it back."
            )
        elif blocked_on_lock:
            summary = (
                f"DIRTY READ PREVENTED under {iso}: Tx B blocked for {reader_out['duration_ms']} ms "
                f"waiting on Tx A's lock, then read the clean rolled-back row."
            )
        else:
            summary = (
                f"DIRTY READ PREVENTED under {iso}: Tx B read the committed snapshot "
                f"'{original['customer_name']}' (${original['amount']:.2f}) without blocking."
            )

        return {
            "demo_type": "dirty_read",
            "title": "Dirty Read Demo",
            "isolation_level": iso,
            "node_id": node_id,
            "payment_id": pid,
            "anomaly_occurred": anomaly_occurred,
            "verdict": "ANOMALY OCCURRED" if anomaly_occurred else "PREVENTED",
            "summary": summary,
            "original_row": original,
            "reader_seen": observed_row,
            "reader_duration_ms": reader_out["duration_ms"],
            "steps": steps,
            "error": writer_out["error"] or reader_out["error"],
        }

    def run_non_repeatable_read(
        self,
        isolation_level: str | None = None,
        wait_ms: int = 450,
    ) -> dict[str, Any]:
        """Demo 2: Tx A reads a row twice; Tx B updates and commits between the two reads."""
        iso = self._get_isolation_level(isolation_level)
        node_id, store_id = self._target_node_and_store()
        pid = self._pick_sample_payment_id(node_id, store_id)
        tx_ref = self.event_logger.next_tx_ref() if self.event_logger else "nrr"

        updated_name = "MODIFIED_BY_TX_B"
        updated_amount = Decimal("88.88")
        read1_done = threading.Event()
        writer_committed = threading.Event()
        steps: list[dict[str, Any]] = []
        steps_lock = threading.Lock()
        t0 = time.perf_counter()

        def log_step(actor: str, action: str, detail: str) -> None:
            with steps_lock:
                steps.append(
                    {
                        "offset_ms": round((time.perf_counter() - t0) * 1000, 1),
                        "actor": actor,
                        "action": action,
                        "detail": detail,
                    }
                )

        # Save original row so we always restore it in finally
        base_conn = self.conn_manager.get_connection(node_id)
        try:
            original = self._read_row(base_conn, pid)
            base_conn.commit()
        finally:
            base_conn.close()

        reader_out: dict[str, Any] = {"read1": None, "read2": None, "error": None}
        writer_out: dict[str, Any] = {"duration_ms": 0.0, "error": None}

        def reader_fn() -> None:
            conn = None
            try:
                conn = self.conn_manager.get_connection(node_id, iso)
                self._begin(conn)
                r1 = self._read_row(conn, pid)
                reader_out["read1"] = r1
                log_step(
                    "Tx A (Reader)",
                    "SELECT #1",
                    f"Read payment #{pid} -> '{r1['customer_name']}' (${r1['amount']:.2f})",
                )
                read1_done.set()

                # Wait for Tx B to commit (bounded so SERIALIZABLE shared lock never deadlocks)
                writer_committed.wait(timeout=wait_ms / 1000.0)

                r2 = self._read_row(conn, pid)
                reader_out["read2"] = r2
                log_step(
                    "Tx A (Reader)",
                    "SELECT #2 (same tx)",
                    f"Read payment #{pid} -> '{r2['customer_name']}' (${r2['amount']:.2f})",
                )
                conn.commit()
                log_step("Tx A (Reader)", "COMMIT", "Reader transaction finished")
            except Exception as exc:
                reader_out["error"] = str(exc)
                read1_done.set()
            finally:
                if conn is not None:
                    conn.close()

        def writer_fn() -> None:
            conn = None
            cursor = None
            try:
                read1_done.wait(timeout=2.0)
                w0 = time.perf_counter()
                conn = self.conn_manager.get_connection(node_id, iso)
                self._begin(conn)
                cursor = conn.cursor()
                cursor.execute(
                    "UPDATE store_payments SET customer_name = %s, amount = %s "
                    "WHERE payment_id = %s",
                    (updated_name, updated_amount, pid),
                )
                conn.commit()
                dur = round((time.perf_counter() - w0) * 1000, 1)
                writer_out["duration_ms"] = dur
                log_step(
                    "Tx B (Writer)",
                    f"UPDATE + COMMIT ({dur} ms)",
                    f"Committed payment #{pid} -> '{updated_name}' ($88.88)",
                )
                self._emit(
                    node=node_id,
                    tx_ref=tx_ref,
                    operation="DEMO_NRR",
                    event="COMMIT",
                    row_key=pid,
                    iso_level=iso,
                    detail=f"writer_dur_ms={dur}",
                )
                writer_committed.set()
            except Exception as exc:
                writer_out["error"] = str(exc)
                writer_committed.set()
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

        try:
            tr = threading.Thread(target=reader_fn)
            tw = threading.Thread(target=writer_fn)
            tr.start()
            tw.start()
            tr.join()
            tw.join()
        finally:
            # Always restore original row
            if original is not None:
                restore_conn = self.conn_manager.get_connection(node_id)
                restore_cur = restore_conn.cursor()
                try:
                    restore_cur.execute(
                        "UPDATE store_payments SET customer_name = %s, amount = %s "
                        "WHERE payment_id = %s",
                        (
                            original["customer_name"],
                            Decimal(str(original["amount"])),
                            pid,
                        ),
                    )
                    restore_conn.commit()
                finally:
                    restore_cur.close()
                    restore_conn.close()

        steps.sort(key=lambda s: s["offset_ms"])
        r1 = reader_out["read1"]
        r2 = reader_out["read2"]
        anomaly_occurred = bool(
            r1 and r2 and (
                r1["customer_name"] != r2["customer_name"]
                or r1["amount"] != r2["amount"]
            )
        )
        writer_blocked = (not anomaly_occurred) and writer_out["duration_ms"] >= (
            wait_ms * 0.6
        )

        if anomaly_occurred:
            summary = (
                f"NON-REPEATABLE READ OCCURRED under {iso}: Inside the same transaction, "
                f"Tx A saw '{r1['customer_name']}' (${r1['amount']:.2f}) on Read #1 "
                f"but '{r2['customer_name']}' (${r2['amount']:.2f}) on Read #2."
            )
        elif writer_blocked:
            summary = (
                f"NON-REPEATABLE READ PREVENTED under {iso}: Tx A's shared lock blocked Tx B's UPDATE "
                f"for {writer_out['duration_ms']} ms until Tx A committed, keeping both reads identical."
            )
        else:
            summary = (
                f"NON-REPEATABLE READ PREVENTED under {iso}: Even though Tx B committed in "
                f"{writer_out['duration_ms']} ms, Tx A's MVCC snapshot returned the exact same row on both reads."
            )

        return {
            "demo_type": "non_repeatable_read",
            "title": "Non-Repeatable Read Demo",
            "isolation_level": iso,
            "node_id": node_id,
            "payment_id": pid,
            "anomaly_occurred": anomaly_occurred,
            "verdict": "ANOMALY OCCURRED" if anomaly_occurred else "PREVENTED",
            "summary": summary,
            "read1": r1,
            "read2": r2,
            "writer_duration_ms": writer_out["duration_ms"],
            "steps": steps,
            "error": reader_out["error"] or writer_out["error"],
        }

    def run_phantom_read(
        self,
        isolation_level: str | None = None,
        wait_ms: int = 450,
    ) -> dict[str, Any]:
        """Demo 3: Tx A runs a range COUNT twice; Tx B inserts a matching row between reads."""
        iso = self._get_isolation_level(isolation_level)
        node_id, store_id = self._target_node_and_store()
        tx_ref = self.event_logger.next_tx_ref() if self.event_logger else "phantom"
        marker = "PHANTOM_DEMO_ROW"
        like_pattern = "PHANTOM_DEMO_%"

        read1_done = threading.Event()
        writer_committed = threading.Event()
        steps: list[dict[str, Any]] = []
        steps_lock = threading.Lock()
        t0 = time.perf_counter()

        def log_step(actor: str, action: str, detail: str) -> None:
            with steps_lock:
                steps.append(
                    {
                        "offset_ms": round((time.perf_counter() - t0) * 1000, 1),
                        "actor": actor,
                        "action": action,
                        "detail": detail,
                    }
                )

        def cleanup_phantoms() -> None:
            c = self.conn_manager.get_connection(node_id)
            cur = c.cursor()
            try:
                cur.execute(
                    "DELETE FROM store_payments WHERE customer_name LIKE %s",
                    (like_pattern,),
                )
                c.commit()
            finally:
                cur.close()
                c.close()

        cleanup_phantoms()

        reader_out: dict[str, Any] = {"count1": None, "count2": None, "error": None}
        writer_out: dict[str, Any] = {"duration_ms": 0.0, "inserted_id": None, "error": None}

        def reader_fn() -> None:
            conn = None
            cursor = None
            try:
                conn = self.conn_manager.get_connection(node_id, iso)
                self._begin(conn)
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT COUNT(*) FROM store_payments WHERE customer_name LIKE %s",
                    (like_pattern,),
                )
                c1 = int(cursor.fetchone()[0])
                reader_out["count1"] = c1
                log_step(
                    "Tx A (Reader)",
                    "RANGE SELECT #1",
                    f"COUNT(*) WHERE customer_name LIKE '{like_pattern}' -> {c1} row(s)",
                )
                read1_done.set()

                writer_committed.wait(timeout=wait_ms / 1000.0)

                cursor.execute(
                    "SELECT COUNT(*) FROM store_payments WHERE customer_name LIKE %s",
                    (like_pattern,),
                )
                c2 = int(cursor.fetchone()[0])
                reader_out["count2"] = c2
                log_step(
                    "Tx A (Reader)",
                    "RANGE SELECT #2 (same tx)",
                    f"COUNT(*) WHERE customer_name LIKE '{like_pattern}' -> {c2} row(s)",
                )
                conn.commit()
                log_step("Tx A (Reader)", "COMMIT", "Reader transaction finished")
            except Exception as exc:
                reader_out["error"] = str(exc)
                read1_done.set()
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

        def writer_fn() -> None:
            conn = None
            cursor = None
            try:
                read1_done.wait(timeout=2.0)
                w0 = time.perf_counter()
                conn = self.conn_manager.get_connection(node_id, iso)
                self._begin(conn)
                cursor = conn.cursor()
                cursor.execute(
                    "INSERT INTO store_payments (customer_name, store_id, amount, payment_date) "
                    "VALUES (%s, %s, %s, %s)",
                    (marker, store_id, Decimal("12.34"), datetime.now().replace(microsecond=0)),
                )
                inserted_id = int(cursor.lastrowid)
                conn.commit()
                dur = round((time.perf_counter() - w0) * 1000, 1)
                writer_out["duration_ms"] = dur
                writer_out["inserted_id"] = inserted_id
                log_step(
                    "Tx B (Writer)",
                    f"INSERT + COMMIT ({dur} ms)",
                    f"Inserted phantom row #{inserted_id} ('{marker}', Store {store_id})",
                )
                self._emit(
                    node=node_id,
                    tx_ref=tx_ref,
                    operation="DEMO_PHANTOM",
                    event="COMMIT",
                    row_key=inserted_id,
                    iso_level=iso,
                    detail=f"writer_dur_ms={dur}",
                )
                writer_committed.set()
            except Exception as exc:
                writer_out["error"] = str(exc)
                writer_committed.set()
                if conn is not None:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
            finally:
                if cursor is not None:
                    cursor.close()
                if conn is not None:
                    conn.close()

        try:
            tr = threading.Thread(target=reader_fn)
            tw = threading.Thread(target=writer_fn)
            tr.start()
            tw.start()
            tr.join()
            tw.join()
        finally:
            cleanup_phantoms()

        steps.sort(key=lambda s: s["offset_ms"])
        c1 = reader_out["count1"]
        c2 = reader_out["count2"]
        anomaly_occurred = c1 is not None and c2 is not None and c1 != c2
        writer_blocked = (not anomaly_occurred) and writer_out["duration_ms"] >= (
            wait_ms * 0.6
        )

        if anomaly_occurred:
            summary = (
                f"PHANTOM READ OCCURRED under {iso}: Tx A's range query returned {c1} row(s) "
                f"on Read #1, then {c2} row(s) on Read #2 after Tx B inserted a new matching row."
            )
        elif writer_blocked:
            summary = (
                f"PHANTOM READ PREVENTED under {iso}: Tx A's shared/gap lock blocked Tx B's INSERT "
                f"for {writer_out['duration_ms']} ms until Tx A committed (both range reads saw {c1} row)."
            )
        else:
            summary = (
                f"PHANTOM READ PREVENTED under {iso}: Tx B's INSERT committed in "
                f"{writer_out['duration_ms']} ms, but InnoDB's MVCC snapshot kept both range reads at {c1} row."
            )

        return {
            "demo_type": "phantom_read",
            "title": "Phantom Read Demo",
            "isolation_level": iso,
            "node_id": node_id,
            "payment_id": writer_out["inserted_id"],
            "anomaly_occurred": anomaly_occurred,
            "verdict": "ANOMALY OCCURRED" if anomaly_occurred else "PREVENTED",
            "summary": summary,
            "count1": c1,
            "count2": c2,
            "writer_duration_ms": writer_out["duration_ms"],
            "steps": steps,
            "error": reader_out["error"] or writer_out["error"],
        }

    def run(self, demo_type: str, isolation_level: str | None = None) -> dict[str, Any]:
        clean = demo_type.strip().lower()
        if clean == "dirty_read":
            return self.run_dirty_read(isolation_level=isolation_level)
        if clean == "non_repeatable_read":
            return self.run_non_repeatable_read(isolation_level=isolation_level)
        if clean == "phantom_read":
            return self.run_phantom_read(isolation_level=isolation_level)
        raise ValueError(
            f"Unsupported demo_type: {demo_type!r}. "
            "Expected 'dirty_read', 'non_repeatable_read', or 'phantom_read'."
        )
