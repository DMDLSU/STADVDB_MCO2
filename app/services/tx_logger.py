from collections import deque
from datetime import datetime
from threading import Lock
from typing import Any


def now_timestamp() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


class TransactionLogger:
    def __init__(self, max_entries: int = 100):
        self._entries: deque[dict[str, Any]] = deque(maxlen=max_entries)
        self._lock = Lock()
        self._seq = 0

    def record(
        self,
        *,
        coordinator_node: str,
        operation: str,
        payment_id: int | None,
        nodes_executed: list[str],
        failed_nodes: list[str] | None = None,
        status: str,
        started_at: str,
        ended_at: str,
        duration_ms: float,
        before_data: dict[str, Any] | None,
        after_data: dict[str, Any] | None,
        error: str | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            self._seq += 1
            entry = {
                "tx_id": f"TX-{self._seq:04d}",
                "coordinator_node": coordinator_node,
                "operation": operation.upper(),
                "payment_id": payment_id,
                "nodes_executed": list(nodes_executed),
                "failed_nodes": list(failed_nodes or []),
                "status": status,
                "started_at": started_at,
                "ended_at": ended_at,
                "duration_ms": round(duration_ms, 2),
                "before_data": dict(before_data) if before_data is not None else None,
                "after_data": dict(after_data) if after_data is not None else None,
                "error": error,
            }
            self._entries.appendleft(entry)
            return dict(entry)

    def list_entries(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(e) for e in self._entries]

    def get_latest(self) -> dict[str, Any] | None:
        with self._lock:
            return dict(self._entries[0]) if self._entries else None

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
