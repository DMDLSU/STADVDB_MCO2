from collections import deque
from datetime import datetime
import logging
from pathlib import Path
from threading import Lock
from typing import Any


def _now_ts() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


class TxEventLogger:
    """Short, consistent one-line event logger for transaction interleavings.

    Logs lifecycle events (TX_START, LOCK_ACQUIRED, COMMIT, ROLLBACK,
    REPLICATE_OK, REPLICATE_SKIPPED, REPLICATE_FAILED) to:
      1. Console stdout via Python logging (`mco2.tx`)
      2. Optional file (`TX_LOG_FILE`) when configured
      3. In-memory ring buffer exposed via `/api/tx-events`
    """

    def __init__(self, log_file: str | None = None, max_events: int = 500):
        self._lock = Lock()
        self._events: deque[dict[str, Any]] = deque(maxlen=max_events)
        self._seq = 0
        self._log_file = (log_file or "").strip()

        self._logger = logging.getLogger(f"mco2.tx.{id(self)}")
        self._logger.setLevel(logging.INFO)
        self._logger.propagate = False
        self._logger.handlers.clear()

        formatter = logging.Formatter("%(message)s")

        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        self._logger.addHandler(stream_handler)

        if self._log_file:
            path = Path(self._log_file)
            path.parent.mkdir(parents=True, exist_ok=True)
            file_handler = logging.FileHandler(path, encoding="utf-8")
            file_handler.setFormatter(formatter)
            self._logger.addHandler(file_handler)

    def next_tx_ref(self) -> str:
        with self._lock:
            self._seq += 1
            return f"T{self._seq:04d}"

    def emit(
        self,
        *,
        node: str,
        tx_ref: str,
        operation: str,
        event: str,
        row_key: int | None = None,
        isolation_level: str | None = None,
        detail: str | None = None,
    ) -> dict[str, Any]:
        ts = _now_ts()
        iso = isolation_level or "DEFAULT"
        row_part = f"row={row_key}" if row_key is not None else "row=-"
        suffix = f" ({detail})" if detail else ""
        line = (
            f"{ts} | {node} | tx={tx_ref} | op={operation.upper()} | "
            f"{row_part} | iso={iso} | {event}{suffix}"
        )

        record = {
            "timestamp": ts,
            "node": node,
            "tx_ref": tx_ref,
            "operation": operation.upper(),
            "row_key": row_key,
            "isolation_level": iso,
            "event": event,
            "detail": detail,
            "line": line,
        }

        with self._lock:
            self._events.append(record)

        self._logger.info(line)
        return record

    def list_events(self, limit: int | None = None) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._events)
        if limit is not None:
            items = items[-int(limit) :]
        return items

    def list_lines(self, limit: int | None = None) -> list[str]:
        return [e["line"] for e in self.list_events(limit=limit)]

    def clear(self) -> None:
        with self._lock:
            self._events.clear()
