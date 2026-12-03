from collections import deque
from dataclasses import asdict, dataclass
from datetime import datetime
from threading import Lock
from typing import Any


NODE_PRIORITY = {
    "node1": 3,
    "node2": 2,
    "node3": 1,
}


def _now_ts_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


@dataclass(frozen=True)
class RowWriteMeta:
    timestamp: float
    source_node: str
    change_id: str
    operation: str


@dataclass(frozen=True)
class ConflictEvent:
    target_node: str
    table: str
    row_key: int
    incoming_change_id: str
    incoming_source_node: str
    incoming_timestamp: float
    incoming_operation: str
    winner_change_id: str
    winner_source_node: str
    winner_timestamp: float
    winner_operation: str
    resolution: str
    reason: str
    detected_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class LastWriterWinsResolver:
    """Last-Writer-Wins (LWW) conflict resolver with deterministic node tie-breaking.

    Ordering rule:
      1. Higher timestamp wins.
      2. On equal timestamps, higher node priority wins: node1 > node2 > node3.

    Loser policy:
      - Silently skip applying the losing write on the target node and record
        a ConflictEvent in the conflict log.
    """

    def __init__(self, max_conflicts: int = 200):
        self._lock = Lock()
        # (node_id, table, row_key) -> RowWriteMeta of the latest committed write
        self._latest_meta: dict[tuple[str, str, int], RowWriteMeta] = {}
        self._conflicts: deque[ConflictEvent] = deque(maxlen=max_conflicts)

    @staticmethod
    def _rank(timestamp: float, source_node: str) -> tuple[float, int]:
        return (float(timestamp), NODE_PRIORITY.get(source_node, 0))

    def record_commit(
        self,
        *,
        node_id: str,
        table: str,
        row_key: int,
        timestamp: float,
        source_node: str,
        change_id: str,
        operation: str,
    ) -> None:
        key = (node_id, table, int(row_key))
        incoming_rank = self._rank(timestamp, source_node)
        with self._lock:
            existing = self._latest_meta.get(key)
            if existing is None or incoming_rank >= self._rank(
                existing.timestamp, existing.source_node
            ):
                self._latest_meta[key] = RowWriteMeta(
                    timestamp=float(timestamp),
                    source_node=source_node,
                    change_id=change_id,
                    operation=operation.upper(),
                )

    def get_latest_meta(
        self, node_id: str, table: str, row_key: int
    ) -> RowWriteMeta | None:
        with self._lock:
            return self._latest_meta.get((node_id, table, int(row_key)))

    def evaluate(
        self,
        *,
        target_node: str,
        table: str,
        row_key: int,
        incoming_timestamp: float,
        incoming_source_node: str,
        incoming_change_id: str,
        incoming_operation: str,
    ) -> tuple[bool, ConflictEvent | None]:
        """Evaluate an incoming replicated write on target_node.

        Returns:
          (True, None) if the incoming write wins and should be applied.
          (False, ConflictEvent) if the incoming write loses and should be skipped.
        """
        key = (target_node, table, int(row_key))
        incoming_rank = self._rank(incoming_timestamp, incoming_source_node)

        with self._lock:
            existing = self._latest_meta.get(key)
            if existing is None:
                return True, None

            existing_rank = self._rank(existing.timestamp, existing.source_node)
            if incoming_rank > existing_rank:
                return True, None
            if (
                incoming_rank == existing_rank
                and incoming_change_id == existing.change_id
            ):
                return True, None

            reason = (
                "older_timestamp"
                if float(incoming_timestamp) < existing.timestamp
                else "tie_breaker_lost"
            )
            event = ConflictEvent(
                target_node=target_node,
                table=table,
                row_key=int(row_key),
                incoming_change_id=incoming_change_id,
                incoming_source_node=incoming_source_node,
                incoming_timestamp=float(incoming_timestamp),
                incoming_operation=incoming_operation.upper(),
                winner_change_id=existing.change_id,
                winner_source_node=existing.source_node,
                winner_timestamp=existing.timestamp,
                winner_operation=existing.operation,
                resolution="SKIPPED_LOSER",
                reason=reason,
                detected_at=_now_ts_str(),
            )
            self._conflicts.appendleft(event)
            return False, event

    def list_conflicts(self) -> list[dict[str, Any]]:
        with self._lock:
            return [c.to_dict() for c in self._conflicts]

    def clear_conflicts(self) -> None:
        with self._lock:
            self._conflicts.clear()
