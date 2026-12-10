from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass
from datetime import datetime
from threading import Event, Lock, Thread
import time
from typing import Any, Callable

from db.connection_manager import NodeConnectionManager
from services.hooks import RecoveryHook, ReplicationHook
from services.replication_log import ReplicationLogStore
from services.replicator import Replicator
from services.tx_event_log import TxEventLogger
from sharding.router import ShardRouter


def _now_ts_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


@dataclass(frozen=True)
class FailureRecord:
    node_id: str
    operation: str
    row_key: int | None
    change_id: str | None
    source_node: str | None
    error: str
    recorded_at: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class RecoveryReplayResult:
    recovered_node: str
    trigger: str
    started_at: str
    ended_at: str
    duration_ms: float
    peer_sources: list[str]
    found_entries: int
    replayed_ok: int
    replayed_skipped: int
    replayed_failed: int
    stopped_early: bool
    details: list[dict[str, Any]]
    error: str | None = None

    @property
    def success(self) -> bool:
        return self.error is None and self.replayed_failed == 0 and not self.stopped_early

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["success"] = self.success
        return data


class SimulatedFailureRecoveryHook(RecoveryHook):
    """RecoveryHook supporting in-app node crash simulation and failure tracking.

    - `before_node_operation`: raises ConnectionError when `node_id` is marked
      simulated-offline, allowing deterministic Step 4 failure testing without
      stopping real MySQL containers (while real outages still fail naturally
      inside NodeConnectionManager).
    - `on_write_failure`: records the failure event and flags `node_id` as
      needing recovery replay once it comes back online.
    - `on_node_recovered`: delegates to the attached recovery callback (if set).
    """

    def __init__(
        self,
        max_failures: int = 200,
        on_recovered_callback: Callable[[str], Any] | None = None,
    ):
        self._lock = Lock()
        self._simulated_offline: dict[str, str] = {}
        self._needs_recovery: set[str] = set()
        self._failure_history: deque[FailureRecord] = deque(maxlen=max_failures)
        self._on_recovered_callback = on_recovered_callback

    def set_recovered_callback(self, callback: Callable[[str], Any] | None) -> None:
        with self._lock:
            self._on_recovered_callback = callback

    def mark_offline(
        self, node_id: str, reason: str = "Simulated node crash"
    ) -> None:
        with self._lock:
            self._simulated_offline[node_id] = reason
            self._needs_recovery.add(node_id)

    def mark_online(self, node_id: str) -> bool:
        with self._lock:
            return self._simulated_offline.pop(node_id, None) is not None

    def is_simulated_offline(self, node_id: str) -> bool:
        with self._lock:
            return node_id in self._simulated_offline

    def get_offline_reason(self, node_id: str) -> str | None:
        with self._lock:
            return self._simulated_offline.get(node_id)

    def list_simulated_offline(self) -> dict[str, str]:
        with self._lock:
            return dict(self._simulated_offline)

    def mark_needs_recovery(self, node_id: str) -> None:
        with self._lock:
            self._needs_recovery.add(node_id)

    def clear_needs_recovery(self, node_id: str) -> None:
        with self._lock:
            self._needs_recovery.discard(node_id)

    def list_nodes_needing_recovery(self) -> list[str]:
        with self._lock:
            return sorted(self._needs_recovery)

    def list_failures(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            return [f.to_dict() for f in list(self._failure_history)[:limit]]

    def clear_failures(self) -> None:
        with self._lock:
            self._failure_history.clear()

    def before_node_operation(
        self, node_id: str, operation: str, payload: dict | None = None
    ) -> None:
        with self._lock:
            reason = self._simulated_offline.get(node_id)
        if reason is not None:
            raise ConnectionError(f"Node {node_id} is simulated offline ({reason}).")

    def on_write_failure(
        self, node_id: str, operation: str, payload: dict, error: Exception
    ) -> None:
        row_key = None
        change_id = None
        source_node = None
        if isinstance(payload, dict):
            raw_id = payload.get("payment_id")
            if raw_id is not None:
                try:
                    row_key = int(raw_id)
                except (TypeError, ValueError):
                    row_key = None
            change_id = payload.get("change_id")
            source_node = payload.get("source_node")

        record = FailureRecord(
            node_id=node_id,
            operation=str(operation).upper(),
            row_key=row_key,
            change_id=change_id,
            source_node=source_node,
            error=str(error),
            recorded_at=_now_ts_str(),
        )
        with self._lock:
            self._needs_recovery.add(node_id)
            self._failure_history.appendleft(record)

    def on_node_recovered(self, node_id: str) -> Any:
        with self._lock:
            callback = self._on_recovered_callback
        if callback is not None:
            return callback(node_id)
        return None


class RecoveryService:
    """Coordinates global failure detection, simulation, and log-based recovery replay.

    Recovery topology:
      - When `node1` (Central) recovers -> scan `node2` and `node3` replication_log
        for incomplete entries targeting `node1`.
      - When `node2` or `node3` recovers -> scan `node1` replication_log for
        incomplete entries targeting that partition node.

    Entries are merged, sorted chronologically by `(version_ts, log_id)`, and
    replayed idempotently through `Replicator.apply_to_node(..., log_id=...)`.
    """

    def __init__(
        self,
        conn_manager: NodeConnectionManager,
        router: ShardRouter,
        replicator: Replicator,
        replication_log: ReplicationLogStore,
        recovery_hook: SimulatedFailureRecoveryHook | None = None,
        replication_hook: ReplicationHook | None = None,
        event_logger: TxEventLogger | None = None,
        poll_interval_seconds: float = 5.0,
        auto_recovery_enabled: bool = True,
        max_history: int = 100,
    ):
        self.conn_manager = conn_manager
        self.router = router
        self.replicator = replicator
        self.replication_log = replication_log
        self.recovery_hook = recovery_hook or SimulatedFailureRecoveryHook()
        self.replication_hook = replication_hook
        self.event_logger = event_logger
        self.poll_interval_seconds = max(0.5, float(poll_interval_seconds))

        self._state_lock = Lock()
        self._auto_recovery_enabled = bool(auto_recovery_enabled)
        self._last_known_online: dict[str, bool] = {}
        self._last_poll_at: str | None = None
        self._recovery_history: deque[RecoveryReplayResult] = deque(maxlen=max_history)
        self._node_locks: dict[str, Lock] = {
            node_id: Lock() for node_id in self.router.VALID_NODES
        }

        self._stop_event = Event()
        self._poller_thread: Thread | None = None

        self.recovery_hook.set_recovered_callback(
            lambda node_id: self.recover_node(node_id, trigger="hook")
        )

    def _validate_node(self, node_id: str) -> str:
        clean = node_id.strip().lower()
        if clean not in self.router.VALID_NODES:
            raise ValueError(
                f"Invalid node_id: {node_id!r}. Expected one of {', '.join(self.router.VALID_NODES)}."
            )
        return clean

    def _emit_event(
        self,
        *,
        node: str,
        tx_ref: str,
        operation: str,
        event: str,
        row_key: int | None = None,
        detail: str | None = None,
    ) -> None:
        if self.event_logger is not None:
            iso_level = (
                self.replication_hook.get_isolation_level("WRITE")
                if self.replication_hook is not None
                else None
            )
            self.event_logger.emit(
                node=node,
                tx_ref=tx_ref,
                operation=operation,
                event=event,
                row_key=row_key,
                isolation_level=iso_level,
                detail=detail,
            )

    def get_peer_log_sources(self, recovered_node: str) -> list[str]:
        """Return peer nodes that may hold missed replication_log entries for recovered_node."""
        node_id = self._validate_node(recovered_node)
        if node_id == self.router.CENTRAL_NODE:
            return list(self.router.STORE_SHARDS.values())
        return [self.router.CENTRAL_NODE]

    def is_auto_recovery_enabled(self) -> bool:
        with self._state_lock:
            return self._auto_recovery_enabled

    def set_auto_recovery(self, enabled: bool) -> bool:
        with self._state_lock:
            self._auto_recovery_enabled = bool(enabled)
            return self._auto_recovery_enabled

    def is_poller_running(self) -> bool:
        return self._poller_thread is not None and self._poller_thread.is_alive()

    def _check_single_node_health(self, node_id: str) -> dict[str, Any]:
        if self.recovery_hook.is_simulated_offline(node_id):
            reason = self.recovery_hook.get_offline_reason(node_id) or "Simulated offline"
            return {
                "online": False,
                "simulated_offline": True,
                "row_count": None,
                "error": f"Simulated offline: {reason}",
            }

        conn = None
        cursor = None
        try:
            conn = self.conn_manager.get_connection(node_id)
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()
            cursor.execute("SELECT COUNT(*) FROM store_payments")
            row_count = int(cursor.fetchone()[0])
            conn.commit()
            return {
                "online": True,
                "simulated_offline": False,
                "row_count": row_count,
                "error": None,
            }
        except Exception as exc:
            pools = getattr(self.conn_manager, "_pools", None)
            if isinstance(pools, dict):
                pools.pop(node_id, None)
            return {
                "online": False,
                "simulated_offline": False,
                "row_count": None,
                "error": str(exc),
            }
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    def get_cluster_health(self) -> dict[str, dict[str, Any]]:
        """Check live connectivity across all nodes while respecting simulated failures."""
        return {
            node_id: self._check_single_node_health(node_id)
            for node_id in self.router.VALID_NODES
        }

    def check_consistency(self) -> dict[str, Any]:
        """Verify 3-node row count invariant: COUNT(node1) == COUNT(node2) + COUNT(node3)."""
        health = self.get_cluster_health()
        all_online = all(info["online"] for info in health.values())
        counts = {node_id: info["row_count"] for node_id, info in health.items()}
        consistent = None
        if all_online:
            consistent = counts["node1"] == (counts["node2"] + counts["node3"])
        return {
            "all_online": all_online,
            "consistent": consistent,
            "counts": counts,
            "health": health,
        }

    def simulate_node_offline(
        self, node_id: str, reason: str = "Simulated node crash"
    ) -> dict[str, Any]:
        clean = self._validate_node(node_id)
        self.recovery_hook.mark_offline(clean, reason=reason)
        with self._state_lock:
            self._last_known_online[clean] = False
        tx_ref = self.event_logger.next_tx_ref() if self.event_logger else "sim"
        self._emit_event(
            node=clean,
            tx_ref=tx_ref,
            operation="RECOVERY",
            event="NODE_SIMULATED_OFFLINE",
            detail=f"reason={reason}",
        )
        return {
            "node_id": clean,
            "simulated_offline": True,
            "reason": reason,
        }

    def simulate_node_online(
        self, node_id: str, auto_recover: bool | None = None
    ) -> dict[str, Any]:
        clean = self._validate_node(node_id)
        was_offline = self.recovery_hook.mark_online(clean)
        tx_ref = self.event_logger.next_tx_ref() if self.event_logger else "sim"
        self._emit_event(
            node=clean,
            tx_ref=tx_ref,
            operation="RECOVERY",
            event="NODE_SIMULATED_ONLINE",
            detail=f"was_offline={was_offline}",
        )

        should_recover = (
            self.is_auto_recovery_enabled() if auto_recover is None else bool(auto_recover)
        )
        recovery_result: dict[str, Any] | None = None
        if should_recover:
            res = self.recover_node(clean, trigger="simulate_online")
            recovery_result = res.to_dict()
            with self._state_lock:
                self._last_known_online[clean] = res.error is None
        else:
            health = self._check_single_node_health(clean)
            with self._state_lock:
                self._last_known_online[clean] = bool(health["online"])

        return {
            "node_id": clean,
            "simulated_offline": False,
            "was_offline": was_offline,
            "auto_recovered": should_recover,
            "recovery": recovery_result,
        }

    def is_node_isolated(self, current_node: str) -> bool:
        """Return True if all peer nodes (every node except current_node) are simulated offline."""
        clean = self._validate_node(current_node)
        peers = [n for n in self.router.VALID_NODES if n != clean]
        return bool(peers) and all(
            self.recovery_hook.is_simulated_offline(peer) for peer in peers
        )

    def isolate_node(
        self,
        current_node: str,
        reason: str = "Simulated network isolation",
    ) -> dict[str, Any]:
        """Isolate current_node by simulating all peer nodes offline while keeping current_node online."""
        clean = self._validate_node(current_node)
        peers = [n for n in self.router.VALID_NODES if n != clean]
        # Ensure the local node itself remains online when isolating it from peers
        self.recovery_hook.mark_online(clean)
        blocked_peers = [
            self.simulate_node_offline(
                peer, reason=f"{reason} ({clean} isolated)"
            )
            for peer in peers
        ]
        return {
            "node_id": clean,
            "isolated": True,
            "blocked_peers": [p["node_id"] for p in blocked_peers],
            "reason": reason,
        }

    def reconnect_node(
        self,
        current_node: str,
        auto_recover: bool | None = None,
    ) -> dict[str, Any]:
        """Reconnect current_node to all peers and optionally replay missed writes in both directions."""
        clean = self._validate_node(current_node)
        peers = [n for n in self.router.VALID_NODES if n != clean]
        for peer in peers:
            self.simulate_node_online(peer, auto_recover=False)

        should_recover = (
            self.is_auto_recovery_enabled()
            if auto_recover is None
            else bool(auto_recover)
        )
        recovery_results: dict[str, Any] = {}
        if should_recover:
            recovery_results = self.recover_all_online_nodes(trigger="reconnect")

        return {
            "node_id": clean,
            "isolated": False,
            "reconnected_peers": peers,
            "auto_recovered": should_recover,
            "recovery": recovery_results,
        }

    def get_pending_summary(self) -> dict[str, Any]:
        """Collect incomplete (pending/failed) replication_log entries across all reachable nodes."""
        by_target: dict[str, int] = {node_id: 0 for node_id in self.router.VALID_NODES}
        by_source: dict[str, int] = {node_id: 0 for node_id in self.router.VALID_NODES}
        entries: list[dict[str, Any]] = []
        unreachable_sources: list[str] = []

        for source_node in self.router.VALID_NODES:
            if self.recovery_hook.is_simulated_offline(source_node):
                unreachable_sources.append(source_node)
                continue
            try:
                node_entries = self.replication_log.get_incomplete_entries(source_node)
            except Exception:
                unreachable_sources.append(source_node)
                continue

            by_source[source_node] = len(node_entries)
            for entry in node_entries:
                target = entry.get("target_node")
                if target in by_target:
                    by_target[target] += 1
                entries.append(entry)

        entries.sort(key=lambda e: (float(e.get("version_ts", 0.0)), int(e.get("log_id", 0))))
        return {
            "total_incomplete": len(entries),
            "by_target": by_target,
            "by_source": by_source,
            "unreachable_sources": unreachable_sources,
            "entries": entries,
        }

    def recover_node(
        self, recovered_node: str, trigger: str = "manual"
    ) -> RecoveryReplayResult:
        """Scan peer replication_log tables and replay missed writes onto recovered_node."""
        target = self._validate_node(recovered_node)
        peer_sources = self.get_peer_log_sources(target)
        started_at = _now_ts_str()
        t0 = time.perf_counter()
        tx_ref = self.event_logger.next_tx_ref() if self.event_logger else "rec"

        with self._node_locks[target]:
            health = self._check_single_node_health(target)
            if not health["online"]:
                err = f"Node {target} is not online ({health['error']})."
                result = RecoveryReplayResult(
                    recovered_node=target,
                    trigger=trigger,
                    started_at=started_at,
                    ended_at=_now_ts_str(),
                    duration_ms=round((time.perf_counter() - t0) * 1000, 2),
                    peer_sources=peer_sources,
                    found_entries=0,
                    replayed_ok=0,
                    replayed_skipped=0,
                    replayed_failed=0,
                    stopped_early=False,
                    details=[],
                    error=err,
                )
                with self._state_lock:
                    self._recovery_history.appendleft(result)
                return result

            self._emit_event(
                node=target,
                tx_ref=tx_ref,
                operation="RECOVERY",
                event="RECOVERY_START",
                detail=f"trigger={trigger};peers={','.join(peer_sources)}",
            )

            collected: list[dict[str, Any]] = []
            unreachable_peers: list[str] = []
            for peer in peer_sources:
                if self.recovery_hook.is_simulated_offline(peer):
                    unreachable_peers.append(peer)
                    continue
                try:
                    peer_entries = self.replication_log.get_incomplete_entries(
                        source_node=peer,
                        target_node=target,
                    )
                    collected.extend(peer_entries)
                except Exception:
                    unreachable_peers.append(peer)

            # Chronological replay order across all peer sources
            collected.sort(
                key=lambda e: (float(e["version_ts"]), int(e["log_id"]))
            )

            iso_level = (
                self.replication_hook.get_isolation_level("WRITE")
                if self.replication_hook is not None
                else None
            )

            replayed_ok = 0
            replayed_skipped = 0
            replayed_failed = 0
            stopped_early = False
            details: list[dict[str, Any]] = []

            for entry in collected:
                change = self.replicator.change_from_log_entry(entry)
                rep_res = self.replicator.apply_to_node(
                    target_node=target,
                    change=change,
                    isolation_level=iso_level,
                    log_id=entry["log_id"],
                    tx_ref=tx_ref,
                )
                if rep_res.success:
                    if rep_res.skipped:
                        replayed_skipped += 1
                    else:
                        replayed_ok += 1
                    details.append(
                        {
                            "log_id": entry["log_id"],
                            "change_id": entry["change_id"],
                            "source_node": entry["source_node"],
                            "target_node": target,
                            "operation": entry["operation"],
                            "row_key": entry["row_key"],
                            "store_id": entry["store_id"],
                            "status": "skipped" if rep_res.skipped else "success",
                            "reason": rep_res.reason,
                            "error": None,
                        }
                    )
                else:
                    replayed_failed += 1
                    details.append(
                        {
                            "log_id": entry["log_id"],
                            "change_id": entry["change_id"],
                            "source_node": entry["source_node"],
                            "target_node": target,
                            "operation": entry["operation"],
                            "row_key": entry["row_key"],
                            "store_id": entry["store_id"],
                            "status": "failed",
                            "reason": None,
                            "error": rep_res.error,
                        }
                    )
                    # If target went offline again mid-recovery, stop safely and retry later
                    if not self._check_single_node_health(target)["online"]:
                        stopped_early = True
                        break

            if replayed_failed == 0 and not unreachable_peers:
                self.recovery_hook.clear_needs_recovery(target)

            peer_warning = (
                f"Peer source(s) unreachable during scan: {', '.join(unreachable_peers)}"
                if unreachable_peers
                else None
            )
            result = RecoveryReplayResult(
                recovered_node=target,
                trigger=trigger,
                started_at=started_at,
                ended_at=_now_ts_str(),
                duration_ms=round((time.perf_counter() - t0) * 1000, 2),
                peer_sources=peer_sources,
                found_entries=len(collected),
                replayed_ok=replayed_ok,
                replayed_skipped=replayed_skipped,
                replayed_failed=replayed_failed,
                stopped_early=stopped_early,
                details=details,
                error=peer_warning,
            )

            self._emit_event(
                node=target,
                tx_ref=tx_ref,
                operation="RECOVERY",
                event="RECOVERY_COMPLETE",
                detail=(
                    f"found={len(collected)};ok={replayed_ok};"
                    f"skipped={replayed_skipped};failed={replayed_failed};"
                    f"stopped_early={stopped_early}"
                ),
            )

            with self._state_lock:
                self._recovery_history.appendleft(result)
            return result

    def recover_all_online_nodes(
        self, trigger: str = "manual"
    ) -> dict[str, dict[str, Any]]:
        """Run recovery replay for every currently online node."""
        health = self.get_cluster_health()
        results: dict[str, dict[str, Any]] = {}
        for node_id in self.router.VALID_NODES:
            if health[node_id]["online"]:
                results[node_id] = self.recover_node(node_id, trigger=trigger).to_dict()
        return results

    def poll_once(self) -> dict[str, Any]:
        """Single health-check pass; detects node recoveries and triggers replay if enabled."""
        health = self.get_cluster_health()
        auto_enabled = self.is_auto_recovery_enabled()
        pending = self.get_pending_summary() if auto_enabled else None
        triggered: list[dict[str, Any]] = []

        for node_id in self.router.VALID_NODES:
            is_online = bool(health[node_id]["online"])
            with self._state_lock:
                prev_online = self._last_known_online.get(node_id)
                self._last_known_online[node_id] = is_online

            if not is_online:
                self.recovery_hook.mark_needs_recovery(node_id)
                continue

            came_back_online = prev_online is False
            has_pending = bool(
                pending is not None and pending["by_target"].get(node_id, 0) > 0
            )
            flagged = node_id in self.recovery_hook.list_nodes_needing_recovery()

            if auto_enabled and (came_back_online or flagged or has_pending):
                res = self.recover_node(node_id, trigger="auto_poller")
                triggered.append(res.to_dict())

        with self._state_lock:
            self._last_poll_at = _now_ts_str()

        return {
            "polled_at": self._last_poll_at,
            "auto_recovery_enabled": auto_enabled,
            "health": health,
            "triggered_recoveries": triggered,
        }

    def _poller_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                self.poll_once()
            except Exception:
                pass
            self._stop_event.wait(timeout=self.poll_interval_seconds)

    def start_poller(self) -> None:
        if self.is_poller_running():
            return
        self._stop_event.clear()
        self._poller_thread = Thread(
            target=self._poller_loop,
            name="mco2-recovery-poller",
            daemon=True,
        )
        self._poller_thread.start()

    def stop_poller(self, timeout: float = 2.0) -> None:
        self._stop_event.set()
        thread = self._poller_thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)
        self._poller_thread = None

    def list_recovery_history(self, limit: int = 50) -> list[dict[str, Any]]:
        with self._state_lock:
            return [r.to_dict() for r in list(self._recovery_history)[:limit]]

    def get_status(self) -> dict[str, Any]:
        consistency = self.check_consistency()
        pending = self.get_pending_summary()
        with self._state_lock:
            last_poll_at = self._last_poll_at
            auto_enabled = self._auto_recovery_enabled
        return {
            "auto_recovery_enabled": auto_enabled,
            "poller_running": self.is_poller_running(),
            "poll_interval_seconds": self.poll_interval_seconds,
            "last_poll_at": last_poll_at,
            "simulated_offline_nodes": self.recovery_hook.list_simulated_offline(),
            "nodes_needing_recovery": self.recovery_hook.list_nodes_needing_recovery(),
            "cluster_health": consistency["health"],
            "consistency": {
                "all_online": consistency["all_online"],
                "consistent": consistency["consistent"],
                "counts": consistency["counts"],
            },
            "pending_summary": pending,
            "recent_failures": self.recovery_hook.list_failures(limit=50),
            "recovery_history": self.list_recovery_history(limit=50),
        }
