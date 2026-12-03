from threading import Lock

VALID_ISOLATION_LEVELS = (
    "READ UNCOMMITTED",
    "READ COMMITTED",
    "REPEATABLE READ",
    "SERIALIZABLE",
)


class ReplicationHook:
    def get_isolation_level(self, operation: str) -> str | None:
        return None

    def order_write_targets(
        self, current_node: str, target_nodes: list[str]
    ) -> list[str]:
        if current_node in target_nodes:
            return [current_node] + [n for n in target_nodes if n != current_node]
        return list(target_nodes)

    def before_write(
        self, operation: str, target_nodes: list[str], payload: dict
    ) -> None:
        pass

    def after_write(
        self,
        operation: str,
        written_nodes: list[str],
        failed_nodes: list[str],
        payload: dict,
    ) -> None:
        pass


class ConfigurableReplicationHook(ReplicationHook):
    """Thread-safe ReplicationHook with runtime-switchable isolation level."""

    def __init__(self, isolation_level: str = "REPEATABLE READ"):
        self._lock = Lock()
        self._isolation_level: str = "REPEATABLE READ"
        self.set_isolation_level(isolation_level)

    def get_isolation_level(self, operation: str) -> str:
        with self._lock:
            return self._isolation_level

    def set_isolation_level(self, level: str) -> str:
        normalized = level.strip().upper()
        if normalized not in VALID_ISOLATION_LEVELS:
            raise ValueError(
                f"Invalid isolation level: {level!r}. "
                f"Expected one of {', '.join(VALID_ISOLATION_LEVELS)}."
            )
        with self._lock:
            self._isolation_level = normalized
            return self._isolation_level


class RecoveryHook:
    def before_node_operation(
        self, node_id: str, operation: str, payload: dict | None = None
    ) -> None:
        pass

    def on_write_failure(
        self, node_id: str, operation: str, payload: dict, error: Exception
    ) -> None:
        pass

    def on_node_recovered(self, node_id: str) -> None:
        pass
