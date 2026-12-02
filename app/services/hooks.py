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
