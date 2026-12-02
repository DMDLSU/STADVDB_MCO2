class ShardRouter:
    STORE_SHARDS = {
        1: "node2",
        2: "node3",
    }
    VALID_NODES = ("node1", "node2", "node3")

    def resolve_shard(self, store_id: int) -> str:
        if store_id not in self.STORE_SHARDS:
            raise ValueError(f"Invalid store_id: {store_id}. Expected 1 or 2.")
        return self.STORE_SHARDS[store_id]

    def get_write_targets(self, store_id: int) -> list[str]:
        return ["node1", self.resolve_shard(store_id)]

    def get_read_groups(
        self, current_node: str, store_id: int | None = None
    ) -> list[list[str]]:
        if current_node not in self.VALID_NODES:
            raise ValueError(f"Invalid current_node: {current_node}")

        if store_id is None:
            return [["node1"], ["node2", "node3"]]

        shard = self.resolve_shard(store_id)
        if current_node == shard:
            return [[shard], ["node1"]]
        return [["node1"], [shard]]

    def get_read_plan(
        self,
        current_node: str,
        store_id: int | None = None,
        offline_nodes: set[str] | None = None,
    ) -> list[str]:
        groups = self.get_read_groups(current_node, store_id)

        if offline_nodes is None:
            plan = []
            for group in groups:
                for node in group:
                    if node not in plan:
                        plan.append(node)
            return plan

        for group in groups:
            if all(node not in offline_nodes for node in group):
                return list(group)

        return [node for node in groups[-1] if node not in offline_nodes]
