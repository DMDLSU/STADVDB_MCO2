class ShardRouter:
    """Single source of truth for horizontal fragmentation and node routing.

    Fragmentation rule (by store_id):
      - store_id = 1 -> node2
      - store_id = 2 -> node3
      - node1 (central) holds all rows
    """

    CENTRAL_NODE = "node1"
    STORE_SHARDS = {
        1: "node2",
        2: "node3",
    }
    VALID_NODES = (CENTRAL_NODE, *STORE_SHARDS.values())

    def _validate_node(self, node_id: str) -> str:
        if node_id not in self.VALID_NODES:
            raise ValueError(f"Invalid node_id: {node_id}")
        return node_id

    def resolve_shard(self, store_id: int) -> str:
        """Return the owning partition node (node2 or node3) for a store_id."""
        try:
            key = int(store_id)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid store_id: {store_id}. Expected 1 or 2.") from exc
        if key not in self.STORE_SHARDS:
            raise ValueError(f"Invalid store_id: {store_id}. Expected 1 or 2.")
        return self.STORE_SHARDS[key]

    def resolve_partition_for_row(self, row: dict) -> str:
        """Return the owning partition node (node2 or node3) for a row dict."""
        if not isinstance(row, dict) or "store_id" not in row:
            raise ValueError("Row must be a dict containing 'store_id'.")
        return self.resolve_shard(row["store_id"])

    def owns_row(self, node_id: str, store_id: int) -> bool:
        """Return True if node_id stores rows for store_id (central or owning shard)."""
        self._validate_node(node_id)
        return node_id == self.CENTRAL_NODE or node_id == self.resolve_shard(store_id)

    def get_write_targets(self, store_id: int) -> list[str]:
        """Return all nodes that must store a write for store_id: [central, shard]."""
        return [self.CENTRAL_NODE, self.resolve_shard(store_id)]

    def get_primary_write_node(self, current_node: str, store_id: int) -> str:
        """Return the node that should execute the initial local/primary write."""
        self._validate_node(current_node)
        targets = self.get_write_targets(store_id)
        if current_node in targets:
            return current_node
        return self.CENTRAL_NODE

    def get_replication_targets(self, source_node: str, store_id: int) -> list[str]:
        """Return the peer node(s) that a write originating on source_node must replicate to."""
        self._validate_node(source_node)
        targets = self.get_write_targets(store_id)
        return [node for node in targets if node != source_node]

    def get_read_groups(
        self, current_node: str, store_id: int | None = None
    ) -> list[list[str]]:
        self._validate_node(current_node)

        if store_id is None:
            return [[self.CENTRAL_NODE], list(self.STORE_SHARDS.values())]

        shard = self.resolve_shard(store_id)
        if current_node == shard:
            return [[shard], [self.CENTRAL_NODE]]
        return [[self.CENTRAL_NODE], [shard]]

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
