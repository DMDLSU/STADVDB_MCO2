# Data Transparency Write-Up (STADVDB MCO2)

In the `store_payments` distributed web application, data is horizontally fragmented across three MySQL 8+ nodes (`node1`, `node2`, `node3`) and replicated between the Central node and each partition. Despite this distributed layout, end users interact with the system as if it were a **single, centralized database**. Below is how the application achieves **fragmentation transparency**, **location transparency**, and **replication transparency**, tied directly to the codebase.

---

## 1. Fragmentation Transparency

**Definition:** Users can query, insert, update, and delete rows without knowing that the `store_payments` table is horizontally partitioned by `store_id` (`store_id = 1` on `node2`, `store_id = 2` on `node3`, and the full dataset on `node1`).

### How the App Implements It
- **Unified logical table on reads (`/` and `/reports`):**
  - When a user searches payments (`GET /`, `GET /api/payments`) or opens the revenue report (`GET /reports`, `GET /api/reports`), they never specify which fragment to query.
  - In [payment_service.py](../app/services/payment_service.py), `search_payments()` and `get_revenue_report()` ask [router.py](../app/sharding/router.py) (`ShardRouter.get_read_groups()`) for the optimal read plan. If `node1` (the full table) is offline, the service automatically queries **both `node2` and `node3`**, merges and deduplicates rows by `payment_id`, sorts/paginates in memory, and aggregates revenue totals across stores—returning the exact same unified view as if all 16,044 rows lived in one table.
- **Automatic shard routing on writes:**
  - When creating a payment (`POST /payments` or `POST /api/payments`), the user only provides business fields (`customer_name`, `store_id`, `amount`, `payment_date`).
  - When updating or deleting by `payment_id` (`POST /payments/{id}`, `DELETE /api/payments/{id}`, or `/transactions`), the user does not even specify `store_id`—`PaymentService.update_payment()` and `delete_payment()` look up the row's `store_id` internally and pass it to `ShardRouter.resolve_shard(store_id)` to determine whether `node2` or `node3` owns the fragment.

---

## 2. Location Transparency

**Definition:** Users do not need to know the physical IP address, port, container hostname (`server0`/`server1`/`server2`), or which node holds a specific row.

### How the App Implements It
- **Physical endpoints hidden behind configuration & connection pools:**
  - All host/port mappings (`10.20.201.6–8:3306` in cloud mode, `103.231.240.136:61261–61263` in local mode, or custom `NODE{1,2,3}_HOST`/`PORT` env vars) are isolated in [config.py](../app/config.py) and managed by `NodeConnectionManager` in [connection_manager.py](../app/db/connection_manager.py).
  - The rest of the codebase and every UI/API endpoint never reference IP addresses or ports—only logical node names (`node1`, `node2`, `node3`).
- **Any-node access for reads and writes:**
  - A user can open the web app on **any** of the three deployed instances (`node1`, `node2`, or `node3`) and read, edit, or delete **any** `payment_id` across both stores.
  - For reads, `ShardRouter.get_read_plan()` prefers the local node when it owns the requested store (e.g., `node2` for Store 1) and transparently routes cross-store lookups or offline fallbacks to `node1` or the owning shard (`PaymentService.get_payment_by_id()`).
  - For cross-partition writes (e.g., updating a Store 2 row while connected to `node2`), `ShardRouter.get_primary_write_node()` and [write_path.py](../app/services/write_path.py) transparently forward the primary transaction to `node1` and replicate to `node3`, without the user having to switch servers.

---

## 3. Replication Transparency

**Definition:** Users are unaware that every row exists in two physical copies (`node1` and its owning partition `node2` or `node3`) and never have to manually synchronize copies, retry failed propagations, or resolve concurrent write conflicts.

### How the App Implements It
- **One logical write updates both copies:**
  - A single `INSERT`, `UPDATE`, or `DELETE` request from the UI or REST API triggers `WritePath` ([write_path.py](../app/services/write_path.py)), which commits the primary transaction and immediately invokes `Replicator` ([replicator.py](../app/services/replicator.py)) to propagate the change to the peer node returned by `ShardRouter.get_replication_targets()`.
- **Deduplicated, single-copy reads:**
  - Even though each payment is stored on two nodes, `PaymentService` returns exactly **one** row per `payment_id` (deduplicating by `payment_id` during multi-shard fallback reads), so duplicate physical copies are never exposed to the user.
- **Automatic idempotency and conflict resolution:**
  - Users never handle duplicate retries or manually pick a winning version when two nodes update the same row concurrently.
  - `Replicator` attaches a unique `change_id` and `timestamp` to every `ReplicationChange`, skips duplicate `change_id` replays, uses idempotent SQL (`ON DUPLICATE KEY UPDATE`, absolute `UPDATE`, safe `DELETE`), and invokes `LastWriterWinsResolver` ([conflict_resolver.py](../app/services/conflict_resolver.py)) under `SELECT ... FOR UPDATE` on the target node (`timestamp`, tie-broken by `node1 > node2 > node3`) to silently skip losing writes so copies converge automatically.
- **Background durability for offline peers:**
  - When a peer node is unreachable, the user's write still succeeds on the surviving primary node while `ReplicationLogStore` ([replication_log.py](../app/services/replication_log.py)) records the missed replication as `pending` → `failed` in `source_node`'s `replication_log` table so recovery replay can bring the offline replica back in sync without user intervention.

---

## 4. Summary Mapping

| Transparency Type | What Is Hidden from the User | Where the App Implements It |
| :--- | :--- | :--- |
| **Fragmentation** | Horizontal split of `store_payments` by `store_id` (`1 -> node2`, `2 -> node3`) and union/aggregation across shards | [router.py](../app/sharding/router.py) (`resolve_shard`, `get_read_groups`), [payment_service.py](../app/services/payment_service.py) (`search_payments`, `get_revenue_report`) |
| **Location** | Server IPs, ports, Proxmox hostnames, which node owns a `payment_id`, and cross-node forwarding/fallback | [config.py](../app/config.py), [connection_manager.py](../app/db/connection_manager.py), [router.py](../app/sharding/router.py) (`get_read_plan`, `get_primary_write_node`), [write_path.py](../app/services/write_path.py) |
| **Replication** | Dual copies (`node1` + shard), peer propagation, retry idempotency, LWW conflict resolution, and missed-write logging | [write_path.py](../app/services/write_path.py), [replicator.py](../app/services/replicator.py), [conflict_resolver.py](../app/services/conflict_resolver.py), [replication_log.py](../app/services/replication_log.py) |
