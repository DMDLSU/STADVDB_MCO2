# Member 2 Handoff Guide (STADVDB MCO2)

This document summarizes the concurrency, replication, conflict-resolution, and replication-log components built by **Member 2**, and explains everything **Member 3 (Reliability & Cloud Deployment — Step 4)** needs in order to implement global failure handling, missed insert/update/delete recovery, the four failure/recovery simulations, and cloud deployment.

---

## 1. Architecture Overview (Member 2 Components)

| Module | File | Responsibility |
| :--- | :--- | :--- |
| **Per-Node Config** | `app/config.py` | Loads per-node DB settings from `.env` (`NODE{1,2,3}_HOST`, `NODE{1,2,3}_PORT`, `USER`, `PASSWORD`, `DB`, `CONNECT_TIMEOUT`) with `APP_ENV=local \| cloud \| custom`. |
| **Partition Router** | `app/sharding/router.py` | Single source of truth for fragmentation (`store_id = 1 -> node2`, `store_id = 2 -> node3`, `CENTRAL_NODE = node1`), primary write node selection, and replication target resolution. |
| **Write Path** | `app/services/write_path.py` | Async commit-first transaction handler for `INSERT`, `UPDATE`, and `DELETE`. Locks target rows with `SELECT ... FOR UPDATE`, commits primary first (rolling back on error), then triggers replication. |
| **Replicator** | `app/services/replicator.py` | Applies committed `ReplicationChange` events on peer nodes inside `SELECT ... FOR UPDATE` transactions. Idempotent across retries/replays; never crashes when a target node is offline. |
| **Conflict Resolver** | `app/services/conflict_resolver.py` | **Last-Writer-Wins (LWW)** by `timestamp` with deterministic tie-breaker (`node1 > node2 > node3`). Runs under row lock on the target node; silently skips losing writes and logs `ConflictEvent`s. |
| **Replication Log** | `app/services/replication_log.py` | Persists every replication attempt to MySQL `replication_log` on `source_node` as `pending` before replication, then updates to `success` or `failed`. |
| **Transaction UI & Log** | `app/services/tx_logger.py`, `app/templates/transactions.html` | `/transactions` page and `/api/transactions` showing coordinator node, DB nodes executed, start/end timestamps, duration, and before/after row snapshots. |

---

## 2. Agreed `replication_log` Table Schema (Per-Node MySQL Table)

Each of the three MySQL nodes (`node1`, `node2`, `node3`) stores its own `replication_log` table inside `stadvdb_mco2`. Entries are written on **`source_node`** (the node that committed the primary write) so that if **`target_node`** is offline, the failed replication is safely recorded on the surviving node.

`ReplicationLogStore.ensure_table(node_id)` auto-creates this table via `CREATE TABLE IF NOT EXISTS` on first use. *(Ensure the `mco2_app` DB user has `CREATE` privilege on `stadvdb_mco2`, or run this DDL once as `root` on all 3 nodes.)*

```sql
CREATE TABLE IF NOT EXISTS replication_log (
    log_id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
    change_id VARCHAR(64) NOT NULL,
    source_node VARCHAR(16) NOT NULL,
    target_node VARCHAR(16) NOT NULL,
    table_name VARCHAR(64) NOT NULL DEFAULT 'store_payments',
    row_key INT NOT NULL,
    store_id TINYINT NOT NULL,
    operation VARCHAR(16) NOT NULL,
    new_values JSON NULL,
    version_ts DOUBLE NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'pending',
    attempt_count INT NOT NULL DEFAULT 0,
    last_error TEXT NULL,
    created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    UNIQUE KEY uq_change_target (change_id, target_node),
    KEY idx_target_status (target_node, status, created_at)
) ENGINE=InnoDB;
```

### Column Semantics & Status Lifecycle
- **`change_id`**: Globally unique idempotency token (`uuid4().hex`) generated once per primary commit.
- **`source_node` / `target_node`**: Logical node IDs (`node1`, `node2`, `node3`).
- **`row_key` / `store_id`**: `payment_id` and its fragmentation key (`1` or `2`).
- **`operation`**: `'INSERT'`, `'UPDATE'`, or `'DELETE'`.
- **`new_values`**: JSON object (`customer_name`, `store_id`, `amount`, `payment_date`, `payment_id`) for `INSERT`/`UPDATE`; `NULL` for `DELETE`.
- **`version_ts`**: Epoch timestamp (`float`) used by `LastWriterWinsResolver` to prevent stale replays from overwriting newer writes.
- **`status` lifecycle**:
  1. Written as **`pending`** (`attempt_count = 1`) **before** attempting replication on `target_node`.
  2. Updated to **`success`** (`last_error = NULL`) if replication commits, is skipped as an idempotent duplicate, or is skipped as an LWW loser.
  3. Updated to **`failed`** (`last_error = <exception text>`) if `target_node` is unreachable or rolls back.
  4. On replay, `increment_attempt` sets `status = 'pending'` and `attempt_count = attempt_count + 1` before retrying.

---

## 3. How Member 3 Should Implement Recovery Replay

Everything needed for recovery replay is already wired into `ReplicationLogStore` and `Replicator`:

1. **Find all missed transactions for a recovered node `recovered_node`**:
   - Determine which peer nodes could have logged missed writes for `recovered_node`:
     - If **`node1` (Central)** recovered -> scan **`node2`** and **`node3`** for `target_node = 'node1'`.
     - If **`node2` (Store 1)** recovered -> scan **`node1`** for `target_node = 'node2'`.
     - If **`node3` (Store 2)** recovered -> scan **`node1`** for `target_node = 'node3'`.
2. **Fetch incomplete entries in chronological order**:
   ```python
   entries = replication_log.get_incomplete_entries(
       source_node=peer_node,
       target_node=recovered_node,
   )
   ```
   This returns all `status IN ('pending', 'failed')` rows ordered by `version_ts ASC, log_id ASC`, with `new_values` already parsed from JSON.
3. **Replay each entry through `Replicator`**:
   ```python
   for entry in entries:
       change = Replicator.change_from_log_entry(entry)
       result = replicator.apply_to_node(
           target_node=entry["target_node"],
           change=change,
           log_id=entry["log_id"],
       )
   ```
   - `Replicator.apply_to_node(..., log_id=entry["log_id"])` automatically:
     - Increments `attempt_count` and sets `status = 'pending'` on `source_node`.
     - Locks the target row (`SELECT ... FOR UPDATE`), checks idempotency (`change_id`) and LWW (`version_ts`), applies `INSERT` (`ON DUPLICATE KEY UPDATE`), `UPDATE`, or `DELETE`, and commits.
     - Marks the `replication_log` row as `'success'` (or `'failed'` if the node drops again).
   - Because `Replicator` is **idempotent**, running recovery twice or replaying an already-applied `change_id` is completely safe.

---

## 4. Mapping to Member 3's 4 Failure / Recovery Cases

Member 3 can subclass `RecoveryHook` in `app/services/hooks.py` and pass it to `Replicator`, `WritePath`, and `PaymentService` in `app/main.py`:

| Hook Method | Where It Runs | Suggested Use for Member 3 |
| :--- | :--- | :--- |
| `before_node_operation(node_id, operation, payload)` | Before opening a DB connection on `node_id` (reads, primary writes, and replication). | Raise a simulated `ConnectionError` when `node_id` is marked simulated-offline in failure tests. |
| `on_write_failure(node_id, operation, payload, error)` | Inside `Replicator.apply_to_node` whenever replication to `node_id` fails. | Trigger alerts/metrics or enqueue `node_id` for a background health-check & recovery poller. |
| `on_node_recovered(node_id)` | Invoked by Member 3's recovery trigger/poller when `node_id` passes health checks again. | Scan peer `replication_log` tables via `get_incomplete_entries` and replay via `Replicator.apply_to_node`. |

### How the 4 Cases Work with `WritePath` + `replication_log`
1. **Case 1 — Partition node (`node2`/`node3`) fails during write from Central (`node1`)**:
   - `node1` commits primary write -> logs `pending` -> replication to `node2`/`node3` fails -> `node1`'s `replication_log` marks entry `failed`.
   - When `node2`/`node3` recovers, replay from `node1`'s `replication_log`.
2. **Case 2 — Central (`node1`) fails during write from Partition (`node2`/`node3`)**:
   - `node2`/`node3` commits local primary write -> logs `pending` -> replication to `node1` fails -> `node2`/`node3`'s `replication_log` marks entry `failed`.
   - When `node1` recovers, replay from `node2` and `node3`'s `replication_log`.
3. **Case 3 — Replication fails mid-flight (entry stuck in `pending`)**:
   - `get_incomplete_entries` selects `status IN ('pending', 'failed')`, so stuck `pending` rows are picked up automatically on recovery.
4. **Case 4 — Concurrent writes during outage (divergent values before recovery)**:
   - On recovery replay, `LastWriterWinsResolver` compares `version_ts` (with `node1 > node2 > node3` tie-breaker) so stale writes are skipped without overwriting newer data, and conflicts are logged in `/api/transactions`.

> **Important Note on Cross-Partition Writes:** If a Store 2 write is submitted to `node2` while `node1` is offline, `WritePath` routes primary to `node1` and raises `RuntimeError` (rolling back cleanly). For Case 2 tests (Central offline), submit Store 1 writes to `node2` and Store 2 writes to `node3`.

---

## 5. Configuration & Cloud Deployment Notes (for Member 3)

`app/config.py` now supports full per-node configuration via `.env` (no hard-coded hosts required):

- Set `APP_ENV=cloud` (Proxmox internal IPs), `APP_ENV=local` (forwarded dev ports), or **`APP_ENV=custom`** (for CCS Cloud / third-party servers).
- Override any node individually in `.env` (see `app/.env.example`):
  ```env
  APP_ENV=custom
  CURRENT_NODE=node1
  DB_NAME=stadvdb_mco2
  DB_USER=mco2_app
  DB_PASSWORD=YOUR_PASSWORD

  NODE1_HOST=<central-host>
  NODE1_PORT=3306
  NODE2_HOST=<node2-host>
  NODE2_PORT=3306
  NODE3_HOST=<node3-host>
  NODE3_PORT=3306
  ```
- Optional per-node overrides: `NODE{1,2,3}_USER`, `NODE{1,2,3}_PASSWORD`, `NODE{1,2,3}_DB`, `NODE{1,2,3}_CONNECT_TIMEOUT`.

---

## 6. Useful Endpoints & Test Commands

- **Web UI**:
  - `/` — Payments table (search, filter, paginate, edit, delete)
  - `/transactions` — Run `READ`/`UPDATE`/`DELETE` by ID and inspect node, start/end timestamps, duration, and before/after row data
  - `/reports` — Revenue report across stores
- **JSON APIs**:
  - `GET /health` — Live online/offline status & row counts for `node1`, `node2`, `node3`
  - `GET /api/transactions` — Recent transaction log + LWW conflict log
  - `GET /api/replication-log?node=node1&only_incomplete=true` — Inspect `replication_log` rows on any node
- **Run all unit tests** (currently **35 passing**):
  ```powershell
  .\app\venv\Scripts\python.exe -m pytest app/tests -v
  ```
