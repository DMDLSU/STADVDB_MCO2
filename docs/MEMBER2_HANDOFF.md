# Member 2 Handoff Guide (STADVDB MCO2)

This document is split into two parts:
- **Part A — Handoff to Member 3 (Reliability & Cloud Deployment — Step 4)**
- **Part B — Handoff to Member 4 (QA & Technical Documentation — Steps 1, 5, 6)**

---

# Part A: Handoff to Member 3 (Reliability & Cloud Deployment)

This section summarizes the concurrency, replication, conflict-resolution, and replication-log components built by **Member 2**, and explains everything **Member 3** needs in order to implement global failure handling, missed insert/update/delete recovery, the four failure/recovery simulations, and cloud deployment.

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
  - `GET /api/config/isolation-level` & `POST /api/config/isolation-level` — Inspect or switch isolation level live
  - `GET /api/tx-events` & `POST /api/tx-events/clear` — Structured Step 3 interleaving events (`TX_START`, `LOCK_ACQUIRED`, `COMMIT`, `ROLLBACK`, `REPLICATE_*`)
- **Run all unit tests** (currently **40 passing**):
  ```powershell
  .\app\venv\Scripts\python.exe -m pytest app/tests -v
  ```

---

# Part B: Handoff to Member 4 (QA & Technical Documentation)

This section provides the exact concurrent transactions, test data, expected outcomes, results tables, algorithms, known limitations, and AI usage log so **Member 4**'s test scripts and `mco2 advdb.docx` Technical Report (Sections 3 and 5) match the implementation.

Related companion docs in `docs/`:
- [justification.md](justification.md) — Sync vs. Async, Master-Slave vs. Multi-Master, and Locking justification
- [isolation_level_experiments.md](isolation_level_experiments.md) — Full isolation-level experiment protocol & run guide
- [data_transparency_write_up.md](data_transparency_write_up.md) — Location, Fragmentation, and Replication transparency write-up

---

## 7. Exact Concurrent Transactions, Test Data & Expected Results

All Step 3 tests are automated in [simulate_concurrency.py](../app/scripts/simulate_concurrency.py). Run 3 repetitions across all 4 isolation levels with:

```bat
app\venv\Scripts\python.exe app\scripts\simulate_concurrency.py --runs 3 --hold-ms 400 --rep-delay-ms 150 --log-file logs\step3_isolation.log
```

### Seed Test Data Used
- **Existing Sakila Row (Cases 1, 2, 3a):** `payment_id = 1` (`store_id = 1`, owned by `node1` and `node2`; absent on `node3`). Automatically restored to its original values in a `finally` block after each run.
- **Disposable Row (Case 3b):** Inserted before the test via `WritePath.execute_insert(customer_name="TEMP_CASE3B", store_id=1, amount=5.55)` and deleted from `node1` + `node2` in a `finally` block after the test.

### Exact Transactions & Expected Results

| Case | Concurrent Transactions Fired | Timing Controls | Expected Result | Post-Run 3-Node Check |
| :--- | :--- | :--- | :--- | :--- |
| **Case 1 (Concurrent Reads)** | 3 threads synchronized via `threading.Barrier`: `R1(node1)`, `R2(node2)`, `R3(node1)` each execute `SELECT payment_id, customer_name, store_id, amount, payment_date FROM store_payments WHERE payment_id = 1` | None (`Barrier` only) | All 3 readers return identical `customer_name`, `store_id`, `amount`, and `payment_date` across all 4 isolation levels. | `node1[1] == node2[1]`, `node3[1] is None`, `COUNT(node1) == COUNT(node2) + COUNT(node3)` |
| **Case 2 (1 Writer + Readers)** | **Writer (`node1`):** `SELECT ... WHERE payment_id = 1 FOR UPDATE` → `UPDATE store_payments SET customer_name = 'CASE2_<ISO>', amount = 77.77 WHERE payment_id = 1` → hold `400ms` → `COMMIT` → replicate to `node2`.<br>**Reader-During (`node1` & `node2`):** read `payment_id = 1` ~120ms after writer starts.<br>**Reader-After (`node1` & `node2`):** read after commit & replication. | `hold_ms = 400` | - **`READ UNCOMMITTED`:** Same-node Reader-During sees uncommitted `CASE2_READ_UNCOMMITTED` (**dirty read = True**).<br>- **`READ COMMITTED` / `REPEATABLE READ`:** Same-node Reader-During sees original value without blocking (**dirty read = False**).<br>- **`SERIALIZABLE`:** Same-node Reader-During **blocks** for ~`hold_ms` waiting on the writer's `FOR UPDATE` lock, then sees `CASE2_SERIALIZABLE`.<br>- **After commit:** Both `node1` and `node2` return `CASE2_<ISO>` (`$77.77`). | `node1[1] == node2[1]`, `node3[1] is None`, `COUNT(node1) == COUNT(node2) + COUNT(node3)` |
| **Case 3a (Concurrent Updates)** | 2 threads synchronized via `Barrier`:<br>- **Writer 1 (`node1`):** `UPDATE payment_id = 1` → `('CONC_FROM_NODE1', 11.11)`<br>- **Writer 2 (`node2`):** `UPDATE payment_id = 1` → `('CONC_FROM_NODE2', 22.22)` | `hold_ms = 400` (+`30ms` on `node2`), `rep_delay_ms = 150` | Both commit locally before replication arrives. On replication, `LastWriterWinsResolver` evaluates `(commit_ts, NODE_PRIORITY)` under `FOR UPDATE`: the older write is skipped (`REPLICATE_SKIPPED: conflict_lww:older_timestamp`) and the newer write wins on both nodes. | `node1[1] == node2[1]` (both hold winning value), `node3[1] is None`, `>= 1` conflict logged |
| **Case 3b (Concurrent Update + Delete)** | 2 threads synchronized via `Barrier` on `TEMP_CASE3B`:<br>- **Writer 1 (`node1`):** `UPDATE temp_pid` → `('CASE3B_UPDATED', 88.88)`<br>- **Writer 2 (`node2`):** `DELETE FROM store_payments WHERE payment_id = temp_pid` | `hold_ms = 400` (+`30ms` on `node1`), `rep_delay_ms = 150` | LWW picks one winner: if `UPDATE` wins, `Replicator` upserts (`INSERT ... ON DUPLICATE KEY UPDATE`) on `node2`; if `DELETE` wins, both delete. No half-deleted or duplicated rows remain. | `node1[temp_pid] == node2[temp_pid]`, `node3[temp_pid] is None`, counts match |

---

## 8. Results Tables (For Technical Report Sections 3 & 5)

### Table 1 — Observed Anomaly & Locking Matrix (MySQL 8+ InnoDB)

| Isolation Level | Dirty Read (Case 2) | Non-Repeatable Read | Phantom Read | Lost Update (Case 3) | Reader Lock Waits / Deadlock Risk |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **READ UNCOMMITTED** | **Observed** | Possible | Possible | Prevented (`FOR UPDATE` + LWW) | None on reads; unsafe |
| **READ COMMITTED** | Prevented (MVCC) | Possible | Possible | Prevented (`FOR UPDATE` + LWW) | None on plain reads |
| **REPEATABLE READ** *(Recommended)* | Prevented (MVCC) | Prevented (MVCC) | Prevented (MVCC + next-key locks) | Prevented (`FOR UPDATE` + LWW) | None on plain reads; row locks on writes |
| **SERIALIZABLE** | Prevented | Prevented | Prevented | Prevented (`FOR UPDATE` + LWW) | **High** — plain `SELECT` blocks behind `FOR UPDATE` (`~hold_ms`); higher deadlock risk |

### Table 2 — Measured Experiment Results (Populate from `--runs 3` Live Run)

> Populate this table by running `simulate_concurrency.py --runs 3 --hold-ms 400 --rep-delay-ms 150 --log-file logs\step3_isolation.log` against the live Proxmox nodes (see [isolation_level_experiments.md](isolation_level_experiments.md)).

| Isolation Level | Case 1 Avg Read (ms) | Case 2 Same-Node Reader During Write (ms) | Case 2 Dirty Read? | Case 3a Converged & Conflicts | Case 3b Converged? | Deadlocks / Lock Waits | 3-Node Consistency (`node1 == node2 ∪ node3`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- | :---: |
| **READ UNCOMMITTED** | `[TBD]` | `[TBD]` | `[Expected: True]` | `[TBD]` | `[TBD]` | `[TBD]` | `[PASS/FAIL]` |
| **READ COMMITTED** | `[TBD]` | `[TBD]` | `[Expected: False]` | `[TBD]` | `[TBD]` | `[TBD]` | `[PASS/FAIL]` |
| **REPEATABLE READ** | `[TBD]` | `[TBD]` | `[Expected: False]` | `[TBD]` | `[TBD]` | `[TBD]` | `[PASS/FAIL]` |
| **SERIALIZABLE** | `[TBD]` | `[TBD]` | `[Expected: False]` | `[TBD]` | `[TBD]` | `[Expected: ~400ms reader wait]` | `[PASS/FAIL]` |

---

## 9. Algorithms for the Technical Report

### Algorithm 1 — Partition Routing (`ShardRouter`)
```text
CONST CENTRAL_NODE = "node1"
CONST STORE_SHARDS = { 1 -> "node2", 2 -> "node3" }

FUNCTION resolve_shard(store_id):
    IF store_id NOT IN STORE_SHARDS THEN RAISE ValueError
    RETURN STORE_SHARDS[store_id]

FUNCTION get_primary_write_node(current_node, store_id):
    targets = [CENTRAL_NODE, resolve_shard(store_id)]
    IF current_node IN targets THEN RETURN current_node
    RETURN CENTRAL_NODE

FUNCTION get_replication_targets(source_node, store_id):
    targets = [CENTRAL_NODE, resolve_shard(store_id)]
    RETURN [n FOR n IN targets IF n != source_node]
```

### Algorithm 2 — Async Commit-First Write Path (`WritePath`)
```text
FUNCTION execute_write(current_node, operation, payment_id, store_id, new_values):
    primary_node = Router.get_primary_write_node(current_node, store_id)
    rep_targets  = Router.get_replication_targets(primary_node, store_id)
    iso_level    = ReplicationHook.get_isolation_level("WRITE")

    BEGIN TRANSACTION ON primary_node WITH ISOLATION LEVEL iso_level
    EMIT TX_START
    TRY:
        IF operation IN ("UPDATE", "DELETE"):
            row = SELECT * FROM store_payments WHERE payment_id = ? FOR UPDATE
            IF row IS NULL THEN ROLLBACK; RAISE LookupError
            EMIT LOCK_ACQUIRED
        APPLY INSERT / UPDATE / DELETE ON primary_node
        COMMIT primary_node
        EMIT COMMIT
    CATCH error:
        ROLLBACK primary_node
        EMIT ROLLBACK
        RAISE error

    change_id = uuid4()
    commit_ts = now_epoch()
    ConflictResolver.record_commit(primary_node, payment_id, commit_ts, primary_node, change_id)

    FOR EACH target IN rep_targets:
        Replicator.apply_to_node(target, ReplicationChange(
            row_key=payment_id, store_id=store_id, operation=operation,
            new_values=new_values, source_node=primary_node,
            change_id=change_id, timestamp=commit_ts
        ), isolation_level=iso_level)
```

### Algorithm 3 — Idempotent Replication & LWW Conflict Resolution (`Replicator`)
```text
FUNCTION apply_to_node(target_node, change, isolation_level, log_id=NULL):
    IF log_id IS NULL:
        log_id = ReplicationLog.create_pending(source_node=change.source_node, target=target_node, ...)
    ELSE:
        ReplicationLog.increment_attempt(change.source_node, log_id)

    IF change.change_id ALREADY IN applied_changes[target_node]:
        ReplicationLog.mark_success(change.source_node, log_id)
        RETURN SKIPPED ("duplicate_change_id")

    BEGIN TRANSACTION ON target_node WITH ISOLATION LEVEL isolation_level
    TRY:
        existing = SELECT * FROM store_payments WHERE payment_id = ? FOR UPDATE
        (should_apply, conflict) = LWWResolver.evaluate(
            target_node, change.row_key, change.timestamp, change.source_node, change.change_id
        )
        // LWW Rule: compare (timestamp, NODE_PRIORITY[source_node]) where node1=3 > node2=2 > node3=1
        IF NOT should_apply:
            ROLLBACK target_node
            ReplicationLog.mark_success(change.source_node, log_id)
            EMIT REPLICATE_SKIPPED (conflict.reason)
            RETURN SKIPPED (conflict.reason)

        IF change.operation == "UPDATE":
            IF existing IS NOT NULL: UPDATE store_payments SET ... WHERE payment_id = ?
            ELSE: INSERT INTO store_payments (...) VALUES (...) ON DUPLICATE KEY UPDATE ...
        ELSE IF change.operation == "DELETE":
            DELETE FROM store_payments WHERE payment_id = ?
        ELSE IF change.operation == "INSERT":
            INSERT INTO store_payments (...) VALUES (...) ON DUPLICATE KEY UPDATE ...

        COMMIT target_node
        RECORD change.change_id AS applied AND LWWResolver.record_commit(target_node, ...)
        ReplicationLog.mark_success(change.source_node, log_id)
        EMIT REPLICATE_OK
        RETURN SUCCESS
    CATCH error:
        ROLLBACK target_node
        ReplicationLog.mark_failed(change.source_node, log_id, error)
        RecoveryHook.on_write_failure(target_node, change.operation, payload, error)
        EMIT REPLICATE_FAILED
        RETURN FAILURE (error)
```

---

## 10. Known Limitations

### Locks
- **No distributed (2PL) lock across nodes:** `SELECT ... FOR UPDATE` locks the row on one node at a time (first on primary, then on target during replication). Two concurrent writers on *different* nodes can both commit locally before replication meets, relying on LWW for convergence rather than blocking globally.
- **Lock-wait / deadlock under `SERIALIZABLE`:** InnoDB converts plain `SELECT`s into shared locks under `SERIALIZABLE`, which can cause readers to block behind writers and increase deadlock probability under heavy contention.
- **No automatic deadlock retry loop:** If MySQL raises a deadlock error (`1213`) on a primary write, the transaction rolls back and surfaces an error to the caller rather than retrying automatically.

### Logs
- **In-memory UI/event logs (`TransactionLogger`, `TxEventLogger`):** The `/transactions` UI history and `/api/tx-events` ring buffer are stored in process memory (bounded to 100 / 500 entries) and reset on app restart unless `TX_LOG_FILE` is configured in `.env`.
- **Per-node `replication_log` requires MySQL `CREATE` privilege (or pre-created table):** `ReplicationLogStore.ensure_table()` auto-creates `replication_log` via `CREATE TABLE IF NOT EXISTS`; if `mco2_app` lacks `CREATE` privileges, an admin must run the DDL once as `root` on all 3 nodes.
- **No automatic log pruning:** Completed (`status = 'success'`) rows in `replication_log` accumulate over time and should be archived/pruned periodically in long-running deployments.

### Conflict Handling
- **In-memory LWW metadata & `applied_changes` cache:** `LastWriterWinsResolver._latest_meta` and `Replicator._applied_changes` are kept in memory per app process rather than persisted in a `version` column on `store_payments`. Across separate app processes (e.g., `server0` vs `server1`) or after a process restart, conflict metadata starts fresh unless backed by a shared/persisted version column.
- **Wall-clock timestamp skew:** LWW compares `time.time()` epoch timestamps generated on the committing app node. If server clocks drift across Proxmox containers without NTP synchronization, an older real-world write with a faster local clock could win.
- **Silent loser policy:** Losing writes are silently skipped and logged to `/api/transactions` (`conflicts`) rather than notifying the original client (since the original client already received a primary commit response in async mode).

---

## 11. AI Usage & Significant Prompts Log (For Presentation Defense)

AI assistance (Antigravity) was used as an interactive coding and documentation partner during Member 2's implementation. Every architectural decision (async commit-first, cross-partition forwarding to Central, schema-preserving idempotency, LWW with node-priority tie-breaker, per-node MySQL `replication_log`, live isolation switcher) was explicitly selected by Member 2, and all generated code was verified with automated unit tests (`40/40` passing via `pytest`).

### Where AI Was Used
1. **Environment & Config Refactoring (`app/config.py`, `app/.env.example`):** Replaced hard-coded hosts/ports with per-node `.env` overrides (`NODE{1,2,3}_HOST`, `NODE{1,2,3}_PORT`, `APP_ENV=custom`).
2. **Core Distributed Components:** Implemented `ShardRouter` extensions (`app/sharding/router.py`), `WritePath` (`app/services/write_path.py`), `Replicator` (`app/services/replicator.py`), `LastWriterWinsResolver` (`app/services/conflict_resolver.py`), and `ReplicationLogStore` (`app/services/replication_log.py`).
3. **Observability & Concurrency Tooling:** Built the `/transactions` UI (`app/templates/transactions.html`, `app/services/tx_logger.py`), `ConfigurableReplicationHook`, `TxEventLogger`, and the multi-threaded concurrency harness (`app/scripts/simulate_concurrency.py`).
4. **Unit Testing & Documentation:** Wrote 40 unit tests across `app/tests/` (which also caught a real LWW timestamping bug where `commit_ts` was recorded after `replication_delay_ms` instead of at primary commit time) and drafted `docs/justification.md`, `docs/isolation_level_experiments.md`, `docs/data_transparency_write_up.md`, and `docs/MEMBER2_HANDOFF.md`.

### Significant Prompts Used
1. *"First fix this: Still hard-coded: The actual per-node hosts and ports (CLOUD_NODES and LOCAL_NODES) are hard-coded in app/config.py:17-27, and there are no per-node env overrides."*
2. *"Next can you build a simple UI that shows which node ran a transaction, its start and end, and the data seen before and after."*
3. *"Next you will be coding four pieces: a router, a write path, a replication step, and a log. First is to focus in coding the partition router... Both the write path and the replicator call it, so write it once and reuse it."*
4. *"Next is to create the Write path (the transaction function)... Request arrives at Node 2 or 3: open a local transaction, lock the row, apply the change, then trigger replication to central... Request arrives at central... decide when to commit relative to replication (sync vs. async)... handles rollback if any step fails."* -> Selected **Async commit-first** and **cross-partition forwarding to Central (`node1`)**.
5. *"Next is to create the replication step... runs inside a transaction on the target, with the same locking rule as the source... returns success or failure without crashing... needs idempotency."* -> Selected **schema-preserving `change_id` + `timestamp` idempotency** and **immediate structured result return**.
6. *"Next, is to create the Conflict handling... runs on the target node during replication... define what happens to the loser."* -> Selected **Last-Writer-Wins (LWW) with `node1 > node2 > node3` tie-breaker** and **silently skip loser + log conflict**.
7. *"Next is to create a Replication log... Write the entry before the replication attempt as pending, then update it to success or failed."* -> Selected **per-node MySQL `replication_log` on `source_node`** and **routing `INSERT` through `WritePath` + `Replicator`**.
8. *"Next, I want to create Supporting pieces: a config for the isolation level... short, consistent logging of each transaction's start, lock acquired, commit and replication result."*
9. *"Next, I want to Simulate the 3 concurrency cases... Build the concurrent-run harness first... Case 1, Case 2, Case 3... After each run, query all 3 nodes and confirm they agree."*
10. *"Write justification.md, isolation_level_experiments.md, data_transparency_write_up.md, and separate Member 3 and Member 4 handoffs in MEMBER2_HANDOFF.md."*
