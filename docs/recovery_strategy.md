# Global Failure & Recovery Strategy (STADVDB MCO2 — Step 4)

This document defines the fault-tolerance, availability, and recovery architecture implemented by **Member 3** on top of the three-node distributed MySQL system (`node1` Central, `node2` Store 1 Fragment, `node3` Store 2 Fragment).

---

## 1. How Users Are Shielded from Node Failure (Continued Availability)

Every payment row in `store_payments` is stored on **two independent nodes**:
- `node1` (Central) holds all 16,044 rows.
- `node2` holds the Store 1 partition (`store_id = 1`, 8,054 rows).
- `node3` holds the Store 2 partition (`store_id = 2`, 7,990 rows).

Because every row has a live replica on another node, the application shields users from any single-node outage for **both reads and writes**:

### A. Transparent Read Failover
- Managed by `ShardRouter.get_read_groups()` and `PaymentService` (`search_payments`, `get_payment_by_id`, `get_revenue_report`).
- **If `node1` (Central) fails:** Queries automatically fall back to querying `node2` and `node3` and merging their results transparently. Users can still search, paginate, view, and generate revenue reports across all rows.
- **If `node2` or `node3` fails:** Queries transparently fall back to `node1`.

### B. Transparent Write Availability (Commit-First Replication + Primary-Write Failover)
- Managed by `WritePath` (`primary_failover=True`) and `Replicator`:
  1. **Replication Peer Failure:** `WritePath` commits the transaction on the primary node first (`SELECT ... FOR UPDATE` -> `INSERT`/`UPDATE`/`DELETE` -> `COMMIT`), then triggers async replication to the peer. If the peer is offline, `Replicator` catches the connection failure gracefully—the user's write remains committed (`status = PARTIAL`) rather than failing.
  2. **Primary Node Failure (Automatic Failover):** If the preferred primary node is unreachable *before* a transaction starts (e.g., `node1` DB is down when a user submits an edit on `node1`, or a cross-partition Store 2 write is submitted on `node2`), `WritePath` emits `TX_FAILOVER`, transparently redirects the primary transaction to the surviving peer replica (`node2` or `node3`), commits there, and logs a failed replication entry targeting the downed node.
  3. **Collision-Free IDs During Outages:** Because all three MySQL nodes use staggered auto-increment (`auto_increment_increment = 3`, offsets `1`, `2`, `3`), `INSERT` transactions committed on `node2` or `node3` during a `node1` outage generate globally unique `payment_id` values that never collide upon recovery.

---

## 2. How the Data Replication Strategy Supports Failure Recovery

The replication subsystem (`ReplicationLogStore` + `Replicator` + `LastWriterWinsResolver`) provides three guarantees that make crash recovery durable, automatic, and conflict-safe:

1. **Durable Source-Side `replication_log` Table:**
   - Before every replication attempt, `ReplicationLogStore.create_pending()` writes a persistent MySQL row into `replication_log` **on `source_node`** (the surviving node that committed the primary write).
   - Each log entry stores `change_id` (UUID), `source_node`, `target_node`, `row_key` (`payment_id`), `store_id`, `operation` (`INSERT`/`UPDATE`/`DELETE`), `new_values` (JSON snapshot), `version_ts` (epoch commit timestamp), `status` (`pending` -> `success` | `failed`), `attempt_count`, and `last_error`.
   - If `target_node` is offline, the entry is marked `failed`. If the app crashes mid-flight, the entry remains `pending`. Both statuses are recovered automatically.
2. **Idempotent Replay Execution:**
   - `Replicator.apply_to_node()` tracks applied `change_id`s and uses idempotent SQL (`INSERT ... ON DUPLICATE KEY UPDATE`, absolute `UPDATE`, and safe `DELETE`). Replaying an already-applied entry or running recovery twice leaves the database unchanged.
3. **Deterministic Conflict Resolution (LWW):**
   - If divergent concurrent writes occurred during a partition or outage, `LastWriterWinsResolver` evaluates `(version_ts, NODE_PRIORITY)` (`node1 > node2 > node3`) under a `SELECT ... FOR UPDATE` row lock on the target node. Stale replays are skipped cleanly (`REPLICATE_SKIPPED`) and recorded in the conflict log without overwriting newer commits.

---

## 3. What Happens During a Recovery Operation

Recovery is coordinated by `RecoveryService` (`app/services/recovery_service.py`), which supports **both** automatic detection via a background health-check poller (default interval: `5s`, pauseable in the UI for step-by-step demonstrations) and manual on-demand recovery (`/recovery` UI or `POST /api/recovery/recover/{node_id}`).

```mermaid
flowchart TD
    A["Node Comes Back Online<br/>(Poller detects recovery OR Manual trigger)"] --> B["Acquire per-node recovery lock<br/>& verify SELECT 1 health"]
    B --> C{"Which node recovered?"}
    C -- "node1 (Central)" --> D["Scan node2 & node3 replication_log<br/>WHERE target_node = 'node1'<br/>AND status IN ('pending', 'failed')"]
    C -- "node2 or node3 (Partition)" --> E["Scan node1 replication_log<br/>WHERE target_node = recovered_node<br/>AND status IN ('pending', 'failed')"]
    D --> F["Merge & sort entries chronologically<br/>ORDER BY version_ts ASC, log_id ASC"]
    E --> F
    F --> G["For each missed entry:<br/>Replicator.apply_to_node(target, change, log_id)"]
    G --> H["1. Increment attempt_count, set status='pending'<br/>2. Lock row (SELECT ... FOR UPDATE) on target<br/>3. Check idempotency (change_id) & LWW (version_ts)<br/>4. Apply INSERT / UPDATE / DELETE & COMMIT"]
    H --> I{"Replay succeeded?"}
    I -- "Yes (applied or LWW/dup skipped)" --> J["Mark source replication_log status='success'"]
    I -- "No (node dropped again)" --> K["Mark status='failed', stop early safely<br/>(remaining entries stay queued for next pass)"]
    J --> L["Emit RECOVERY_COMPLETE & verify<br/>COUNT(node1) == COUNT(node2) + COUNT(node3)"]
```

### Step-by-Step Recovery Lifecycle
1. **Health Verification & Locking:** `RecoveryService.recover_node(recovered_node)` acquires a per-node lock (preventing overlapping recovery runs) and verifies the node is online (`SELECT 1`).
2. **Peer Log Discovery:**
   - If **`node1`** recovered → queries `node2` and `node3` for `target_node = 'node1'`.
   - If **`node2`** recovered → queries `node1` for `target_node = 'node2'`.
   - If **`node3`** recovered → queries `node1` for `target_node = 'node3'`.
3. **Chronological Ordering:** All incomplete entries (`status IN ('pending', 'failed')`) are merged and sorted by `(version_ts ASC, log_id ASC)`.
4. **Transactional Replay:** Each entry is converted with `Replicator.change_from_log_entry(entry)` and applied via `Replicator.apply_to_node(..., log_id=entry["log_id"])`:
   - Increments `attempt_count` and sets `status = 'pending'` on `source_node`.
   - Acquires a row lock (`SELECT ... FOR UPDATE`) on `recovered_node`, runs idempotency and LWW checks, executes the SQL write, commits, and updates `replication_log.status = 'success'`.
   - If `recovered_node` crashes again mid-recovery, the failed entry is marked `failed`, recovery stops early (`stopped_early = True`), and remaining entries stay safely queued for the next pass.
5. **Audit & Consistency Check:** Emits `RECOVERY_START` / `RECOVERY_COMPLETE` events to `/api/tx-events`, records a `RecoveryReplayResult` in the `/recovery` dashboard history, and verifies `COUNT(node1) == COUNT(node2) + COUNT(node3)`.

---

## 4. Mapping to Step 4 Simulation Cases

| Step 4 Case | Simulated Operations | Expected System Behavior | Verification |
| :--- | :--- | :--- | :--- |
| **Case #1:** Peer → Central replication fails | Mark `node1` offline. Concurrently run `INSERT` (Store 1) on `node2`, `UPDATE` (Store 2) on `node3`, and `READ` via `node2`. | Primary writes commit on `node2` and `node3`; reads remain available; replication to `node1` fails gracefully and logs `status='failed'` on `node2` & `node3`. | `node2` and `node3` each hold a `failed` entry targeting `node1`; `node1` does not yet have the changes. |
| **Case #2:** Central recovers missed writes | Bring `node1` back online and trigger recovery concurrently with live reads. | `RecoveryService` scans `node2` & `node3`, replays missed `INSERT` and `UPDATE` chronologically onto `node1`, and marks entries `success`. | `node1` matches `node2` & `node3`; `COUNT(node1) == COUNT(node2) + COUNT(node3)`; `0` incomplete entries remain. |
| **Case #3:** Central → Partition replication fails | Mark `node2` (or `node3`) offline. Concurrently run `INSERT` and `UPDATE` for that store on `node1`, plus `READ` via `node1`. | Primary writes commit on `node1`; reads stay available; replication to the offline shard fails gracefully and logs `status='failed'` on `node1`. | `node1` holds 2 `failed` entries targeting the offline shard; the shard missed both writes. |
| **Case #4:** Partition recovers missed writes | Bring `node2` (or `node3`) back online and trigger recovery concurrently with live reads. | `RecoveryService` scans `node1`, replays missed `INSERT` and `UPDATE` chronologically onto the shard, and marks entries `success`. | Recovered shard matches `node1`; `COUNT(node1) == COUNT(node2) + COUNT(node3)`; `0` incomplete entries remain. |

### Running the Automated Step 4 Simulation Script

```powershell
# Run 3 repetitions of all 4 Step 4 cases against the configured cluster
.\app\venv\Scripts\python.exe app\scripts\simulate_recovery.py --runs 3 --log-file logs\step4_recovery.log

# Also test Cases 3 & 4 targeting node3
.\app\venv\Scripts\python.exe app\scripts\simulate_recovery.py --case 3-4 --partition-node node3 --runs 3
```

---

## 5. Recovery Endpoints & Web UI

- **Web UI:** `GET /recovery` — Live Recovery & Failure Simulation Dashboard (cluster health, 3-node consistency banner, Pause/Resume Auto-Recovery toggle, per-node Simulate Failure / Bring Online / Recover Now buttons, Incomplete Replication Queue table, Recovery History, and Recent Failures).
- **JSON APIs:**
  - `GET /api/recovery/status` — Cluster health, consistency, simulated-offline nodes, pending queue, and recovery history.
  - `POST /api/recovery/simulate-offline` — `{"node_id": "node1", "reason": "..."}`
  - `POST /api/recovery/simulate-online` — `{"node_id": "node1", "auto_recover": true}`
  - `POST /api/recovery/recover/{node_id}` — Trigger manual recovery replay for a node.
  - `POST /api/recovery/recover-all` — Trigger manual recovery replay for all online nodes.
  - `POST /api/recovery/auto-recovery` — `{"enabled": true|false}`
  - `POST /api/recovery/poll` — Run an immediate health-check poll cycle.

---

## 6. Proxmox Deployment Checklist (`server0`, `server1`, `server2`)

Live Node URLs:
- **Node 1 (Central):** `http://103.231.240.136:10262/` (`/health`, `/recovery`)
- **Node 2 (Store 1):** `http://103.231.240.136:10263/` (`/health`, `/recovery`)
- **Node 3 (Store 2):** `http://103.231.240.136:10264/` (`/health`, `/recovery`)

On each container (`server0`, `server1`, `server2`):
1. Pull or copy the updated `app/` directory into `/opt/mco2-app/`.
2. Confirm `/opt/mco2-app/.env` has `APP_ENV=cloud`, the node's `CURRENT_NODE` (`node1`, `node2`, or `node3`), `DB_PASSWORD`, and optional recovery settings:
   ```env
   RECOVERY_AUTO_ENABLED=true
   RECOVERY_POLL_INTERVAL_SECONDS=5
   ```
3. Ensure `mco2_app` has `CREATE` privilege on `stadvdb_mco2` (already granted via `GRANT ALL PRIVILEGES ON stadvdb_mco2.* TO 'mco2_app'@'%'`) so `replication_log` auto-creates on each node.
4. Restart the service and verify:
   ```bash
   systemctl restart mco2-app
   systemctl status mco2-app --no-pager
   ```
5. Verify `/health` and `/recovery` on all 3 URLs (`:10262`, `:10263`, `:10264`).
