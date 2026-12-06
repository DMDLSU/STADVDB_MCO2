# Isolation Level Experiments (Step 3 — STADVDB MCO2)

This document defines the concurrency experiment protocol across all four MySQL 8+ InnoDB isolation levels (`READ UNCOMMITTED`, `READ COMMITTED`, `REPEATABLE READ`, and `SERIALIZABLE`), summarizes the anomaly and locking behavior of our architecture, provides the results recording tables, justifies the optimal isolation level, and gives step-by-step instructions to run the experiments yourself.

---

## 1. Experiment Setup

All four isolation levels are tested using the exact same workload via [simulate_concurrency.py](../app/scripts/simulate_concurrency.py), which uses `ThreadPoolExecutor` + `threading.Barrier` to fire simultaneous operations across `node1`, `node2`, and `node3`:

| Parameter | Default Value | Purpose |
| :--- | :--- | :--- |
| Target row | `payment_id = 1` (`store_id = 1`, owned by `node1` & `node2`) | Real Sakila row; automatically restored after every run. |
| `--hold-ms` | `400 ms` | Writer holds its primary transaction open after `UPDATE`/`DELETE` and before `COMMIT` to force overlaps. |
| `--rep-delay-ms` | `150 ms` | Delay between primary `COMMIT` and peer replication to force cross-node write collisions in Case 3. |
| `--runs` | `3` (recommended for final report) | Repeats all cases per isolation level for repeatable timing averages. |

### The 3 Concurrency Cases Tested per Isolation Level
1. **Case 1 — Concurrent Reads:** 3 threads read the same `payment_id` simultaneously across `node1` and its owning partition (`node2`). Verifies all readers see the exact same row values.
2. **Case 2 — Mixed Read/Write (1 Writer + Readers Before/After Commit):**
   - Writer updates `payment_id` on `node1` and holds the transaction open for `hold_ms` before committing.
   - Reader A reads `payment_id` on `node1` (same node) *during* the open transaction window.
   - Reader B reads `payment_id` on `node2` (peer shard) *during* the open transaction window.
   - Reader C & D read `node1` and `node2` *after* commit and replication.
3. **Case 3 — Concurrent Writes (`3a`: Update + Update, `3b`: Update + Delete):**
   - **3a:** Simultaneous `UPDATE`s to the same `payment_id` from `node1` and `node2`.
   - **3b:** Simultaneous `UPDATE` on `node1` and `DELETE` on `node2` against a disposable test row.
   - Verifies LWW conflict resolution converges identically across all nodes with nothing lost or duplicated.
4. **Post-Run 3-Node Consistency Check (after every case):**
   - Queries `node1`, `node2`, and `node3` directly and asserts:
     - `node1[payment_id] == owning_shard[payment_id]`
     - `other_shard[payment_id] is None`
     - `COUNT(node1) == COUNT(node2) + COUNT(node3)`

---

## 2. Anomaly & Locking Behavior by Isolation Level (InnoDB + `FOR UPDATE` + LWW)

| Isolation Level | Dirty Read (Case 2) | Non-Repeatable Read | Phantom Read | Lost Update (Case 3) | Reader Lock Waits / Deadlock Risk |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **READ UNCOMMITTED** | **Observed** (same-node reader sees uncommitted `CASE2_READ_UNCOMMITTED` before commit) | Possible | Possible | Prevented (`FOR UPDATE` + LWW) | None on reads; lowest safety |
| **READ COMMITTED** | Prevented (MVCC reads latest committed version) | Possible across two `SELECT`s in one tx | Possible | Prevented (`FOR UPDATE` + LWW) | None on plain reads; row locks on writes |
| **REPEATABLE READ** | Prevented (MVCC consistent snapshot) | Prevented (MVCC snapshot) | Prevented (InnoDB MVCC + next-key locks) | Prevented (`FOR UPDATE` + LWW) | None on plain reads; row locks on writes |
| **SERIALIZABLE** | Prevented | Prevented | Prevented | Prevented (`FOR UPDATE` + LWW) | **High** — InnoDB implicitly converts plain `SELECT` into `LOCK IN SHARE MODE`; Case 2 same-node reader **blocks for ~`hold_ms`** waiting for the writer's `FOR UPDATE` lock to commit, and mixed read/write workloads have higher deadlock risk |

---

## 3. Measured Live Proxmox Results (`mode=live`, 3 Repetitions)

> [!NOTE]
> Measured against the live 3-node Proxmox MySQL 8+ cluster (`103.231.240.136:61261–61263`, `16,044` Sakila rows: `node1 = 16,044`, `node2 = 8,054`, `node3 = 7,990`) across 3 repetitions per isolation level (`logs/step5/step5_full_evaluation.log`).

| Isolation Level | Case 1 Avg Read (ms) | Case 2 Same-Node `SELECT` During Write (ms) | Case 2 Dirty Read Observed? | Case 3a Converged & LWW Conflicts | Case 3b Converged? | Deadlocks / Lock Waits Observed | 3-Node Check (`node1 == node2 ∪ node3`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- | :---: |
| **READ UNCOMMITTED** | `620.67 ms` | `39.77 ms` | **`True` (3/3 runs)** | `Yes (3 conflicts / 3 runs)` | `Yes (3/3)` | `None on reads` | **PASS (`16,044 = 8,054 + 7,990`)** |
| **READ COMMITTED** | `578.02 ms` | `35.07 ms` | `False` (0/3 runs) | `Yes (3 conflicts / 3 runs)` | `Yes (3/3)` | `None on plain reads` | **PASS (`16,044 = 8,054 + 7,990`)** |
| **REPEATABLE READ** | `583.75 ms` | **`36.38 ms`** | `False` (0/3 runs) | `Yes (3 conflicts / 3 runs)` | `Yes (3/3)` | `None on plain reads` | **PASS (`16,044 = 8,054 + 7,990`)** |
| **SERIALIZABLE** | `583.30 ms` | **`482.18 ms`** | `False` (0/3 runs) | `Yes (3 conflicts / 3 runs)` | `Yes (3/3)` | **Reader blocked `~446ms` behind writer `FOR UPDATE` (3/3 runs)** | **PASS (`16,044 = 8,054 + 7,990`)** |

---

## 4. Recommended Isolation Level & Justification

### Selected Optimal Level: **`REPEATABLE READ`** (with Row-Level `SELECT ... FOR UPDATE` + LWW)

1. **Why not `READ UNCOMMITTED`?**
   - Fails consistency in **Case 2**: a reader on the same node reads uncommitted data (`saw_dirty_read = True`). If the writer later rolls back, the reader has acted on phantom/invalid payment data.
2. **Why not `READ COMMITTED`?**
   - Prevents dirty reads, but still allows **non-repeatable reads** and **phantom reads** within multi-statement read transactions (such as revenue reports in `/reports` that aggregate `COUNT`, `SUM`, and `AVG` alongside paginated payment queries).
3. **Why not `SERIALIZABLE`?**
   - In InnoDB, `SERIALIZABLE` converts every plain `SELECT` into a shared locking read (`LOCK IN SHARE MODE`). In **Case 2**, the same-node reader cannot read the old MVCC snapshot and instead **blocks for the entire duration of the writer's transaction (`~hold_ms`)**, cutting read throughput dramatically and increasing lock-wait timeouts and deadlocks under concurrent read/write traffic.
4. **Why `REPEATABLE READ` wins:**
   - **Full read consistency without blocking readers:** InnoDB's MVCC gives every read transaction a consistent point-in-time snapshot, preventing dirty reads, non-repeatable reads, and phantom reads while keeping Case 1 and Case 2 read latency low (readers never block behind writers).
   - **Safe concurrent writes:** Combined with `WritePath`'s `SELECT ... FOR UPDATE` row locks on the `payment_id` primary key and `LastWriterWinsResolver` across nodes, **Case 3a** and **Case 3b** prevent lost updates and converge identically across `node1`, `node2`, and `node3`.

---

## 5. How to Run the Experiments Yourself

### Prerequisites
1. Make sure all three Proxmox MySQL nodes (`node1`, `node2`, `node3`) are online and reachable from your machine (connect to your campus/lab VPN if required).
2. Verify `app/.env` has the correct `DB_PASSWORD` and node hosts/ports (`APP_ENV=local` for Proxmox forwarded ports, `APP_ENV=cloud` on the Proxmox containers, or `APP_ENV=custom` with `NODE{1,2,3}_HOST` / `NODE{1,2,3}_PORT`).

---

### Method A: Automated CLI Harness (Recommended for Step 3 & Step 5 Report)

Open **Command Prompt (`cmd.exe`)** in `C:\dev\STADVDB_MCO2`:

1. **Run all 3 cases across all 4 isolation levels (1 run each, quick check):**
   ```bat
   app\venv\Scripts\python.exe app\scripts\simulate_concurrency.py
   ```
2. **Run 3 repetitions across all 4 levels and save the full interleaving log to a file (ideal for Member 4's report):**
   ```bat
   app\venv\Scripts\python.exe app\scripts\simulate_concurrency.py --runs 3 --hold-ms 400 --rep-delay-ms 150 --log-file logs\step3_isolation.log
   ```
3. **Run a single isolation level or single case (e.g., Case 2 under `READ UNCOMMITTED` vs `SERIALIZABLE`):**
   ```bat
   app\venv\Scripts\python.exe app\scripts\simulate_concurrency.py --case 2 --isolation "READ UNCOMMITTED" --hold-ms 500
   app\venv\Scripts\python.exe app\scripts\simulate_concurrency.py --case 2 --isolation "SERIALIZABLE" --hold-ms 500
   ```

What to inspect in the output:
- **`During (same node)` & `dirty_read=...`** in Case 2:
  - Under `READ UNCOMMITTED`: reader returns quickly (`< hold_ms`) and sees `CASE2_READ_UNCOMMITTED` (`dirty_read=True`).
  - Under `READ COMMITTED` & `REPEATABLE READ`: reader returns quickly (`< hold_ms`) and sees the **original** `customer_name` (`dirty_read=False`).
  - Under `SERIALIZABLE`: reader **waits** (`elapsed_ms >= hold_ms - 120ms`) until the writer commits, then sees `CASE2_SERIALIZABLE`.
- **`3-Node Check`** after every case: confirms `OK (central == node2 U node3)` and exact row counts.
- **`Interleaving events`**: copy these timestamped `TX_START` / `LOCK_ACQUIRED` / `COMMIT` / `REPLICATE_*` lines directly into your report.

---

### Method B: Interactive Experimentation via the Web UI & API

1. Start the FastAPI app from `app/`:
   ```bat
   cd C:\dev\STADVDB_MCO2\app
   venv\Scripts\activate.bat
   uvicorn main:app --reload --port 8000
   ```
2. Open **`http://127.0.0.1:8000/transactions`**:
   - Use the **Isolation Level** dropdown at the top-right to switch between `READ UNCOMMITTED`, `READ COMMITTED`, `REPEATABLE READ`, and `SERIALIZABLE` live (no restart needed).
   - Run `READ`, `UPDATE`, and `DELETE` transactions by Payment ID and inspect:
     - Coordinator node & target DB nodes executed
     - Start/end timestamps & duration
     - **Data Before** vs **Data After** snapshots
     - **Interleaving Event Log** panel at the bottom of the page
3. Or switch isolation levels and inspect logs via API:
   ```bat
   curl -X POST http://127.0.0.1:8000/api/config/isolation-level -H "Content-Type: application/json" -d "{\"isolation_level\": \"SERIALIZABLE\"}"
   curl http://127.0.0.1:8000/api/tx-events
   curl http://127.0.0.1:8000/api/transactions
   curl http://127.0.0.1:8000/api/replication-log
   ```
