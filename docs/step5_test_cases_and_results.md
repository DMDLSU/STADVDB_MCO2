# Step 5 Evaluation — Test Cases, Scripts & Logged Results (STADVDB MCO2)

This document provides the formal test case specifications, automated Python test scripts (for the Technical Report Appendix), execution instructions, and logged 3-run evaluation results required by **Steps 3, 4, and 5** of `mco2 advdb.docx`.

---

## 1. Traceability Matrix (`mco2 advdb.docx` -> Test Cases & Scripts)

| Test ID | MCO2 Specification Requirement | Subcases Covered | Standalone Test Script (Appendix) | Log Output File |
| :--- | :--- | :--- | :--- | :--- |
| **TC-S3-01** | **Step 3, Case #1:** *"Concurrent transactions in two or more nodes are reading the same data item."* | **1A:** Store 1 item read concurrently on `node1`, `node2`, `node3`<br>**1B:** Store 2 item read concurrently on `node1`, `node3`, `node2` | `app/scripts/step5/test_step3_case1_concurrent_reads.py` | `logs/step5/step3_case1_concurrent_reads.log` |
| **TC-S3-02** | **Step 3, Case #2:** *"At least one transaction in the three nodes is writing (update / delete) and the other concurrent transactions are reading the same data item."* (+ Isolation Level Evaluation) | **2A:** `UPDATE` on `node1` + concurrent readers on `node1` & `node2`<br>**2B:** `DELETE` on `node2` + concurrent readers on `node2` & `node1`<br>*(Tested across all 4 MySQL isolation levels)* | `app/scripts/step5/test_step3_case2_mixed_read_write.py` | `logs/step5/step3_case2_mixed_read_write.log` |
| **TC-S3-03** | **Step 3, Case #3:** *"Concurrent transactions in two or more nodes are writing (update / delete) the same data item."* | **3A:** Concurrent `UPDATE` + `UPDATE` (`node1` & `node2`)<br>**3B:** Concurrent `UPDATE` + `DELETE` (`node1` & `node3`)<br>**3C:** Concurrent `DELETE` + `DELETE` (`node1` & `node2`) | `app/scripts/step5/test_step3_case3_concurrent_writes.py` | `logs/step5/step3_case3_concurrent_writes.log` |
| **TC-S4-01** | **Step 4, Case #1:** *"When attempting to replicate the transaction from Node 2 or Node 3 to the central node, the transaction fails in writing (insert / update) to the central node."* | `node1` offline while concurrent `INSERT` + `UPDATE` execute on **both** `node2` (Store 1) and `node3` (Store 2) alongside live `READ` & `/reports` requests | `app/scripts/step5/test_step4_case1_central_replication_failure.py` | `logs/step5/step4_case1_central_replication_failure.log` |
| **TC-S4-02** | **Step 4, Case #2:** *"The central node eventually recovers from failure (i.e., comes back online) and missed certain write (insert / update) transactions."* | `node1` comes back online, replays 4 missed `INSERT` & `UPDATE` logs from `node2` and `node3` concurrently with live reads, plus idempotent second pass | `app/scripts/step5/test_step4_case2_central_recovery.py` | `logs/step5/step4_case2_central_recovery.log` |
| **TC-S4-03** | **Step 4, Case #3:** *"When attempting to replicate the transaction from central node to either Node 2 or Node 3, the transaction fails in writing (insert / update) to Node 2 or Node 3."* | **3A:** Central -> `node2` fails during concurrent Store 1 `INSERT` + `UPDATE` + failover `READ`<br>**3B:** Central -> `node3` fails during concurrent Store 2 `INSERT` + `UPDATE` + failover `READ` | `app/scripts/step5/test_step4_case3_partition_replication_failure.py` | `logs/step5/step4_case3_partition_replication_failure.log` |
| **TC-S4-04** | **Step 4, Case #4:** *"Node 2 or Node 3 is eventually recovers from failure (i.e., comes back online) and missed certain write (insert / update) transactions."* | **4A:** `node2` recovers missed Store 1 `INSERT` + `UPDATE` from `node1`<br>**4B:** `node3` recovers missed Store 2 `INSERT` + `UPDATE` from `node1` (+ idempotency check) | `app/scripts/step5/test_step4_case4_partition_recovery.py` | `logs/step5/step4_case4_partition_recovery.log` |
| **MASTER** | **Step 5 — Evaluation:** *"Write a test script for each of the test cases described in Steps 3 and 4. Execute each of your test cases at least 3 times and log the results."* | Executes all 7 test cases `>= 3` times each and outputs Markdown + JSON summaries | `app/scripts/step5/run_all_step5_tests.py`<br>`app/tests/test_step5_evaluation.py` | `logs/step5/step5_full_evaluation.log`<br>`logs/step5/step5_summary.json` |

---

## 2. Test Architecture & Global Consistency Invariants

### 2.1 Distributed Database Topology Under Test
- **`node1` (Central Node):** Full `store_payments` dataset (`store_id IN (1, 2)`).
- **`node2` (Store 1 Partition):** Horizontal fragment `store_id = 1`.
- **`node3` (Store 2 Partition):** Horizontal fragment `store_id = 2`.
- **Disjoint & Complete Reconstruction Rule:** `node2` and `node3` hold zero overlapping rows, and `node1 = node2 ∪ node3`.
- **Collision-Free Distributed Primary Keys:** Staggered `AUTO_INCREMENT` (`increment = 3`, offsets `16051`, `16052`, `16053`) prevents primary-key collisions during concurrent or offline multi-master `INSERT` operations.

### 2.2 Dual-Mode Execution Engine (`cluster_env.py`)
Every Step 5 script runs identically against two interchangeable backends:
1. **`--mode live` (Deployed Proxmox MySQL 8+ Cluster):** Uses `NodeConnectionManager(NODE_CONFIGS)` configured via `app/.env` (`APP_ENV=local` forwarded ports `61261–61263`, `APP_ENV=cloud` container IPs `10.20.201.6–8:3306`, or `APP_ENV=custom`).
2. **`--mode simulated` (Thread-Safe 3-Node InnoDB Simulation Engine):** Uses `SimulatedInnoDBClusterManager`, which models per-`(node, payment_id)` exclusive (`FOR UPDATE`) and shared (`SERIALIZABLE`) row locks via `threading.Condition`, per-session MVCC snapshots (`REPEATABLE READ`), read-committed visibility (`READ COMMITTED`), dirty-write visibility (`READ UNCOMMITTED`), staggered auto-increment IDs, and per-node `replication_log` tables.
3. **`--mode auto` (Default):** Automatically connects to the live 3-node MySQL cluster when `app/.env` is configured and reachable, or falls back cleanly to `simulated`.

### 2.3 Post-Condition 3-Node Consistency Invariant
After **every** test case and repetition (and after `finally`-block seed restoration), the test harness queries `node1`, `node2`, and `node3` directly and asserts:
1. **Replica Agreement:** `node1[payment_id] == owning_shard[payment_id]` (exact match on `payment_id`, `customer_name`, `store_id`, `amount`, and `payment_date`).
2. **Fragment Disjointness:** `non_owning_shard[payment_id] is None` (no Store 1 rows leak onto `node3` and no Store 2 rows leak onto `node2`).
3. **Global Row-Count Conservation:** `COUNT(node1) == COUNT(node2) + COUNT(node3)`.

---

## 3. Detailed Test Case Specifications

### TC-S3-01 — Step 3, Case #1: Concurrent Multi-Node Reads
- **Script:** `app/scripts/step5/test_step3_case1_concurrent_reads.py`
- **Objective:** Verify that concurrent read transactions executing simultaneously across two or more nodes return identical, consistent data items and preserve location/fragmentation transparency without read-read lock contention.
- **Preconditions:** All 3 nodes online; seed rows `payment_id = 1` (`store_id = 1`, `MARY SMITH`, `$2.99`) on `node1` + `node2`, and `payment_id = 4` (`store_id = 2`, `PATRICIA JOHNSON`, `$5.99`) on `node1` + `node3`.
- **Test Steps:**
  1. **Subcase 1A (Store 1):** Synchronize 3 threads via `threading.Barrier(3)` calling `PaymentService.get_payment_by_id(1)` simultaneously on `node1` (local Central hit), `node2` (local Store 1 shard hit), and `node3` (transparent cross-partition fallback to `node1`).
  2. **Subcase 1B (Store 2):** Synchronize 3 threads via `threading.Barrier(3)` calling `PaymentService.get_payment_by_id(4)` simultaneously on `node1`, `node3` (local Store 2 shard hit), and `node2` (transparent cross-partition fallback to `node1`).
  3. Repeat across all 4 isolation levels for 3 runs (`12` total pairs = `24` barrier-synchronized multi-node read bursts).
- **Expected Result:** All 3 concurrent readers return identical row dictionaries (`all_readers_identical = True`), zero lock waits occur across all isolation levels, and the 3-node consistency check passes.

---

### TC-S3-02 — Step 3, Case #2: Concurrent Writer (`UPDATE` / `DELETE`) + Readers & Isolation Level Evaluation
- **Script:** `app/scripts/step5/test_step3_case2_mixed_read_write.py`
- **Objective:** Verify consistency when one node executes a write (`UPDATE` or `DELETE`) while concurrent transactions on the same node and peer nodes read the same data item, and empirically compare all four SQL isolation levels (`READ UNCOMMITTED`, `READ COMMITTED`, `REPEATABLE READ`, `SERIALIZABLE`).
- **Preconditions:** All 3 nodes online; seed row `payment_id = 1` (`store_id = 1`) for Subcase 2A; temporary Store 1 row inserted via `WritePath.execute_insert` on `node1` + `node2` for Subcase 2B.
- **Test Steps:**
  1. **Subcase 2A (`UPDATE` on `node1` + Concurrent Readers on `node1` & `node2`):**
     - Writer opens transaction on `node1`, acquires `SELECT ... FOR UPDATE` on `payment_id = 1`, executes `UPDATE` (`customer_name = 'S3C2_UPD_<ISO>'`, `amount = 77.77`), holds transaction open for `hold_ms = 250ms`, commits, and replicates to `node2`.
     - Concurrent readers execute `SELECT` on `node1` (same node) and `node2` (peer shard) `~70ms` into the open write window, followed by post-commit reads on both nodes.
  2. **Subcase 2B (`DELETE` on `node2` + Concurrent Readers on `node2` & `node1`):**
     - Writer opens transaction on `node2` (owning partition), acquires `FOR UPDATE` on `temp_pid`, executes `DELETE`, holds `250ms`, commits locally on `node2`, and replicates `DELETE` to `node1` while concurrent readers on `node2` and `node1` read *during* and *after* commit.
  3. Restore `payment_id = 1` and clean up `temp_pid`; repeat across all 4 isolation levels for 3 runs.
- **Expected Result:**
  - `READ UNCOMMITTED`: Same-node reader observes uncommitted `UPDATE` (`dirty_read = True`) and uncommitted `DELETE` (`dirty_delete = True`).
  - `READ COMMITTED` & `REPEATABLE READ`: Same-node reader returns the pre-write committed snapshot immediately (`< 1ms`, `dirty_read = False`, `reader_blocked = False`).
  - `SERIALIZABLE`: Same-node reader blocks behind the writer's `FOR UPDATE` lock (`~179ms`) until commit, then reads the committed value (`dirty_read = False`, `reader_blocked = True`).
  - Post-commit: `node1` and `node2` converge to identical state (`$77.77` in 2A; `None` in 2B) with `COUNT(node1) == COUNT(node2) + COUNT(node3)`.

---

### TC-S3-03 — Step 3, Case #3: Concurrent Multi-Node Writes (`UPDATE` / `DELETE`)
- **Script:** `app/scripts/step5/test_step3_case3_concurrent_writes.py`
- **Objective:** Verify that concurrent write transactions (`UPDATE`/`UPDATE`, `UPDATE`/`DELETE`, and `DELETE`/`DELETE`) targeting the same `payment_id` on two different nodes serialize safely at the row level and converge deterministically across all 3 nodes via Last-Writer-Wins (LWW).
- **Preconditions:** All 3 nodes online; `hold_ms = 125ms`, `rep_delay_ms = 110ms` configured to force both nodes to commit locally before peer replication arrives.
- **Test Steps:**
  1. **Subcase 3A (`UPDATE` + `UPDATE` on Store 1 `payment_id = 1` across `node1` & `node2`):** Barrier-synchronized threads update `payment_id = 1` simultaneously (`$11.11` on `node1` vs `$22.22` on `node2`). Both commit locally and replicate to each other.
  2. **Subcase 3B (`UPDATE` + `DELETE` on Store 2 `temp_pid` across `node1` & `node3`):** Insert disposable Store 2 row (`node1` + `node3`), then simultaneously run `UPDATE` (`$88.88`) on `node1` and `DELETE` on `node3`.
  3. **Subcase 3C (`DELETE` + `DELETE` on Store 1 `temp_pid` across `node1` & `node2`):** Insert disposable Store 1 row (`node1` + `node2`), then simultaneously execute `DELETE` on `node1` and `node2`.
- **Expected Result:**
  - In **3A**, `LastWriterWinsResolver` evaluates `(commit_ts, NODE_PRIORITY)` (`node1 > node2 > node3`) under `SELECT ... FOR UPDATE`, skips the older timestamp (`REPLICATE_SKIPPED: conflict_lww:older_timestamp`), logs a `ConflictEvent`, and converges `node1` and `node2` to the exact same winning value.
  - In **3B**, if `UPDATE` has the newer commit timestamp, `Replicator` upserts (`INSERT ... ON DUPLICATE KEY UPDATE`) the row back onto `node3` so both `node1` and `node3` retain the updated row; if `DELETE` wins, both delete it. Zero half-deleted divergence occurs.
  - In **3C**, the row is cleanly absent on all 3 nodes without error.

---

### TC-S4-01 — Step 4, Case #1: Replication Failure from Node 2 / Node 3 to Central Node (`node1`)
- **Script:** `app/scripts/step5/test_step4_case1_central_replication_failure.py`
- **Objective:** Verify that when Central (`node1`) fails while concurrent `INSERT` and `UPDATE` transactions execute on `node2` and `node3`, local writes commit without crashing, failed replications are durably queued in `node2` and `node3` `replication_log` tables, and end users remain shielded for both reads and multi-shard reports.
- **Preconditions:** `node1` marked offline via `RecoveryService.simulate_node_offline("node1")`; `node2` and `node3` online.
- **Test Steps:**
  1. Launch 6 barrier-synchronized concurrent threads:
     - `INSERT` (Store 1, `$31.25`) on `node2`
     - `UPDATE` (`payment_id = 1`, `$41.50`) on `node2`
     - `INSERT` (Store 2, `$52.75`) on `node3`
     - `UPDATE` (`payment_id = 4`, `$63.90`) on `node3`
     - Cross-partition `READ` (`payment_id = 4`) via `node2`
     - Full-store `get_revenue_report()` via `node2`
  2. Inspect `node2` and `node3` `replication_log` tables and direct row state across all 3 nodes.
  3. Clean up temporary state in `finally` and repeat 3 times.
- **Expected Result:** All 4 primary writes succeed locally on `node2` and `node3` with `failed_nodes = ['node1']`; `node2` and `node3` each record `2` `status = 'failed'` entries targeting `node1`; `node1` lacks all 4 writes (`central_missed_all_4 = True`); concurrent read and revenue report requests succeed transparently (`report_fallback_sources = ['node2', 'node3']`).

---

### TC-S4-02 — Step 4, Case #2: Central Node (`node1`) Recovery & Missed Write Catch-Up
- **Script:** `app/scripts/step5/test_step4_case2_central_recovery.py`
- **Objective:** Verify that when Central (`node1`) comes back online after missing `INSERT` and `UPDATE` transactions from `node2` and `node3`, `RecoveryService` replays all missed entries in chronological `(version_ts, log_id)` order concurrently with live traffic and restores 3-node consistency idempotently.
- **Preconditions:** `node1` offline with 4 missed transactions (`INSERT` + `UPDATE` on `node2`, `INSERT` + `UPDATE` on `node3`) queued as `status = 'failed'`.
- **Test Steps:**
  1. Bring `node1` online via `simulate_node_online("node1", auto_recover=False)`.
  2. Synchronize 3 threads via `Barrier`: `RecoveryService.recover_node("node1")` running concurrently alongside live `get_payment_by_id` reads on `node2` and `node3`.
  3. Execute a second `recover_node("node1")` pass immediately to verify replay idempotency.
  4. Verify `replication_log` statuses and 3-node consistency across all 4 affected rows; repeat 3 times.
- **Expected Result:** `replayed_ok = 4`, `replayed_failed = 0`, `remaining_incomplete_logs = 0` on both `node2` and `node3`; second recovery pass finds `0` entries; `node1` matches `node2` and `node3` on both inserted rows and both updated rows (`COUNT(node1) == COUNT(node2) + COUNT(node3)`).

---

### TC-S4-03 — Step 4, Case #3: Replication Failure from Central Node (`node1`) to Partition (`node2` / `node3`)
- **Script:** `app/scripts/step5/test_step4_case3_partition_replication_failure.py`
- **Objective:** Verify that when either Store 1 (`node2`) or Store 2 (`node3`) fails while concurrent `INSERT` and `UPDATE` transactions execute on Central (`node1`), primary writes commit on `node1`, failed replications are durably logged on `node1`, and users connected to the downed shard are shielded via read failover to `node1`.
- **Preconditions:** Tested sequentially for both `partition_node = 'node2'` (Subcase 3A) and `partition_node = 'node3'` (Subcase 3B) in every run.
- **Test Steps:**
  1. Mark `partition_node` offline.
  2. Launch 3 barrier-synchronized threads: Store `INSERT` (`$48.25`) on `node1`, Store `UPDATE` (`$79.99`) on `node1`, and `get_payment_by_id()` submitted to the downed `partition_node`'s `PaymentService`.
  3. Verify `node1` `replication_log` entries and confirm the offline shard missed both writes; clean up and repeat for both `node2` and `node3` across 3 runs.
- **Expected Result:** Both `INSERT` and `UPDATE` commit on `node1` (`failed_nodes = [partition_node]`), `node1` records `2` `status = 'failed'` entries targeting `partition_node`, the offline shard does not yet hold the new/updated data, and read failover through `node1` succeeds without user-visible errors.

---

### TC-S4-04 — Step 4, Case #4: Partition Node (`node2` / `node3`) Recovery & Missed Write Catch-Up
- **Script:** `app/scripts/step5/test_step4_case4_partition_recovery.py`
- **Objective:** Verify that when `node2` or `node3` recovers and comes back online after missing `INSERT` and `UPDATE` writes committed on `node1`, `RecoveryService` replays `node1`'s `replication_log` entries chronologically alongside concurrent reads and restores full 3-node consistency.
- **Preconditions:** Tested for both `node2` (Subcase 4A) and `node3` (Subcase 4B) in every run, with 2 missed writes (`INSERT` + `UPDATE`) queued on `node1` per shard.
- **Test Steps:**
  1. Bring `partition_node` back online and run `RecoveryService.recover_node(partition_node)` concurrently via `Barrier(2)` with live reads on `node1`.
  2. Execute a second `recover_node(partition_node)` pass to confirm idempotency (`found_entries = 0`).
  3. Assert `0` incomplete entries remain on `node1` and verify 3-node row and count equality; repeat 3 times.
- **Expected Result:** For both `node2` and `node3` across all 3 runs: `replayed_ok = 2`, `replayed_failed = 0`, `remaining_incomplete_logs = 0`, `idempotent_second_pass_found = 0`, and `COUNT(node1) == COUNT(node2) + COUNT(node3)`.

---

## 4. Logged Live Proxmox Evaluation Results (3+ Executions per Test Case)

All 7 test cases were executed **3 times each** in **`mode=live`** against the deployed 3-node Proxmox MySQL 8+ cluster (`103.231.240.136:61261–61263`, `16,044` Sakila rows: `node1 = 16,044`, `node2 = 8,054`, `node3 = 7,990`). Every iteration (`48/48`) **PASSED**, and post-suite verification confirmed clean seed counts restored (`{'node1': 16044, 'node2': 8054, 'node3': 7990}`) and `0` incomplete `replication_log` rows remaining across all 3 nodes. Full raw transcripts are stored in `logs/step5/step5_full_evaluation.log` and `logs/step5/step5_summary.json`.

### 4.1 Master Step 5 Live Evaluation Summary (`mode=live`)

| Test ID | MCO2 Step & Case | Repetitions | Subcases / Iterations Passed | Post-Run 3-Node Invariant (`16,044 = 8,054 + 7,990`) | Verdict |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **TC-S3-01** | Step 3 Case #1 — Concurrent Multi-Node Reads | 3x (x 4 levels) | `12 / 12` (24 subcases) | `node1 == node2 ∪ node3` | **PASS** |
| **TC-S3-02** | Step 3 Case #2 — Writer (`UPDATE`/`DELETE`) + Readers | 3x (x 4 levels) | `12 / 12` (24 subcases) | `node1 == node2 ∪ node3` | **PASS** |
| **TC-S3-03** | Step 3 Case #3 — Concurrent Multi-Node Writes (`UPDATE`/`DELETE`) | 3x (x 4 levels) | `12 / 12` (36 subcases) | `node1 == node2 ∪ node3` | **PASS** |
| **TC-S4-01** | Step 4 Case #1 — Peer (`node2`/`node3`) -> Central (`node1`) Fail | 3x | `3 / 3` | Cleanly isolated & verified | **PASS** |
| **TC-S4-02** | Step 4 Case #2 — Central (`node1`) Recovery & Catch-Up | 3x | `3 / 3` | `node1 == node2 ∪ node3` | **PASS** |
| **TC-S4-03** | Step 4 Case #3 — Central (`node1`) -> Partition (`node2`/`node3`) Fail | 3x | `3 / 3` (6 subcases) | Cleanly isolated & verified | **PASS** |
| **TC-S4-04** | Step 4 Case #4 — Partition (`node2`/`node3`) Recovery & Catch-Up | 3x | `3 / 3` (6 subcases) | `node1 == node2 ∪ node3` | **PASS** |

---

### 4.2 Step 3 Live Proxmox Isolation Level Comparison Matrix (Averaged Across 3 Runs)

*(Measured over live WAN connections to `103.231.240.136:61261–61263`; TC-S3-01 includes full cross-shard connection checkout + fallback, while TC-S3-02 pre-opens reader sessions to measure pure single-`SELECT` latency under `hold_ms = 600ms`)*

| Isolation Level | TC-S3-01 Avg 3-Node Read (ms) | TC-S3-02 Same-Node `SELECT` During Write (ms) | Dirty Read Observed? (2A) | Dirty Delete Observed? (2B) | Reader Blocked Behind Writer? | TC-S3-03A LWW Conflicts (3 Runs) | 3-Node Consistency (`16,044` rows) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **`READ UNCOMMITTED`** | `620.67 ms` | `39.77 ms` | **Yes (`True`, 3/3)** | **Yes (`True`, 3/3)** | No (`False`) | `3` (1/run) | **PASS** |
| **`READ COMMITTED`** | `578.02 ms` | `35.07 ms` | No (`False`, 0/3) | No (`False`, 0/3) | No (`False`) | `3` (1/run) | **PASS** |
| **`REPEATABLE READ`** *(Selected)* | `583.75 ms` | **`36.38 ms`** | No (`False`, 0/3) | No (`False`, 0/3) | No (`False`) | `3` (1/run) | **PASS** |
| **`SERIALIZABLE`** | `583.30 ms` | **`482.18 ms`** | No (`False`, 0/3) | No (`False`, 0/3) | **Yes (`True`, 3/3)** | `3` (1/run) | **PASS** |

#### Justification of Optimal Isolation Level (`REPEATABLE READ`) from Live Proxmox Data
1. **`READ UNCOMMITTED` violates consistency:** In all 3 live Proxmox runs of **TC-S3-02**, same-node readers read the uncommitted `S3C2_UPD_READ_UNCOMMITTED` string (`39.77 ms`) and uncommitted `DELETE`s before the writer committed. Any rollback would expose invalid payment records to users.
2. **`SERIALIZABLE` degrades read latency by `13.3x` under write contention:** Because MySQL 8+ InnoDB converts plain `SELECT`s into `LOCK IN SHARE MODE`, same-node readers in **TC-S3-02** blocked behind the writer's `FOR UPDATE` X-lock for **`482.18 ms`** (versus **`36.38 ms`** under `REPEATABLE READ`), slashing concurrent read/write throughput and increasing deadlock/lock-wait risk.
3. **`REPEATABLE READ` achieves full consistency with zero reader lock waits:** Both `READ COMMITTED` (`35.07 ms`) and `REPEATABLE READ` (`36.38 ms`) serve non-blocking MVCC snapshots at full wire speed, while `REPEATABLE READ` additionally prevents non-repeatable and phantom reads across multi-query transactions (such as `/reports` aggregations). Paired with row-level `SELECT ... FOR UPDATE` on writes and LWW conflict resolution across nodes, **`REPEATABLE READ`** is the optimal default.

---

### 4.3 Step 4 Live Proxmox Global Failure & Recovery Run-by-Run Results

| Test ID | Run #1 | Run #2 | Run #3 | Key Verified Behavior on Live Proxmox |
| :--- | :--- | :--- | :--- | :--- |
| **TC-S4-01**<br>*(Peer -> Central Fail)* | **PASS** (`n2=2, n3=2` failed logs; report fallback `['node2','node3']`) | **PASS** (`n2=2, n3=2` failed logs; report fallback `['node2','node3']`) | **PASS** (`n2=2, n3=2` failed logs; report fallback `['node2','node3']`) | `node2` & `node3` commit staggered-ID `INSERT`s (`16157`, `16155`, etc.) & `UPDATE`s locally; `node1` misses all 4; users shielded via dual-shard merge. |
| **TC-S4-02**<br>*(Central Recovery)* | **PASS** (`replayed_ok=4` in `5700.31ms`; `0` remaining; idemp=`0`) | **PASS** (`replayed_ok=4` in `5563.87ms`; `0` remaining; idemp=`0`) | **PASS** (`replayed_ok=4` in `5505.77ms`; `0` remaining; idemp=`0`) | `node1` replays all 4 missed `INSERT` & `UPDATE` logs from `node2` & `node3` chronologically (`16046 == 8055 + 7991` pre-cleanup). |
| **TC-S4-03**<br>*(Central -> Shard Fail)* | **PASS** (`node2`: 2 queued; `node3`: 2 queued; read failover=`True`) | **PASS** (`node2`: 2 queued; `node3`: 2 queued; read failover=`True`) | **PASS** (`node2`: 2 queued; `node3`: 2 queued; read failover=`True`) | `node1` commits primary `INSERT`+`UPDATE`, queues `failed` logs in MySQL `replication_log`, and serves failover reads. |
| **TC-S4-04**<br>*(Shard Recovery)* | **PASS** (`node2`: `2` ok in `2930.17ms`; `node3`: `2` ok in `2956.33ms`) | **PASS** (`node2`: `2` ok in `2861.67ms`; `node3`: `2` ok in `3021.66ms`) | **PASS** (`node2`: `2` ok in `3831.65ms`; `node3`: `2` ok in `3065.90ms`) | Both `node2` and `node3` replay missed `node1` `INSERT` & `UPDATE` logs cleanly (`0` remaining) and converge with `node1`. |

---

### 4.4 Sample Live Proxmox Interleaving Traces (Excerpted from `logs/step5/`)

**TC-S3-03 (Run 3 `READ COMMITTED` vs `REPEATABLE READ` — Both LWW Branches Verified Live on Proxmox):**
```text
# Subcase 3B (Run 3, READ COMMITTED) — DELETE on node3 commits newer than UPDATE on node1 -> converges to DELETED:
2026-12-05 21:14:30.436 | node3 | tx=T0184 | op=DELETE | row=16141 | iso=READ COMMITTED  | TX_START
2026-12-05 21:14:30.442 | node1 | tx=T0185 | op=UPDATE | row=16141 | iso=READ COMMITTED  | TX_START
2026-12-05 21:14:30.515 | node1 | tx=T0185 | op=UPDATE | row=16141 | iso=READ COMMITTED  | LOCK_ACQUIRED
2026-12-05 21:14:30.523 | node3 | tx=T0184 | op=DELETE | row=16141 | iso=READ COMMITTED  | LOCK_ACQUIRED
2026-12-05 21:14:30.810 | node3 | tx=T0184 | op=DELETE | row=16141 | iso=READ COMMITTED  | COMMIT
2026-12-05 21:14:30.822 | node1 | tx=T0185 | op=UPDATE | row=16141 | iso=READ COMMITTED  | COMMIT
2026-12-05 21:14:32.043 | node3 | tx=T0185 | op=UPDATE | row=16141 | iso=READ COMMITTED  | REPLICATE_SKIPPED (reason=conflict_lww:older_timestamp)
2026-12-05 21:14:32.109 | node1 | tx=T0184 | op=DELETE | row=16141 | iso=READ COMMITTED  | REPLICATE_OK (from=node3)

# Subcase 3B (Run 3, REPEATABLE READ) — UPDATE on node1 commits newer than DELETE on node3 -> upserts & converges to UPDATED_SURVIVED:
2026-12-05 21:14:49.028 | node3 | tx=T0192 | op=DELETE | row=16147 | iso=REPEATABLE READ | TX_START
2026-12-05 21:14:49.029 | node1 | tx=T0193 | op=UPDATE | row=16147 | iso=REPEATABLE READ | TX_START
2026-12-05 21:14:49.404 | node3 | tx=T0192 | op=DELETE | row=16147 | iso=REPEATABLE READ | COMMIT
2026-12-05 21:14:49.419 | node1 | tx=T0193 | op=UPDATE | row=16147 | iso=REPEATABLE READ | COMMIT
2026-12-05 21:14:50.715 | node3 | tx=T0193 | op=UPDATE | row=16147 | iso=REPEATABLE READ | REPLICATE_OK (from=node1)
2026-12-05 21:14:50.923 | node1 | tx=T0192 | op=DELETE | row=16147 | iso=REPEATABLE READ | REPLICATE_SKIPPED (reason=conflict_lww:older_timestamp)
```

**TC-S4-02 (Run 1 — Central `node1` Outage, Staggered-ID `INSERT`s on `node2` & `node3`, and Chronological Recovery Replay):**
```text
2026-12-05 21:16:01.648 | node1 | tx=T0220 | op=RECOVERY | row=-     | iso=REPEATABLE READ | NODE_SIMULATED_OFFLINE (reason=Step 4 Case 2 run 1 central outage)
2026-12-05 21:16:02.011 | node3 | tx=T0221 | op=UPDATE   | row=4     | iso=REPEATABLE READ | COMMIT
2026-12-05 21:16:02.023 | node2 | tx=T0222 | op=UPDATE   | row=1     | iso=REPEATABLE READ | COMMIT
2026-12-05 21:16:02.046 | node2 | tx=T0223 | op=INSERT   | row=16166 | iso=REPEATABLE READ | COMMIT
2026-12-05 21:16:02.056 | node3 | tx=T0224 | op=INSERT   | row=16164 | iso=REPEATABLE READ | COMMIT
2026-12-05 21:16:03.103 | node1 | tx=T0222 | op=UPDATE   | row=1     | iso=REPEATABLE READ | REPLICATE_FAILED (error=Node node1 is simulated offline...)
2026-12-05 21:16:03.141 | node1 | tx=T0221 | op=UPDATE   | row=4     | iso=REPEATABLE READ | REPLICATE_FAILED (error=Node node1 is simulated offline...)
2026-12-05 21:16:03.173 | node1 | tx=T0223 | op=INSERT   | row=16166 | iso=REPEATABLE READ | REPLICATE_FAILED (error=Node node1 is simulated offline...)
2026-12-05 21:16:03.237 | node1 | tx=T0224 | op=INSERT   | row=16164 | iso=REPEATABLE READ | REPLICATE_FAILED (error=Node node1 is simulated offline...)
2026-12-05 21:16:03.914 | node1 | tx=T0225 | op=RECOVERY | row=-     | iso=REPEATABLE READ | NODE_SIMULATED_ONLINE (was_offline=True)
2026-12-05 21:16:04.740 | node1 | tx=T0226 | op=RECOVERY | row=-     | iso=REPEATABLE READ | RECOVERY_START (trigger=step4_case2_r1;peers=node2,node3)
2026-12-05 21:16:06.384 | node1 | tx=T0226 | op=UPDATE   | row=1     | iso=REPEATABLE READ | REPLICATE_OK (from=node2)
2026-12-05 21:16:07.559 | node1 | tx=T0226 | op=UPDATE   | row=4     | iso=REPEATABLE READ | REPLICATE_OK (from=node3)
2026-12-05 21:16:08.738 | node1 | tx=T0226 | op=INSERT   | row=16164 | iso=REPEATABLE READ | REPLICATE_OK (from=node3)
2026-12-05 21:16:09.846 | node1 | tx=T0226 | op=INSERT   | row=16166 | iso=REPEATABLE READ | REPLICATE_OK (from=node2)
2026-12-05 21:16:09.988 | node1 | tx=T0226 | op=RECOVERY | row=-     | iso=REPEATABLE READ | RECOVERY_COMPLETE (found=4;ok=4;skipped=0;failed=0;stopped_early=False)
2026-12-05 21:16:10.354 | node1 | tx=T0227 | op=RECOVERY | row=-     | iso=REPEATABLE READ | RECOVERY_START (trigger=idempotency_check;peers=node2,node3)
2026-12-05 21:16:11.007 | node1 | tx=T0227 | op=RECOVERY | row=-     | iso=REPEATABLE READ | RECOVERY_COMPLETE (found=0;ok=0;skipped=0;failed=0;stopped_early=False)
```

---

## 5. How to Run the Test Suite & Technical Report Appendix Checklist

### Run All 7 Test Cases (3+ Repetitions Each)
From the repository root (`STADVDB_MCO2`):

```powershell
# Auto-detects live MySQL (.env) or runs against the local 3-node InnoDB simulation
python app/scripts/step5/run_all_step5_tests.py --runs 3

# Force live execution against the 3 Proxmox MySQL nodes (requires app/.env)
python app/scripts/step5/run_all_step5_tests.py --runs 3 --mode live

# Force local 3-node simulated InnoDB execution
python app/scripts/step5/run_all_step5_tests.py --runs 3 --mode simulated
```

### Run Any Individual Test Script Directly
```powershell
python app/scripts/step5/test_step3_case1_concurrent_reads.py --runs 3
python app/scripts/step5/test_step3_case2_mixed_read_write.py --runs 3 --isolation all
python app/scripts/step5/test_step3_case3_concurrent_writes.py --runs 3
python app/scripts/step5/test_step4_case1_central_replication_failure.py --runs 3
python app/scripts/step5/test_step4_case2_central_recovery.py --runs 3
python app/scripts/step5/test_step4_case3_partition_replication_failure.py --runs 3
python app/scripts/step5/test_step4_case4_partition_recovery.py --runs 3
```

### Run via `pytest`
```powershell
pytest app/tests/test_step5_evaluation.py -v
```

### Files to Include in the Technical Report Appendix (Step 5 Note #2)
Include the following files from `app/scripts/step5/` in the Appendix of your Technical Report:
1. `app/scripts/step5/run_all_step5_tests.py` *(Master 3x runner & summary generator)*
2. `app/scripts/step5/test_step3_case1_concurrent_reads.py` *(Step 3 Case #1)*
3. `app/scripts/step5/test_step3_case2_mixed_read_write.py` *(Step 3 Case #2 & Isolation Matrix)*
4. `app/scripts/step5/test_step3_case3_concurrent_writes.py` *(Step 3 Case #3)*
5. `app/scripts/step5/test_step4_case1_central_replication_failure.py` *(Step 4 Case #1)*
6. `app/scripts/step5/test_step4_case2_central_recovery.py` *(Step 4 Case #2)*
7. `app/scripts/step5/test_step4_case3_partition_replication_failure.py` *(Step 4 Case #3)*
8. `app/scripts/step5/test_step4_case4_partition_recovery.py` *(Step 4 Case #4)*
9. `app/scripts/step5/cluster_env.py` *(Shared dual-mode cluster test engine)*
