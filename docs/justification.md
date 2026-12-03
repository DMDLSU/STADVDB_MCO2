# Architecture & Design Justification (STADVDB MCO2)

This document justifies the three core distributed-database design decisions implemented in the `store_payments` web application: **Asynchronous Replication**, **Multi-Master Topology**, and **Pessimistic Row-Level Locking (`SELECT ... FOR UPDATE`) with Configurable Isolation Levels**.

---

## 1. Synchronous vs. Asynchronous Replication

### Decision: **Asynchronous (Commit-First) Replication**
In [write_path.py](../app/services/write_path.py), every `INSERT`, `UPDATE`, and `DELETE` commits its transaction on the primary node **first**, and then triggers replication to the peer node via [replicator.py](../app/services/replicator.py). Every replication attempt is persisted in `source_node`'s `replication_log` table ([replication_log.py](../app/services/replication_log.py)) as `pending` before execution and updated to `success` or `failed` afterward.

### Comparison

| Dimension | Synchronous Replication (e.g., 2PC) | Asynchronous Replication (Chosen) |
| :--- | :--- | :--- |
| **Availability during node failure** | **Low** — if either Central (`node1`) or a partition (`node2`/`node3`) is down, writes block or abort. | **High** — surviving nodes continue accepting local writes and queue failed replications in `replication_log`. |
| **Write latency** | Higher — client waits for distributed lock acquisition and commit across both nodes. | Lower — primary commits locally before peer replication completes. |
| **Consistency model** | Strong consistency (immediate). | Eventual consistency (converges immediately when peer is online, or upon recovery replay when peer returns). |
| **Failure / recovery support** | Cannot demonstrate missed-transaction recovery because writes cannot commit while a peer is offline. | Directly supports all four MCO2 Step 4 failure/recovery scenarios (central down, partition down, mid-flight failure, and post-outage catch-up). |

### Why Asynchronous Fits MCO2
1. **Fault tolerance & availability (CAP trade-off):** In a 3-node distributed setup where individual nodes are intentionally shut down to test failure and recovery (Step 4), synchronous replication would cause all writes to fail whenever a peer is unreachable. Commit-first async replication keeps the local partition (or Central) available.
2. **Clean recovery contract:** Because every failed or interrupted replication is durably recorded in `source_node`'s `replication_log` (`status IN ('pending', 'failed')`), Member 3's recovery job can deterministically replay missed `INSERT`, `UPDATE`, and `DELETE` transactions in chronological order once the failed node returns.
3. **Safe retries via idempotency:** Replays and retries are protected by `change_id` deduplication, `version_ts` checks, and idempotent SQL (`ON DUPLICATE KEY UPDATE`, absolute `UPDATE`, safe `DELETE`), ensuring repeated delivery never corrupts state.

---

## 2. Master-Slave vs. Multi-Master Replication

### Decision: **Multi-Master (Active-Active between Central and Owning Partition)**
Both **Central (`node1`)** and the **partition nodes (`node2` for Store 1, `node3` for Store 2)** can accept and commit writes directly, using [router.py](../app/sharding/router.py) as the single source of truth:
- A write for Store 1 arriving at `node2` commits locally on `node2` and replicates to `node1`.
- A write for Store 2 arriving at `node3` commits locally on `node3` and replicates to `node1`.
- A write arriving at `node1` commits on `node1` and replicates to `node2` or `node3` based on `store_id`.
- A cross-partition write (e.g., Store 2 arriving at `node2`) forwards its primary write to `node1` and replicates to `node3`.

### Comparison

| Dimension | Master-Slave (Single-Leader) | Multi-Master (Chosen) |
| :--- | :--- | :--- |
| **Single point of failure for writes** | **Yes** — if `node1` (master) goes down, `node2` and `node3` become read-only and cannot accept writes. | **No** — if `node1` goes down, `node2` still serves Store 1 writes and `node3` still serves Store 2 writes. |
| **Write locality** | Partition nodes must forward every write over the network to `node1`. | Partition nodes commit writes for their own store locally first. |
| **Primary key generation** | Simple (only master generates IDs). | Solved cleanly with staggered InnoDB auto-increment (`auto_increment_increment = 3`, offsets `1`, `2`, `3` starting at `16051`, `16052`, `16053`). |
| **Write-write conflicts** | Impossible (single writer). | Possible during concurrent writes or network partitions; requires explicit conflict resolution. |

### Why Multi-Master Fits MCO2
1. **No single write bottleneck or SPOF:** MCO2 explicitly requires that partition nodes remain operational for their fragments even when the Central node (`node1`) is offline, and that Central remains operational when a partition node is offline. Master-Slave cannot satisfy both directions of failure.
2. **Collision-free IDs:** Staggered `AUTO_INCREMENT` guarantees that concurrent `INSERT`s on `node1`, `node2`, and `node3` never generate colliding `payment_id` keys.
3. **Deterministic conflict resolution:** To handle concurrent multi-master writes to the same `payment_id`, [conflict_resolver.py](../app/services/conflict_resolver.py) implements **Last-Writer-Wins (LWW)** ordered by `(timestamp, NODE_PRIORITY[source_node])` with `node1 (3) > node2 (2) > node3 (1)`. When two writes meet on a target node during replication, the losing write is silently skipped and logged as a `ConflictEvent`, ensuring deterministic convergence across nodes.

---

## 3. Locking Choice & Isolation Level Strategy

### Decision: **Pessimistic Row-Level Locking (`SELECT ... FOR UPDATE`) + Configurable Isolation Level**
Inside explicit non-autocommit InnoDB transactions (`autocommit = False`), both `WritePath` (on the primary node) and `Replicator` (on the target node) acquire an exclusive row lock via:

```sql
SELECT payment_id, customer_name, store_id, amount, payment_date
FROM store_payments
WHERE payment_id = %s
FOR UPDATE
```

before executing any `UPDATE` or `DELETE` (and before evaluating LWW conflict resolution on the target node).

### Comparison of Locking Strategies

| Strategy | Pros | Cons | Verdict |
| :--- | :--- | :--- | :--- |
| **Table-Level Locking** (`LOCK TABLES`) | Trivial to implement. | Blocks all unrelated rows and stores; destroys concurrency on a 16,044-row table. | Rejected |
| **Pure Optimistic Locking** (no locks; check version on `UPDATE`) | No lock contention during reads. | Requires altering Member 1's `store_payments` schema to add a version column, and pushes retry complexity onto clients under hot-row contention. | Rejected |
| **Pessimistic Row-Level Locking** (`SELECT ... FOR UPDATE` on InnoDB PK) | Locks **only the single row** (`payment_id` primary key index); serializes concurrent writers on that row; prevents lost updates and dirty overwrites; requires zero schema changes. | Brief wait when two transactions target the exact same `payment_id` (acceptable and expected for consistency). | **Chosen** |

### Why Row-Level `FOR UPDATE` + Configurable Isolation Fits MCO2
1. **Prevents lost updates on the same node:** Locking the row with `FOR UPDATE` before reading its `before_data` and applying `UPDATE`/`DELETE` ensures two concurrent writers on the same node cannot read stale values and overwrite each other.
2. **Serializes conflict checks on the target node:** Running `SELECT ... FOR UPDATE` on the target node inside `Replicator.apply_to_node` guarantees that local writes and incoming replicated writes for the same `payment_id` execute atomically and evaluate LWW in a strict serial order.
3. **High concurrency across different rows:** Because `payment_id` is the InnoDB `PRIMARY KEY`, `FOR UPDATE` acquires a single-record index lock rather than locking the table, allowing concurrent reads and writes to other `payment_id`s to proceed in parallel.
4. **Experiment-ready isolation levels:** [config.py](../app/config.py) and `ConfigurableReplicationHook` ([hooks.py](../app/services/hooks.py)) allow switching between `READ UNCOMMITTED`, `READ COMMITTED`, `REPEATABLE READ` (default), and `SERIALIZABLE` via `.env` or live via `/transactions` and `/api/config/isolation-level`. This directly supports Step 3's three concurrency cases (concurrent reads, mixed read/writes, concurrent writes), with **`REPEATABLE READ` + row-level `FOR UPDATE`** offering the best default balance of MVCC non-blocking reads and serialized row-level writes.
