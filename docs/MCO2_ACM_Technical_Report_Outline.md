# MCO2: Transaction Management Technical Report

Cubarrubias, Dion Mel¹, Dimalanta, Lance Jervy², Dural, Jandeil³, and Rebudiao, Daniel Christianr⁴  
College of Computer Studies, De La Salle University Manila  
¹<dion_cubarrubias@dlsu.edu.ph>, ²<lance_dimalanta@dlsu.edu.p>, ³<deil_dural@dlsu.edu.ph>, ⁴<daniel_rebudiao@dlsu.edu.ph>

## ABSTRACT

This set of guidelines for formatting your research paper has been adapted from the formatting guidelines for ACM SIG Proceedings. The **Abstract** should consist of 150 to 250 words in a single paragraph that provides the reader with a summary of your research/project and what you intend to do. It gives a brief description of the motivation for your research/project, the problem you intend to cover, the purpose and method for conducting your study, and your results and findings.

## Keywords

Give three to four keywords relevant to your research/project, e.g., Data Warehouse, ETL, OLAP, Query Processing, Query Optimization.

## 1. Introduction

Conference proceedings and journal publications usually ask authors to follow a set of guidelines to make the paper appear of high quality. Some of our courses require students to adapt these guidelines to prepare them for publishing their work. Thus, it is mandatory that you ensure your research / technical paper look exactly like this document. The easiest way to do this is to simply download a copy of this document and type-over the contents with your own material. Do not change any formatting or introduce your own style.

## 2. Basic Elements

Most publications contain a number of basic elements, such as the Title, Authors List, Abstract, Figures/Tables/Listings, and References. Use the given format in writing for Title, Authors List and Abstract. Do not change or introduce your own format.

### 2.1 Figures, Tables and Listings

Place tables, figures and code listings as close to the text where they are referenced as possible. If necessary, a table, figure or code listing may extend across both columns to a maximum width of 17.78 cm (7”).

Figures, tables and listings should have captions. The captions are in Times New Roman 9-point bold. They should be numbered (e.g., “Table 1” or “Figure 2” or “Listing 1”). Note that the word for Table and Figure are spelled out.

Figures are used to refer to diagrams, pictures and charts. A figure’s caption should be centered beneath the image or picture, as illustrated in Figure 1.

Tables are used to refer to columnar data such as test results. A table’s caption should be centered above the table body as shown in Table 1.

Listings are used to refer to algorithms or pseudocodes, code snippets, text excerpts, and text output from executing a code. A listing’s caption is placed left-justified above the listing as shown in Listing 1.

Further note that we refer to figures, tables and listings as “Figure x”, “Table x”, and “Listing x”, where x begins from 1. Avoid using prepositions like “above” and “below”.

**Figure 1. Main interface of Pizzeria [10]**

**Table 1. Table captions should be placed above the table**

| Survey Item | Rating 1 | Rating 2 | Rating 3 | Rating 4 |
| :---: | :---: | :---: | :---: | :---: |
| Item #1 | N (%) | N (%) | N (%) | N (%) |
| Item #2 | N (%) | N (%) | N (%) | N (%) |

**Listing 1. Story excerpt from Picture Books 1 [7]**

```text
The evening was warm. Rizzy the rabbit was in the dining room.
She played near a lamp.
```

### 2.2 Footnotes, References and Citations

Footnotes should be Times New Roman 9-point, and justified to the full width of the column.

Citations in ACM publications follow the numbered format, e.g., “Forman [4] reported that …”, “In the study of Bowman, Debray and Peterson [1], …”, “Ding, and Marchionini [3] used …”, “… as described in [2]”, and “Pizzeria [10] is an interactive storytelling environment that…”. Notice also the varying ways by which we can cite different related works.

Use the “ACM Reference format” for references – that is, a numbered list at the end of the article, **ordered alphabetically** and formatted accordingly. See examples of some typical reference types, in the new “ACM Reference format”, at the end of this document. Microsoft Word may try to automatically ‘underline’ hotlinks in your references; the correct style is NO underline.

The references are also in Times New Roman 9-point, but that section (see Section 4) is ragged right. References should be published materials accessible to the public. Internal technical reports may be cited only if they are easily accessible, e.g., some Universities and research labs provide copies of their manuscripts as technical reports. Arxiv is also another popular venue for citing technical papers. Proprietary information may not be cited. Private communications should be acknowledged, not referenced (e.g., “[Robertson, personal communication]”).

The following are some guidelines in helping you come up with correct *references*:

- Follow the stated format required by a particular publication. For example, some publications require the full name of the authors to be stated while others only require the lastname, followed by the initial of the firstname.
- For publications sourced from ACM, IEEE and Springer, you can use their “cite as” feature to get the complete publication details, including the publication title, the page numbers, and publisher name.
- Section 4 provides some example publications. Determine which of the examples closely match your reference, then use that example publication format. For instance, use [1] and [4] for journal publications; [7] for conference papers that are published in conference proceedings; [3] for technical reports; [9] for a book reference while [8] and [10] for articles or chapters in a book; and [6] for a thesis document. In case a thesis has been published, cite the publication instead. [5] shows an example of citing an online article from a reputable organization
- Newer publications may also include doi. You can indicate those after the publisher details as shown in [2].

## 3. Concurrency Control and Consistency

The web application maintains global consistency across its three active MySQL nodes (**node 1: central, node 2: Store 1, node 3: Store 2**) by combining pessimistic row-level locking, configurable InnoDB isolation levels, commit-first asynchronous replication, and deterministic Last-Writer-Wins (LWW) conflict resolution. Every write is routed by store_id to a primary node (local owning shard or node1) and executed inside an explicit non-autocommit transaction, defaulting to REPEATABLE READ so readers get non-blocking MVCC snapshots, while UPDATE and DELETE operations acquire an exclusive primary-key lock via *SELECT … FOR UPDATE* to serialize same-row modifications and prevent lost updates without blocking unrelated rows (concurrent INSERTs avoid key collisions through staggered AUTO_INCREMENT offsets). After the primary transaction commits, the replicator propagates the change to the peer node under the same SELECT ... FOR UPDATE row lock, evaluating LWW by (timestamp, node_priority) (node1 > node2 > node3) so concurrent cross-node writes converge to the same winner while losing writes are skipped and logged. Finally, every replication attempt is persisted on the source node's replication_log with a unique change_id and version_ts, enabling idempotent retries and ordered recovery replays so all nodes converge consistently (node1 = node2 ∪ node3) even across concurrent updates or temporary node failures.

### 3.1 Application and Analytical Tasks

**Table 2. Step 3 concurrency and replication test results (3 Proxmox runs x 4 isolation levels)**

| Case (ID) | Concurrent Scenario | Runs | Observed Outcome | Status |
| :--- | :--- | :---: | :--- | :---: |
| Case 1 (S3-01) | 3-node SELECT on row 1 (store 1) & row 4 (store 2) | 12/12 | Identical rows; 16,044 = 8,054 + 7,990 | PASS |
| Case 2A (S3-02) | UPDATE (node1, 600 ms) + readers (node1, node2) | 12/12 | RU dirty 3/3; RR 36.38 ms; SER 482.18 ms | PASS |
| Case 2B (S3-02) | DELETE (node2, 600 ms) + readers (node2, node1) | 12/12 | RU dirty 3/3; RR 36.06 ms; SER 474.21 ms | PASS |
| Case 3A (S3-03) | Concurrent UPDATE (node1) + UPDATE (node2) | 12/12 | 1 LWW conflict/run; all 3 nodes converged | PASS |
| Case 3B (S3-03) | Concurrent UPDATE (node1) + DELETE (node3) | 12/12 | LWW upsert/delete converged (12/12) | PASS |
| Case 3C (S3-03) | Concurrent DELETE (node1) + DELETE (node2) | 12/12 | Row absent on all nodes; counts matched | PASS |

**Table 3. Step 3 SQL isolation-level comparison across 3 live Proxmox runs**

| Isolation Level | Case 1 Read | Case 2A Read (R1 / R2 / R3) | Case 2A Avg | Dirty / Block |
| :--- | :---: | :---: | :---: | :---: |
| READ UNCOMMITTED | 620.67 ms | 37.86 / 44.33 / 37.13 ms | 39.77 ms | 3/3 / 0/3 |
| READ COMMITTED | 578.02 ms | 37.14 / 33.68 / 34.38 ms | 35.07 ms | 0/3 / 0/3 |
| REPEATABLE READ* | 583.75 ms | 36.14 / 37.32 / 35.69 ms | 36.38 ms | 0/3 / 0/3 |
| SERIALIZABLE | 583.30 ms | 481.88 / 479.65 / 485.01 ms | 482.18 ms | 0/3 / 3/3 |

**Listing 2. Step 3 live Proxmox test output excerpt (TC-S3-02 & TC-S3-03)**

```text
[TC-S3-02 Run 1/3] Writer hold_ms=600 on row=1 (node1):
  READ UNCOMMITTED: 37.86ms | dirty_read=True  | blocked=False
  READ COMMITTED  : 37.14ms | dirty_read=False | blocked=False
  REPEATABLE READ : 36.14ms | dirty_read=False | blocked=False
  SERIALIZABLE    : 481.88ms| dirty_read=False | blocked=True
[TC-S3-03B Run 3/3] REPEATABLE READ cross-node LWW conflict:
  21:14:49.028 | node3 | T0192 | DELETE row=16147 | TX_START
  21:14:49.029 | node1 | T0193 | UPDATE row=16147 | TX_START
  21:14:49.404 | node3 | T0192 | DELETE row=16147 | COMMIT
  21:14:49.419 | node1 | T0193 | UPDATE row=16147 | COMMIT
  21:14:50.715 | node3 | T0193 | UPDATE row=16147 | REPLICATE_OK
  21:14:50.923 | node1 | T0192 | DELETE row=16147 | SKIPPED(older_ts)
  3-Node Check: OK (node1=16044 == node2=8054 + node3=7990)
```

## 4. Global Failure and Recovery

**Table 4. Step 4 global failure and recovery summary (3 live Proxmox runs)**

| Case (ID) | Failure / Recovery Scenario | Queued / Replayed | Avg Replay | Status |
| :--- | :--- | :---: | :---: | :---: |
| Case 1 (S4-01) | Node 2/3 -> Central Node 1 fail | 4 failed logs/run | N/A (shielded) | 3/3 PASS |
| Case 2 (S4-02) | Central Node 1 recovery catch-up | 4/4 ok (idemp=0) | 5,589.98 ms | 3/3 PASS |
| Case 3 (S4-03) | Central Node 1 -> Node 2/3 fail | 2 failed logs/shard | N/A (failover) | 3/3 PASS |
| Case 4 (S4-04) | Node 2 & Node 3 recovery catch-up | 2/2 ok/shard (idemp=0) | 3,111.23 ms | 3/3 PASS |

**Table 5. Step 4 run-by-run failure and recovery metrics on Proxmox**

| Test / Target | Run 1 | Run 2 | Run 3 | Logs Left |
| :--- | :---: | :---: | :---: | :---: |
| S4-01 Node 1 Down | IDs 16157, 16155 | IDs 16160, 16158 | IDs 16163, 16161 | 4 queued |
| S4-02 Node 1 Recov | 4 ok (5,700 ms) | 4 ok (5,564 ms) | 4 ok (5,506 ms) | 0 (idemp=0) |
| S4-03 Shard Down | n2:16174 n3:16177 | n2:16180 n3:16183 | n2:16186 n3:16189 | 2/shard |
| S4-04 Node 2 Recov | 2 ok (2,930 ms) | 2 ok (2,862 ms) | 2 ok (3,832 ms) | 0 (idemp=0) |
| S4-04 Node 3 Recov | 2 ok (2,956 ms) | 2 ok (3,022 ms) | 2 ok (3,066 ms) | 0 (idemp=0) |

**Listing 3. Step 4 live Proxmox recovery test output excerpt (TC-S4-02 & TC-S4-04)**

```text
[TC-S4-02 Run 1/3] Central node1 outage & chronological replay:
  21:16:01.648 | node1 | T0220 | NODE_SIMULATED_OFFLINE
  21:16:02.011 | node3 | T0221 | UPDATE row=4     | COMMIT
  21:16:02.023 | node2 | T0222 | UPDATE row=1     | COMMIT
  21:16:02.046 | node2 | T0223 | INSERT row=16166 | COMMIT
  21:16:02.056 | node3 | T0224 | INSERT row=16164 | COMMIT
  21:16:03.914 | node1 | T0225 | NODE_SIMULATED_ONLINE
  21:16:04.740 | node1 | T0226 | RECOVERY_START (peers=node2,node3)
  21:16:06.384 | node1 | T0226 | UPDATE row=1     | REPLICATE_OK
  21:16:07.559 | node1 | T0226 | UPDATE row=4     | REPLICATE_OK
  21:16:08.738 | node1 | T0226 | INSERT row=16164 | REPLICATE_OK
  21:16:09.846 | node1 | T0226 | INSERT row=16166 | REPLICATE_OK
  21:16:09.988 | node1 | T0226 | RECOVERY_COMPLETE (found=4;ok=4)
  21:16:11.007 | node1 | T0227 | RECOVERY_COMPLETE (found=0) [idemp]
[TC-S4-04 Run 2/3] Partition node3 recovery (peers=node1):
  21:18:14.190 | node3 | T0284 | RECOVERY_COMPLETE (found=2;ok=2)
  Final Counts: node1=16044, node2=8054, node3=7990 | Verdict: PASS
```

## 5. Discussion

### 5.1 Concurrency and Update Strategy

Distributing the 16,044-row `store_payments` table [3] across three cloud MySQL 8.0 nodes [2] removes centralized CPU, lock, and single-point-of-failure bottlenecks while keeping branch transactions local [4]. Disjoint horizontal fragmentation by `store_id` (8,054 rows on Node 2; 7,990 on Node 3) isolates branch contention, while partial replication on Central Node 1 (`node1 = node2 ∪ node3`) supports global reporting and failover [4]. Rather than blocking write commits across Two-Phase Commit rounds [6], pairing `SELECT ... FOR UPDATE` row locks and staggered `AUTO_INCREMENT` offsets with asynchronous Last-Writer-Wins (LWW) propagation converged all 12/12 cross-node write conflicts (`TC-S3-03`, Table 2 and Listing 2) without distributed deadlocks [7].

Step 3 Proxmox benchmarks (`TC-S3-02`, Table 3) also confirmed how SQL isolation governs concurrent throughput: `READ UNCOMMITTED` (39.77 ms) exposed dirty reads and deletes in 3/3 runs, whereas `SERIALIZABLE` (482.18 ms) slowed reads by 13.3x by upgrading `SELECT` queries to `LOCK IN SHARE MODE` behind `FOR UPDATE` [2, 5]. `REPEATABLE READ` (36.38 ms) matched `READ COMMITTED` (35.07 ms) via non-blocking MVCC snapshots while preventing non-repeatable and phantom reads across multi-query store reports [2, 5, 7]. Finally, unified FastAPI search/report merging [1], `store_id` routing (`TC-S3-01`, 12/12 identical reads in Table 2), and silent background LWW replication preserve fragmentation, location, and replication transparency [4].

### 5.2 Global Failure and Recovery Strategy

The Step 4 failure simulations (Table 4 and Table 5) demonstrated how selective two-copy replication directly benefits users by sustaining read and write availability even when a node fails [2, 5]. In Step 4 Case 1 (TC-S4-01), taking Central Node 1 offline did not interrupt store operations: concurrent INSERT and UPDATE transactions on Node 2 and Node 3 committed locally across all 3/3 runs (with staggered AUTO_INCREMENT offsets preventing offline primary-key collisions), failed replications to Node 1 were recorded asynchronously without surfacing errors to clients, and global store reports automatically fell back to querying and combining Node 2 and Node 3. Symmetrically, when either partition node (Node 2 or Node 3) failed in Step 4 Case 3 (TC-S4-03), writes targeting Store 1 or Store 2 committed on Central Node 1 while read requests directed to the offline partition transparently failed over to Node 1's full replica across all 3/3 runs. In contrast to synchronous 2PC—where a single unreachable replica aborts or stalls distributed writes—pairing commit-first local execution with dual-copy failover shields users from single-node downtime, trading strict synchronous lockstep for continuous availability and bounded eventual convergence upon reconnection [2].

At the same time, horizontal fragmentation and asynchronous replication shape how recovery must operate: when Central Node 1 reconnects after an outage, it must consolidate missed writes originating from both Store 1 and Store 2 shards, whereas a recovering partition node (Node 2 or Node 3) must selectively replay only the missed transactions matching its assigned store_id from Node 1 [3, 5]. Executing Step 4 Cases 2 and 4 (TC-S4-02 and TC-S4-04, Table 5 and Listing 3) established that four facilities must be in place to support reliable node recovery [3]: (1) a durable, persistent source-side replication_log table in MySQL capturing each mutation's unique change_id, payment_id, store_id, operation type, serialized row payload, version_ts, attempt_count, and delivery status (pending, failed, or success) so unpropagated writes survive process restarts; (2) node health monitoring and recovery triggers (/recovery endpoints and dashboard controls) to detect when an unreachable node returns online; (3) a chronological replay service that drains incomplete peer logs ordered strictly by (version_ts, log_id) so causal dependencies—such as replaying an INSERT prior to a subsequent UPDATE on the same row—are respected alongside live concurrent reads, replaying 4/4 missed writes to Node 1 in 5,589.98 ms on average (TC-S4-02) and 2/2 missed writes per partition in 3,111.23 ms on average (TC-S4-04); and (4) idempotency and conflict-resolution guards combining change_id status tracking, INSERT ... ON DUPLICATE KEY UPDATE upserts, and LWW timestamp checks under SELECT ... FOR UPDATE, ensuring zero duplicate rows (0 remaining logs on immediate re-execution) and preventing stale recovery entries from overwriting newer updates [3].

## 6. Limitations

## 7. References

[1] FastAPI. n.d. FastAPI Framework Documentation. <https://fastapi.tiangolo.com/>  
[2] Oracle Corporation. 2024. MySQL 8.0 Reference Manual. Oracle Corporation. <https://dev.mysql.com/doc/refman/8.0/en/>  
[3] Oracle Corporation. 2024. Sakila Sample Database (Version 1.5). Oracle Corporation. <https://dev.mysql.com/doc/sakila/en/>  
[4] Özsu, M. T. and Valduriez, P. 2020. Principles of Distributed Database Systems (4th ed.). Springer, Cham. <https://doi.org/10.1007/978-3-030-26253-2>  
[5] Berenson, H., Bernstein, P., Gray, J., Melton, J., O'Neil, E., & O'Neil, P. 1995. A critique of ANSI SQL isolation levels. In Proceedings of the 1995 ACM SIGMOD International Conference on Management of Data (pp. 1–10). Association for Computing Machinery. <https://doi.org/10.1145/223784.223785>  
[6] Gilbert, S., & Lynch, N. 2002. Brewer's conjecture and the feasibility of consistent, available, partition-tolerant web services. ACM SIGACT News 33, 2, 51–59. <https://doi.org/10.1145/564585.564601>  
[7] Gray, J., & Reuter, A. 1992. Transaction Processing: Concepts and Techniques. Morgan Kaufmann.  

## 8. Declaration

## A. Appendix

A. Test Script
