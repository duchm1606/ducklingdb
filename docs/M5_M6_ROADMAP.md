# M5 + M6 — What is left for a complete system

Written 2026-12-29, after closing M4, by reading the code and probing a running cluster. Updated the same day when step 1 was finished. Feature IDs refer to `SCOPE.md`.

## Where the code stands

- **Transactions are replicated** (step 1). `Node.DB().Run` executes a function in a transaction, coordinated by that node. Everything goes through `kvserver.Replica.Send`, the only way to read or change replicated state.
- **SQL does not use them.** It reads the engine directly (`executor.go`), not the KV API. Two concurrent `UPDATE`s of one row can lose one of them.
- **SQL returns wrong answers without an error.** Observed on 2026-12-29:

| Statement | Result |
|-----------|--------|
| `SELECT v FROM n`, `ORDER BY`, `LIMIT`, `count(*)` | Ignored; returns every row and column |
| `INSERT` of an existing primary key | Overwrites the row, reports `INSERT 1` |
| `INSERT INTO n VALUES (-1, 5)` | Reports success; a scan never shows the row (signed keys are encoded unsigned) |
| INT 9007199254740993 | Reads back as `9.007199254740992e+15` (values go through JSON floats) |
| Text into an INT column; `UPDATE` of a column that does not exist | Accepted |
| Two statements on one line | Only the first runs |

## Two gaps in SCOPE.md itself

1. **Ranges have no feature IDs.** M5 lists its dependency as "M4 — ranges, leases, and Raft", but M4 excludes ranges and leases. Descriptors, the meta index, multi-Raft and splits belong to no milestone.
2. **The rebalancer (M5.10) needs membership changes**, which M4 excludes and M5 does not list. It also has nothing to do on three nodes with three replicas; it takes a fourth node to see it work.

Leases can be dropped: ReadIndex now gives linearizable reads without them.

## Order of work

Transactions and SQL come before ranges. After step 3 the system can be tried end to end (`psql`, `BEGIN … COMMIT`, kill a node), and ranges then slide in underneath an interface that already routes by key.

| Step | What | IDs | Done when |
|------|------|-----|-----------|
| 1. Replicated transactions — **done** | Typed KV errors. Transaction record, push, heartbeat and intent resolution as Raft commands. Timestamp cache, latches and lock table on the leader. Coordinator on the gateway | M5.1–3, M5.5–9 | Concurrent transfers through different nodes keep their sum while leaders are killed |
| 2. SQL on transactions | Statements run through the KV API in a transaction. Typed row and key encoding, constraint and type checks, sessions with `BEGIN/COMMIT/ROLLBACK`. Projection, filter, sort, limit, aggregates, joins, `DROP TABLE` | M6.4–9 | Every row in the table above is correct or a clear error; the SCOPE M6 list passes |
| 3. pgwire | Startup, simple query, error codes | M6.10 | `psql` connects and runs the M6 list |
| 4. Ranges | Range descriptors and meta index, one Raft group per range (`range_id` is already in the message), per-range snapshots, splits, routing with a range cache | M5.4, gap 1 | Step 1's test with the accounts on different ranges, during splits |
| 5. Elasticity | Membership changes, up-replication, rebalancer, NodeID allocation through Raft (today only node 1 can admit a node) | M5.10, gap 2 | Kill a node, add a fresh one, replica count recovers by itself |

M6.1–3 (lexer, parser, AST) are covered by the `postgresql-parser` dependency already in use.

## How transactions work

- **Commands are evaluated when they are applied**, so the outcome depends only on the log. The leader tries each one out first and replicates only those that would change something.
- **What a leader keeps in memory lasts for one term**: latches, lock table, timestamp cache. Its successor treats everything as read up to the moment of its election. That is sound because Raft messages carry clocks: some voter took part in every read of the predecessor, so the new leader's clock is ahead of them all. For the same reason a restarted node waits out the maximum clock offset before it joins its group.
- **Serializability comes from refreshing.** A transaction reads and commits at one timestamp. If that has to move, it checks that nothing it read has changed in between. A write to a key that changed after the snapshot makes it check right away, before it locks the key.
- **Every request can be repeated.** Writes carry sequence numbers, and a transaction's record outlives it if any answer was lost. So a straggler is recognised.
- **A dead coordinator** holds up others for at most 5 s after its last heartbeat (`TxnExpiry`).

## Known limits of step 1

- **For step 2:** a key containing the byte 0x00 can sort among the MVCC versions of a shorter key. The key encoding has to escape it.
- **For step 2:** reads take no locks. When many transactions read and then write the same few keys, most attempts are restarts: 10 at a time on 6 keys commit about 10 per second, 50 at a time about 3. An `UPDATE` that locks the row as it reads it would queue instead.
- **For step 4:** the commit resolves all intents in the same command, and a write checks the transaction's record in the same batch. Both assume a single range. A new leaseholder must not trust the observed timestamps recorded under an earlier one.
- **MVCC garbage is never collected.** `MVCCGarbageCollect` has no caller, and as written it would drop the version that is visible at the threshold. The records of transactions that lost an answer stay, too.
- **A write costs three fsyncs in a row on the leader**: log, commit index, applied state. Only the first is needed for safety, since the other two can be recovered from the log. One insert takes about 40 ms on three local nodes. This is the largest gain left in the write path.
- Every iterator copies the memtable, up to 4 MiB.

## Carried over from M4

- **D14**: a snapshot is a stored copy of the whole state machine. Step 4 should generate it on demand per range.
- Snapshots must fit in 64 MiB, the gRPC limit. Step 4's range size bounds this.
- There is no CI.
- `docs/blog/31-raft-m4-capstone.md` still says M4 has no snapshots.
