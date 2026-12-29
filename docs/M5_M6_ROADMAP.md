# M5 + M6 — What is left for a complete system

Written 2026-12-29, after closing M4, by reading the code and probing a running cluster. Feature IDs refer to `SCOPE.md`.

## Where the code stands

- **The transaction layer is not connected to anything.** `internal/kv/txn` implements M2 and is tested, but no other package imports it. It drives a local engine directly, so nothing it does is replicated. SQL statements do not use it: two concurrent `UPDATE`s of one row can lose one of them.
- **KV errors cross the wire as strings** (`pb.Error.message`). A remote caller cannot tell a write intent from a retryable conflict, so no coordinator can be built on it yet.
- **SQL reads the engine directly** (`executor.go`), not the KV API. That works only while every node holds all the data.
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
| 1. Replicated transactions | Typed KV errors. Transaction record, push, heartbeat and intent resolution as Raft commands. Timestamp cache, latches and lock table on the leader. Coordinator on the gateway, reusing the conflict rules in `kv/txn` | M5.1–3, M5.5–9 | Concurrent transfers through different nodes keep their sum while leaders are killed |
| 2. SQL on transactions | Statements run through the KV API in a transaction. Typed row and key encoding, constraint and type checks, sessions with `BEGIN/COMMIT/ROLLBACK`. Projection, filter, sort, limit, aggregates, joins, `DROP TABLE` | M6.4–9 | Every row in the table above is correct or a clear error; the SCOPE M6 list passes |
| 3. pgwire | Startup, simple query, error codes | M6.10 | `psql` connects and runs the M6 list |
| 4. Ranges | Range descriptors and meta index, one Raft group per range (`range_id` is already in the message), per-range snapshots, splits, routing with a range cache | M5.4, gap 1 | Step 1's test with the accounts on different ranges, during splits |
| 5. Elasticity | Membership changes, up-replication, rebalancer, NodeID allocation through Raft (today only node 1 can admit a node) | M5.10, gap 2 | Kill a node, add a fresh one, replica count recovers by itself |

M6.1–3 (lexer, parser, AST) are covered by the `postgresql-parser` dependency already in use.

## Carried over from M4

- **D14**: a snapshot is a stored copy of the whole state machine. Step 4 should generate it on demand per range.
- Snapshots must fit in 64 MiB, the gRPC limit. Step 4's range size bounds this.
- A follower that installs a snapshot does not advance its clock past the writes in it. Step 1's uncertainty interval covers this.
- `internal/kv/txn` takes about 100 s to test, nearly all in fsync. MVCC writes issued as one batch, as step 1 needs anyway, fix that.
- There is no CI.
- `docs/blog/31-raft-m4-capstone.md` still says M4 has no snapshots.
