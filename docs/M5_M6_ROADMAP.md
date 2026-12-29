# M5 + M6 — What is left for a complete system

Written 2026-12-29, after closing M4, by reading the code and probing a running cluster. Updated the same day when steps 1 to 3 were finished. Feature IDs refer to `SCOPE.md`.

## Where the code stands

- **Transactions are replicated** (step 1). `Node.DB().Run` executes a function in a transaction, coordinated by that node. Everything goes through `kvserver.Replica.Send`, the only way to read or change replicated state.
- **SQL runs on them** (steps 2 and 3). Every node serves PostgreSQL clients. A client's session holds its open transaction, if any, and each statement becomes a tree of plan nodes that read through that transaction.
- **There is one range.** All data is in a single Raft group with a fixed list of members.

## Two gaps in SCOPE.md itself

1. **Ranges have no feature IDs.** M5 lists its dependency as "M4 — ranges, leases, and Raft", but M4 excludes ranges and leases. Descriptors, the meta index, multi-Raft and splits belong to no milestone.
2. **The rebalancer (M5.10) needs membership changes**, which M4 excludes and M5 does not list. It also has nothing to do on three nodes with three replicas; it takes a fourth node to see it work.

Leases can be dropped: ReadIndex now gives linearizable reads without them.

## Order of work

Transactions and SQL come before ranges. After step 3 the system can be tried end to end (`psql`, `BEGIN … COMMIT`, kill a node), and ranges then slide in underneath an interface that already routes by key.

| Step | What | IDs | Done when |
|------|------|-----|-----------|
| 1. Replicated transactions — **done** | Typed KV errors. Transaction record, push, heartbeat and intent resolution as Raft commands. Timestamp cache, latches and lock table on the leader. Coordinator on the gateway | M5.1–3, M5.5–9 | Concurrent transfers through different nodes keep their sum while leaders are killed |
| 2. SQL on transactions — **done** | Statements run through the KV API in a transaction. Typed row and key encoding, constraint and type checks, sessions with `BEGIN/COMMIT/ROLLBACK`. Projection, filter, sort, limit, aggregates, joins, `DROP TABLE` | M6.4–9 | No statement returns a wrong answer or ignores a part of itself; the SCOPE M6 list passes |
| 3. pgwire — **done** | Startup, simple query, error codes | M6.10 | `psql` connects and runs the M6 list |
| 4. Ranges | Range descriptors and meta index, one Raft group per range (`range_id` is already in the message), per-range snapshots, splits, routing with a range cache | M5.4, gap 1 | Step 1's test with the accounts on different ranges, during splits |
| 5. Elasticity | Membership changes, up-replication, rebalancer, NodeID allocation through Raft (today only node 1 can admit a node) | M5.10, gap 2 | Kill a node, add a fresh one, replica count recovers by itself |

M6.1–3 (lexer, parser, AST) are covered by the `postgresql-parser` dependency already in use.

## How transactions work

- **Commands are evaluated when they are applied**, so the outcome depends only on the log. The leader tries each one out first and replicates only those that would change something.
- **What a leader keeps in memory lasts for one term**: latches, lock table, timestamp cache. Its successor treats everything as read up to the moment of its election. That is sound because Raft messages carry clocks: some voter took part in every read of the predecessor, so the new leader's clock is ahead of them all. For the same reason a restarted node waits out the maximum clock offset before it joins its group.
- **Serializability comes from refreshing.** A transaction reads and commits at one timestamp. If that has to move, it checks that nothing it read has changed in between. A write to a key that changed after the snapshot makes it check right away, before it locks the key.
- **Every request can be repeated.** Writes carry sequence numbers, and a transaction's record outlives it if any answer was lost. So a straggler is recognised.
- **A dead coordinator** holds up others for at most 5 s after its last heartbeat (`TxnExpiry`).

## How SQL works

- **A statement outside of `BEGIN` is a function passed to `DB.Run`.** After a conflict it is repeated without the client noticing, so its result is only sent once it has been committed. In a transaction the client has opened, a conflict is an error with SQLSTATE 40001. Such a transaction takes precedence over those that can be repeated.
- **Conditions narrow down scans, but are always checked again.** The planner passes the `WHERE` clause down as hints. That keeps it simple: a hint that is not understood costs time, never correctness.
- **PostgreSQL is the oracle.** `go test ./internal/sql/pgwire -run TestLogic -rewrite -postgres <url>` lets it answer the queries in `testdata`; without flags, DucklingDB has to give the same answers.

## Known limits

- **All rows of a result are in memory**, on the gateway and in both sort and join. There is no spilling to disk.
- **An `UPDATE` does not lock the row while reading it.** Under contention the losers start over. Eight clients on one row achieve what one client does.
- **For step 4:** the commit resolves all intents in the same command, and a write checks the transaction's record in the same batch. Both assume a single range. A new leaseholder must not trust the observed timestamps recorded under an earlier one.
- **MVCC garbage is never collected.** `MVCCGarbageCollect` has no caller, and as written it would drop the version that is visible at the threshold. The records of transactions that lost an answer stay, too.
- An SQL statement that writes costs two rounds of Raft, one for its writes and one for the commit: about 14 ms on a single node, most of it `fsync`. Sending the commit along with the last write would save one of them.

## Carried over from M4

- **D14**: a snapshot is a stored copy of the whole state machine. Step 4 should generate it on demand per range.
- Snapshots must fit in 64 MiB, the gRPC limit. Step 4's range size bounds this.
- There is no CI.
- `docs/blog/31-raft-m4-capstone.md` still says M4 has no snapshots.
