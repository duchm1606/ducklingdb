# M5 + M6 — From consensus to a complete system

Written 2026-12-29, after closing M4, by reading the code and probing a running cluster. Updated as the steps were finished; all of them are. Feature IDs refer to `SCOPE.md`.

## Where the code stands

- **Transactions are replicated** (step 1). `Node.DB().Run` executes a function in a transaction, coordinated by that node. Everything goes through `kvserver.Replica.Send`, the only way to read or change replicated state.
- **SQL runs on them** (steps 2 and 3). Every node serves PostgreSQL clients. A client's session holds its open transaction, if any, and each statement becomes a tree of plan nodes that read through that transaction.
- **Data is divided into ranges** (step 4). Each is a Raft group of its own.
- **The members of a range change** (step 5). When a node is lost, others get replicas in its place. When one is added, it gets its share.

## Two gaps that SCOPE.md had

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
| 4. Ranges — **done** | Range descriptors and an index of them, one Raft group per range, per-range snapshots, splits, routing with a range cache | M5.4, gap 1 | Step 1's test with the accounts on different ranges, during splits |
| 5. Elasticity — **done** | Membership changes, up-replication, rebalancer, NodeID allocation through Raft | M5.10, gap 2 | Kill a node, add a fresh one, replica count recovers by itself |

M6.1–3 (lexer, parser, AST) are covered by the `postgresql-parser` dependency already in use.

## How transactions work

- **Commands are evaluated when they are applied**, so the outcome depends only on the log. The leader tries each one out first and replicates only those that would change something.
- **What a leader keeps in memory lasts for one term**: latches, lock table, timestamp cache. Its successor treats everything as read up to the moment of its election. That is sound because Raft messages carry clocks: some voter took part in every read of the predecessor, so the new leader's clock is ahead of them all. For the same reason a restarted node waits out the maximum clock offset before it joins its group.
- **Serializability comes from refreshing.** A transaction reads and commits at one timestamp. If that has to move, it checks that nothing it read has changed in between. A write to a key that changed after the snapshot makes it check right away, before it locks the key.
- **Every request can be repeated.** Writes carry sequence numbers, and a transaction's record outlives it if any answer was lost. So a straggler is recognised.
- **A dead coordinator** holds up others for at most 5 s after its last heartbeat (`TxnExpiry`).

## How ranges work

- **A range is a span of keys with an ID**, described by a `RangeDescriptor`. Every change to the descriptor is a command in the range's own log and increments its generation. Whoever has several descriptors can tell which one is newer.
- **A store holds the replicas of a node** in a single engine (`internal/keys` says where). Any request goes to one range (`Store.Send`). A store that cannot serve it answers with all it knows about who can.
- **A split copies nothing.** Its command divides the descriptor. Since the engine already has the keys, each member has a replica of the new range as soon as it applies the command. The leader of the old range campaigns for the new one right away.
- **A snapshot is generated when it is needed**, from an iterator, and streamed in pieces. A replica that does not exist yet answers like one with an empty log, so it gets one, too. The log is cut by size, so a member that was away for longer gets a snapshot, too.
- **The index is ordinary data** in the first range, with an entry for each range under the key where it ends. The leaders write it in transactions (`internal/kv/placement`), only after the fact. So it may be out of date, but a range that is asked for keys it does not have says so. All nodes know the first range through gossip.
- **The router** (`internal/kv/router`) divides batches by range, sends the parts at the same time, and keeps what it has learned. The part that ends a transaction goes last.
- **A transaction's record is on the range of its first write.** The commit resolves the intents there in the same command, and the others afterwards. Only if an intent has to move to a later timestamp does the client wait for that.

## How membership works

- **A change of members is a command like any other**, not a special kind of log entry. It changes the descriptor, and each replica goes over to the new members when it has applied it. For that to be safe, only one voter changes at a time, and a new leader first applies what it found in its log (`raft.RawNode.SetMembers` says why this suffices).
- **A new replica starts as a learner.** It gets a snapshot and all entries, but has no vote. It is promoted when it keeps up. So a range never waits for a replica that has no data yet.
- **Every replica has an ID that is never used again.** A node that left a range and comes back is a new member. Messages for the old one are dropped, so it cannot be held to promises that were made by another.
- **Whoever leads a range takes care of its members** (`internal/kv/placement`), in small steps that each leave the range in order: add a learner, promote it, remove the surplus replica. The next step only depends on the descriptor and on which nodes are there, so any later leader goes on where one has stopped.
- **A replica on a dead node is only given up when there is a node to replace it.** Two replicas on three nodes would be worse than three of which one is down.
- **A replica learns of its removal from the index.** The others may not tell it, because they no longer talk to it. It keeps its vote until then, as they may still need that to elect the leader who is to remove it.
- **For the sake of balance, one node moves replicas at a time.** The nodes take turns by the clock. Otherwise all of them would send something to an idle node at the same moment.
- **A node is told its ID by any member**, which takes it from a counter in the first range. The ID and that of the cluster are the first things that a node stores. Calls between nodes name the cluster, and those from another one are refused.
- **Node addresses come through gossip** and are kept on disk. So after a full outage, any quorum of nodes finds together, also without the first one.

## How SQL works

- **A statement outside of `BEGIN` is a function passed to `DB.Run`.** After a conflict it is repeated without the client noticing, so its result is only sent once it has been committed. In a transaction the client has opened, a conflict is an error with SQLSTATE 40001. Such a transaction takes precedence over those that can be repeated.
- **Conditions narrow down scans, but are always checked again.** The planner passes the `WHERE` clause down as hints. That keeps it simple: a hint that is not understood costs time, never correctness.
- **PostgreSQL is the oracle.** `go test ./internal/sql/pgwire -run TestLogic -rewrite -postgres <url>` lets it answer the queries in `testdata`; without flags, DucklingDB has to give the same answers.

## Known limits

- **All rows of a result are in memory**, on the gateway and in both sort and join. There is no spilling to disk.
- **An `UPDATE` does not lock the row while reading it.** Under contention the losers start over. Eight clients on one row achieve what one client does.
- **A transaction can lose again and again.** Every attempt starts from nothing, and a higher priority only helps against locks, not if somebody has changed what it read. With 25 clients on 12 keys and an overloaded machine, some took more than 30 attempts. Keeping the locks from one attempt to the next would give everyone a turn.
- **Ranges are never merged**, and the index has a single level. The first range cannot be split below the user's keys, so it holds the entire index.
- **MVCC garbage is never collected.** `MVCCGarbageCollect` has no caller, and as written it would drop the version that is visible at the threshold.
- **Some transaction records stay**, about 100 bytes each: those of transactions that lost an answer, and those that somebody else created anew by looking into a transaction that had just ended.
- **A dead node stays on the list of nodes** forever. There is no command to take a live node out of service, either; stop it, and wait until its replicas have been replaced.
- **Replicas are counted, not weighed.** The rebalancer knows neither their size nor how busy they are.
- **Always three replicas**, not configurable. With one or two nodes there is only one, as two would be more fragile than one.
- An SQL statement that writes costs two rounds of Raft, one for its writes and one for the commit: about 14 ms on a single node, most of it `fsync`. Sending the commit along with the last write would save one of them.

## Carried over from M4

- There is no CI.
- `docs/blog/31-raft-m4-capstone.md` still says M4 has no snapshots.
