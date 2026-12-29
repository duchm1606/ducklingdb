# DucklingDB

A distributed SQL database built from scratch in Go for learning purposes, inspired by [CockroachDB](https://github.com/cockroachdb/cockroach).

## Why

CockroachDB is a masterclass in distributed systems design — MVCC, Raft consensus, distributed transactions, range-based partitioning — but its 2M+ line codebase is hard to learn from. DucklingDB rebuilds the core layers from scratch with clarity as the primary goal.

## Architecture

```
 SQL Client (pgwire)
        │
 SQL Layer (parser → planner → plan nodes)
        │
 Distributed KV (TxnCoordSender)
        │
 KV Server (Range + Raft + Lease)
        │
 Transactions + Concurrency
        │
 MVCC Layer
        │
 Storage Engine (LSM Tree)
```

## Build

```bash
make build
# binary: bin/ducklingdb
```

## Running

### A single node

```bash
./bin/ducklingdb start --addr :26257 --data /tmp/duck1
```

Clients use the PostgreSQL protocol, by default 100 ports above `--addr` (see `--sql-addr`):

```bash
psql "host=localhost port=26357"
```

```
=> CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
CREATE TABLE
=> INSERT INTO users VALUES (1, 'alice'), (2, 'bob');
INSERT 0 2
=> BEGIN;
BEGIN
=> UPDATE users SET name = upper(name) WHERE id = 1;
UPDATE 1
=> COMMIT;
COMMIT
=> SELECT name, length(name) FROM users ORDER BY name LIMIT 10;
 name  | length
-------+--------
 ALICE |      5
 bob   |      3
(2 rows)
```

Without `psql`, use the built-in prompt: `./bin/ducklingdb repl --addr :26357`, or `repl --data /tmp/duck1` to open a data directory that no node is serving. Each statement ends with a `;`, and `\q` leaves.

There is no authentication and no encryption. Whoever can reach the ports has full access.

### SQL

- `CREATE TABLE [IF NOT EXISTS]`, `DROP TABLE [IF EXISTS]`, `SHOW TABLES`. Every table needs a `PRIMARY KEY`, of one or more `INT` or `TEXT` columns. Other column types are `FLOAT`, `BOOL` and `VARCHAR(n)`, and columns can be `NOT NULL`.
- `SELECT` with expressions, `WHERE`, `JOIN` (inner, left, right, full, cross), `GROUP BY`, `HAVING`, `DISTINCT`, `ORDER BY`, `LIMIT`, `OFFSET` and subqueries in `FROM`. Conditions on a prefix of the primary key narrow down what is read.
- `INSERT` (also from a `SELECT`), `UPDATE`, `DELETE`.
- `BEGIN`, `COMMIT`, `ROLLBACK`. All transactions are serializable. A statement outside of `BEGIN` is repeated by itself after a conflict. In a transaction you have opened, a conflict is the error `40001`, and it is up to you to start over.

Everything else is an error, never silently ignored: secondary indexes, `UNIQUE`, `DEFAULT`, `CHECK`, foreign keys, `ALTER TABLE`, `RETURNING`, `ON CONFLICT`, `UNION`, `WITH`, window functions, subqueries in expressions, dates and decimals. Prepared statements and parameters are missing, too. Most drivers use them by default but have a setting for the "simple query protocol".

### Multi-node cluster (gossip + Raft)

Open three terminals. Each node needs its own data directory.

Two flags drive cluster membership, and they do different jobs:

- `--join` seeds **gossip** — how a node discovers its peers' liveness and descriptors.
- `--peers` defines the **Raft group** — the full list of member addresses, *including the node's own*, identical on every node. Omit it and the node forms a single-node Raft group that replicates nothing.

**Terminal 1 — bootstrap node**

```bash
./bin/ducklingdb start --addr :26257 --data /tmp/duck1 \
  --peers :26257,:26258,:26259
```

**Terminal 2 — join node**

```bash
./bin/ducklingdb start --addr :26258 --data /tmp/duck2 --join :26257 \
  --peers :26257,:26258,:26259
```

**Terminal 3 — join node**

```bash
./bin/ducklingdb start --addr :26259 --data /tmp/duck3 --join :26257 \
  --peers :26257,:26258,:26259
```

Start the bootstrap node first — a joining node exits if it can't reach a seed.

Within a few seconds you'll see gossip log lines in each terminal as nodes exchange liveness and descriptor updates:

```
[gossip] liveness   key=node-liveness:2 bytes=81
[gossip] node-desc  key=node-desc:3 bytes=120
```

**Check a node's status** (separate terminal):

```bash
./bin/ducklingdb status --addr :26257
```

**Run SQL against the cluster** (separate terminal), through any node:

```bash
psql "host=localhost port=26358"
```

Every node accepts SQL and coordinates the transactions of its clients; the data is
replicated through Raft and served by the leader. If the node you are connected to
goes down, connect to another one. `psql` does that by itself when it is given several:
`host=localhost,localhost,localhost port=26357,26358,26359`.

Any two of the three nodes are enough to keep serving, including after a full
restart.

The keyspace is divided into ranges, each of which is replicated by a Raft group of its
own. There is one at first. A range that grows beyond 64 MiB is split in two, and different
nodes can lead the two halves. Transactions span ranges without noticing. For how that
works, see `docs/M5_M6_ROADMAP.md`.

## Milestones

| #   | Milestone                                    | Status  |
| --- | -------------------------------------------- | ------- |
| M1  | LSM Tree Storage Engine + MVCC + HLC         | Done    |
| M2  | Single-Node ACID Transactions (SI/SSI)       | Done    |
| M3  | gRPC Networking + Gossip Protocol + SQL REPL | Done    |
| M4  | Raft Consensus + Snapshots                   | Done    |
| M5  | Replicated Transactions + Ranges             | Done, except for membership changes and rebalancing |
| M6  | SQL Layer + pgwire (psql compatibility)      | Done    |

## Acknowledgements

DucklingDB is heavily inspired by [CockroachDB](https://github.com/cockroachdb/cockroach) and its design documents. Several key ideas were studied directly from the CockroachDB codebase and engineering blog:

- MVCC key encoding and timestamp-ordered storage layout
- Hybrid Logical Clock (HLC) for causally consistent timestamps across nodes
- Raft consensus via the `RawNode` / `Ready` loop pattern
- Gossip-based cluster membership and node liveness tracking
- BatchRequest / BatchResponse as the uniform write path through Raft

The [CockroachDB design docs](https://github.com/cockroachdb/cockroach/blob/master/docs/design.md) and the Cockroach Labs engineering blog were invaluable references throughout.

## License

MIT
