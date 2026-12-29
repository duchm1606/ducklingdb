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

### A cluster

Open three terminals. The first node founds the cluster, and the others join it. After that, they are all alike.

```bash
./bin/ducklingdb start --addr :26257 --data /tmp/duck1
./bin/ducklingdb start --addr :26258 --data /tmp/duck2 --join :26257
./bin/ducklingdb start --addr :26259 --data /tmp/duck3 --join :26257
```

`--join` takes the address of any node, or several, and is only needed for the first start of a node. Later it knows who it is, and where the others are. On different machines, start each node with an `--addr` that the others can reach.

Ask any node how the cluster is doing:

```
$ ./bin/ducklingdb status --addr :26258
Cluster c5ec9329e075380beebe49f52b0dc7c1 as seen by node 2

NODE  ADDRESS          STATE  REPLICAS  LEADS
1     127.0.0.1:26257  live   1         1
2     127.0.0.1:26258  live   1         0
3     127.0.0.1:26259  live   1         0

RANGE  REPLICAS ON NODES  FROM       TO
1      1, 2, 3            the start  the end
```

SQL clients can connect to any node, too. It coordinates their transactions, wherever the data is. If it goes down, connect to another one, which `psql` does by itself when it is given several:

```bash
psql "host=localhost,localhost,localhost port=26357,26358,26359"
```

The keyspace is divided into **ranges**, each of which is replicated on three nodes by a Raft group of its own. There is one range at first. One that grows beyond 64 MiB is split in two. Transactions span ranges without noticing.

### Things to try

- **Lose a node.** Kill any of the three with `kill -9`, and keep using the others. Two out of three replicas are enough. Start it again, without `--join`, and it catches up.
- **Lose it for good.** Kill it, and start a new one instead: `./bin/ducklingdb start --addr :26260 --data /tmp/duck4 --join :26258`. The missing node is `silent` after 5 seconds and `dead` after another 30 (see `--dead-after`). Then the new one gets a replica of everything, as `status` shows. Now the cluster could lose yet another node.
- **See ranges split and spread** without loading gigabytes: start all nodes with `--max-range-bytes 200000`, and insert a few thousand rows. With a fourth node, each has about three quarters of the ranges.
- **Lose two of three.** Statements wait from then on, because nobody knows whether what is left is up to date. Start one of the two again, and everything goes on.

How all of that works is described in [docs/M5_M6_ROADMAP.md](docs/M5_M6_ROADMAP.md).

## Milestones

| #   | Milestone                                      | Status |
| --- | ---------------------------------------------- | ------ |
| M1  | LSM Tree Storage Engine + MVCC + HLC           | Done   |
| M2  | Single-Node ACID Transactions (SI/SSI)         | Done   |
| M3  | gRPC Networking + Gossip Protocol + SQL REPL   | Done   |
| M4  | Raft Consensus + Snapshots                     | Done   |
| M5  | Replicated Transactions + Ranges + Rebalancing | Done   |
| M6  | SQL Layer + pgwire (psql compatibility)        | Done   |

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
