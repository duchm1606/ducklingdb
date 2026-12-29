# SQL REPL Design — DucklingDB M4

**Date:** 2026-04-24
**Scope:** Minimal SQL REPL for verifying engine correctness. No pgwire, no network layer.

---

## Goal

Add a `ducklingdb repl` subcommand that accepts SQL queries interactively and executes them directly against the LSM/MVCC engine. Lets us verify CREATE TABLE, INSERT, SELECT, UPDATE, DELETE work end-to-end without needing psql or a wire protocol.

---

## Architecture

```
cmd/ducklingdb/main.go
  └── repl subcommand
        ├── opens LSM engine from --data directory
        ├── reads SQL lines (prompt: "duck> ")
        ├── calls executor
        └── prints ASCII table results

internal/sql/
  ├── catalog/    — table schema CRUD, stored in engine
  └── executor/   — AST dispatch → MVCC operations

Parser: github.com/auxten/postgresql-parser (external library, no wrapper)
```

The REPL opens the engine directly — no gRPC, no gossip, no node lifecycle. Any data directory (running node or standalone) works.

---

## Catalog

### Schema storage

Schemas are stored in the engine under reserved keys:

```
\x00schema/<tablename>  →  JSON blob
```

Example:
```json
{
  "name": "users",
  "columns": [
    {"name": "id",   "type": "INT",  "primary_key": true},
    {"name": "name", "type": "TEXT", "primary_key": false}
  ]
}
```

### Supported column types

`INT`, `TEXT`, `BOOL`, `FLOAT` — all represented as JSON values in row storage.

### Catalog API

```go
func CreateTable(engine storage.Engine, schema *TableSchema) error
func GetTable(engine storage.Engine, name string) (*TableSchema, error)
func DropTable(engine storage.Engine, name string) error
func ListTables(engine storage.Engine) ([]*TableSchema, error)
```

---

## Row Encoding

Each row is a KV entry:

```
Key:   /<tablename>/<encoded_pk>
Value: {"col1": val1, "col2": val2, ...}   ← non-PK columns as JSON
```

Primary key encoding by type:
- `INT` → 8-byte big-endian (ensures rows sort in PK order)
- `TEXT` → raw UTF-8 bytes

The table key range is `/<tablename>/` to `/<tablename>/\xff` — a `MVCCScan` over this range returns all rows.

---

## Executor

### Statement coverage

| Statement | Execution | Constraint |
|-----------|-----------|------------|
| `CREATE TABLE t (cols)` | `catalog.CreateTable` | Error if table exists |
| `INSERT INTO t VALUES (...)` | `MVCCPut(encodeKey(pk), encodeValue(row))` | PK must be provided |
| `SELECT * FROM t` | `MVCCScan(tableRange)` | Full table scan |
| `SELECT * FROM t WHERE pk_col = val` | `MVCCGet(encodeKey(val))` | PK-only WHERE |
| `UPDATE t SET col=val WHERE pk_col = val` | `MVCCGet` + `MVCCPut` | PK-only WHERE |
| `DELETE FROM t WHERE pk_col = val` | `MVCCDelete(encodeKey(val))` | PK-only WHERE |

### Transactions

Every statement auto-commits at `clock.Now()`. The REPL creates its own `hlc.Clock` (same way `NewNode` does) — no node lifecycle needed. No `BEGIN` / `COMMIT` / `ROLLBACK` in this version.

### Primary key types

`INT` and `TEXT` are the only supported primary key types. `FLOAT` and `BOOL` as primary key return an error at `CREATE TABLE` time.

### WHERE clause

Only `pk_column = literal` is supported. Non-PK WHERE or complex expressions return an error: `"WHERE only supported on primary key column"`.

---

## REPL

```
$ ./bin/ducklingdb repl --data /tmp/duck1
duck> CREATE TABLE users (id INT PRIMARY KEY, name TEXT);
OK
duck> INSERT INTO users VALUES (1, 'alice');
INSERT 1
duck> SELECT * FROM users;
 id | name
----+-------
  1 | alice
(1 row)
duck> \q
```

Special commands: `\q` or `\quit` exits. Empty lines are ignored. Errors print inline and return to the prompt.

Multi-line statements are not supported — each line is a complete statement.

---

## New files

```
internal/sql/catalog/catalog.go       — TableSchema type + CRUD
internal/sql/executor/executor.go     — Executor type + Execute(sql) → Result
internal/sql/executor/encode.go       — row key/value encoding and decoding
cmd/ducklingdb/main.go                — add runRepl() function (repl subcommand)
```

---

## Out of scope

- pgwire / PostgreSQL wire protocol (M5)
- Multi-column WHERE, range scans, LIKE
- JOINs, aggregates, ORDER BY, LIMIT
- Explicit transactions (BEGIN/COMMIT)
- Secondary indexes
- Non-primary-key UPDATE / DELETE (full-table scan with filter)
- DDL: ALTER TABLE, RENAME
