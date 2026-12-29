// Package catalog stores the definitions of tables.
//
// They are ordinary keys, read and written by the transaction of the statement that
// needs them. So creating and dropping tables is transactional, and a statement can
// never see a table change under it.
package catalog

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	"github.com/duchm1606/ducklingdb/internal/sql/sem"
	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

type Column struct {
	Name    string   `json:"name"`
	Type    sem.Type `json:"type"`
	Width   int      `json:"width,omitempty"` // bits of an INT, maximum length of a TEXT
	NotNull bool     `json:"not_null,omitempty"`
}

type Table struct {
	// ID identifies the table's rows. It is never used again, so a new table cannot
	// come across rows of a dropped one with the same name.
	ID         uint32   `json:"id"`
	Name       string   `json:"name"`
	Columns    []Column `json:"columns"`
	PrimaryKey []int    `json:"primary_key"` // indexes into Columns
}

// Span returns the keys that hold the table's rows.
func (t *Table) Span() keys.Span {
	return keys.Span{Start: tablePrefix(t.ID), End: tablePrefix(t.ID + 1)}
}

// ColumnIndex returns the index of the column called name, or -1.
func (t *Table) ColumnIndex(name string) int {
	return slices.IndexFunc(t.Columns, func(c Column) bool { return c.Name == name })
}

func tablePrefix(id uint32) []byte { return binary.BigEndian.AppendUint32([]byte{'t'}, id) }

const tablePrefixKey = "\x00sql/table/"

var lastIDKey = []byte("\x00sql/last-id")

func tableKey(name string) []byte { return []byte(tablePrefixKey + name) }

// Get returns the table called name.
func Get(ctx context.Context, txn *txncoord.Txn, name string) (*Table, error) {
	data, err := txn.Get(ctx, tableKey(name))
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, sqlerr.New(sqlerr.UndefinedTable, "relation %q does not exist", name)
	}
	return decode(data)
}

func decode(data []byte) (*Table, error) {
	var t Table
	if err := json.Unmarshal(data, &t); err != nil {
		return nil, fmt.Errorf("sql: damaged table definition: %w", err)
	}
	return &t, nil
}

// Exists reports whether there is a table called name.
func Exists(ctx context.Context, txn *txncoord.Txn, name string) (bool, error) {
	data, err := txn.Get(ctx, tableKey(name))
	return data != nil, err
}

// Create stores the definition of a new table and gives it an ID.
func Create(ctx context.Context, txn *txncoord.Txn, t *Table) error {
	exists, err := Exists(ctx, txn, t.Name)
	if err != nil {
		return err
	}
	if exists {
		return sqlerr.New(sqlerr.DuplicateTable, "relation %q already exists", t.Name)
	}
	last, err := txn.Get(ctx, lastIDKey)
	if err != nil {
		return err
	}
	if last != nil {
		id, err := strconv.ParseUint(string(last), 10, 32)
		if err != nil {
			return fmt.Errorf("sql: damaged table ID: %w", err)
		}
		t.ID = uint32(id)
	}
	t.ID++
	if err := txn.Put(ctx, lastIDKey, []byte(strconv.FormatUint(uint64(t.ID), 10))); err != nil {
		return err
	}
	data, err := json.Marshal(t)
	if err != nil {
		return err
	}
	return txn.Put(ctx, tableKey(t.Name), data)
}

// Drop deletes the definition of t, but not its rows.
func Drop(ctx context.Context, txn *txncoord.Txn, t *Table) error {
	return txn.Delete(ctx, tableKey(t.Name))
}

// List returns all tables, by name.
func List(ctx context.Context, txn *txncoord.Txn) ([]*Table, error) {
	end := []byte(tablePrefixKey)
	end[len(end)-1]++
	rows, err := txn.Scan(ctx, []byte(tablePrefixKey), end, 0)
	if err != nil {
		return nil, err
	}
	out := make([]*Table, len(rows))
	for i, row := range rows {
		if out[i], err = decode(row.Value.GetRawBytes()); err != nil {
			return nil, err
		}
	}
	return out, nil
}
