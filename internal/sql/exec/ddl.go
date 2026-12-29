package exec

import (
	"bytes"

	"github.com/auxten/postgresql-parser/pkg/sql/sem/tree"

	"github.com/duchm1606/ducklingdb/internal/sql/catalog"
	"github.com/duchm1606/ducklingdb/internal/sql/sem"
	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

func (p *planner) createTable(s *tree.CreateTable) (*Result, error) {
	switch {
	case s.Table.ExplicitCatalog || s.Table.ExplicitSchema && s.Table.Schema() != "public":
		return nil, sqlerr.Unsupported("creating a table in another schema")
	case s.AsSource != nil:
		return nil, sqlerr.Unsupported("CREATE TABLE AS")
	case s.Temporary || s.Interleave != nil || s.PartitionBy != nil || len(s.StorageParams) > 0 || s.OnCommit != tree.CreateTableOnCommitUnset:
		return nil, sqlerr.Unsupported("this kind of table")
	}
	t := &catalog.Table{Name: s.Table.Table()}
	var primaryKeys []tree.NameList
	for _, def := range s.Defs {
		switch d := def.(type) {
		case *tree.ColumnTableDef:
			c, err := newColumn(d)
			if err != nil {
				return nil, err
			}
			if t.ColumnIndex(c.Name) >= 0 {
				return nil, sqlerr.New(sqlerr.DuplicateColumn, "column %q specified more than once", c.Name)
			}
			t.Columns = append(t.Columns, c)
			if d.PrimaryKey.IsPrimaryKey {
				primaryKeys = append(primaryKeys, tree.NameList{d.Name})
			}
		case *tree.UniqueConstraintTableDef:
			if !d.PrimaryKey {
				return nil, sqlerr.Unsupported("UNIQUE")
			}
			if d.Sharded != nil || d.Interleave != nil || d.PartitionBy != nil || len(d.Storing) > 0 {
				return nil, sqlerr.Unsupported("this kind of PRIMARY KEY")
			}
			var names tree.NameList
			for _, elem := range d.Columns {
				if elem.Direction == tree.Descending || elem.NullsOrder != tree.DefaultNullsOrder {
					return nil, sqlerr.Unsupported("a descending PRIMARY KEY")
				}
				names = append(names, elem.Column)
			}
			primaryKeys = append(primaryKeys, names)
		default:
			return nil, sqlerr.Unsupported("%s", tree.AsString(def))
		}
	}
	if len(primaryKeys) > 1 {
		return nil, sqlerr.New(sqlerr.InvalidTableDef, "multiple primary keys for table %q are not allowed", t.Name)
	}
	if len(primaryKeys) == 0 {
		return nil, sqlerr.Unsupported("a table without a PRIMARY KEY")
	}
	var err error
	if t.PrimaryKey, err = targetColumns(t, primaryKeys[0]); err != nil {
		return nil, err
	}
	for _, i := range t.PrimaryKey {
		c := &t.Columns[i]
		if c.Type != sem.Int && c.Type != sem.Text {
			return nil, sqlerr.Unsupported("a PRIMARY KEY of type %s", c.Type)
		}
		c.NotNull = true
	}
	if s.IfNotExists {
		if exists, err := catalog.Exists(p.ctx, p.txn, t.Name); err != nil || exists {
			return &Result{Tag: "CREATE TABLE"}, err
		}
	}
	if err := catalog.Create(p.ctx, p.txn, t); err != nil {
		return nil, err
	}
	return &Result{Tag: "CREATE TABLE"}, nil
}

func newColumn(d *tree.ColumnTableDef) (catalog.Column, error) {
	c := catalog.Column{Name: string(d.Name), NotNull: d.Nullable.Nullability == tree.NotNull}
	switch {
	case d.IsSerial:
		return c, sqlerr.Unsupported("SERIAL")
	case d.PrimaryKey.Sharded:
		return c, sqlerr.Unsupported("this kind of PRIMARY KEY")
	case d.Unique:
		return c, sqlerr.Unsupported("UNIQUE")
	case d.HasDefaultExpr():
		return c, sqlerr.Unsupported("DEFAULT")
	case len(d.CheckExprs) > 0:
		return c, sqlerr.Unsupported("CHECK")
	case d.References.Table != nil:
		return c, sqlerr.Unsupported("REFERENCES")
	case d.Computed.Computed:
		return c, sqlerr.Unsupported("a computed column")
	case d.HasColumnFamily():
		return c, sqlerr.Unsupported("FAMILY")
	}
	var err error
	c.Type, c.Width, err = sem.TypeOf(d.Type)
	return c, err
}

func (p *planner) dropTable(s *tree.DropTable) (*Result, error) {
	for i := range s.Names {
		name := &s.Names[i]
		t, err := p.table(name)
		if sqlerr.CodeOf(err) == sqlerr.UndefinedTable && s.IfExists {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := catalog.Drop(p.ctx, p.txn, t); err != nil {
			return nil, err
		}
		w := &writer{ctx: p.ctx, txn: p.txn, table: t}
		for span := t.Span(); ; {
			page, err := p.txn.Scan(p.ctx, span.Start, span.End, lastPage)
			if err != nil {
				return nil, err
			}
			for _, kv := range page {
				if err := w.delete(kv.Key); err != nil {
					return nil, err
				}
			}
			if len(page) < lastPage {
				break
			}
			span.Start = append(bytes.Clone(page[len(page)-1].Key), 0)
		}
		if err := w.flush(); err != nil {
			return nil, err
		}
	}
	return &Result{Tag: "DROP TABLE"}, nil
}
