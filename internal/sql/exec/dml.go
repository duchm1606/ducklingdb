package exec

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/auxten/postgresql-parser/pkg/sql/sem/tree"

	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/sql/catalog"
	"github.com/duchm1606/ducklingdb/internal/sql/rowenc"
	"github.com/duchm1606/ducklingdb/internal/sql/sem"
	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

// How much a writer collects before it sends it off.
const (
	maxBatchRequests = 1000
	maxBatchBytes    = 1 << 20
)

// writer changes rows of a table, many in one round trip.
type writer struct {
	ctx   context.Context
	txn   *txncoord.Txn
	table *catalog.Table
	reqs  []*pb.RequestUnion
	size  int
}

// insert adds a row whose key must not be in use yet.
func (w *writer) insert(row sem.Row) error {
	key := rowenc.Key(w.table, row)
	if err := w.add(len(key), &pb.RequestUnion{Value: &pb.RequestUnion_Get{Get: &pb.GetRequest{Key: key}}}); err != nil {
		return err
	}
	return w.put(row)
}

// put stores a row, in place of any with the same key.
func (w *writer) put(row sem.Row) error {
	key, value := rowenc.Encode(w.table, row)
	return w.add(len(key)+len(value), &pb.RequestUnion{Value: &pb.RequestUnion_Put{
		Put: &pb.PutRequest{Key: key, Value: &pb.Value{RawBytes: value}}}})
}

func (w *writer) delete(key []byte) error {
	return w.add(len(key), &pb.RequestUnion{Value: &pb.RequestUnion_Delete{Delete: &pb.DeleteRequest{Key: key}}})
}

func (w *writer) add(size int, req *pb.RequestUnion) error {
	if len(w.reqs) == maxBatchRequests || len(w.reqs) > 0 && w.size+size > maxBatchBytes {
		if err := w.flush(); err != nil {
			return err
		}
	}
	w.reqs, w.size = append(w.reqs, req), w.size+size
	return nil
}

// flush sends everything that has been collected. It must be called at the end.
func (w *writer) flush() error {
	if len(w.reqs) == 0 {
		return nil
	}
	resps, err := w.txn.Send(w.ctx, w.reqs...)
	if err != nil {
		return err
	}
	for i, resp := range resps {
		if resp.GetGet().GetValue() != nil {
			return w.duplicate(w.reqs[i].GetGet().Key)
		}
	}
	w.reqs, w.size = nil, 0
	return nil
}

func (w *writer) duplicate(key []byte) error {
	values, err := rowenc.DecodeKey(w.table, key)
	if err != nil {
		return err
	}
	names, texts := make([]string, len(values)), make([]string, len(values))
	for i, column := range w.table.PrimaryKey {
		names[i], texts[i] = w.table.Columns[column].Name, sem.Format(values[i])
	}
	return sqlerr.New(sqlerr.UniqueViolation, "duplicate key value violates unique constraint \"%s_pkey\": key (%s)=(%s) already exists",
		w.table.Name, strings.Join(names, ", "), strings.Join(texts, ", "))
}

// check reports whether row may be stored in t.
func check(t *catalog.Table, row sem.Row) error {
	for i, c := range t.Columns {
		switch x := row[i].(type) {
		case nil:
			if c.NotNull {
				return sqlerr.New(sqlerr.NotNullViolation, "null value in column %q of relation %q violates not-null constraint", c.Name, t.Name)
			}
		case int64:
			if shift := 64 - c.Width; x<<shift>>shift != x {
				return sqlerr.New(sqlerr.OutOfRange, "value %d is out of range for column %q of type INT%d", x, c.Name, c.Width/8)
			}
		case string:
			if c.Width > 0 && utf8.RuneCountInString(x) > c.Width {
				return sqlerr.New(sqlerr.StringTooLong, "value too long for column %q, which holds up to %d characters", c.Name, c.Width)
			}
		}
	}
	return nil
}

// targetColumns resolves the names of columns to be written.
func targetColumns(t *catalog.Table, names tree.NameList) ([]int, error) {
	columns := make([]int, len(names))
	seen := make(map[tree.Name]bool)
	for i, name := range names {
		if seen[name] {
			return nil, sqlerr.New(sqlerr.DuplicateColumn, "column %q specified more than once", string(name))
		}
		seen[name] = true
		if columns[i] = t.ColumnIndex(string(name)); columns[i] < 0 {
			return nil, sqlerr.New(sqlerr.UndefinedColumn, "column %q of relation %q does not exist", string(name), t.Name)
		}
	}
	return columns, nil
}

func isReturning(r tree.ReturningClause) bool {
	_, none := r.(*tree.NoReturningClause)
	return r != nil && !none
}

func (p *planner) insert(s *tree.Insert) (*Result, error) {
	switch {
	case s.With != nil:
		return nil, sqlerr.Unsupported("WITH")
	case s.OnConflict != nil:
		return nil, sqlerr.Unsupported("ON CONFLICT")
	case isReturning(s.Returning):
		return nil, sqlerr.Unsupported("RETURNING")
	}
	t, _, err := p.target(s.Table)
	if err != nil {
		return nil, err
	}
	columns, err := targetColumns(t, s.Columns)
	if err != nil {
		return nil, err
	}
	if len(s.Columns) == 0 {
		for i := range t.Columns {
			columns = append(columns, i)
		}
	}
	sources, err := p.insertSource(s, t, columns)
	if err != nil {
		return nil, err
	}
	w := &writer{ctx: p.ctx, txn: p.txn, table: t}
	for _, source := range sources {
		row := make(sem.Row, len(t.Columns))
		for i, d := range source {
			row[columns[i]] = d
		}
		if err := check(t, row); err != nil {
			return nil, err
		}
		if err := w.insert(row); err != nil {
			return nil, err
		}
	}
	if err := w.flush(); err != nil {
		return nil, err
	}
	return &Result{Tag: fmt.Sprintf("INSERT 0 %d", len(sources))}, nil
}

// insertSource returns the rows to insert, with values for the given columns of t.
func (p *planner) insertSource(s *tree.Insert, t *catalog.Table, columns []int) ([]sem.Row, error) {
	if s.Rows == nil || s.Rows.Select == nil { // DEFAULT VALUES
		return []sem.Row{nil}, nil
	}
	checkWidth := func(width int) error {
		if width > len(columns) {
			return sqlerr.New(sqlerr.Syntax, "INSERT has more expressions than target columns")
		}
		if width < len(columns) && len(s.Columns) > 0 {
			return sqlerr.New(sqlerr.Syntax, "INSERT has more target columns than expressions")
		}
		return nil
	}
	assign := func(e sem.Expr, i int) (sem.Expr, error) {
		c := t.Columns[columns[i]]
		return sem.Assign(e, c.Type, fmt.Sprintf("column %q", c.Name))
	}

	values, ok := s.Rows.Select.(*tree.ValuesClause)
	if ok && s.Rows.With == nil && s.Rows.OrderBy == nil && s.Rows.Limit == nil {
		// Unlike elsewhere, each value is converted to the type of its column by itself,
		// and may be DEFAULT.
		rows := make([]sem.Row, len(values.Rows))
		for r, exprs := range values.Rows {
			if len(exprs) != len(values.Rows[0]) {
				return nil, sqlerr.New(sqlerr.Syntax, "VALUES lists must all be the same length")
			}
			if err := checkWidth(len(exprs)); err != nil {
				return nil, err
			}
			rows[r] = make(sem.Row, len(exprs))
			for i, expr := range exprs {
				if _, ok := expr.(tree.DefaultVal); ok {
					continue // no column has a default other than NULL
				}
				e, err := sem.Compile(expr, nil)
				if err != nil {
					return nil, err
				}
				if e, err = assign(e, i); err != nil {
					return nil, err
				}
				if rows[r][i], err = e.Eval(nil); err != nil {
					return nil, err
				}
			}
		}
		return rows, nil
	}

	rel, err := p.query(s.Rows)
	if err != nil {
		return nil, err
	}
	if err := checkWidth(len(rel.scope)); err != nil {
		return nil, err
	}
	exprs := make([]sem.Expr, len(rel.scope))
	for i, c := range rel.scope {
		if exprs[i], err = assign(&sem.Column{Index: i, Typ: c.Type}, i); err != nil {
			return nil, err
		}
	}
	// All rows are read before the first is written, which might otherwise turn up in
	// the query.
	return drain(p.ctx, &projectNode{rel.node, exprs})
}

// matching returns the rows of t that satisfy where.
func (p *planner) matching(t *catalog.Table, scope sem.Scope, where *tree.Where) ([]sem.Row, error) {
	n := p.scan(t, scope, conjuncts(whereExpr(where))).node
	if where != nil {
		cond, err := sem.CompileCondition(where.Expr, scope, "argument of WHERE")
		if err != nil {
			return nil, err
		}
		n = &filterNode{n, cond}
	}
	return drain(p.ctx, n)
}

func (p *planner) update(s *tree.Update) (*Result, error) {
	switch {
	case s.With != nil:
		return nil, sqlerr.Unsupported("WITH")
	case len(s.From) > 0:
		return nil, sqlerr.Unsupported("UPDATE ... FROM")
	case len(s.OrderBy) > 0 || s.Limit != nil:
		return nil, sqlerr.Unsupported("UPDATE with ORDER BY or LIMIT")
	case isReturning(s.Returning):
		return nil, sqlerr.Unsupported("RETURNING")
	}
	t, scope, err := p.target(s.Table)
	if err != nil {
		return nil, err
	}
	var names tree.NameList
	var exprs []sem.Expr
	for _, u := range s.Exprs {
		if u.Tuple {
			return nil, sqlerr.Unsupported("assigning to a list of columns")
		}
		names = append(names, u.Names...)
	}
	columns, err := targetColumns(t, names)
	if err != nil {
		return nil, err
	}
	for i, u := range s.Exprs {
		c := t.Columns[columns[i]]
		if _, ok := u.Expr.(tree.DefaultVal); ok {
			exprs = append(exprs, &sem.Constant{Typ: c.Type})
			continue
		}
		e, err := sem.Compile(u.Expr, scope)
		if err != nil {
			return nil, err
		}
		if e, err = sem.Assign(e, c.Type, fmt.Sprintf("column %q", c.Name)); err != nil {
			return nil, err
		}
		exprs = append(exprs, e)
	}

	rows, err := p.matching(t, scope, s.Where)
	if err != nil {
		return nil, err
	}
	w := &writer{ctx: p.ctx, txn: p.txn, table: t}
	var moved []sem.Row // rows with a new key
	for _, old := range rows {
		values, err := evalAll(exprs, old)
		if err != nil {
			return nil, err
		}
		row := append(sem.Row(nil), old...)
		for i, d := range values {
			row[columns[i]] = d
		}
		if err := check(t, row); err != nil {
			return nil, err
		}
		if key := rowenc.Key(t, old); bytes.Equal(key, rowenc.Key(t, row)) {
			err = w.put(row)
		} else {
			moved = append(moved, row)
			err = w.delete(key)
		}
		if err != nil {
			return nil, err
		}
	}
	// Only now, because one row may take the place of another.
	for _, row := range moved {
		if err := w.insert(row); err != nil {
			return nil, err
		}
	}
	if err := w.flush(); err != nil {
		return nil, err
	}
	return &Result{Tag: fmt.Sprintf("UPDATE %d", len(rows))}, nil
}

func (p *planner) delete(s *tree.Delete) (*Result, error) {
	switch {
	case s.With != nil:
		return nil, sqlerr.Unsupported("WITH")
	case len(s.OrderBy) > 0 || s.Limit != nil:
		return nil, sqlerr.Unsupported("DELETE with ORDER BY or LIMIT")
	case isReturning(s.Returning):
		return nil, sqlerr.Unsupported("RETURNING")
	}
	t, scope, err := p.target(s.Table)
	if err != nil {
		return nil, err
	}
	rows, err := p.matching(t, scope, s.Where)
	if err != nil {
		return nil, err
	}
	w := &writer{ctx: p.ctx, txn: p.txn, table: t}
	for _, row := range rows {
		if err := w.delete(rowenc.Key(t, row)); err != nil {
			return nil, err
		}
	}
	if err := w.flush(); err != nil {
		return nil, err
	}
	return &Result{Tag: fmt.Sprintf("DELETE %d", len(rows))}, nil
}
