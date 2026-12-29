package exec

import (
	"bytes"
	"context"
	"slices"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/sql/catalog"
	"github.com/duchm1606/ducklingdb/internal/sql/rowenc"
	"github.com/duchm1606/ducklingdb/internal/sql/sem"
)

// node produces rows, one at a time. A query is a tree of nodes, each pulling rows
// from those below it.
type node interface {
	// next returns the next row, or nil after the last one. The caller may keep the row
	// but must not change it.
	next(ctx context.Context) (sem.Row, error)
}

// drain returns all rows of n.
func drain(ctx context.Context, n node) ([]sem.Row, error) {
	var rows []sem.Row
	for {
		row, err := n.next(ctx)
		if err != nil || row == nil {
			return rows, err
		}
		rows = append(rows, row)
	}
}

// evalAll evaluates each of exprs for row.
func evalAll(exprs []sem.Expr, row sem.Row) (sem.Row, error) {
	out := make(sem.Row, len(exprs))
	for i, e := range exprs {
		var err error
		if out[i], err = e.Eval(row); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// rowsNode returns rows it has been given.
type rowsNode struct{ rows []sem.Row }

func (n *rowsNode) next(context.Context) (sem.Row, error) {
	if len(n.rows) == 0 {
		return nil, nil
	}
	row := n.rows[0]
	n.rows = n.rows[1:]
	return row, nil
}

// The number of rows a scan fetches at a time. It starts small in case that a LIMIT
// needs no more.
const (
	firstPage = 64
	lastPage  = 4096
)

// scanNode returns the rows of a table that lie in span, in the order of the primary key.
type scanNode struct {
	txn   *txncoord.Txn
	table *catalog.Table
	span  keys.Span

	pageSize int64
	page     []*pb.KeyValue
	done     bool
}

func (n *scanNode) next(ctx context.Context) (sem.Row, error) {
	if len(n.page) == 0 {
		if n.done {
			return nil, nil
		}
		n.pageSize = min(max(firstPage, 4*n.pageSize), lastPage)
		var err error
		if n.page, err = n.txn.Scan(ctx, n.span.Start, n.span.End, n.pageSize); err != nil {
			return nil, err
		}
		n.done = int64(len(n.page)) < n.pageSize
		if len(n.page) == 0 {
			return nil, nil
		}
		n.span.Start = append(bytes.Clone(n.page[len(n.page)-1].Key), 0)
	}
	kv := n.page[0]
	n.page = n.page[1:]
	return rowenc.Decode(n.table, kv.Key, kv.Value.GetRawBytes())
}

// getNode returns the row with the given key, if there is one.
type getNode struct {
	txn   *txncoord.Txn
	table *catalog.Table
	key   []byte
	done  bool
}

func (n *getNode) next(ctx context.Context) (sem.Row, error) {
	if n.done {
		return nil, nil
	}
	n.done = true
	value, err := n.txn.Get(ctx, n.key)
	if err != nil || value == nil {
		return nil, err
	}
	return rowenc.Decode(n.table, n.key, value)
}

type filterNode struct {
	input node
	cond  sem.Expr
}

func (n *filterNode) next(ctx context.Context) (sem.Row, error) {
	for {
		row, err := n.input.next(ctx)
		if err != nil || row == nil {
			return nil, err
		}
		if ok, err := n.cond.Eval(row); err != nil {
			return nil, err
		} else if ok == true { // neither false nor NULL
			return row, nil
		}
	}
}

type projectNode struct {
	input node
	exprs []sem.Expr
}

func (n *projectNode) next(ctx context.Context) (sem.Row, error) {
	row, err := n.input.next(ctx)
	if err != nil || row == nil {
		return nil, err
	}
	return evalAll(n.exprs, row)
}

// truncateNode drops all but the first columns of each row.
type truncateNode struct {
	input node
	width int
}

func (n *truncateNode) next(ctx context.Context) (sem.Row, error) {
	row, err := n.input.next(ctx)
	if err != nil || row == nil {
		return nil, err
	}
	return row[:n.width:n.width], nil
}

type distinctNode struct {
	input node
	seen  map[string]struct{}
}

func (n *distinctNode) next(ctx context.Context) (sem.Row, error) {
	for {
		row, err := n.input.next(ctx)
		if err != nil || row == nil {
			return nil, err
		}
		var key []byte
		for _, d := range row {
			key = sem.AppendGroupKey(key, d)
		}
		if _, ok := n.seen[string(key)]; !ok {
			n.seen[string(key)] = struct{}{}
			return row, nil
		}
	}
}

type sortKey struct {
	column           int
	desc, nullsFirst bool
}

type sortNode struct {
	input  node
	keys   []sortKey
	sorted node
}

func (n *sortNode) next(ctx context.Context) (sem.Row, error) {
	if n.sorted == nil {
		rows, err := drain(ctx, n.input)
		if err != nil {
			return nil, err
		}
		slices.SortStableFunc(rows, func(a, b sem.Row) int {
			for _, k := range n.keys {
				x, y := a[k.column], b[k.column]
				order := sem.Compare(x, y)
				if x == nil || y == nil { // NULLs are last now; desc does not matter for them
					if k.nullsFirst {
						order = -order
					}
				} else if k.desc {
					order = -order
				}
				if order != 0 {
					return order
				}
			}
			return 0
		})
		n.sorted = &rowsNode{rows}
	}
	return n.sorted.next(ctx)
}

type limitNode struct {
	input         node
	offset, count int64
}

func (n *limitNode) next(ctx context.Context) (sem.Row, error) {
	for ; n.offset > 0; n.offset-- {
		if row, err := n.input.next(ctx); err != nil || row == nil {
			return nil, err
		}
	}
	if n.count == 0 {
		return nil, nil
	}
	n.count--
	return n.input.next(ctx)
}

// joinNode combines each row on the left with the matching rows on the right. The
// rows on the right are kept in a hash table by the values of the key columns; with
// no key columns, that compares every row with every other.
type joinNode struct {
	left, right           node
	leftKey, rightKey     []int    // columns that have to be equal
	cond                  sem.Expr // on the combined row; nil if there is nothing else
	keepLeft, keepRight   bool     // return rows without a match, too, filled up with NULL
	leftWidth, rightWidth int

	table     map[string][]*joinRow
	all       []*joinRow // the rows on the right, in order
	current   sem.Row    // the row on the left being matched
	matched   bool
	remaining []*joinRow
	unmatched int // position in all, once the left side is finished
}

type joinRow struct {
	row     sem.Row
	matched bool
}

// joinKey returns the hash key of a row, or false if it contains NULL, which is equal
// to nothing.
func joinKey(row sem.Row, columns []int) (string, bool) {
	var key []byte
	for _, i := range columns {
		if row[i] == nil {
			return "", false
		}
		key = sem.AppendGroupKey(key, row[i])
	}
	return string(key), true
}

func (n *joinNode) build(ctx context.Context) error {
	rows, err := drain(ctx, n.right)
	if err != nil {
		return err
	}
	n.table = make(map[string][]*joinRow)
	for _, row := range rows {
		r := &joinRow{row: row}
		n.all = append(n.all, r)
		if key, ok := joinKey(row, n.rightKey); ok {
			n.table[key] = append(n.table[key], r)
		}
	}
	return nil
}

func (n *joinNode) next(ctx context.Context) (sem.Row, error) {
	if n.table == nil {
		if err := n.build(ctx); err != nil {
			return nil, err
		}
	}
	for {
		for len(n.remaining) > 0 {
			r := n.remaining[0]
			n.remaining = n.remaining[1:]
			row := slices.Concat(n.current, r.row)
			if n.cond != nil {
				ok, err := n.cond.Eval(row)
				if err != nil {
					return nil, err
				}
				if ok != true {
					continue
				}
			}
			n.matched, r.matched = true, true
			return row, nil
		}
		if n.current != nil && !n.matched && n.keepLeft {
			row := slices.Concat(n.current, make(sem.Row, n.rightWidth))
			n.current = nil
			return row, nil
		}
		if n.left != nil {
			var err error
			if n.current, err = n.left.next(ctx); err != nil {
				return nil, err
			}
			n.matched = false
			if n.current != nil {
				if key, ok := joinKey(n.current, n.leftKey); ok {
					n.remaining = n.table[key]
				}
				continue
			}
			n.left = nil
		}
		for n.keepRight && n.unmatched < len(n.all) {
			r := n.all[n.unmatched]
			n.unmatched++
			if !r.matched {
				return slices.Concat(make(sem.Row, n.leftWidth), r.row), nil
			}
		}
		return nil, nil
	}
}

// aggregateNode returns one row for each group of rows, as described by sem.Aggregation.
type aggregateNode struct {
	input node
	agg   *sem.Aggregation
	out   node
}

type group struct {
	keys sem.Row
	accs []accumulator
}

func (n *aggregateNode) next(ctx context.Context) (sem.Row, error) {
	if n.out == nil {
		rows, err := n.run(ctx)
		if err != nil {
			return nil, err
		}
		n.out = &rowsNode{rows}
	}
	return n.out.next(ctx)
}

func (n *aggregateNode) run(ctx context.Context) ([]sem.Row, error) {
	groups := make(map[string]*group)
	var order []*group // so that the result does not depend on the map
	find := func(key string, keys sem.Row) *group {
		g, ok := groups[key]
		if !ok {
			g = &group{keys: keys, accs: make([]accumulator, len(n.agg.Calls))}
			groups[key] = g
			order = append(order, g)
		}
		return g
	}
	if len(n.agg.Groups) == 0 {
		find("", nil) // there is a result even without any rows
	}
	for {
		row, err := n.input.next(ctx)
		if err != nil {
			return nil, err
		}
		if row == nil {
			break
		}
		keys, err := evalAll(n.agg.Groups, row)
		if err != nil {
			return nil, err
		}
		var key []byte
		for _, d := range keys {
			key = sem.AppendGroupKey(key, d)
		}
		g := find(string(key), keys)
		for i, call := range n.agg.Calls {
			if err := g.accs[i].add(call, row); err != nil {
				return nil, err
			}
		}
	}
	rows := make([]sem.Row, len(order))
	for i, g := range order {
		rows[i] = g.keys
		for j, call := range n.agg.Calls {
			rows[i] = append(rows[i], g.accs[j].result(call))
		}
	}
	return rows, nil
}

// accumulator computes one aggregate for one group.
type accumulator struct {
	count    int64
	intSum   int64
	floatSum float64
	best     sem.Datum // for min and max
	seen     map[string]struct{}
}

func (a *accumulator) add(call sem.Aggregate, row sem.Row) error {
	if call.Arg == nil {
		a.count++
		return nil
	}
	d, err := call.Arg.Eval(row)
	if err != nil || d == nil { // aggregates ignore NULL
		return err
	}
	if call.Distinct {
		key := string(sem.AppendGroupKey(nil, d))
		if _, ok := a.seen[key]; ok {
			return nil
		}
		if a.seen == nil {
			a.seen = make(map[string]struct{})
		}
		a.seen[key] = struct{}{}
	}
	a.count++
	switch call.Func {
	case "sum", "avg":
		if x, ok := d.(int64); ok && call.Func == "sum" {
			a.intSum, err = sem.AddInts(a.intSum, x)
		} else if ok {
			a.floatSum += float64(x)
		} else {
			a.floatSum += d.(float64)
		}
	case "min":
		if a.best == nil || sem.Compare(d, a.best) < 0 {
			a.best = d
		}
	case "max":
		if a.best == nil || sem.Compare(d, a.best) > 0 {
			a.best = d
		}
	}
	return err
}

func (a *accumulator) result(call sem.Aggregate) sem.Datum {
	switch {
	case call.Func == "count":
		return a.count
	case a.count == 0:
		return nil
	case call.Func == "avg":
		return a.floatSum / float64(a.count)
	case call.Func == "sum" && call.Arg.Type() == sem.Int:
		return a.intSum
	case call.Func == "sum":
		return a.floatSum
	default:
		return a.best
	}
}
