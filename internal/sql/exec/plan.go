package exec

import (
	"bytes"
	"context"
	"math"
	"slices"

	"github.com/auxten/postgresql-parser/pkg/sql/sem/tree"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	"github.com/duchm1606/ducklingdb/internal/sql/catalog"
	"github.com/duchm1606/ducklingdb/internal/sql/rowenc"
	"github.com/duchm1606/ducklingdb/internal/sql/sem"
	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

// relation is a source of rows and what is known about them.
type relation struct {
	node  node
	scope sem.Scope
	// ordered lists columns that the rows are sorted by, ascending and without NULLs.
	ordered []int
}

type planner struct {
	ctx context.Context
	txn *txncoord.Txn
}

// table looks up the table called name.
func (p *planner) table(name *tree.TableName) (*catalog.Table, error) {
	if name.ExplicitCatalog || name.ExplicitSchema && name.Schema() != "public" {
		return nil, sqlerr.New(sqlerr.UndefinedTable, "relation %q does not exist", name.String())
	}
	return catalog.Get(p.ctx, p.txn, name.Table())
}

// target returns the table that a statement changes, and the scope of its rows.
func (p *planner) target(expr tree.TableExpr) (*catalog.Table, sem.Scope, error) {
	alias := tree.Name("")
	if aliased, ok := expr.(*tree.AliasedTableExpr); ok {
		expr, alias = aliased.Expr, aliased.As.Alias
	}
	name, ok := expr.(*tree.TableName)
	if !ok {
		return nil, nil, sqlerr.Unsupported("changing %s", tree.AsString(expr))
	}
	t, err := p.table(name)
	if err != nil {
		return nil, nil, err
	}
	if alias == "" {
		alias = tree.Name(t.Name)
	}
	return t, scopeOf(t, string(alias)), nil
}

func scopeOf(t *catalog.Table, alias string) sem.Scope {
	scope := make(sem.Scope, len(t.Columns))
	for i, c := range t.Columns {
		scope[i] = sem.ScopeColumn{Table: alias, Name: c.Name, Type: c.Type}
	}
	return scope
}

// conjuncts splits a condition into parts that all have to be true.
func conjuncts(expr tree.Expr) []tree.Expr {
	switch x := expr.(type) {
	case nil:
		return nil
	case *tree.ParenExpr:
		return conjuncts(x.Expr)
	case *tree.AndExpr:
		return append(conjuncts(x.Left), conjuncts(x.Right)...)
	default:
		return []tree.Expr{x}
	}
}

func whereExpr(w *tree.Where) tree.Expr {
	if w == nil {
		return nil
	}
	return w.Expr
}

// from plans a table expression.
//
// hints are conditions that every row of the final result satisfies. Rows that do not
// satisfy them may be left out here already, but need not be: whoever passes hints has
// to check them again. Only comparisons are used. These are never true for NULL, so
// it makes no difference if leaving out a row makes an outer join put NULLs in its place.
func (p *planner) from(expr tree.TableExpr, hints []tree.Expr) (*relation, error) {
	switch x := expr.(type) {
	case *tree.ParenTableExpr:
		return p.from(x.Expr, hints)
	case *tree.TableName:
		t, err := p.table(x)
		if err != nil {
			return nil, err
		}
		return p.scan(t, scopeOf(t, t.Name), hints), nil
	case *tree.AliasedTableExpr:
		return p.aliased(x, hints)
	case *tree.JoinTableExpr:
		return p.join(x, hints)
	default:
		return nil, sqlerr.Unsupported("%s in FROM", tree.AsString(expr))
	}
}

func (p *planner) aliased(x *tree.AliasedTableExpr, hints []tree.Expr) (*relation, error) {
	if x.Ordinality || x.Lateral || x.IndexFlags != nil || len(x.As.Cols) > 0 {
		return nil, sqlerr.Unsupported("%s in FROM", tree.AsString(x))
	}
	if sub, ok := x.Expr.(*tree.Subquery); ok {
		inner, ok := sub.Select.(*tree.ParenSelect)
		if !ok {
			return nil, sqlerr.Unsupported("%s in FROM", tree.AsString(x))
		}
		q, err := p.query(inner.Select)
		if err != nil {
			return nil, err
		}
		for i := range q.scope {
			q.scope[i].Table = string(x.As.Alias)
		}
		return q, nil
	}
	if x.As.Alias == "" {
		return p.from(x.Expr, hints)
	}
	name, ok := x.Expr.(*tree.TableName)
	if !ok {
		return nil, sqlerr.Unsupported("%s in FROM", tree.AsString(x))
	}
	t, err := p.table(name)
	if err != nil {
		return nil, err
	}
	return p.scan(t, scopeOf(t, string(x.As.Alias)), hints), nil
}

// scan reads the part of a table in which hints allow rows.
func (p *planner) scan(t *catalog.Table, scope sem.Scope, hints []tree.Expr) *relation {
	rel := &relation{scope: scope, ordered: t.PrimaryKey}
	span, point := spanFor(t, scope, hints)
	if point {
		rel.node = &getNode{txn: p.txn, table: t, key: span.Start}
	} else {
		rel.node = &scanNode{txn: p.txn, table: t, span: span}
	}
	return rel
}

// spanFor returns the narrowest span of keys that holds all rows satisfying hints. If
// point is true, only span.Start can be such a row.
func spanFor(t *catalog.Table, scope sem.Scope, hints []tree.Expr) (_ keys.Span, point bool) {
	type bound struct {
		op    sem.CompareOp
		value sem.Datum
	}
	bounds := make(map[int][]bound) // by column
	for _, hint := range hints {
		e, err := sem.Compile(hint, scope)
		if err != nil {
			continue // about other tables, too
		}
		c, ok := e.(*sem.Comparison)
		if !ok {
			continue
		}
		if _, ok := c.Left.(*sem.Constant); ok {
			c = c.Flip()
		}
		column, isColumn := c.Left.(*sem.Column)
		value, isConstant := c.Right.(*sem.Constant)
		if isColumn && isConstant && value.Value != nil {
			bounds[column.Index] = append(bounds[column.Index], bound{c.Op, value.Value})
		}
	}

	span := t.Span()
	for _, column := range t.PrimaryKey {
		prefix := span.Start
		fixed := false
		for _, b := range bounds[column] {
			if b.op == sem.EQ && !fixed {
				span.Start = rowenc.AppendKey(bytes.Clone(prefix), b.value)
				span.End = after(span.Start)
				fixed = true
			}
		}
		if fixed {
			continue
		}
		for _, b := range bounds[column] {
			at := rowenc.AppendKey(bytes.Clone(prefix), b.value)
			switch b.op {
			case sem.GE:
				span.Start = later(span.Start, at)
			case sem.GT:
				span.Start = later(span.Start, after(at))
			case sem.LT:
				span.End = earlier(span.End, at)
			case sem.LE:
				span.End = earlier(span.End, after(at))
			}
		}
		if bytes.Compare(span.Start, span.End) > 0 {
			span.End = span.Start // nothing satisfies the hints
		}
		return span, false
	}
	return span, true
}

// after returns the first key that does not begin with prefix, which is not all 0xff.
func after(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; ; i-- {
		if end[i]++; end[i] != 0 {
			return end[:i+1]
		}
	}
}

func later(a, b []byte) []byte {
	if bytes.Compare(a, b) > 0 {
		return a
	}
	return b
}

func earlier(a, b []byte) []byte {
	if bytes.Compare(a, b) < 0 {
		return a
	}
	return b
}

func (p *planner) join(x *tree.JoinTableExpr, hints []tree.Expr) (*relation, error) {
	if x.Hint != "" {
		return nil, sqlerr.Unsupported("a join hint")
	}
	join := &joinNode{}
	switch x.JoinType {
	case "", tree.AstInner, tree.AstCross:
	case tree.AstLeft:
		join.keepLeft = true
	case tree.AstRight:
		join.keepRight = true
	case tree.AstFull:
		join.keepLeft, join.keepRight = true, true
	default:
		return nil, sqlerr.Unsupported("%s JOIN", x.JoinType)
	}

	var on []tree.Expr
	var using tree.NameList
	switch cond := x.Cond.(type) {
	case nil:
	case *tree.OnJoinCond:
		on = conjuncts(cond.Expr)
	case *tree.UsingJoinCond:
		if using = cond.Cols; join.keepRight {
			return nil, sqlerr.Unsupported("USING in a RIGHT or FULL JOIN")
		}
	default:
		return nil, sqlerr.Unsupported("NATURAL JOIN")
	}
	// The condition of the join itself is a hint for a side unless that side's rows are
	// returned even if they do not match.
	leftHints, rightHints := slices.Clone(hints), slices.Clone(hints)
	if !join.keepLeft {
		leftHints = append(leftHints, on...)
	}
	if !join.keepRight {
		rightHints = append(rightHints, on...)
	}
	left, err := p.from(x.Left, leftHints)
	if err != nil {
		return nil, err
	}
	right, err := p.from(x.Right, rightHints)
	if err != nil {
		return nil, err
	}
	return p.joined(join, left, right, on, using, hints)
}

// joined completes a join of two relations whose other properties are set in join.
func (p *planner) joined(join *joinNode, left, right *relation, on []tree.Expr, using tree.NameList, hints []tree.Expr) (*relation, error) {
	for _, l := range left.scope {
		for _, r := range right.scope {
			if l.Table == r.Table && l.Table != "" {
				return nil, sqlerr.New(sqlerr.DuplicateAlias, "table name %q specified more than once", l.Table)
			}
		}
	}
	scope := slices.Concat(left.scope, right.scope)
	width := len(left.scope)
	for _, name := range using {
		l, err := left.scope.Resolve("", string(name))
		if err != nil {
			return nil, err
		}
		r, err := right.scope.Resolve("", string(name))
		if err != nil {
			return nil, err
		}
		if left.scope[l].Type != right.scope[r].Type {
			return nil, sqlerr.New(sqlerr.DatatypeMismatch, "JOIN USING: %q has different types", string(name))
		}
		join.leftKey, join.rightKey = append(join.leftKey, l), append(join.rightKey, r)
		scope[width+r].Merged = true
	}
	if len(on) > 0 {
		cond, err := sem.CompileCondition(and(on), scope, "argument of JOIN/ON")
		if err != nil {
			return nil, err
		}
		join.cond = cond
	}
	for _, expr := range slices.Concat(on, hints) {
		e, err := sem.Compile(expr, scope)
		if err != nil {
			continue
		}
		if c, ok := e.(*sem.Comparison); ok && c.Op == sem.EQ {
			l, okL := c.Left.(*sem.Column)
			r, okR := c.Right.(*sem.Column)
			if okL && okR && l.Index > r.Index {
				l, r = r, l
			}
			if okL && okR && l.Index < width && r.Index >= width {
				join.leftKey, join.rightKey = append(join.leftKey, l.Index), append(join.rightKey, r.Index-width)
			}
		}
	}
	join.left, join.right = left.node, right.node
	join.leftWidth, join.rightWidth = width, len(right.scope)
	return &relation{node: join, scope: scope}, nil
}

func and(exprs []tree.Expr) tree.Expr {
	out := exprs[0]
	for _, e := range exprs[1:] {
		out = &tree.AndExpr{Left: out, Right: e}
	}
	return out
}

// query plans a SELECT or VALUES with everything that belongs to it.
func (p *planner) query(s *tree.Select) (*relation, error) {
	if s.With != nil {
		return nil, sqlerr.Unsupported("WITH")
	}
	// FOR UPDATE needs nothing here: transactions are serializable without it.
	var rel *relation
	var err error
	switch q := s.Select.(type) {
	case *tree.SelectClause:
		rel, err = p.selectClause(q, s.OrderBy)
	case *tree.ValuesClause:
		if rel, err = p.values(q); err == nil {
			rel, err = ordered(rel, s.OrderBy)
		}
	case *tree.ParenSelect:
		if rel, err = p.query(q.Select); err == nil {
			rel, err = ordered(rel, s.OrderBy)
		}
	default:
		return nil, sqlerr.Unsupported("%s", tree.AsString(s.Select))
	}
	if err != nil {
		return nil, err
	}
	if s.Limit != nil {
		count, err := limitValue(s.Limit.Count, math.MaxInt64, "LIMIT")
		if err != nil {
			return nil, err
		}
		offset, err := limitValue(s.Limit.Offset, 0, "OFFSET")
		if err != nil {
			return nil, err
		}
		rel.node = &limitNode{input: rel.node, offset: offset, count: count}
	}
	return rel, nil
}

// limitValue evaluates the argument of LIMIT or OFFSET. Absent and NULL mean none.
func limitValue(expr tree.Expr, none int64, what string) (int64, error) {
	if expr == nil {
		return none, nil
	}
	e, err := sem.Compile(expr, nil)
	if err != nil {
		return 0, err
	}
	if e, err = sem.Assign(e, sem.Int, "argument of "+what); err != nil {
		return 0, err
	}
	d, err := e.Eval(nil)
	if err != nil || d == nil {
		return none, err
	}
	if d.(int64) < 0 {
		return 0, sqlerr.New(sqlerr.InvalidLimit, "%s must not be negative", what)
	}
	return d.(int64), nil
}

func (p *planner) values(q *tree.ValuesClause) (*relation, error) {
	rel := &relation{}
	exprs := make([][]sem.Expr, len(q.Rows))
	for i, row := range q.Rows {
		if len(row) != len(q.Rows[0]) {
			return nil, sqlerr.New(sqlerr.Syntax, "VALUES lists must all be the same length")
		}
		for j, expr := range row {
			e, err := sem.Compile(expr, nil)
			if err != nil {
				return nil, err
			}
			exprs[i] = append(exprs[i], e)
			if i == 0 {
				rel.scope = append(rel.scope, sem.ScopeColumn{Name: columnName(j)})
			}
			if c := &rel.scope[j]; c.Type == sem.Unknown || c.Type == sem.Int && e.Type() == sem.Float {
				c.Type = e.Type()
			}
		}
	}
	rows := make([]sem.Row, len(exprs))
	for i := range exprs {
		for j := range exprs[i] {
			c := &rel.scope[j]
			if c.Type == sem.Unknown {
				c.Type = sem.Text
			}
			var err error
			if exprs[i][j], err = sem.Assign(exprs[i][j], c.Type, "VALUES "+c.Name); err != nil {
				return nil, err
			}
		}
		var err error
		if rows[i], err = evalAll(exprs[i], nil); err != nil {
			return nil, err
		}
	}
	rel.node = &rowsNode{rows}
	return rel, nil
}

// output is a column of the result of a SELECT.
type output struct {
	name string
	expr tree.Expr // nil if it comes from a star
	sem.Expr
}

func (p *planner) selectClause(q *tree.SelectClause, orderBy tree.OrderBy) (*relation, error) {
	if len(q.DistinctOn) > 0 || len(q.Window) > 0 || q.From.AsOf.Expr != nil {
		return nil, sqlerr.Unsupported("DISTINCT ON, WINDOW or AS OF SYSTEM TIME")
	}
	hints := conjuncts(whereExpr(q.Where))
	input := &relation{node: &rowsNode{[]sem.Row{{}}}}
	for i, expr := range q.From.Tables {
		rel, err := p.from(expr, hints)
		if err != nil {
			return nil, err
		}
		if i > 0 {
			if rel, err = p.joined(&joinNode{}, input, rel, nil, nil, hints); err != nil {
				return nil, err
			}
		}
		input = rel
	}
	if q.Where != nil {
		cond, err := sem.CompileCondition(q.Where.Expr, input.scope, "argument of WHERE")
		if err != nil {
			return nil, err
		}
		input.node = &filterNode{input.node, cond}
	}

	var agg *sem.Aggregation
	if len(q.GroupBy) > 0 || q.Having != nil || hasAggregate(q.Exprs, orderBy) {
		agg = &sem.Aggregation{}
		for _, expr := range q.GroupBy {
			expr, err := groupExpr(expr, q.Exprs, input.scope)
			if err != nil {
				return nil, err
			}
			if err := agg.GroupBy(expr, input.scope); err != nil {
				return nil, err
			}
		}
	}
	compile := func(expr tree.Expr) (sem.Expr, error) {
		if agg != nil {
			return sem.CompileGrouped(expr, input.scope, agg)
		}
		return sem.Compile(expr, input.scope)
	}
	outputs, err := selectList(q.Exprs, input.scope, agg != nil, compile)
	if err != nil {
		return nil, err
	}

	// Columns to sort by that are not in the result are added at the end, and removed
	// again after sorting.
	width := len(outputs)
	var sortKeys []sortKey
	for _, o := range orderBy {
		column, err := outputColumn(o, outputs[:width])
		if err != nil {
			return nil, err
		}
		if column < 0 {
			if q.Distinct {
				return nil, sqlerr.New(sqlerr.InvalidColumnRef, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
			}
			e, err := compile(o.Expr)
			if err != nil {
				return nil, err
			}
			column = len(outputs)
			outputs = append(outputs, output{Expr: sem.Known(e)})
		}
		sortKeys = append(sortKeys, newSortKey(o, column))
	}
	var having sem.Expr
	if q.Having != nil {
		if having, err = compile(q.Having.Expr); err != nil {
			return nil, err
		}
		if having, err = sem.Assign(having, sem.Bool, "argument of HAVING"); err != nil {
			return nil, err
		}
	}

	out := &relation{node: input.node}
	if agg != nil {
		out.node = &aggregateNode{input: out.node, agg: agg}
	}
	if having != nil {
		out.node = &filterNode{out.node, having}
	}
	exprs := make([]sem.Expr, len(outputs))
	for i, o := range outputs {
		exprs[i] = o.Expr
		if i < width {
			out.scope = append(out.scope, sem.ScopeColumn{Name: o.name, Type: o.Type()})
		}
	}
	out.node = &projectNode{out.node, exprs}
	if q.Distinct {
		out.node = &distinctNode{input: out.node, seen: make(map[string]struct{})}
	}
	if len(sortKeys) > 0 && (agg != nil || !alreadySorted(sortKeys, exprs, input.ordered)) {
		out.node = &sortNode{input: out.node, keys: sortKeys}
	}
	if len(outputs) > width {
		out.node = &truncateNode{out.node, width}
	}
	return out, nil
}

// hasAggregate reports whether any of the expressions calls an aggregate function.
func hasAggregate(exprs tree.SelectExprs, orderBy tree.OrderBy) bool {
	found := false
	visit := func(expr tree.Expr) (bool, tree.Expr, error) {
		if f, ok := expr.(*tree.FuncExpr); ok {
			_, isAggregate := sem.AggregateName(f)
			found = found || isAggregate
		}
		return true, expr, nil
	}
	for _, e := range exprs {
		tree.SimpleVisit(e.Expr, visit)
	}
	for _, o := range orderBy {
		tree.SimpleVisit(o.Expr, visit)
	}
	return found
}

// position returns the output column that an integer literal in ORDER BY or GROUP BY
// refers to, counting from 0.
func position(expr tree.Expr) (int64, bool) {
	n, ok := expr.(*tree.NumVal)
	if !ok || !n.ShouldBeInt64() {
		return 0, false
	}
	i, err := n.AsInt64()
	return i - 1, err == nil
}

// groupExpr resolves a position or an alias in GROUP BY to the expression it stands for.
func groupExpr(expr tree.Expr, list tree.SelectExprs, input sem.Scope) (tree.Expr, error) {
	if i, ok := position(expr); ok {
		if i < 0 || i >= int64(len(list)) {
			return nil, sqlerr.New(sqlerr.InvalidColumnRef, "GROUP BY position %d is not in select list", i+1)
		}
		return list[i].Expr, nil
	}
	if name, ok := expr.(*tree.UnresolvedName); ok && name.NumParts == 1 && !name.Star {
		if _, err := input.Resolve("", name.Parts[0]); err != nil {
			for _, e := range list {
				if string(e.As) == name.Parts[0] {
					return e.Expr, nil
				}
			}
		}
	}
	return expr, nil
}

func selectList(list tree.SelectExprs, input sem.Scope, grouped bool, compile func(tree.Expr) (sem.Expr, error)) ([]output, error) {
	var out []output
	for _, item := range list {
		if table, ok := star(item.Expr); ok {
			found := false
			for i, c := range input {
				if table != "" && c.Table != table || table == "" && c.Merged {
					continue
				}
				found = true
				if grouped {
					return nil, sqlerr.Unsupported("a star in a query with aggregates or GROUP BY")
				}
				out = append(out, output{name: c.Name, Expr: &sem.Column{Index: i, Typ: c.Type}})
			}
			if !found {
				if table != "" {
					return nil, sqlerr.New(sqlerr.UndefinedTable, "missing FROM-clause entry for table %q", table)
				}
				return nil, sqlerr.New(sqlerr.Syntax, "SELECT * with no tables specified is not valid")
			}
			continue
		}
		e, err := compile(item.Expr)
		if err != nil {
			return nil, err
		}
		name := string(item.As)
		if name == "" {
			name = nameFor(item.Expr)
		}
		out = append(out, output{name: name, expr: item.Expr, Expr: sem.Known(e)})
	}
	return out, nil
}

// star reports whether expr is * or table.*.
func star(expr tree.Expr) (table string, ok bool) {
	switch x := expr.(type) {
	case tree.UnqualifiedStar:
		return "", true
	case *tree.UnresolvedName:
		return x.Parts[1], x.Star
	}
	return "", false
}

const unnamed = "?column?"

// nameFor returns the name PostgreSQL gives to a column computed by expr.
func nameFor(expr tree.Expr) string {
	switch x := expr.(type) {
	case *tree.ParenExpr:
		return nameFor(x.Expr)
	case *tree.CastExpr:
		inner := x.Expr
		for {
			if cast, ok := inner.(*tree.CastExpr); ok {
				inner = cast.Expr
			} else if paren, ok := inner.(*tree.ParenExpr); ok {
				inner = paren.Expr
			} else {
				break
			}
		}
		if name := nameFor(inner); name != unnamed {
			return name
		}
		return x.Type.PGName()
	case *tree.UnresolvedName:
		return x.Parts[0]
	case *tree.FuncExpr:
		return x.Func.String()
	default:
		return unnamed
	}
}

func columnName(i int) string { return "column" + sem.Format(int64(i+1)) }

// outputColumn returns the output column that o refers to by position, by name or by
// repeating its expression, or -1 if it is something else.
func outputColumn(o *tree.Order, outputs []output) (int, error) {
	if o.OrderType != tree.OrderByColumn {
		return 0, sqlerr.Unsupported("ORDER BY INDEX")
	}
	if i, ok := position(o.Expr); ok {
		if i < 0 || i >= int64(len(outputs)) {
			return 0, sqlerr.New(sqlerr.InvalidColumnRef, "ORDER BY position %d is not in select list", i+1)
		}
		return int(i), nil
	}
	found := -1
	if name, ok := o.Expr.(*tree.UnresolvedName); ok && name.NumParts == 1 && !name.Star {
		for i, out := range outputs {
			if out.name != name.Parts[0] {
				continue
			}
			if found >= 0 && !sameColumn(outputs[found], out) {
				return 0, sqlerr.New(sqlerr.AmbiguousColumn, "ORDER BY %q is ambiguous", name.Parts[0])
			}
			found = i
		}
	}
	text := tree.AsString(o.Expr)
	for i, out := range outputs {
		if found < 0 && out.expr != nil && tree.AsString(out.expr) == text {
			found = i
		}
	}
	return found, nil
}

func sameColumn(a, b output) bool {
	x, okX := a.Expr.(*sem.Column)
	y, okY := b.Expr.(*sem.Column)
	return okX && okY && *x == *y
}

func newSortKey(o *tree.Order, column int) sortKey {
	k := sortKey{column: column, desc: o.Direction == tree.Descending}
	// By default, NULL counts as larger than anything else.
	k.nullsFirst = k.desc && o.NullsOrder == tree.DefaultNullsOrder || o.NullsOrder == tree.NullsFirst
	return k
}

// alreadySorted reports whether rows sorted by the input columns in ordered are sorted
// by keys, which refer to exprs.
func alreadySorted(keys []sortKey, exprs []sem.Expr, ordered []int) bool {
	if len(keys) > len(ordered) {
		return false
	}
	for i, k := range keys {
		if c, ok := exprs[k.column].(*sem.Column); !ok || c.Index != ordered[i] || k.desc {
			return false
		}
	}
	return true
}

// ordered sorts rel by some of its columns.
func ordered(rel *relation, orderBy tree.OrderBy) (*relation, error) {
	if len(orderBy) == 0 {
		return rel, nil
	}
	outputs := make([]output, len(rel.scope))
	for i, c := range rel.scope {
		outputs[i] = output{name: c.Name, Expr: &sem.Column{Index: i, Typ: c.Type}}
	}
	sort := &sortNode{input: rel.node}
	for _, o := range orderBy {
		column, err := outputColumn(o, outputs)
		if err != nil {
			return nil, err
		}
		if column < 0 {
			return nil, sqlerr.Unsupported("ORDER BY %s here", tree.AsString(o.Expr))
		}
		sort.keys = append(sort.keys, newSortKey(o, column))
	}
	return &relation{node: sort, scope: rel.scope}, nil
}
