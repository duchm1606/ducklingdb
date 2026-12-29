package sem

import (
	"slices"

	"github.com/auxten/postgresql-parser/pkg/sql/sem/tree"
	"github.com/auxten/postgresql-parser/pkg/sql/types"

	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

// Scope lists the columns an expression can refer to, in the order of the row.
type Scope []ScopeColumn

type ScopeColumn struct {
	Table, Name string
	Type        Type
	// Merged marks the second copy of a column that JOIN USING has merged. Only a
	// name with the table in front refers to it.
	Merged bool
}

// Resolve finds the column with the given name. table is empty if not given.
func (s Scope) Resolve(table, name string) (int, error) {
	found := -1
	for i, c := range s {
		if c.Name != name || table != "" && c.Table != table || table == "" && c.Merged {
			continue
		}
		if found >= 0 {
			return 0, sqlerr.New(sqlerr.AmbiguousColumn, "column reference %q is ambiguous", name)
		}
		found = i
	}
	if found < 0 {
		if table != "" {
			if !slices.ContainsFunc(s, func(c ScopeColumn) bool { return c.Table == table }) {
				return 0, sqlerr.New(sqlerr.UndefinedTable, "missing FROM-clause entry for table %q", table)
			}
			name = table + "." + name
		}
		return 0, sqlerr.New(sqlerr.UndefinedColumn, "column %q does not exist", name)
	}
	return found, nil
}

// Aggregation is what a query with aggregates or GROUP BY computes from its input: a
// row for each group, made up of the grouping expressions and then the aggregates.
type Aggregation struct {
	Groups []Expr
	Calls  []Aggregate

	texts []string // the source of each group
}

// Aggregate is one aggregate function call.
type Aggregate struct {
	Func     string // count, sum, avg, min or max
	Arg      Expr   // nil for count(*)
	Distinct bool
	typ      Type
}

// GroupBy adds a grouping expression, written as expr.
func (a *Aggregation) GroupBy(expr tree.Expr, input Scope) error {
	e, err := Compile(expr, input)
	if err != nil {
		return err
	}
	a.Groups = append(a.Groups, Known(e))
	a.texts = append(a.texts, tree.AsString(strip(expr)))
	return nil
}

// Known settles the type of e if it is still open.
func Known(e Expr) Expr {
	if e.Type() == Unknown {
		e, _, _ = convert(e, Text) // cannot fail
	}
	return e
}

type compiler struct {
	scope Scope
	agg   *Aggregation // nil if the expression is evaluated on single rows
}

// Compile resolves and checks an expression to be evaluated on rows of scope.
func Compile(expr tree.Expr, scope Scope) (Expr, error) {
	return (&compiler{scope: scope}).compile(expr)
}

// CompileGrouped is like Compile for an expression evaluated on the rows agg produces
// from an input with the given scope. It adds the aggregates it contains to agg.
func CompileGrouped(expr tree.Expr, input Scope, agg *Aggregation) (Expr, error) {
	return (&compiler{scope: input, agg: agg}).compile(expr)
}

// CompileCondition compiles an expression that has to be a BOOL.
func CompileCondition(expr tree.Expr, scope Scope, what string) (Expr, error) {
	e, err := Compile(expr, scope)
	if err != nil {
		return nil, err
	}
	return Assign(e, Bool, what)
}

func strip(expr tree.Expr) tree.Expr {
	for {
		paren, ok := expr.(*tree.ParenExpr)
		if !ok {
			return expr
		}
		expr = paren.Expr
	}
}

func (c *compiler) compile(expr tree.Expr) (Expr, error) {
	expr = strip(expr)
	if c.agg != nil {
		text := tree.AsString(expr)
		for i, group := range c.agg.texts {
			if group == text {
				return &Column{Index: i, Typ: c.agg.Groups[i].Type()}, nil
			}
		}
	}
	if expr == tree.DNull {
		return &Constant{}, nil
	}
	switch x := expr.(type) {
	case *tree.NumVal:
		return compileNumber(x)
	case *tree.StrVal:
		if _, err := Parse(Text, x.RawString()); err != nil {
			return nil, err
		}
		return &Constant{Value: x.RawString()}, nil
	case *tree.DBool:
		return &Constant{Typ: Bool, Value: bool(*x)}, nil
	case *tree.UnresolvedName:
		return c.column(x)
	case *tree.AndExpr:
		return c.logical(false, x.Left, x.Right)
	case *tree.OrExpr:
		return c.logical(true, x.Left, x.Right)
	case *tree.NotExpr:
		arg, err := c.condition(x.Expr, "argument of NOT")
		if err != nil {
			return nil, err
		}
		return not(arg)
	case *tree.ComparisonExpr:
		return c.comparison(x)
	case *tree.RangeCond:
		return c.between(x)
	case *tree.BinaryExpr:
		return c.binary(x)
	case *tree.UnaryExpr:
		return c.minus(x)
	case *tree.CastExpr:
		arg, err := c.compile(x.Expr)
		if err != nil {
			return nil, err
		}
		typ, _, err := TypeOf(x.Type)
		if err != nil {
			return nil, err
		}
		return cast(arg, typ)
	case *tree.FuncExpr:
		return c.function(x)
	case *tree.Placeholder:
		return nil, sqlerr.Unsupported("a query parameter (%s)", x)
	case tree.DefaultVal:
		return nil, sqlerr.New(sqlerr.Syntax, "DEFAULT is not allowed in this context")
	default:
		return nil, sqlerr.Unsupported("the expression %s", tree.AsString(expr))
	}
}

// TypeOf returns the type for a type name in a statement. width is the number of bits
// of an INT, and the maximum length of a TEXT or 0.
func TypeOf(t *types.T) (typ Type, width int, err error) {
	switch t.Family() {
	case types.IntFamily:
		return Int, int(t.Width()), nil
	case types.FloatFamily:
		return Float, 0, nil
	case types.BoolFamily:
		return Bool, 0, nil
	case types.StringFamily:
		if name := t.SQLString(); len(name) < 4 || name[:4] != "CHAR" { // pads with blanks
			return Text, int(t.Width()), nil
		}
	}
	return Unknown, 0, sqlerr.Unsupported("the type %s", t.SQLString())
}

func compileNumber(x *tree.NumVal) (Expr, error) {
	typ := Float
	if x.ShouldBeInt64() {
		typ = Int
	}
	if typ == Int {
		n, err := x.AsInt64() // also takes hexadecimal
		if err != nil {
			return nil, sqlerr.New(sqlerr.OutOfRange, "value %s is out of range for type INT", x)
		}
		return &Constant{Typ: Int, Value: n}, nil
	}
	d, err := Parse(Float, x.String())
	return &Constant{Typ: Float, Value: d}, err
}

func (c *compiler) column(name *tree.UnresolvedName) (Expr, error) {
	if name.Star || name.NumParts > 2 {
		return nil, sqlerr.Unsupported("the name %s here", name)
	}
	i, err := c.scope.Resolve(name.Parts[1], name.Parts[0])
	if err != nil {
		return nil, err
	}
	if c.agg == nil {
		return &Column{Index: i, Typ: c.scope[i].Type}, nil
	}
	for g, group := range c.agg.Groups {
		if col, ok := group.(*Column); ok && col.Index == i {
			return &Column{Index: g, Typ: col.Typ}, nil
		}
	}
	return nil, sqlerr.New(sqlerr.Grouping, "column %q must appear in the GROUP BY clause or be used in an aggregate function", name.Parts[0])
}

func (c *compiler) condition(expr tree.Expr, what string) (Expr, error) {
	e, err := c.compile(expr)
	if err != nil {
		return nil, err
	}
	return Assign(e, Bool, what)
}

func (c *compiler) logical(or bool, exprs ...tree.Expr) (Expr, error) {
	args := make([]Expr, len(exprs))
	for i, expr := range exprs {
		var err error
		if args[i], err = c.condition(expr, "argument of AND or OR"); err != nil {
			return nil, err
		}
	}
	return fold(&logical{args: args, settles: or}, args...)
}

var compareOps = map[tree.ComparisonOperator]CompareOp{
	tree.EQ: EQ, tree.NE: NE, tree.LT: LT, tree.LE: LE, tree.GT: GT, tree.GE: GE,
}

func (c *compiler) comparison(x *tree.ComparisonExpr) (Expr, error) {
	switch x.Operator {
	case tree.In, tree.NotIn:
		return c.in(x)
	}
	a, err := c.compile(x.Left)
	if err != nil {
		return nil, err
	}
	b, err := c.compile(x.Right)
	if err != nil {
		return nil, err
	}
	if op, ok := compareOps[x.Operator]; ok {
		return compare(op, a, b)
	}

	negate := false
	switch x.Operator {
	case tree.IsDistinctFrom, tree.IsNotDistinctFrom:
		a, b, err = operands(x.Operator.String(), a, b)
		if err != nil {
			return nil, err
		}
		same := x.Operator == tree.IsNotDistinctFrom
		return fold(&call{typ: Bool, args: []Expr{a, b}, fn: func(d []Datum) (Datum, error) {
			return (Compare(d[0], d[1]) == 0) == same, nil
		}}, a, b)
	case tree.NotLike, tree.NotILike:
		negate = true
	case tree.Like, tree.ILike:
	default:
		return nil, sqlerr.Unsupported("the operator %s", x.Operator)
	}
	a, b = Known(a), Known(b)
	if a.Type() != Text || b.Type() != Text {
		return nil, noOperator(x.Operator.String(), a, b)
	}
	if x.Operator == tree.ILike || x.Operator == tree.NotILike {
		lower := functions["lower"].fn
		both := func(d []Datum) (Datum, error) { return lower(d[0]) }
		if a, err = strictCall(Text, both, a); err != nil {
			return nil, err
		}
		if b, err = strictCall(Text, both, b); err != nil {
			return nil, err
		}
	}
	return strictCall(Bool, func(d []Datum) (Datum, error) {
		return like([]rune(d[0].(string)), []rune(d[1].(string))) != negate, nil
	}, a, b)
}

func noOperator(op string, a, b Expr) error {
	return sqlerr.New(sqlerr.UndefinedFunction, "operator does not exist: %s %s %s", a.Type(), op, b.Type())
}

// operands converts a and b to a common type.
func operands(op string, a, b Expr) (Expr, Expr, error) {
	x, y, ok, err := unify(a, b)
	if err == nil && !ok {
		err = noOperator(op, a, b)
	}
	return x, y, err
}

func compare(op CompareOp, a, b Expr) (Expr, error) {
	a, b, err := operands([]string{"=", "<>", "<", "<=", ">", ">="}[op], a, b)
	if err != nil {
		return nil, err
	}
	return fold(&Comparison{Op: op, Left: a, Right: b}, a, b)
}

func (c *compiler) in(x *tree.ComparisonExpr) (Expr, error) {
	list, ok := x.Right.(*tree.Tuple)
	if !ok {
		return nil, sqlerr.Unsupported("a subquery in %s", x.Operator)
	}
	a, err := c.compile(x.Left)
	if err != nil {
		return nil, err
	}
	args := make([]Expr, len(list.Exprs))
	for i, expr := range list.Exprs {
		b, err := c.compile(expr)
		if err != nil {
			return nil, err
		}
		if args[i], err = compare(EQ, a, b); err != nil {
			return nil, err
		}
	}
	e, err := fold(&logical{args: args, settles: true}, args...)
	if err != nil || x.Operator == tree.In {
		return e, err
	}
	return not(e)
}

func (c *compiler) between(x *tree.RangeCond) (Expr, error) {
	if x.Symmetric {
		return nil, sqlerr.Unsupported("BETWEEN SYMMETRIC")
	}
	e, err := c.logical(false,
		&tree.ComparisonExpr{Operator: tree.GE, Left: x.Left, Right: x.From},
		&tree.ComparisonExpr{Operator: tree.LE, Left: x.Left, Right: x.To})
	if err != nil || !x.Not {
		return e, err
	}
	return not(e)
}

func (c *compiler) binary(x *tree.BinaryExpr) (Expr, error) {
	a, err := c.compile(x.Left)
	if err != nil {
		return nil, err
	}
	b, err := c.compile(x.Right)
	if err != nil {
		return nil, err
	}
	if x.Operator == tree.Concat {
		a, b = Known(a), Known(b)
		if a.Type() != Text || b.Type() != Text {
			return nil, noOperator("||", a, b)
		}
		return strictCall(Text, func(d []Datum) (Datum, error) { return d[0].(string) + d[1].(string), nil }, a, b)
	}
	op, ok := map[tree.BinaryOperator]byte{tree.Plus: '+', tree.Minus: '-', tree.Mult: '*', tree.Div: '/', tree.Mod: '%'}[x.Operator]
	if !ok {
		return nil, sqlerr.Unsupported("the operator %s", x.Operator)
	}
	return arithmetic(op, a, b)
}

func arithmetic(op byte, a, b Expr) (Expr, error) {
	a, b, err := operands(string(op), a, b)
	if err != nil {
		return nil, err
	}
	switch a.Type() {
	case Int:
		return strictCall(Int, func(d []Datum) (Datum, error) { return intArithmetic(op, d[0].(int64), d[1].(int64)) }, a, b)
	case Float:
		return strictCall(Float, func(d []Datum) (Datum, error) { return floatArithmetic(op, d[0].(float64), d[1].(float64)) }, a, b)
	default:
		return nil, noOperator(string(op), a, b)
	}
}

func (c *compiler) minus(x *tree.UnaryExpr) (Expr, error) {
	if x.Operator != tree.UnaryMinus {
		return nil, sqlerr.Unsupported("the operator %s", x.Operator)
	}
	arg, err := c.compile(x.Expr)
	if err != nil {
		return nil, err
	}
	if arg.Type() == Float { // 0 - x would turn 0 into 0 instead of -0
		return strictCall(Float, func(d []Datum) (Datum, error) { return -d[0].(float64), nil }, arg)
	}
	return arithmetic('-', &Constant{Typ: Int, Value: int64(0)}, arg)
}

// AggregateName returns the name of the aggregate function that x calls, if it does.
func AggregateName(x *tree.FuncExpr) (string, bool) {
	name, ok := x.Func.FunctionReference.(*tree.UnresolvedName)
	if !ok || name.NumParts != 1 {
		return "", false
	}
	switch name.Parts[0] {
	case "count", "sum", "avg", "min", "max":
		return name.Parts[0], true
	}
	return "", false
}

func (c *compiler) function(x *tree.FuncExpr) (Expr, error) {
	if x.Filter != nil || x.WindowDef != nil || len(x.OrderBy) > 0 {
		return nil, sqlerr.Unsupported("FILTER, OVER or ORDER BY in a function call")
	}
	if name, ok := AggregateName(x); ok {
		return c.aggregate(name, x)
	}
	f, ok := functions[x.Func.String()]
	if !ok {
		return nil, sqlerr.New(sqlerr.UndefinedFunction, "function %s does not exist", x.Func.String())
	}
	if len(x.Exprs) != 1 || x.Type == tree.DistinctFuncType {
		return nil, sqlerr.New(sqlerr.UndefinedFunction, "function %s takes one argument", x.Func.String())
	}
	arg, err := c.compile(x.Exprs[0])
	if err != nil {
		return nil, err
	}
	if arg, err = Assign(arg, f.arg, "argument of "+x.Func.String()); err != nil {
		return nil, err
	}
	return strictCall(f.result, func(d []Datum) (Datum, error) { return f.fn(d[0]) }, arg)
}

func (c *compiler) aggregate(name string, x *tree.FuncExpr) (Expr, error) {
	if c.agg == nil {
		return nil, sqlerr.New(sqlerr.Grouping, "aggregate function %s is not allowed here", name)
	}
	if len(x.Exprs) != 1 {
		return nil, sqlerr.New(sqlerr.UndefinedFunction, "function %s takes one argument", name)
	}
	call := Aggregate{Func: name, Distinct: x.Type == tree.DistinctFuncType, typ: Int}
	if _, star := x.Exprs[0].(tree.UnqualifiedStar); !star {
		arg, err := Compile(x.Exprs[0], c.scope)
		if err != nil {
			return nil, err
		}
		call.Arg = Known(arg)
		numeric := call.Arg.Type() == Int || call.Arg.Type() == Float
		switch name {
		case "avg":
			call.typ = Float
		case "sum", "min", "max":
			call.typ = call.Arg.Type()
		}
		if (name == "sum" || name == "avg") && !numeric {
			return nil, sqlerr.New(sqlerr.UndefinedFunction, "function %s(%s) does not exist", name, call.Arg.Type())
		}
	} else if name != "count" || call.Distinct {
		return nil, sqlerr.New(sqlerr.UndefinedFunction, "function %s(*) does not exist", name)
	}
	c.agg.Calls = append(c.agg.Calls, call)
	return &Column{Index: len(c.agg.Groups) + len(c.agg.Calls) - 1, Typ: call.typ}, nil
}
