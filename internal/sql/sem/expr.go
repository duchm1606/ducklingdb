package sem

import (
	"math"
	"math/bits"
	"strconv"
	"strings"

	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

// Expr is an expression whose names have been resolved and types checked.
type Expr interface {
	Type() Type
	Eval(row Row) (Datum, error)
}

// Constant is a value known in advance.
type Constant struct {
	Typ   Type
	Value Datum
}

func (c *Constant) Type() Type              { return c.Typ }
func (c *Constant) Eval(Row) (Datum, error) { return c.Value, nil }

// Column stands for a value of the row it is evaluated for.
type Column struct {
	Index int
	Typ   Type
}

func (c *Column) Type() Type                  { return c.Typ }
func (c *Column) Eval(row Row) (Datum, error) { return row[c.Index], nil }

// CompareOp is one of = <> < <= > >=.
type CompareOp uint8

const (
	EQ CompareOp = iota
	NE
	LT
	LE
	GT
	GE
)

func (op CompareOp) holds(order int) bool {
	switch op {
	case EQ:
		return order == 0
	case NE:
		return order != 0
	case LT:
		return order < 0
	case LE:
		return order <= 0
	case GT:
		return order > 0
	default:
		return order >= 0
	}
}

// Comparison compares two expressions of the same type. It is NULL if either is.
type Comparison struct {
	Op          CompareOp
	Left, Right Expr
}

func (*Comparison) Type() Type { return Bool }

// Flip returns the same comparison with its sides exchanged.
func (c *Comparison) Flip() *Comparison {
	op := c.Op
	switch op {
	case LT:
		op = GT
	case LE:
		op = GE
	case GT:
		op = LT
	case GE:
		op = LE
	}
	return &Comparison{Op: op, Left: c.Right, Right: c.Left}
}

func (c *Comparison) Eval(row Row) (Datum, error) {
	a, err := c.Left.Eval(row)
	if err != nil {
		return nil, err
	}
	b, err := c.Right.Eval(row)
	if err != nil || a == nil || b == nil {
		return nil, err
	}
	return c.Op.holds(Compare(a, b)), nil
}

// call applies a function. If strict, the result is NULL when any argument is.
type call struct {
	typ    Type
	strict bool
	args   []Expr
	fn     func(args []Datum) (Datum, error)
}

func (c *call) Type() Type { return c.typ }

func (c *call) Eval(row Row) (Datum, error) {
	args := make([]Datum, len(c.args))
	for i, arg := range c.args {
		var err error
		if args[i], err = arg.Eval(row); err != nil {
			return nil, err
		}
		if args[i] == nil && c.strict {
			return nil, nil
		}
	}
	return c.fn(args)
}

// logical is AND or OR in three-valued logic: NULL means that the truth is not
// known, so the result is NULL unless the other operands settle it.
type logical struct {
	args    []Expr
	settles bool // the operand value that decides: false for AND, true for OR
}

func (*logical) Type() Type { return Bool }

func (l *logical) Eval(row Row) (Datum, error) {
	var result Datum = !l.settles
	for _, arg := range l.args {
		d, err := arg.Eval(row)
		if err != nil {
			return nil, err
		}
		if d == nil {
			result = nil
		} else if d.(bool) == l.settles {
			return l.settles, nil
		}
	}
	return result, nil
}

// fold evaluates e right away if all of args, its operands, are constant.
func fold(e Expr, args ...Expr) (Expr, error) {
	for _, arg := range args {
		if _, ok := arg.(*Constant); !ok {
			return e, nil
		}
	}
	d, err := e.Eval(nil)
	if err != nil {
		return nil, err
	}
	return &Constant{Typ: e.Type(), Value: d}, nil
}

func strictCall(typ Type, fn func(args []Datum) (Datum, error), args ...Expr) (Expr, error) {
	return fold(&call{typ: typ, strict: true, args: args, fn: fn}, args...)
}

func not(e Expr) (Expr, error) {
	return strictCall(Bool, func(a []Datum) (Datum, error) { return !a[0].(bool), nil }, e)
}

// Assign converts e for use where a value of type typ is required, if that is
// possible without losing anything. what names that place in the error.
func Assign(e Expr, typ Type, what string) (Expr, error) {
	if converted, ok, err := convert(e, typ); ok || err != nil {
		return converted, err
	}
	return nil, sqlerr.New(sqlerr.DatatypeMismatch, "%s must be of type %s, not %s", what, typ, e.Type())
}

// convert performs the conversions that happen implicitly.
func convert(e Expr, typ Type) (_ Expr, ok bool, _ error) {
	switch {
	case e.Type() == typ:
		return e, true, nil
	case e.Type() == Unknown: // always a constant: NULL or a string
		c := e.(*Constant)
		if c.Value == nil {
			return &Constant{Typ: typ}, true, nil
		}
		d, err := Parse(typ, c.Value.(string))
		return &Constant{Typ: typ, Value: d}, true, err
	case e.Type() == Int && typ == Float:
		converted, err := strictCall(Float, func(a []Datum) (Datum, error) { return float64(a[0].(int64)), nil }, e)
		return converted, true, err
	default:
		return nil, false, nil
	}
}

// unify converts two operands to a common type.
func unify(a, b Expr) (_, _ Expr, ok bool, err error) {
	typ := a.Type()
	switch {
	case typ == Unknown && b.Type() == Unknown:
		typ = Text
	case typ == Unknown || typ == Int && b.Type() == Float:
		typ = b.Type()
	}
	a, okA, err := convert(a, typ)
	if err != nil {
		return nil, nil, false, err
	}
	b, okB, err := convert(b, typ)
	return a, b, okA && okB, err
}

// cast is an explicit conversion, which may round, or fail for some values.
func cast(e Expr, typ Type) (Expr, error) {
	if converted, ok, err := convert(e, typ); ok || err != nil {
		return converted, err
	}
	from := e.Type()
	if from == Bool && typ == Float || from == Float && typ == Bool {
		return nil, sqlerr.New(sqlerr.DatatypeMismatch, "cannot cast type %s to %s", from, typ)
	}
	return strictCall(typ, func(a []Datum) (Datum, error) {
		switch x := a[0].(type) {
		case string:
			return Parse(typ, x)
		case bool:
			if typ == Int {
				return int64(boolToInt(x)), nil
			}
			return strconv.FormatBool(x), nil
		case int64:
			if typ == Bool {
				return x != 0, nil
			}
		case float64:
			if typ == Int {
				rounded := math.RoundToEven(x)
				if !(rounded >= math.MinInt64 && rounded < math.MaxInt64) { // also catches NaN
					return nil, errIntRange
				}
				return int64(rounded), nil
			}
		}
		return Format(a[0]), nil
	}, e)
}

var (
	errIntRange   = sqlerr.New(sqlerr.OutOfRange, "INT out of range")
	errFloatRange = sqlerr.New(sqlerr.OutOfRange, "FLOAT out of range")
	errDivByZero  = sqlerr.New(sqlerr.DivisionByZero, "division by zero")
)

func intArithmetic(op byte, a, b int64) (Datum, error) {
	switch op {
	case '+':
		if sum := a + b; (sum > a) == (b > 0) {
			return sum, nil
		}
	case '-':
		if diff := a - b; (diff < a) == (b > 0) {
			return diff, nil
		}
	case '*':
		hi, lo := bits.Mul64(uint64(a), uint64(b))
		// Correct the unsigned product for the signs; it fits if the high half is
		// nothing but the sign of the low half.
		hi -= uint64(a>>63)&uint64(b) + uint64(b>>63)&uint64(a)
		if int64(hi) == int64(lo)>>63 {
			return int64(lo), nil
		}
	case '/':
		if b == 0 {
			return nil, errDivByZero
		}
		if a != math.MinInt64 || b != -1 {
			return a / b, nil
		}
	case '%':
		if b == 0 {
			return nil, errDivByZero
		}
		if b == -1 {
			return int64(0), nil
		}
		return a % b, nil
	}
	return nil, errIntRange
}

func floatArithmetic(op byte, a, b float64) (Datum, error) {
	var result float64
	switch op {
	case '+':
		result = a + b
	case '-':
		result = a - b
	case '*':
		result = a * b
	default:
		if b == 0 {
			return nil, errDivByZero
		}
		if op == '/' {
			result = a / b
		} else {
			result = math.Mod(a, b)
		}
	}
	if math.IsInf(result, 0) && !math.IsInf(a, 0) && !math.IsInf(b, 0) {
		return nil, errFloatRange
	}
	return result, nil
}

// AddInts is a + b, or an error if that overflows.
func AddInts(a, b int64) (int64, error) {
	sum, err := intArithmetic('+', a, b)
	if err != nil {
		return 0, err
	}
	return sum.(int64), nil
}

// like reports whether text matches pattern, where % stands for any characters and
// _ for exactly one, unless they follow a backslash.
func like(text, pattern []rune) bool {
	// Greedy, going back to the last % on a mismatch: no earlier one can help.
	t, p, star, resume := 0, 0, -1, 0
	for {
		if p < len(pattern) && pattern[p] == '%' {
			star, resume = p, t
			p++
			continue
		}
		if t == len(text) && p == len(pattern) {
			return true
		}
		if t < len(text) && p < len(pattern) {
			literal, width := pattern[p], 1
			if literal == '\\' && p+1 < len(pattern) {
				literal, width = pattern[p+1], 2
			}
			if text[t] == literal || width == 1 && literal == '_' {
				t++
				p += width
				continue
			}
		}
		if star < 0 || resume >= len(text) {
			return false
		}
		resume++
		t, p = resume, star+1
	}
}

// functions are the scalar functions, by name.
var functions = map[string]struct {
	arg, result Type
	fn          func(Datum) (Datum, error)
}{
	"length": {Text, Int, func(d Datum) (Datum, error) { return int64(len([]rune(d.(string)))), nil }},
	"lower":  {Text, Text, func(d Datum) (Datum, error) { return strings.ToLower(d.(string)), nil }},
	"upper":  {Text, Text, func(d Datum) (Datum, error) { return strings.ToUpper(d.(string)), nil }},
}
