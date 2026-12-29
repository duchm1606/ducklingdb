// Package sem gives meaning to SQL expressions: it resolves names, checks types and
// evaluates.
package sem

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

// Type is the type of a column or an expression.
type Type uint8

const (
	// Unknown is the type of NULL and of a string literal until the context decides:
	// the '1' in id = '1' is an INT if id is.
	Unknown Type = iota
	Int
	Float
	Text
	Bool
)

var typeNames = [...]string{"UNKNOWN", "INT", "FLOAT", "TEXT", "BOOL"}

func (t Type) String() string { return typeNames[t] }

func (t Type) MarshalText() ([]byte, error) { return []byte(t.String()), nil }

func (t *Type) UnmarshalText(name []byte) error {
	for i, n := range typeNames {
		if n == string(name) {
			*t = Type(i)
			return nil
		}
	}
	return fmt.Errorf("sql: unknown type %q", name)
}

// Datum is a value: nil for NULL, or an int64, float64, string or bool.
type Datum any

// Row is one value for each column.
type Row []Datum

// Compare orders two values of the same type. Like in PostgreSQL, NULL comes after
// everything else, and NaN after all other numbers. For sorting only: in an
// expression, comparing with NULL yields NULL.
func Compare(a, b Datum) int {
	if a == nil || b == nil {
		return cmp.Compare(boolToInt(a == nil), boolToInt(b == nil))
	}
	switch x := a.(type) {
	case int64:
		return cmp.Compare(x, b.(int64))
	case float64:
		y := b.(float64)
		if math.IsNaN(x) || math.IsNaN(y) {
			return cmp.Compare(boolToInt(math.IsNaN(x)), boolToInt(math.IsNaN(y)))
		}
		return cmp.Compare(x, y)
	case string:
		return cmp.Compare(x, b.(string))
	default:
		return cmp.Compare(boolToInt(a.(bool)), boolToInt(b.(bool)))
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// AppendGroupKey appends an encoding of d to buf that is the same for two values if
// and only if they are equal, where NULL equals NULL.
func AppendGroupKey(buf []byte, d Datum) []byte {
	switch x := d.(type) {
	case nil:
		return append(buf, 'n')
	case int64:
		return append(strconv.AppendInt(append(buf, 'i'), x, 36), ';')
	case float64:
		if x == 0 {
			x = 0 // negative zero
		}
		return append(strconv.AppendFloat(append(buf, 'f'), x, 'x', -1, 64), ';')
	case string:
		buf = append(strconv.AppendInt(append(buf, 's'), int64(len(x)), 36), ';')
		return append(buf, x...)
	default:
		if x.(bool) {
			return append(buf, 'T')
		}
		return append(buf, 'F')
	}
}

// Format returns the text form of a value that is not NULL, as PostgreSQL prints it.
func Format(d Datum) string {
	switch x := d.(type) {
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		switch {
		case math.IsInf(x, 1):
			return "Infinity"
		case math.IsInf(x, -1):
			return "-Infinity"
		}
		if abs := math.Abs(x); abs != 0 && (abs < 1e-4 || abs >= 1e15) {
			return strconv.FormatFloat(x, 'e', -1, 64)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case string:
		return x
	default:
		if x.(bool) {
			return "t"
		}
		return "f"
	}
}

// Parse is the inverse of Format. It also takes the other spellings PostgreSQL does.
func Parse(typ Type, text string) (Datum, error) {
	trimmed := strings.TrimSpace(text)
	invalid := sqlerr.New(sqlerr.InvalidText, "invalid input syntax for type %s: %q", typ, text)
	switch typ {
	case Int:
		n, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			return nil, numberError(err, typ, text, invalid)
		}
		return n, nil
	case Float:
		if strings.ContainsAny(trimmed, "xX_pP") {
			return nil, invalid // Go syntax
		}
		f, err := strconv.ParseFloat(trimmed, 64)
		if err != nil {
			return nil, numberError(err, typ, text, invalid)
		}
		return f, nil
	case Bool:
		switch strings.ToLower(trimmed) {
		case "t", "true", "y", "yes", "on", "1":
			return true, nil
		case "f", "false", "n", "no", "off", "0":
			return false, nil
		}
		return nil, invalid
	default:
		if !utf8.ValidString(text) || strings.ContainsRune(text, 0) {
			return nil, sqlerr.New(sqlerr.InvalidText, "invalid byte sequence for encoding \"UTF8\"")
		}
		return text, nil
	}
}

func numberError(err error, typ Type, text string, invalid error) error {
	if errors.Is(err, strconv.ErrRange) {
		return sqlerr.New(sqlerr.OutOfRange, "value %q is out of range for type %s", text, typ)
	}
	return invalid
}
