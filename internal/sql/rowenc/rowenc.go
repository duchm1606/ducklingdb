// Package rowenc translates between rows and key-value pairs. Every row is one pair:
//
//	key   = table prefix, then each primary key column in an order-preserving encoding
//	value = each other column, in the order of the table definition
package rowenc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/duchm1606/ducklingdb/internal/sql/catalog"
	"github.com/duchm1606/ducklingdb/internal/sql/sem"
)

var errDamaged = errors.New("sql: damaged row")

// AppendKey appends an encoding of d, an INT or a TEXT, to buf. Encoded values sort
// like the values themselves, also with further values after them.
func AppendKey(buf []byte, d sem.Datum) []byte {
	switch x := d.(type) {
	case int64:
		return binary.BigEndian.AppendUint64(buf, uint64(x)^1<<63) // negative before positive
	case string:
		// The terminator has to sort before any continuation of the string.
		for i := range len(x) {
			buf = append(buf, x[i])
			if x[i] == 0 {
				buf = append(buf, 0xff)
			}
		}
		return append(buf, 0, 1)
	default:
		panic(fmt.Sprintf("sql: %T in a primary key", d))
	}
}

func decodeKey(key []byte, typ sem.Type) (d sem.Datum, rest []byte, err error) {
	if typ == sem.Int {
		if len(key) < 8 {
			return nil, nil, errDamaged
		}
		return int64(binary.BigEndian.Uint64(key) ^ 1<<63), key[8:], nil
	}
	var text []byte
	for i := 0; i+1 < len(key); i++ {
		if key[i] != 0 {
			text = append(text, key[i])
			continue
		}
		i++
		if key[i] == 1 {
			return string(text), key[i+1:], nil
		}
		text = append(text, 0)
	}
	return nil, nil, errDamaged
}

// Tags that precede each value.
const (
	tagNull = iota
	tagInt
	tagFloat
	tagText
	tagFalse
	tagTrue
)

func appendValue(buf []byte, d sem.Datum) []byte {
	switch x := d.(type) {
	case nil:
		return append(buf, tagNull)
	case int64:
		return binary.AppendVarint(append(buf, tagInt), x)
	case float64:
		return binary.BigEndian.AppendUint64(append(buf, tagFloat), math.Float64bits(x))
	case string:
		return append(binary.AppendUvarint(append(buf, tagText), uint64(len(x))), x...)
	default:
		if x.(bool) {
			return append(buf, tagTrue)
		}
		return append(buf, tagFalse)
	}
}

func decodeValue(buf []byte) (d sem.Datum, rest []byte, err error) {
	if len(buf) == 0 {
		return nil, nil, errDamaged
	}
	tag, buf := buf[0], buf[1:]
	switch tag {
	case tagNull:
		return nil, buf, nil
	case tagInt:
		if x, n := binary.Varint(buf); n > 0 {
			return x, buf[n:], nil
		}
	case tagFloat:
		if len(buf) >= 8 {
			return math.Float64frombits(binary.BigEndian.Uint64(buf)), buf[8:], nil
		}
	case tagText:
		if size, n := binary.Uvarint(buf); n > 0 && size <= uint64(len(buf)-n) {
			end := n + int(size)
			return string(buf[n:end]), buf[end:], nil
		}
	case tagFalse, tagTrue:
		return tag == tagTrue, buf, nil
	}
	return nil, nil, errDamaged
}

// Key returns the key for a row of t.
func Key(t *catalog.Table, row sem.Row) []byte {
	key := t.Span().Start
	for _, i := range t.PrimaryKey {
		key = AppendKey(key, row[i])
	}
	return key
}

// Encode returns the key and the value for a row of t.
func Encode(t *catalog.Table, row sem.Row) (key, value []byte) {
	inKey := make([]bool, len(row))
	for _, i := range t.PrimaryKey {
		inKey[i] = true
	}
	for i, d := range row {
		if !inKey[i] {
			value = appendValue(value, d)
		}
	}
	return Key(t, row), value
}

// DecodeKey returns the primary key columns of the row with the given key.
func DecodeKey(t *catalog.Table, key []byte) (sem.Row, error) {
	values := make(sem.Row, len(t.PrimaryKey))
	rest, err := key[len(t.Span().Start):], error(nil)
	for i, column := range t.PrimaryKey {
		if values[i], rest, err = decodeKey(rest, t.Columns[column].Type); err != nil {
			return nil, err
		}
	}
	return values, nil
}

// Decode is the inverse of Encode.
func Decode(t *catalog.Table, key, value []byte) (sem.Row, error) {
	keyValues, err := DecodeKey(t, key)
	if err != nil {
		return nil, err
	}
	row := make(sem.Row, len(t.Columns))
	inKey := make([]bool, len(row))
	for i, column := range t.PrimaryKey {
		row[column], inKey[column] = keyValues[i], true
	}
	for i := range row {
		if !inKey[i] {
			if row[i], value, err = decodeValue(value); err != nil {
				return nil, err
			}
		}
	}
	return row, nil
}
