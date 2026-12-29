package rowenc_test

import (
	"bytes"
	"cmp"
	"math"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/duchm1606/ducklingdb/internal/sql/catalog"
	"github.com/duchm1606/ducklingdb/internal/sql/rowenc"
	"github.com/duchm1606/ducklingdb/internal/sql/sem"
)

func randomRow() sem.Row {
	ints := []int64{math.MinInt64, -256, -1, 0, 1, 255, 256, math.MaxInt64, rand.Int64()}
	texts := []string{"", "\x00", "\x00\x00", "\x00\x01", "\x00\xff", "a", "a\x00", "a\x00b", "ab", "\x01", "\xff", "é"}
	row := sem.Row{
		texts[rand.IntN(len(texts))] + texts[rand.IntN(len(texts))],
		[]sem.Datum{nil, 1.5, math.Inf(-1), 0.0}[rand.IntN(4)],
		ints[rand.IntN(len(ints))],
		[]sem.Datum{nil, true, false}[rand.IntN(3)],
		texts[rand.IntN(len(texts))],
		[]sem.Datum{nil, "", "text", int64(0)}[rand.IntN(3)],
	}
	return row
}

// Scans rely on it that keys sort like the values in them, and that no row of a table
// lies outside of its span.
func TestKeysSortLikeRows(t *testing.T) {
	table := &catalog.Table{ID: 255, PrimaryKey: []int{4, 2, 0}, Columns: []catalog.Column{
		{Name: "k3", Type: sem.Text}, {Name: "f", Type: sem.Float}, {Name: "k2", Type: sem.Int},
		{Name: "b", Type: sem.Bool}, {Name: "k1", Type: sem.Text}, {Name: "t", Type: sem.Text}}}
	compare := func(a, b sem.Row) int {
		return cmp.Or(
			cmp.Compare(a[4].(string), b[4].(string)),
			cmp.Compare(a[2].(int64), b[2].(int64)),
			cmp.Compare(a[0].(string), b[0].(string)))
	}
	span := table.Span()
	for range 20_000 {
		a, b := randomRow(), randomRow()
		keyA, value := rowenc.Encode(table, a)
		keyB, _ := rowenc.Encode(table, b)
		if got, want := bytes.Compare(keyA, keyB), compare(a, b); got != want {
			t.Fatalf("the keys of %q and %q compare as %d, want %d", a, b, got, want)
		}
		if bytes.Compare(keyA, span.Start) < 0 || bytes.Compare(keyA, span.End) >= 0 {
			t.Fatalf("the key of %q is outside of its table", a)
		}
		if got, err := rowenc.Decode(table, keyA, value); err != nil || !reflect.DeepEqual(got, a) {
			t.Fatalf("decoded %q as %q, %v", a, got, err)
		}
	}
}
