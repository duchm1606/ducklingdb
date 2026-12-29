package kvserver

import (
	"reflect"
	"testing"

	"github.com/duchm1606/ducklingdb/internal/raft"
)

// A field that the conversion forgets is silently zero on the other side. Fill
// in every field so that adding one without converting it fails here.
func TestRaftMessageSurvivesTheWire(t *testing.T) {
	var want raft.Message
	next := uint64(1)
	var fill func(v reflect.Value)
	fill = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Struct:
			for i := range v.NumField() {
				fill(v.Field(i))
			}
		case reflect.Slice:
			v.Set(reflect.MakeSlice(v.Type(), 2, 2))
			fill(v.Index(0))
			fill(v.Index(1))
		case reflect.Bool:
			v.SetBool(true)
		case reflect.Uint8, reflect.Uint64:
			v.SetUint(next)
			next++
		case reflect.Int32, reflect.Int64:
			v.SetInt(int64(next))
			next++
		default:
			t.Fatalf("teach this test about %s", v.Type())
		}
	}
	fill(reflect.ValueOf(&want).Elem())

	if got := raftMessageFromProto(raftMessageToProto(want)); !reflect.DeepEqual(got, want) {
		t.Errorf("message changed in transit:\n got %+v\nwant %+v", got, want)
	}
}
