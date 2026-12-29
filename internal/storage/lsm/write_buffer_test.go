package lsm

import (
	"fmt"
	"testing"

	"github.com/duchm1606/ducklingdb/internal/storage"
)

func contents(t *testing.T, eng storage.Engine) string {
	t.Helper()
	it, err := eng.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	defer it.Close()
	out := ""
	for ok := it.Seek(nil); ok; ok = it.Next() {
		got, err := eng.Get(it.Key())
		if err != nil || string(got) != string(it.Value()) {
			t.Errorf("Get(%q) = %q, %v but the iterator says %q", it.Key(), got, err, it.Value())
		}
		out += fmt.Sprintf("%s=%s ", it.Key(), it.Value())
	}
	return out
}

func TestWriteBufferIsVisibleOnlyThroughItselfUntilStaged(t *testing.T) {
	base, err := OpenLSM(LSMOptions{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer base.Close()
	for _, k := range []string{"a", "b", "c"} {
		if err := base.Put([]byte(k), []byte("old")); err != nil {
			t.Fatal(err)
		}
	}

	buf := NewWriteBuffer(base)
	buf.Put([]byte("b"), []byte("new"))
	buf.Delete([]byte("c"))
	buf.Put([]byte("d"), []byte("new"))
	if _, err := buf.Get([]byte("c")); err != storage.ErrKeyNotFound {
		t.Errorf("deleted key: got err %v, want ErrKeyNotFound", err)
	}

	const before, after = "a=old b=old c=old ", "a=old b=new d=new "
	if got := contents(t, buf); got != after {
		t.Errorf("through the buffer: %q, want %q", got, after)
	}
	if got := contents(t, base); got != before {
		t.Errorf("the base changed early: %q, want %q", got, before)
	}
	b := base.NewBatch()
	buf.StageInto(b)
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := contents(t, base); got != after {
		t.Errorf("after commit: %q, want %q", got, after)
	}
}
