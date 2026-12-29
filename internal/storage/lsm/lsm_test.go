package lsm

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/duchm1606/ducklingdb/internal/storage"
)

func TestLSMEngine_ImplementsEngine(t *testing.T) {
	t.Parallel()

	var _ storage.Engine = (*LSMEngine)(nil)
}

func TestLSMEngine_BasicPutGet(t *testing.T) {
	t.Parallel()

	engine, err := OpenLSM(LSMOptions{Dir: t.TempDir(), MemTableThreshold: 1 << 20})
	if err != nil {
		t.Fatalf("OpenLSM() error = %v", err)
	}
	defer engine.Close()

	for i := 0; i < 100; i++ {
		key := []byte{byte(i)}
		value := []byte{byte(255 - i)}
		if err := engine.Put(key, value); err != nil {
			t.Fatalf("Put(%q) error = %v", key, err)
		}
	}

	for i := 0; i < 100; i++ {
		key := []byte{byte(i)}
		want := []byte{byte(255 - i)}
		got, err := engine.Get(key)
		if err != nil {
			t.Fatalf("Get(%q) error = %v", key, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) = %q, want %q", key, got, want)
		}
	}
}

func TestLSMEngine_MemTableFlush(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	engine, err := OpenLSM(LSMOptions{Dir: dir, MemTableThreshold: 32})
	if err != nil {
		t.Fatalf("OpenLSM() error = %v", err)
	}
	defer engine.Close()

	for i := 0; i < 10; i++ {
		key := []byte{byte('a' + i)}
		value := []byte("value")
		if err := engine.Put(key, value); err != nil {
			t.Fatalf("Put(%q) error = %v", key, err)
		}
	}

	files, err := filepath.Glob(filepath.Join(dir, sstablePattern))
	if err != nil {
		t.Fatalf("Glob() error = %v", err)
	}
	if len(files) == 0 {
		t.Fatal("expected at least one SSTable file after flush")
	}

	for i := 0; i < 10; i++ {
		key := []byte{byte('a' + i)}
		got, err := engine.Get(key)
		if err != nil {
			t.Fatalf("Get(%q) error = %v", key, err)
		}
		if !bytes.Equal(got, []byte("value")) {
			t.Fatalf("Get(%q) = %q, want %q", key, got, []byte("value"))
		}
	}
}

func TestLSMEngine_Persistence(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	engine, err := OpenLSM(LSMOptions{Dir: dir, MemTableThreshold: 32})
	if err != nil {
		t.Fatalf("OpenLSM() error = %v", err)
	}

	for i := 0; i < 50; i++ {
		key := []byte{byte(i)}
		value := []byte{byte(i + 1)}
		if err := engine.Put(key, value); err != nil {
			_ = engine.Close()
			t.Fatalf("Put(%q) error = %v", key, err)
		}
	}

	if err := engine.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	engine, err = OpenLSM(LSMOptions{Dir: dir, MemTableThreshold: 32})
	if err != nil {
		t.Fatalf("OpenLSM() reopen error = %v", err)
	}
	defer engine.Close()

	for i := 0; i < 50; i++ {
		key := []byte{byte(i)}
		want := []byte{byte(i + 1)}
		got, err := engine.Get(key)
		if err != nil {
			t.Fatalf("Get(%q) after reopen error = %v", key, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("Get(%q) after reopen = %q, want %q", key, got, want)
		}
	}
}

func TestLSMEngine_DeleteAndReopen(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	engine, err := OpenLSM(LSMOptions{Dir: dir, MemTableThreshold: 32})
	if err != nil {
		t.Fatalf("OpenLSM() error = %v", err)
	}

	if err := engine.Put([]byte("a"), []byte("1")); err != nil {
		_ = engine.Close()
		t.Fatalf("Put(a) error = %v", err)
	}
	if err := engine.Delete([]byte("a")); err != nil {
		_ = engine.Close()
		t.Fatalf("Delete(a) error = %v", err)
	}
	if err := engine.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	engine, err = OpenLSM(LSMOptions{Dir: dir, MemTableThreshold: 32})
	if err != nil {
		t.Fatalf("OpenLSM() reopen error = %v", err)
	}
	defer engine.Close()

	_, err = engine.Get([]byte("a"))
	if !errors.Is(err, storage.ErrKeyNotFound) {
		t.Fatalf("Get(a) error = %v, want %v", err, storage.ErrKeyNotFound)
	}
}

// TestLSMEngine_TombstoneInSSTableShadowsOlderSSTable verifies that a
// tombstone flushed to an SSTable prevents Get from returning a stale
// value from an older SSTable.
func TestLSMEngine_TombstoneInSSTableShadowsOlderSSTable(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// Use a tiny threshold so each operation triggers a flush.
	engine, err := OpenLSM(LSMOptions{Dir: dir, MemTableThreshold: 1})
	if err != nil {
		t.Fatalf("OpenLSM() error = %v", err)
	}
	defer engine.Close()

	// Put "x" → flushes to sst-000000.
	if err := engine.Put([]byte("x"), []byte("alive")); err != nil {
		t.Fatalf("Put(x) error = %v", err)
	}

	// Delete "x" → tombstone flushes to sst-000001.
	if err := engine.Delete([]byte("x")); err != nil {
		t.Fatalf("Delete(x) error = %v", err)
	}

	// The MemTable is now empty (everything flushed).
	// Get must see the tombstone in sst-000001 and NOT return "alive" from sst-000000.
	_, err = engine.Get([]byte("x"))
	if !errors.Is(err, storage.ErrKeyNotFound) {
		t.Fatalf("Get(x) = %v, want %v", err, storage.ErrKeyNotFound)
	}
}

func TestLSMEngine_IteratorMergedView(t *testing.T) {
	t.Parallel()

	engine, err := OpenLSM(LSMOptions{Dir: t.TempDir(), MemTableThreshold: 8})
	if err != nil {
		t.Fatalf("OpenLSM() error = %v", err)
	}
	defer engine.Close()

	for _, key := range [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")} {
		if err := engine.Put(key, []byte("v")); err != nil {
			t.Fatalf("Put(%q) error = %v", key, err)
		}
	}

	// With the small threshold above, the first four writes are flushed into an SSTable.
	// The following operations create newer in-memory state that must override disk state.
	if err := engine.Delete([]byte("b")); err != nil {
		t.Fatalf("Delete(b) error = %v", err)
	}
	if err := engine.Put([]byte("e"), []byte("v")); err != nil {
		t.Fatalf("Put(e) error = %v", err)
	}

	it, err := engine.NewIterator()
	if err != nil {
		t.Fatalf("NewIterator() error = %v", err)
	}
	defer it.Close()

	if !it.Seek([]byte("")) {
		t.Fatal("Seek(\"\") = false, want true")
	}

	var keys []string
	for it.Valid() {
		keys = append(keys, string(it.Key()))
		it.Next()
	}

	want := []string{"a", "c", "d", "e"}
	if len(keys) != len(want) {
		t.Fatalf("len(keys) = %d, want %d", len(keys), len(want))
	}
	for i := range want {
		if keys[i] != want[i] {
			t.Fatalf("keys[%d] = %q, want %q", i, keys[i], want[i])
		}
	}
}

func TestLSMEngine_CompactionTriggered_DataStillReadable(t *testing.T) {
	t.Parallel()

	// L0Threshold=2 so compaction fires after every 2 flushes.
	engine, err := OpenLSM(LSMOptions{
		Dir:               t.TempDir(),
		MemTableThreshold: 1, // flush every write
		L0Threshold:       2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()

	// Write 10 keys — each write flushes, so 10 L0 SSTables are created,
	// which triggers several rounds of compaction.
	for i := range 10 {
		key := []byte{byte(i)}
		if err := engine.Put(key, key); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
	}

	// All keys must still be readable after compaction.
	for i := range 10 {
		key := []byte{byte(i)}
		got, err := engine.Get(key)
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if got[0] != key[0] {
			t.Fatalf("Get(%d) = %d, want %d", i, got[0], key[0])
		}
	}
}

func TestLSMEngine_CompactionStrips_DeletedKeys(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	engine, err := OpenLSM(LSMOptions{
		Dir:               dir,
		MemTableThreshold: 1,
		L0Threshold:       2,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Write then delete keys — triggers multiple flushes and compactions.
	for i := range 5 {
		key := []byte{byte(i)}
		if err := engine.Put(key, key); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
		if err := engine.Delete(key); err != nil {
			t.Fatalf("Delete(%d): %v", i, err)
		}
	}

	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen — all keys must be absent.
	engine2, err := OpenLSM(LSMOptions{Dir: dir, MemTableThreshold: 1, L0Threshold: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer engine2.Close()

	for i := range 5 {
		key := []byte{byte(i)}
		_, err := engine2.Get(key)
		if !errors.Is(err, storage.ErrKeyNotFound) {
			t.Fatalf("Get(%d) after compact+reopen = %v, want ErrKeyNotFound", i, err)
		}
	}
}

func TestLSMEngine_MetadataReopen_LoadsCorrectSSTables(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	engine, err := OpenLSM(LSMOptions{Dir: dir, MemTableThreshold: 32, L0Threshold: 4})
	if err != nil {
		t.Fatal(err)
	}

	// Write enough to trigger multiple flushes.
	for i := range 50 {
		key := []byte{byte(i)}
		if err := engine.Put(key, []byte{byte(255 - i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := engine.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen using metadata (not glob).
	engine2, err := OpenLSM(LSMOptions{Dir: dir, MemTableThreshold: 32, L0Threshold: 4})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer engine2.Close()

	for i := range 50 {
		key := []byte{byte(i)}
		want := []byte{byte(255 - i)}
		got, err := engine2.Get(key)
		if err != nil {
			t.Fatalf("Get(%d) after reopen: %v", i, err)
		}
		if got[0] != want[0] {
			t.Fatalf("Get(%d) = %d, want %d", i, got[0], want[0])
		}
	}
}

// Two processes with the same directory would delete each other's WAL.
func TestDirectoryIsForOneEngineOnly(t *testing.T) {
	dir := t.TempDir()
	first, err := OpenLSM(LSMOptions{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if second, err := OpenLSM(LSMOptions{Dir: dir}); err == nil {
		second.Close()
		t.Error("the directory could be opened twice")
	}
	if err := first.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := OpenLSM(LSMOptions{Dir: dir})
	if err != nil {
		t.Fatalf("the directory is not free after Close: %v", err)
	}
	defer again.Close()
	if v, err := again.Get([]byte("k")); err != nil || string(v) != "v" {
		t.Errorf("read %q, %v after the other attempt, want v", v, err)
	}
}
