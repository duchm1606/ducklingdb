package lsm

import (
	"bytes"
	"errors"

	"github.com/duchm1606/ducklingdb/internal/storage"
)

// WriteBuffer collects writes in memory on top of a base engine. Reads through it
// see those writes; the base does not until StageInto hands them to a batch.
//
// It lets code written against storage.Engine, where a later step reads what an
// earlier one wrote, take effect atomically and with a single fsync, or be
// dropped without a trace. It is not safe for concurrent use.
type WriteBuffer struct {
	base storage.Engine
	mem  *MemTable
}

var _ storage.Engine = (*WriteBuffer)(nil)

func NewWriteBuffer(base storage.Engine) *WriteBuffer {
	return &WriteBuffer{base: base, mem: NewMemTable()}
}

// Empty reports whether nothing has been written.
func (w *WriteBuffer) Empty() bool { return w.mem.Len() == 0 }

// StageInto adds every buffered write to b.
func (w *WriteBuffer) StageInto(b storage.Batch) {
	it := w.mem.NewIterator()
	for ok := it.Seek(nil); ok; ok = it.Next() {
		if it.IsTombstone() {
			b.Delete(it.Key())
		} else {
			b.Put(it.Key(), it.Value())
		}
	}
}

func (w *WriteBuffer) Put(key, value []byte) error {
	w.mem.Put(key, value)
	return nil
}

func (w *WriteBuffer) Delete(key []byte) error {
	w.mem.Delete(key)
	return nil
}

func (w *WriteBuffer) Get(key []byte) ([]byte, error) {
	value, found, deleted := w.mem.Get(key)
	switch {
	case deleted:
		return nil, storage.ErrKeyNotFound
	case found:
		return value, nil
	default:
		return w.base.Get(key)
	}
}

func (w *WriteBuffer) NewIterator() (storage.Iterator, error) {
	base, err := w.base.NewIterator()
	if err != nil {
		return nil, err
	}
	return NewDeletedFilterIterator(NewMergeIterator(
		[]storage.Iterator{w.mem.NewIterator(), base})), nil
}

// NewBatch returns a batch that commits into the buffer.
func (w *WriteBuffer) NewBatch() storage.Batch { return &bufferBatch{buf: w} }

// Close is an error: the base engine belongs to someone else.
func (w *WriteBuffer) Close() error {
	return errors.New("lsm: a WriteBuffer does not own its engine")
}

type bufferBatch struct {
	buf     *WriteBuffer
	entries []Entry
}

func (b *bufferBatch) Put(key, value []byte) {
	b.entries = append(b.entries, Entry{Key: bytes.Clone(key), Value: bytes.Clone(value), Op: OpPut})
}

func (b *bufferBatch) Delete(key []byte) {
	b.entries = append(b.entries, Entry{Key: bytes.Clone(key), Op: OpDelete})
}

func (b *bufferBatch) Commit() error {
	applyEntriesToMemTable(b.buf.mem, b.entries)
	return nil
}

func (b *bufferBatch) CommitNoSync() error { return b.Commit() }

func (b *bufferBatch) Reset() { b.entries = b.entries[:0] }
