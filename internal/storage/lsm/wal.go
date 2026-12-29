package lsm

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
)

// WAL is an append-only write-ahead log backed by a single file.
// Every write is encoded as an Entry and fsynced to disk before
// the caller considers it durable.
type WAL struct {
	path string
	fp   *os.File
}

// OpenWAL opens or creates a WAL file and fsyncs its parent directory.
func OpenWAL(path string) (*WAL, error) {
	fp, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}

	if err := syncDir(path); err != nil {
		_ = fp.Close()
		return nil, err
	}

	return &WAL{
		path: path,
		fp:   fp,
	}, nil
}

// Append writes an encoded entry to the end of the WAL and fsyncs it.
func (w *WAL) Append(entry *Entry) error { return w.append(entry, true) }

func (w *WAL) append(entry *Entry, sync bool) error {
	if _, err := w.fp.Write(entry.Encode()); err != nil || !sync {
		return err
	}
	return w.fp.Sync()
}

// ReadAll replays all intact entries from the WAL, expanding batches.
//
// A crash in the middle of a write leaves a partial or corrupted record at the
// end. That write was never acknowledged, so replay stops there and cuts the
// file back to the last intact record. Without the cut, later appends would
// land behind the damage, where the next replay could never reach them.
func (w *WAL) ReadAll() ([]Entry, error) {
	if _, err := w.fp.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}

	r := bufio.NewReader(w.fp)
	entries := make([]Entry, 0)
	var intact int64
	for {
		var entry Entry
		err := entry.Decode(r)
		switch {
		case err == nil:
			intact += int64(entry.encodedSize())
			if entry.Op != opBatch {
				entries = append(entries, entry)
				continue
			}
			batch, err := decodeBatch(entry.Value)
			if err != nil {
				return nil, err
			}
			entries = append(entries, batch...)
		case errors.Is(err, io.EOF):
			return entries, nil
		case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, ErrChecksumMismatch):
			if err := w.fp.Truncate(intact); err != nil {
				return nil, fmt.Errorf("truncate torn WAL tail: %w", err)
			}
			return entries, w.fp.Sync()
		default:
			return nil, err
		}
	}
}

// WriteAll appends entries as one atomic record: after a crash, replay yields all of
// them or none. If sync is false, that may also be none after WriteAll has returned.
func (w *WAL) WriteAll(entries []Entry, sync bool) error {
	if len(entries) == 0 {
		return nil
	}
	var encoded []byte
	for i := range entries {
		encoded = append(encoded, entries[i].Encode()...)
	}
	return w.append(&Entry{Op: opBatch, Value: encoded}, sync)
}

// Sync waits until everything written so far is on disk.
func (w *WAL) Sync() error { return w.fp.Sync() }

// decodeBatch splits the value of an opBatch record. The record's own checksum
// has already passed, so any failure here is a bug rather than a torn write.
func decodeBatch(encoded []byte) ([]Entry, error) {
	r := bytes.NewReader(encoded)
	var entries []Entry
	for r.Len() > 0 {
		var entry Entry
		if err := entry.Decode(r); err != nil {
			return nil, fmt.Errorf("decode WAL batch: %w", err)
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// Close closes the WAL file handle.
func (w *WAL) Close() error {
	return w.fp.Close()
}

// Remove closes the WAL and deletes the underlying file.
func (w *WAL) Remove() error {
	if err := w.Close(); err != nil {
		return err
	}

	return os.Remove(w.path)
}

// Truncate clears the WAL contents and resets the file position.
func (w *WAL) Truncate() error {
	if err := w.fp.Truncate(0); err != nil {
		return err
	}

	_, err := w.fp.Seek(0, io.SeekStart)
	return err
}
