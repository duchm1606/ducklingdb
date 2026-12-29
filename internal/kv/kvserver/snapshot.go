package kvserver

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/storage"
)

// serializeEngineState walks the engine and writes every replicated key-value
// pair into a length-prefixed binary blob. Node-local state (see package keys)
// is not part of the state machine and is left out.
//
// Format:
//
//	[8 bytes: numEntries uint64 little-endian]
//	for each entry:
//	  [4 bytes: keyLen uint32 LE]
//	  [4 bytes: valLen uint32 LE]
//	  [keyLen bytes: key]
//	  [valLen bytes: value]
//
// stageEngineSnapshot reads this format back.
//
// Note: this serializes the full current state. For large ranges, production
// systems stream snapshots in chunks; DucklingDB's M4 keeps everything in
// memory for simplicity. Range size in M5+ will be bounded by the 64 MB
// split threshold, keeping snapshots tractable.
func serializeEngineState(eng storage.Engine) ([]byte, error) {
	iter, err := eng.NewIterator()
	if err != nil {
		return nil, fmt.Errorf("snapshot: new iterator: %w", err)
	}
	defer iter.Close()

	var buf bytes.Buffer
	// Reserve space for the header; we'll back-fill the count once known.
	if _, err := buf.Write(make([]byte, 8)); err != nil {
		return nil, err
	}

	var count uint64
	scratch := make([]byte, 8)
	for ok := iter.Seek([]byte{}); ok; ok = iter.Next() {
		k := iter.Key()
		if keys.IsLocal(k) {
			continue
		}
		// Iterator-level tombstones are not surfaced as Keys here (the engine's
		// Get/Iterator already filters them at the layer where we live), but be
		// defensive — IsTombstone tells us whether the current entry is a
		// deletion marker that should be excluded.
		if iter.IsTombstone() {
			continue
		}
		v := iter.Value()
		binary.LittleEndian.PutUint32(scratch[0:4], uint32(len(k)))
		binary.LittleEndian.PutUint32(scratch[4:8], uint32(len(v)))
		if _, err := buf.Write(scratch); err != nil {
			return nil, err
		}
		if _, err := buf.Write(k); err != nil {
			return nil, err
		}
		if _, err := buf.Write(v); err != nil {
			return nil, err
		}
		count++
	}
	// Back-fill the count.
	out := buf.Bytes()
	binary.LittleEndian.PutUint64(out[0:8], count)
	return out, nil
}

// stageEngineSnapshot adds the (key, value) pairs encoded in data to b. Keys
// that are absent from the snapshot are untouched; see stageClearStateMachine.
func stageEngineSnapshot(b storage.Batch, data []byte) error {
	if len(data) < 8 {
		return fmt.Errorf("snapshot: data too short (%d bytes)", len(data))
	}
	r := bytes.NewReader(data)
	header := make([]byte, 8)
	if _, err := io.ReadFull(r, header); err != nil {
		return fmt.Errorf("snapshot: read header: %w", err)
	}
	count := binary.LittleEndian.Uint64(header)

	scratch := make([]byte, 8)
	for i := uint64(0); i < count; i++ {
		if _, err := io.ReadFull(r, scratch); err != nil {
			return fmt.Errorf("snapshot: read entry %d header: %w", i, err)
		}
		klen := binary.LittleEndian.Uint32(scratch[0:4])
		vlen := binary.LittleEndian.Uint32(scratch[4:8])
		k := make([]byte, klen)
		if _, err := io.ReadFull(r, k); err != nil {
			return fmt.Errorf("snapshot: read entry %d key: %w", i, err)
		}
		v := make([]byte, vlen)
		if _, err := io.ReadFull(r, v); err != nil {
			return fmt.Errorf("snapshot: read entry %d value: %w", i, err)
		}
		b.Put(k, v)
	}
	return nil
}

// stageClearStateMachine adds a deletion to b for every replicated key in eng, so
// that the state afterwards is exactly what the snapshot staged next contains.
func stageClearStateMachine(eng storage.Engine, b storage.Batch) error {
	iter, err := eng.NewIterator()
	if err != nil {
		return err
	}
	defer iter.Close()

	for ok := iter.Seek([]byte{}); ok; ok = iter.Next() {
		if k := iter.Key(); !keys.IsLocal(k) {
			b.Delete(k)
		}
	}
	return nil
}
