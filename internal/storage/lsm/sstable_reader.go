package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"sort"
	"sync/atomic"
)

// SSTableReader opens an immutable SSTable file for point lookups and iteration.
//
// It reads records in blocks of about sstableBlockSize. In memory, it keeps the first
// key of each block. So finding a key takes a single read, and iterating over many small
// records takes few. What it returns are slices of a block, which nobody changes; they
// stay valid even after the reader has been closed.
type SSTableReader struct {
	fp      *os.File
	path    string
	offsets []int64 // where each record starts, and at the end, where the last one ends
	blocks  []sstableBlock
	bloom   *BloomFilter

	// refs counts live users of this reader. The engine's level set holds one
	// reference from OpenSSTable; every iterator built over this reader holds
	// one more. The file handle closes only when the last reference goes.
	//
	// Why: reloadLevels runs after every flush and compaction and used to close
	// readers outright, which yanked the file handle out from under any
	// in-flight iterator. Deleting the underlying file is still safe while a
	// handle is open — POSIX keeps the inode alive until the last fd closes.
	refs atomic.Int32
}

// sstableBlock is a run of records that are read together.
type sstableBlock struct {
	first, end int // records
	firstKey   []byte
}

// Ref pins the reader so its file handle stays open for the caller's lifetime.
func (r *SSTableReader) Ref() { r.refs.Add(1) }

// Unref releases one reference, closing the file handle when the last one goes.
//
// Going negative means someone released a reference they did not hold, which
// would eventually close a file handle out from under a live iterator. That is
// a programming error, not a runtime condition, so it panics rather than
// silently corrupting reads.
func (r *SSTableReader) Unref() error {
	switch n := r.refs.Add(-1); {
	case n > 0:
		return nil
	case n < 0:
		panic("lsm: SSTableReader reference count underflow")
	}
	return r.fp.Close()
}

type sstableRecord struct {
	key       []byte
	value     []byte
	tombstone bool
}

// OpenSSTable opens an SSTable and reads the footer, the offset index, the bloom filter
// and the first key of each block.
func OpenSSTable(path string) (*SSTableReader, error) {
	fp, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	r := &SSTableReader{fp: fp, path: path}
	if err := r.load(); err != nil {
		_ = fp.Close()
		return nil, err
	}
	// The caller (the engine's level set) owns the initial reference.
	r.refs.Store(1)
	return r, nil
}

func (r *SSTableReader) load() error {
	info, err := r.fp.Stat()
	if err != nil {
		return err
	}
	if info.Size() < sstableFooterSize {
		return fmt.Errorf("sstable too small: %d bytes", info.Size())
	}
	footer, err := r.read(info.Size()-sstableFooterSize, sstableFooterSize)
	if err != nil {
		return err
	}
	count := int64(binary.LittleEndian.Uint64(footer[0:8]))
	indexOffset := int64(binary.LittleEndian.Uint64(footer[8:16]))
	bloomOffset := int64(binary.LittleEndian.Uint64(footer[16:24]))
	bloomSize := int64(binary.LittleEndian.Uint64(footer[24:32]))

	index, err := r.read(indexOffset, 8*count)
	if err != nil {
		return fmt.Errorf("read offset index: %w", err)
	}
	r.offsets = make([]int64, 0, count+1)
	for ; len(index) > 0; index = index[8:] {
		r.offsets = append(r.offsets, int64(binary.LittleEndian.Uint64(index)))
	}
	r.offsets = append(r.offsets, indexOffset)

	if bloomSize > 0 {
		data, err := r.read(bloomOffset, bloomSize)
		if err != nil {
			return fmt.Errorf("read bloom filter: %w", err)
		}
		r.bloom = DecodeBloomFilter(data)
	}

	for first := 0; first < int(count); {
		end := first + 1
		for end < int(count) && r.offsets[end+1]-r.offsets[first] <= sstableBlockSize {
			end++
		}
		header, err := r.read(r.offsets[first], sstableRecordHeaderSize)
		if err != nil {
			return err
		}
		key, err := r.read(r.offsets[first]+sstableRecordHeaderSize, int64(binary.LittleEndian.Uint32(header)))
		if err != nil {
			return err
		}
		r.blocks = append(r.blocks, sstableBlock{first: first, end: end, firstKey: key})
		first = end
	}
	return nil
}

// read uses ReadAt because, unlike Seek and Read, that is safe for concurrent use.
func (r *SSTableReader) read(offset, size int64) ([]byte, error) {
	if size < 0 {
		return nil, fmt.Errorf("sstable %s is damaged", r.path)
	}
	buf := make([]byte, size)
	_, err := r.fp.ReadAt(buf, offset)
	return buf, err
}

// blockFor returns the only block that can contain key, or -1.
func (r *SSTableReader) blockFor(key []byte) int {
	return sort.Search(len(r.blocks), func(i int) bool { return bytes.Compare(r.blocks[i].firstKey, key) > 0 }) - 1
}

func (r *SSTableReader) readBlock(b int) ([]byte, error) {
	start := r.offsets[r.blocks[b].first]
	return r.read(start, r.offsets[r.blocks[b].end]-start)
}

// record returns record i, which is part of block b with the content data.
func (r *SSTableReader) record(b int, data []byte, i int) sstableRecord {
	data = data[r.offsets[i]-r.offsets[r.blocks[b].first]:]
	keyEnd := sstableRecordHeaderSize + int(binary.LittleEndian.Uint32(data[0:4]))
	valueEnd := keyEnd + int(binary.LittleEndian.Uint32(data[4:8]))
	return sstableRecord{
		key:       data[sstableRecordHeaderSize:keyEnd:keyEnd],
		value:     data[keyEnd:valueEnd:valueEnd],
		tombstone: data[8] == 1,
	}
}

// search returns the first record in block b with a key not less than key, or the one
// after the block.
func (r *SSTableReader) search(b int, data, key []byte) int {
	first, end := r.blocks[b].first, r.blocks[b].end
	return first + sort.Search(end-first, func(i int) bool {
		return bytes.Compare(r.record(b, data, first+i).key, key) >= 0
	})
}

// Get returns the value for key as (value, found, tombstone, error). When found is true
// and tombstone is true, the key exists as a deletion marker and must shadow older
// values.
//
// The bloom filter is checked first. A "definitely not" result saves the read.
func (r *SSTableReader) Get(key []byte) ([]byte, bool, bool, error) {
	if r.bloom != nil && !r.bloom.MayContain(key) {
		return nil, false, false, nil
	}
	b := r.blockFor(key)
	if b < 0 {
		return nil, false, false, nil
	}
	data, err := r.readBlock(b)
	if err != nil {
		return nil, false, false, err
	}
	if i := r.search(b, data, key); i < r.blocks[b].end {
		if rec := r.record(b, data, i); bytes.Equal(rec.key, key) {
			if rec.tombstone {
				return nil, true, true, nil
			}
			return rec.value, true, false, nil
		}
	}
	return nil, false, false, nil
}

// SSTableIterator iterates over the records of an SSTable, including tombstones. It
// remembers the block it is in, and the index of the record.
//
// If the file cannot be read it panics: going on without the records in it would
// silently bring back old values, or lose data in a compaction.
type SSTableIterator struct {
	reader *SSTableReader
	index  int
	block  int // -1 if none has been read
	data   []byte
	record sstableRecord
	valid  bool
}

func (r *SSTableReader) NewIterator() *SSTableIterator {
	return &SSTableIterator{reader: r, index: -1, block: -1}
}

func (it *SSTableIterator) enter(block int) {
	if it.block == block {
		return
	}
	data, err := it.reader.readBlock(block)
	if err != nil {
		panic(fmt.Errorf("lsm: read %s: %w", it.reader.path, err))
	}
	it.block, it.data = block, data
}

// moveTo loads the record with the given index, if there is one.
func (it *SSTableIterator) moveTo(index int) bool {
	r := it.reader
	last := len(r.offsets) - 1
	it.index = min(max(index, -1), last)
	it.valid = it.index >= 0 && it.index < last
	if !it.valid {
		return false
	}
	block := it.block
	if block < 0 || index < r.blocks[block].first || index >= r.blocks[block].end {
		block = sort.Search(len(r.blocks), func(i int) bool { return r.blocks[i].end > index })
	}
	it.enter(block)
	it.record = r.record(block, it.data, index)
	return true
}

func (it *SSTableIterator) Seek(key []byte) bool {
	block := it.reader.blockFor(key)
	if block < 0 {
		return it.moveTo(0)
	}
	it.enter(block)
	return it.moveTo(it.reader.search(block, it.data, key))
}

func (it *SSTableIterator) Next() bool { return it.moveTo(it.index + 1) }

func (it *SSTableIterator) Prev() bool {
	if it.index < 0 {
		return it.moveTo(len(it.reader.offsets) - 2)
	}
	return it.moveTo(it.index - 1)
}

func (it *SSTableIterator) Valid() bool       { return it.valid }
func (it *SSTableIterator) Key() []byte       { return it.record.key }
func (it *SSTableIterator) Value() []byte     { return it.record.value }
func (it *SSTableIterator) IsTombstone() bool { return it.record.tombstone }
func (it *SSTableIterator) Close()            {}

// Close releases the engine's reference to this reader.
//
// It no longer closes the file handle unconditionally: if an iterator is still
// reading from this reader, the handle stays open until that iterator closes.
func (r *SSTableReader) Close() error {
	return r.Unref()
}
