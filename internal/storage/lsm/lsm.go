package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/duchm1606/ducklingdb/internal/storage"
)

const (
	defaultMemTableThreshold = 4 << 20 // 4 MiB
	lsmWALName               = "wal"
	sstablePattern           = "sst-*.sst"
)

var _ storage.Engine = (*LSMEngine)(nil)

type LSMOptions struct {
	Dir               string
	MemTableThreshold int
	L0Threshold       int
	GrowthFactor      float64
}

// LSMEngine is the complete LSM storage engine.
//
// Write path: WAL append → MemTable insert → if threshold exceeded, freeze
// MemTable, flush to a new L0 SSTable via the Compactor, truncate WAL, then
// trigger compaction to merge levels as needed.
//
// Read path: active MemTable → L0 SSTables (newest first) → L1, L2, … with
// tombstone filtering applied at the iterator layer for scans.
//
// Writers wait for the disk outside of the engine's lock, so that one fsync does for
// all who have written in the meantime.
//
// Crash safety: every metadata change goes through the dual-slot MetaStore.
// A crash at any point leaves the engine in a consistent state.
type LSMEngine struct {
	mu                sync.RWMutex
	failed            error  // of a write; nothing may be written after it
	written           uint64 // how many writes the WAL has taken
	syncMu            sync.Mutex
	synced            uint64 // so many of them are on disk; guarded by syncMu
	dir               string
	lock              *os.File // keeps others out of dir
	wal               *WAL
	mem               *MemTable
	levels            [][]*SSTableReader // levels[i][j] = j-th SSTable at level i; L0[0] is newest
	memTableThreshold int
	meta              *MetaStore
	compactor         *Compactor
}

// OpenLSM opens the engine in a directory, which must not be in use.
func OpenLSM(opts LSMOptions) (_ *LSMEngine, err error) {
	if opts.Dir == "" {
		return nil, fmt.Errorf("lsm: empty directory")
	}
	if opts.MemTableThreshold <= 0 {
		opts.MemTableThreshold = defaultMemTableThreshold
	}

	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("create dir: %w", err)
	}
	lock, err := lockDir(opts.Dir)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			lock.Close()
		}
	}()

	meta := NewMetaStore(opts.Dir)

	// Derive the next SSTable ID by scanning the directory for existing files.
	// This is intentionally directory-based, not metadata-based, so that
	// orphaned files from crashed compactions are never overwritten.
	nextID, err := scanDirForNextID(opts.Dir)
	if err != nil {
		return nil, err
	}

	compactor := NewCompactor(opts.Dir, meta, nextID, CompactionOptions{
		L0Threshold:  opts.L0Threshold,
		GrowthFactor: opts.GrowthFactor,
	})

	engine := &LSMEngine{
		dir:               opts.Dir,
		lock:              lock,
		memTableThreshold: opts.MemTableThreshold,
		meta:              meta,
		compactor:         compactor,
	}

	// Load SSTables from metadata (not glob — metadata is the source of truth).
	if err := engine.reloadLevels(); err != nil {
		return nil, err
	}

	wal, err := OpenWAL(filepath.Join(opts.Dir, lsmWALName))
	if err != nil {
		engine.closeAllReaders()
		return nil, fmt.Errorf("open WAL: %w", err)
	}
	engine.wal = wal

	mem := NewMemTable()
	if err := replayWALIntoMemTable(wal, mem); err != nil {
		_ = wal.Close()
		engine.closeAllReaders()
		return nil, err
	}
	engine.mem = mem

	return engine, nil
}

func (e *LSMEngine) Put(key, value []byte) error {
	return e.write([]Entry{{Key: key, Value: value, Op: OpPut}}, true)
}

func (e *LSMEngine) Get(key []byte) ([]byte, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	// Active MemTable first — always the freshest source.
	if value, found, tombstone := e.mem.Get(key); found {
		if tombstone {
			return nil, storage.ErrKeyNotFound
		}
		return value, nil
	}

	// L0 SSTables newest-first (levels[0][0] is the most recently flushed).
	// L0 files can overlap, so we must check every one.
	if len(e.levels) > 0 {
		for _, r := range e.levels[0] {
			value, found, tombstone, err := r.Get(key)
			if err != nil {
				return nil, err
			}
			if found {
				if tombstone {
					return nil, storage.ErrKeyNotFound
				}
				return value, nil
			}
		}
	}

	// L1, L2, … — non-overlapping within each level; linear scan is correct.
	for _, level := range e.levelSlice(1) {
		for _, r := range level {
			value, found, tombstone, err := r.Get(key)
			if err != nil {
				return nil, err
			}
			if found {
				if tombstone {
					return nil, storage.ErrKeyNotFound
				}
				return value, nil
			}
		}
	}

	return nil, storage.ErrKeyNotFound
}

func (e *LSMEngine) Delete(key []byte) error {
	return e.write([]Entry{{Key: key, Op: OpDelete}}, true)
}

// write applies entries atomically. With sync, they are on disk when it returns.
func (e *LSMEngine) write(entries []Entry, sync bool) error {
	if len(entries) == 0 {
		return nil
	}
	e.mu.Lock()
	ticket, err := e.writeLocked(entries)
	e.mu.Unlock()
	if err != nil || !sync {
		return err
	}
	return e.syncThrough(ticket)
}

func (e *LSMEngine) writeLocked(entries []Entry) (ticket uint64, err error) {
	if e.failed != nil {
		return 0, e.failed
	}
	if err := e.wal.WriteAll(entries, false); err != nil {
		// There may be half a record now, and replay would stop there.
		e.failed = fmt.Errorf("WAL write: %w", err)
		return 0, e.failed
	}
	applyEntriesToMemTable(e.mem, entries)
	e.written++
	return e.written, e.maybeFlushLocked()
}

// syncThrough returns once the first n writes are on disk. Whoever gets to call fsync
// does so for everyone else who is waiting.
func (e *LSMEngine) syncThrough(n uint64) error {
	e.syncMu.Lock()
	defer e.syncMu.Unlock()
	if e.synced >= n {
		return nil
	}
	// Some systems block writes to a file while it is being synced. So by now there may be a
	// queue of writers. By standing in line for the lock, we take them all along.
	e.mu.Lock()
	written := e.written
	e.mu.Unlock()
	if err := e.wal.Sync(); err != nil {
		// The kernel may have dropped what it could not write.
		err = fmt.Errorf("WAL sync: %w", err)
		e.mu.Lock()
		e.failed = err
		e.mu.Unlock()
		return err
	}
	e.synced = written
	return nil
}

func (e *LSMEngine) NewIterator() (storage.Iterator, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	return e.newMergedIteratorLocked()
}

func (e *LSMEngine) NewBatch() storage.Batch {
	return &lsmBatch{engine: e}
}

func (e *LSMEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	defer e.lock.Close()

	if err := e.flushActiveMemTableLocked(); err != nil {
		return err
	}

	var closeErr error
	e.closeAllReaders()
	if err := e.wal.Close(); err != nil {
		closeErr = err
	}
	return closeErr
}

// --- internal helpers --------------------------------------------------------

func (e *LSMEngine) maybeFlushLocked() error {
	if e.mem.Size() < e.memTableThreshold {
		return nil
	}
	return e.flushActiveMemTableLocked()
}

func (e *LSMEngine) flushActiveMemTableLocked() error {
	if e.mem.Len() == 0 {
		return nil
	}

	e.mem.Freeze()

	// Step 1: write SSTable + update metadata (crash-safe via MetaStore).
	if err := e.compactor.FlushMemTable(e.mem); err != nil {
		return fmt.Errorf("flush memtable: %w", err)
	}

	// Step 2: activate the new MemTable and clear the WAL.
	e.mem = NewMemTable()
	if err := e.wal.Truncate(); err != nil {
		return fmt.Errorf("truncate WAL: %w", err)
	}

	// Step 3: reload so Get sees the new L0 SSTable.
	if err := e.reloadLevels(); err != nil {
		return err
	}

	// Step 4: compact if any level is over threshold, then sync readers again.
	if err := e.compactor.MaybeTriggerCompaction(); err != nil {
		return fmt.Errorf("compaction: %w", err)
	}

	return e.reloadLevels()
}

// reloadLevels makes e.levels match the current MetaStore snapshot. Called after every
// flush or compaction cycle. Files that are still in use stay open. After an error,
// e.levels is as it was.
func (e *LSMEngine) reloadLevels() error {
	meta, err := e.meta.Load()
	if err != nil {
		return fmt.Errorf("load metadata: %w", err)
	}

	unused := make(map[string]*SSTableReader)
	for _, level := range e.levels {
		for _, r := range level {
			unused[r.path] = r
		}
	}
	var opened []*SSTableReader
	levels := make([][]*SSTableReader, len(meta.Levels))
	for i, files := range meta.Levels {
		for _, name := range files {
			path := filepath.Join(e.dir, name)
			r, ok := unused[path]
			if ok {
				delete(unused, path)
			} else {
				if r, err = OpenSSTable(path); err != nil {
					closeSSTableReaders(opened)
					return fmt.Errorf("open %q: %w", name, err)
				}
				opened = append(opened, r)
			}
			levels[i] = append(levels[i], r)
		}
	}
	for _, r := range unused {
		_ = r.Close()
	}
	e.levels = levels
	return nil
}

func (e *LSMEngine) closeAllReaders() {
	for _, level := range e.levels {
		for _, r := range level {
			_ = r.Close()
		}
	}
	e.levels = nil
}

// newMergedIteratorLocked builds a merge iterator with priority order:
// MemTable (freshest) → L0 newest→oldest → L1 → L2 → …
// Lower index in the iterator slice = higher priority on key collision.
func (e *LSMEngine) newMergedIteratorLocked() (storage.Iterator, error) {
	iters := make([]storage.Iterator, 0, 1+e.totalSSTableCount())

	iters = append(iters, e.mem.NewIterator())

	// Pin every SSTable reader we hand to the iterator, so a concurrent flush
	// or compaction (which calls reloadLevels → closeAllReaders) cannot close
	// the file handle while the iterator is still reading it.
	pinned := make([]*SSTableReader, 0, e.totalSSTableCount())
	pin := func(r *SSTableReader) {
		r.Ref()
		pinned = append(pinned, r)
		iters = append(iters, r.NewIterator())
	}

	// L0 newest-first.
	if len(e.levels) > 0 {
		for _, r := range e.levels[0] {
			pin(r)
		}
	}
	// L1 and below.
	for _, level := range e.levelSlice(1) {
		for _, r := range level {
			pin(r)
		}
	}

	return &pinnedIterator{
		Iterator: NewDeletedFilterIterator(NewMergeIterator(iters)),
		pinned:   pinned,
	}, nil
}

// pinnedIterator holds references on the SSTable readers its inner iterator was
// built over, releasing them when the iterator is closed.
//
// This is what makes the storage.Iterator observation contract hold: the
// iterator sees a stable set of files for its whole lifetime, even across a
// flush or compaction cycle.
type pinnedIterator struct {
	storage.Iterator
	pinned []*SSTableReader
}

func (p *pinnedIterator) Close() {
	p.Iterator.Close()
	for _, r := range p.pinned {
		_ = r.Unref()
	}
	p.pinned = nil
}

// levelSlice returns e.levels[from:] safely (returns nil if from >= len).
func (e *LSMEngine) levelSlice(from int) [][]*SSTableReader {
	if from >= len(e.levels) {
		return nil
	}
	return e.levels[from:]
}

func (e *LSMEngine) totalSSTableCount() int {
	n := 0
	for _, level := range e.levels {
		n += len(level)
	}
	return n
}

func sstableFilename(id uint64) string {
	return fmt.Sprintf("sst-%06d.sst", id)
}

// scanDirForNextID scans the directory for existing SSTable files and returns
// max(id)+1, ensuring new files never collide with any on-disk file (including
// orphans from crashed compactions that are absent from metadata).
func scanDirForNextID(dir string) (uint64, error) {
	paths, err := filepath.Glob(filepath.Join(dir, sstablePattern))
	if err != nil {
		return 0, fmt.Errorf("glob sstables: %w", err)
	}
	sort.Strings(paths)

	var nextID uint64
	for _, path := range paths {
		var id uint64
		if _, err := fmt.Sscanf(filepath.Base(path), "sst-%06d.sst", &id); err == nil {
			if id+1 > nextID {
				nextID = id + 1
			}
		}
	}
	return nextID, nil
}

// --- batch -------------------------------------------------------------------

type lsmBatch struct {
	engine  *LSMEngine
	entries []Entry
}

func (b *lsmBatch) Put(key, value []byte) {
	b.entries = append(b.entries, Entry{
		Key:   append([]byte{}, key...),
		Value: append([]byte{}, value...),
		Op:    OpPut,
	})
}

func (b *lsmBatch) Delete(key []byte) {
	b.entries = append(b.entries, Entry{
		Key: append([]byte{}, key...),
		Op:  OpDelete,
	})
}

func (b *lsmBatch) Commit() error { return b.engine.write(b.entries, true) }

func (b *lsmBatch) CommitNoSync() error { return b.engine.write(b.entries, false) }

func (b *lsmBatch) Reset() {
	b.entries = b.entries[:0]
}
