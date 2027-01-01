package timberkv

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	defaultMemtableLimit       = 4 * 1024 * 1024 // 4 MB
	defaultCompactionThreshold = 4               // compact when SSTable count reaches 4
	dirLockFile                = "LOCK"
)

// ErrDBClosed is returned when an operation is attempted on a closed DB.
var ErrDBClosed = errors.New("timberkv: database is closed")

// ErrDBFailed is returned when the database enters an unrecoverable error state.
var ErrDBFailed = errors.New("timberkv: database failed")

// ErrDirLocked is returned when another open DB holds the directory lock.
var ErrDirLocked = errors.New("timberkv: database directory is locked")

// Options configures DB thresholds and behavior.
type Options struct {
	// MemtableLimit is the byte size at which the MemTable flushes to an SSTable.
	// Zero or negative values use defaultMemtableLimit (4 MB).
	MemtableLimit int

	// CompactionThreshold triggers background compaction when SSTable count reaches this value.
	// Zero uses defaultCompactionThreshold (4); negative disables automatic compaction.
	CompactionThreshold int

	// DisableSync skips per-write fsync on the WAL (writes go to OS page cache).
	// Increases throughput at the cost of potential tail loss on sudden power failure.
	// Note: directory entry fsync is a no-op on Windows, so full power-loss durability
	// of directory metadata (creations, renames, unlinks) applies to Unix only.
	DisableSync bool
}

// DB is the main LSM-tree key-value storage engine.
type DB struct {
	compactMu           sync.Mutex // always acquire before mu when both are needed
	mu                  sync.RWMutex
	dir                 string
	lock                *dirLock
	memtable            *Skiplist
	memtableLimit       int
	compactionThreshold int
	wal                 *WAL
	sstables            []*SSTable // ordered oldest -> newest
	nextSSTID           int
	ops                 compactOps
	compactCh           chan struct{}
	stopCompact         chan struct{}
	compactDone         chan struct{}
	closed              bool
	failedErr           error
	flushErr            error
	bgErr               error
}

// OpenDB opens (or creates) a timberkv database in dir using default options.
func OpenDB(dir string) (*DB, error) {
	return OpenDBWithOptions(dir, Options{})
}

// OpenDBWithOptions opens (or creates) a timberkv database in dir with custom options,
// recovering interrupted compactions, loading SSTables, and replaying WAL records.
func OpenDBWithOptions(dir string, opts Options) (*DB, error) {
	return openDBWithOps(dir, opts, defaultCompactOps())
}

func openDBWithOps(dir string, opts Options, ops compactOps) (*DB, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	limit := opts.MemtableLimit
	if limit <= 0 {
		limit = defaultMemtableLimit
	}

	compactThresh := opts.CompactionThreshold
	if compactThresh == 0 {
		compactThresh = defaultCompactionThreshold
	}

	lock, err := acquireDirLock(dir)
	if err != nil {
		return nil, err
	}

	if err := recoverCompactionWithOps(dir, ops); err != nil {
		_ = lock.release()
		return nil, err
	}

	sstables, nextID, err := loadSSTables(dir)
	if err != nil {
		_ = lock.release()
		return nil, err
	}

	wal, err := OpenWALWithDirSync(filepath.Join(dir, "wal.log"), !opts.DisableSync, ops.syncDir)
	if err != nil {
		closeSSTables(sstables)
		_ = lock.release()
		return nil, err
	}

	mem := NewSkipList()
	if err := wal.Replay(mem); err != nil {
		_ = wal.Close()
		closeSSTables(sstables)
		_ = lock.release()
		return nil, err
	}

	db := &DB{
		dir:                 dir,
		lock:                lock,
		memtable:            mem,
		memtableLimit:       limit,
		compactionThreshold: compactThresh,
		wal:                 wal,
		sstables:            sstables,
		nextSSTID:           nextID,
		ops:                 ops,
		compactCh:           make(chan struct{}, 1),
		stopCompact:         make(chan struct{}),
		compactDone:         make(chan struct{}),
	}
	go db.compactorLoop()
	return db, nil
}

func loadSSTables(dir string) ([]*SSTable, int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 1, err
	}

	type sstMeta struct {
		id   int
		path string
	}
	var metas []sstMeta

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		fullPath := filepath.Join(dir, name)
		// Clean up incomplete temp files from interrupted flushes or uncommitted compactions.
		if strings.HasSuffix(name, ".sst.tmp") ||
			strings.HasSuffix(name, ".sst.compact") ||
			name == compactCommitFile+".tmp" {
			if err := os.Remove(fullPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, 1, err
			}
			continue
		}
		if strings.HasPrefix(name, "sst_") && strings.HasSuffix(name, ".sst") {
			idStr := strings.TrimSuffix(strings.TrimPrefix(name, "sst_"), ".sst")
			id, err := strconv.Atoi(idStr)
			if err != nil {
				continue
			}
			metas = append(metas, sstMeta{id: id, path: fullPath})
		}
	}

	sort.Slice(metas, func(i, j int) bool {
		return metas[i].id < metas[j].id
	})

	sstables := make([]*SSTable, 0, len(metas))
	maxID := 0
	for _, m := range metas {
		sst, err := OpenSSTable(m.path, m.id)
		if err != nil {
			closeSSTables(sstables)
			return nil, 1, err
		}
		sstables = append(sstables, sst)
		if m.id > maxID {
			maxID = m.id
		}
	}
	return sstables, maxID + 1, nil
}

func closeSSTables(sstables []*SSTable) {
	for _, sst := range sstables {
		_ = sst.Close()
	}
}

// Put writes a key-value pair to the WAL first for durability, then inserts into the MemTable.
// If the MemTable reaches MemtableLimit, it flushes to a new SSTable.
func (db *DB) Put(key, value string) error {
	return db.applyMutation(key, value, false)
}

// Delete persists a tombstone record to the WAL and marks the key deleted in the MemTable.
func (db *DB) Delete(key string) error {
	return db.applyMutation(key, "", true)
}

func (db *DB) applyMutation(key, value string, tombstone bool) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.failedErr != nil {
		return db.failedErr
	}
	if db.closed {
		return ErrDBClosed
	}

	// Cap MemTable growth when flushes keep failing by retrying flush before accepting more writes.
	if db.flushErr != nil && db.memtable.Size() >= db.memtableLimit {
		if err := db.flushLocked(); err != nil {
			db.flushErr = err
			return err
		}
		db.flushErr = nil
	}

	if err := db.wal.Append(key, value, tombstone); err != nil {
		return err
	}
	db.memtable.Put(key, value, tombstone)

	// The write is already accepted in WAL + MemTable; record flush errors instead of rejecting it.
	if err := db.maybeFlushLocked(); err != nil {
		db.flushErr = err
	} else {
		db.flushErr = nil
	}
	return nil
}

// Flush forces the current MemTable to disk as an SSTable and resets the WAL.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.failedErr != nil {
		return db.failedErr
	}
	if db.closed {
		return ErrDBClosed
	}
	if err := db.flushLocked(); err != nil {
		return err
	}
	db.flushErr = nil
	return nil
}

func (db *DB) maybeFlushLocked() error {
	if db.memtable.Size() < db.memtableLimit {
		return nil
	}
	return db.flushLocked()
}

func (db *DB) flushLocked() error {
	entries := db.memtable.Entries()
	if len(entries) == 0 {
		return nil
	}

	id := db.nextSSTID
	sstPath := filepath.Join(db.dir, fmt.Sprintf("sst_%06d.sst", id))
	sst, err := WriteSSTableWithDirSync(sstPath, id, entries, db.ops.syncDir)
	if err != nil {
		return err
	}

	db.sstables = append(db.sstables, sst)
	db.nextSSTID++

	// Reset MemTable and WAL only after the new SSTable is synced (and dir-synced on Unix).
	db.memtable = NewSkipList()
	if err := db.wal.Reset(); err != nil {
		return err
	}

	if db.compactionThreshold > 0 && len(db.sstables) >= db.compactionThreshold {
		select {
		case db.compactCh <- struct{}{}:
		default:
		}
	}
	return nil
}

// Get retrieves the value for key by checking the MemTable first, then SSTables from newest to oldest.
// It returns ErrDBClosed if the database is closed, ErrDBFailed if failed, or any SSTable read error.
func (db *DB) Get(key string) (string, bool, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.failedErr != nil {
		return "", false, db.failedErr
	}
	if db.closed {
		return "", false, ErrDBClosed
	}

	if node, ok := db.memtable.Get(key); ok {
		if node.Tombstone {
			return "", false, nil
		}
		return node.Value, true, nil
	}

	for i := len(db.sstables) - 1; i >= 0; i-- {
		node, ok, err := db.sstables[i].Get(key)
		if err != nil {
			return "", false, err
		}
		if !ok {
			continue
		}
		if node.Tombstone {
			return "", false, nil
		}
		return node.Value, true, nil
	}

	return "", false, nil
}

// BackgroundError returns the first error encountered by background compaction or auto-flush, if any.
func (db *DB) BackgroundError() error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.failedErr != nil {
		return db.failedErr
	}
	if db.flushErr != nil {
		return db.flushErr
	}
	return db.bgErr
}

// Close stops background compaction, waits for in-flight merges, and closes WAL and SSTable handles.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return nil
	}
	db.closed = true
	close(db.stopCompact)
	db.mu.Unlock()

	// Wait for background compactor outside db.mu so in-flight Compact() cannot deadlock.
	<-db.compactDone

	db.compactMu.Lock()
	defer db.compactMu.Unlock()

	db.mu.Lock()
	defer db.mu.Unlock()

	firstErr := db.failedErr
	if firstErr == nil {
		firstErr = db.flushErr
	}
	if firstErr == nil {
		firstErr = db.bgErr
	}
	if err := db.wal.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	for _, sst := range db.sstables {
		if err := sst.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	db.sstables = nil
	if err := db.lock.release(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}
