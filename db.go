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
	"time"
)

const (
	defaultMemtableLimit       = 4 * 1024 * 1024 // 4 MB
	defaultCompactionThreshold = 4               // compact when SSTable count reaches 4
	defaultFlushRetryBase      = 25 * time.Millisecond
	defaultFlushRetryMax       = 2 * time.Second
	dirLockFile                = "LOCK"
	legacyWALFile              = "wal.log"
)

// ErrDBClosed is returned when an operation is attempted on a closed DB.
var ErrDBClosed = errors.New("timberkv: database is closed")

// ErrDBFailed is returned when the database enters an unrecoverable error state.
var ErrDBFailed = errors.New("timberkv: database failed")

// ErrDirLocked is returned when another open DB holds the directory lock.
var ErrDirLocked = errors.New("timberkv: database directory is locked")

// Options configures DB thresholds and behavior.
type Options struct {
	// MemtableLimit is the byte size at which the MemTable rotates to a background flush.
	// Zero or negative values use defaultMemtableLimit (4 MB).
	MemtableLimit int

	// CompactionThreshold triggers background compaction when SSTable count reaches this value.
	// Zero uses defaultCompactionThreshold (4); negative disables automatic compaction.
	CompactionThreshold int

	// DisableSync skips per-write fsync on the WAL (writes go to OS page cache).
	// Increases throughput at the cost of potential tail loss on sudden power failure.
	// Old WAL segments are still fsynced before rotating to a new WAL segment.
	// Note: directory entry fsync is a no-op on Windows, so full power-loss durability
	// of directory metadata (creations, renames, unlinks) applies to Unix only.
	DisableSync bool
}

// DB is the main LSM-tree key-value storage engine.
//
// Lock ordering (strict total order; never invert):
//  1. compactMu (outermost: acquired by Compact and Close teardown)
//  2. mu        (inner, paired with flushCond: protects memtables, SSTables slice, WAL handle, and lifecycle flags)
//
// Background flusherLoop only ever acquires mu (never compactMu), and releases mu before
// performing SSTable or WAL-unlink disk I/O. Background compactorLoop acquires compactMu
// first, then acquires mu briefly to snapshot or publish compacted SSTables.
// Close signals stopFlush and stopCompact and broadcasts flushCond under mu, releases mu,
// waits for both background goroutines (<-flushDone, <-compactDone) outside all locks, and
// then acquires compactMu -> mu to close remaining handles and release dirLock.
//
// On-disk WAL naming uses wal_%06d.log segments (while still recovering a legacy wal.log).
// Downgrading a database directory created or rotated by this version to an older build is
// unsupported because older builds only read wal.log and ignore wal_*.log files.
type DB struct {
	compactMu           sync.Mutex // lock order 1: always acquire before mu when both are needed
	mu                  sync.RWMutex
	flushCond           *sync.Cond
	dir                 string
	lock                *dirLock
	memtable            *Skiplist
	frozen              *Skiplist
	memtableLimit       int
	compactionThreshold int
	disableSync         bool
	wal                 *WAL
	walPath             string
	frozenWALPath       string
	nextWALID           int
	sstables            []*SSTable // ordered oldest -> newest
	nextSSTID           int
	activeSeq           uint64
	frozenSeq           uint64
	completedFlushSeq   uint64
	flushAttemptSeq     uint64
	ops                 compactOps
	flushRetryBase      time.Duration
	flushRetryMax       time.Duration
	flushCh             chan struct{}
	stopFlush           chan struct{}
	flushDone           chan struct{}
	flushStopped        bool
	compactCh           chan struct{}
	stopCompact         chan struct{}
	compactDone         chan struct{}
	closedDone          chan struct{}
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
// recovering interrupted compactions, loading SSTables, and replaying WAL segments in order.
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

	sstables, nextSSTID, err := loadSSTables(dir)
	if err != nil {
		_ = lock.release()
		return nil, err
	}

	walFiles, nextWALID, err := listWALFiles(dir)
	if err != nil {
		closeSSTables(sstables)
		_ = lock.release()
		return nil, err
	}

	var wal *WAL
	var walPath string
	mem := NewSkipList()

	if len(walFiles) == 0 {
		walPath = filepath.Join(dir, fmt.Sprintf("wal_%06d.log", nextWALID))
		nextWALID++
		wal, err = OpenWALWithDirSync(walPath, !opts.DisableSync, ops.syncDir)
		if err != nil {
			closeSSTables(sstables)
			_ = lock.release()
			return nil, err
		}
	} else {
		// Flush every older frozen WAL in order (legacy wal.log first, then ascending wal_*.log)
		// before replaying the newest active WAL so recovery order matches mutation order.
		for i := 0; i < len(walFiles)-1; i++ {
			oldMeta := walFiles[i]
			oldW, err := OpenWALWithDirSync(oldMeta.path, !opts.DisableSync, ops.syncDir)
			if err != nil {
				closeSSTables(sstables)
				_ = lock.release()
				return nil, err
			}
			oldMem := NewSkipList()
			if err := oldW.Replay(oldMem); err != nil {
				_ = oldW.Close()
				closeSSTables(sstables)
				_ = lock.release()
				return nil, err
			}
			if err := oldW.Close(); err != nil {
				closeSSTables(sstables)
				_ = lock.release()
				return nil, err
			}
			if !oldMem.Empty() {
				sstPath := filepath.Join(dir, fmt.Sprintf("sst_%06d.sst", nextSSTID))
				sst, err := ops.writeSSTable(sstPath, nextSSTID, oldMem.Entries())
				if err != nil {
					closeSSTables(sstables)
					_ = lock.release()
					return nil, err
				}
				sstables = append(sstables, sst)
				nextSSTID++
			}
			if err := ops.removeFile(oldMeta.path); err != nil && !errors.Is(err, os.ErrNotExist) {
				closeSSTables(sstables)
				_ = lock.release()
				return nil, err
			}
			if ops.syncDir != nil {
				if err := ops.syncDir(dir); err != nil {
					closeSSTables(sstables)
					_ = lock.release()
					return nil, err
				}
			}
		}

		walPath = walFiles[len(walFiles)-1].path
		wal, err = OpenWALWithDirSync(walPath, !opts.DisableSync, ops.syncDir)
		if err != nil {
			closeSSTables(sstables)
			_ = lock.release()
			return nil, err
		}
		if err := wal.Replay(mem); err != nil {
			_ = wal.Close()
			closeSSTables(sstables)
			_ = lock.release()
			return nil, err
		}
	}

	db := &DB{
		dir:                 dir,
		lock:                lock,
		memtable:            mem,
		memtableLimit:       limit,
		compactionThreshold: compactThresh,
		disableSync:         opts.DisableSync,
		wal:                 wal,
		walPath:             walPath,
		nextWALID:           nextWALID,
		sstables:            sstables,
		nextSSTID:           nextSSTID,
		activeSeq:           1,
		ops:                 ops,
		flushRetryBase:      defaultFlushRetryBase,
		flushRetryMax:       defaultFlushRetryMax,
		flushCh:             make(chan struct{}, 1),
		stopFlush:           make(chan struct{}),
		flushDone:           make(chan struct{}),
		compactCh:           make(chan struct{}, 1),
		stopCompact:         make(chan struct{}),
		compactDone:         make(chan struct{}),
		closedDone:          make(chan struct{}),
	}
	db.flushCond = sync.NewCond(&db.mu)
	go db.flusherLoop()
	go db.compactorLoop()
	return db, nil
}

type walFileMeta struct {
	id   int
	path string
}

// listWALFiles returns WAL segments ordered oldest to newest: legacy wal.log (id 0)
// first if present, followed by numbered wal_XXXXXX.log segments sorted by sequence ID.
func listWALFiles(dir string) ([]walFileMeta, int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, 1, err
	}

	var metas []walFileMeta
	maxID := 0
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == legacyWALFile {
			metas = append(metas, walFileMeta{id: 0, path: filepath.Join(dir, name)})
			continue
		}
		if strings.HasPrefix(name, "wal_") && strings.HasSuffix(name, ".log") {
			idStr := strings.TrimSuffix(strings.TrimPrefix(name, "wal_"), ".log")
			id, err := strconv.Atoi(idStr)
			if err != nil || id <= 0 {
				continue
			}
			metas = append(metas, walFileMeta{id: id, path: filepath.Join(dir, name)})
			if id > maxID {
				maxID = id
			}
		}
	}

	sort.Slice(metas, func(i, j int) bool {
		return metas[i].id < metas[j].id
	})
	return metas, maxID + 1, nil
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

func (db *DB) signalFlushLocked() {
	select {
	case db.flushCh <- struct{}{}:
	default:
	}
}

func (db *DB) signalStopFlushLocked() {
	if !db.flushStopped {
		db.flushStopped = true
		close(db.stopFlush)
	}
}

// Put writes a key-value pair to the WAL first for durability, then inserts into the MemTable.
// When the active MemTable reaches MemtableLimit, it rotates to a frozen MemTable for
// background flushing. If a previous frozen MemTable is still flushing and a second
// MemTable fills, Put blocks until the flush finishes, fails, or the DB closes.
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

	for !db.closed && db.failedErr == nil && db.flushErr == nil &&
		db.memtable.Size() >= db.memtableLimit && db.frozen != nil {
		db.flushCond.Wait()
	}

	if db.failedErr != nil {
		return db.failedErr
	}
	if db.closed {
		return ErrDBClosed
	}

	// If active memtable is full (and either frozen failed or prior rotation failed),
	// gate admission so in-memory size stays bounded and errors mean write rejected.
	if db.memtable.Size() >= db.memtableLimit {
		if db.frozen != nil {
			return db.flushErr
		}
		if err := db.rotateLocked(); err != nil {
			db.flushErr = err
			return err
		}
		db.flushErr = nil
	}

	if err := db.wal.Append(key, value, tombstone); err != nil {
		return err
	}
	db.memtable.Put(key, value, tombstone)

	// The write is already accepted in WAL + MemTable; record rotation errors instead of rejecting it.
	if db.memtable.Size() >= db.memtableLimit && db.frozen == nil {
		if err := db.rotateLocked(); err != nil {
			db.flushErr = err
		} else {
			db.flushErr = nil
		}
	}
	return nil
}

// rotateLocked freezes the non-empty active memtable, sync-closes its WAL, and
// switches to a newly created wal_%06d.log before signaling flusherLoop.
func (db *DB) rotateLocked() error {
	if db.memtable.Empty() {
		return nil
	}
	if db.frozen != nil {
		return errors.New("timberkv: cannot rotate while frozen memtable exists")
	}
	if walErr := db.wal.Err(); walErr != nil {
		return walErr
	}

	newWALID := db.nextWALID
	newWALPath := filepath.Join(db.dir, fmt.Sprintf("wal_%06d.log", newWALID))
	newWAL, err := OpenWALWithDirSync(newWALPath, !db.disableSync, db.ops.syncDir)
	if err != nil {
		return err
	}

	if err := db.wal.SyncAndClose(); err != nil {
		// Unused newWAL has zero records; remove it so recovery keeps only old WAL.
		_ = newWAL.Close()
		_ = db.ops.removeFile(newWALPath)
		return err
	}

	db.frozen = db.memtable
	db.frozenWALPath = db.walPath
	db.frozenSeq = db.activeSeq
	db.memtable = NewSkipList()
	db.activeSeq++
	db.wal = newWAL
	db.walPath = newWALPath
	db.nextWALID++

	db.signalFlushLocked()
	return nil
}

// Flush synchronously rotates and flushes all in-memory writes made prior to the call
// and returns only after their SSTables and directory entries are durable and old WALs removed.
func (db *DB) Flush() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.failedErr != nil {
		return db.failedErr
	}
	if db.closed {
		return ErrDBClosed
	}
	if db.frozen == nil && db.memtable.Empty() {
		return nil
	}

	wantSeq := db.activeSeq
	if db.memtable.Empty() {
		wantSeq = db.frozenSeq
	}

	for db.completedFlushSeq < wantSeq {
		if db.failedErr != nil {
			return db.failedErr
		}
		if db.closed {
			return ErrDBClosed
		}

		if db.frozen == nil && db.activeSeq == wantSeq {
			if db.memtable.Empty() {
				break
			}
			if err := db.rotateLocked(); err != nil {
				return err
			}
		}

		startAttempt := db.flushAttemptSeq
		if db.flushErr != nil {
			db.signalFlushLocked()
		}
		db.flushCond.Wait()

		if db.failedErr != nil {
			return db.failedErr
		}
		if db.closed {
			return ErrDBClosed
		}
		if db.flushErr != nil && db.flushAttemptSeq > startAttempt && db.completedFlushSeq < wantSeq {
			return db.flushErr
		}
	}
	return nil
}

func (db *DB) flusherLoop() {
	defer close(db.flushDone)

	var pendingSST *SSTable
	defer func() {
		if pendingSST != nil {
			_ = pendingSST.Close()
		}
	}()

	var backoff time.Duration
	var retryTimer *time.Timer
	defer func() {
		if retryTimer != nil {
			retryTimer.Stop()
		}
	}()

	for {
		select {
		case <-db.stopFlush:
			return
		default:
		}

		db.mu.RLock()
		hasWork := !db.closed && db.failedErr == nil && db.frozen != nil
		retryBase := db.flushRetryBase
		retryMax := db.flushRetryMax
		onBackoff := db.ops.onFlushBackoff
		db.mu.RUnlock()

		if hasWork {
			err := db.flushFrozenOnce(&pendingSST)
			if err == nil {
				backoff = 0
				continue
			}
			if errors.Is(err, ErrDBClosed) || errors.Is(err, ErrDBFailed) {
				return
			}

			if backoff <= 0 {
				backoff = retryBase
			} else {
				backoff *= 2
				if backoff > retryMax {
					backoff = retryMax
				}
			}
			if onBackoff != nil {
				onBackoff(backoff)
			}
			if retryTimer == nil {
				retryTimer = time.NewTimer(backoff)
			} else {
				if !retryTimer.Stop() {
					select {
					case <-retryTimer.C:
					default:
					}
				}
				retryTimer.Reset(backoff)
			}

			select {
			case <-db.stopFlush:
				return
			case <-db.flushCh:
				// Explicit Flush() interrupts backoff to retry immediately.
				if !retryTimer.Stop() {
					select {
					case <-retryTimer.C:
					default:
					}
				}
			case <-retryTimer.C:
			}
			continue
		}

		select {
		case <-db.stopFlush:
			return
		case <-db.flushCh:
		}
	}
}

func (db *DB) flushFrozenOnce(pendingSST **SSTable) error {
	db.mu.RLock()
	if db.failedErr != nil {
		err := db.failedErr
		db.mu.RUnlock()
		return err
	}
	if db.closed {
		db.mu.RUnlock()
		return ErrDBClosed
	}
	if db.frozen == nil {
		db.mu.RUnlock()
		return nil
	}
	frozen := db.frozen
	frozenWALPath := db.frozenWALPath
	frozenSeq := db.frozenSeq
	id := db.nextSSTID
	ops := db.ops
	db.mu.RUnlock()

	if *pendingSST == nil {
		entries := frozen.Entries()
		sstPath := filepath.Join(db.dir, fmt.Sprintf("sst_%06d.sst", id))
		sst, err := ops.writeSSTable(sstPath, id, entries)
		if err != nil {
			db.recordFlushFailure(err)
			return err
		}
		*pendingSST = sst
	}

	// Never delete the WAL or publish SSTable if compaction failed while SSTable was written.
	db.mu.RLock()
	if db.failedErr != nil {
		err := db.failedErr
		db.mu.RUnlock()
		_ = (*pendingSST).Close()
		*pendingSST = nil
		return err
	}
	if db.closed {
		db.mu.RUnlock()
		_ = (*pendingSST).Close()
		*pendingSST = nil
		return ErrDBClosed
	}
	db.mu.RUnlock()

	// Delete the frozen WAL ONLY after its SSTable and directory entry are synced.
	if err := ops.removeFile(frozenWALPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		db.recordFlushFailure(err)
		return err
	}
	if ops.syncDir != nil {
		if err := ops.syncDir(db.dir); err != nil {
			db.recordFlushFailure(err)
			return err
		}
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	if db.failedErr != nil {
		_ = (*pendingSST).Close()
		*pendingSST = nil
		return db.failedErr
	}
	if db.closed {
		_ = (*pendingSST).Close()
		*pendingSST = nil
		return ErrDBClosed
	}

	db.sstables = append(db.sstables, *pendingSST)
	*pendingSST = nil
	db.nextSSTID++
	db.frozen = nil
	db.frozenWALPath = ""
	db.flushErr = nil
	db.completedFlushSeq = frozenSeq
	db.flushAttemptSeq++
	if db.compactionThreshold > 0 && len(db.sstables) >= db.compactionThreshold {
		select {
		case db.compactCh <- struct{}{}:
		default:
		}
	}
	db.flushCond.Broadcast()
	return nil
}

func (db *DB) recordFlushFailure(err error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.failedErr != nil {
		return
	}
	db.flushErr = err
	db.flushAttemptSeq++
	db.flushCond.Broadcast()
}

// Get retrieves the value for key by checking the active MemTable, then the frozen MemTable
// (if present), and finally SSTables from newest to oldest.
// It returns ErrDBClosed if closed, ErrDBFailed if failed, or any SSTable read error.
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

	if db.frozen != nil {
		if node, ok := db.frozen.Get(key); ok {
			if node.Tombstone {
				return "", false, nil
			}
			return node.Value, true, nil
		}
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

// Close stops background flush and compaction loops, wakes any blocked writers,
// waits for in-flight background work outside locks, and closes WAL, SSTables, and dir lock.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		done := db.closedDone
		db.mu.Unlock()
		<-done
		return nil
	}
	db.closed = true
	db.signalStopFlushLocked()
	close(db.stopCompact)
	db.flushCond.Broadcast()
	db.mu.Unlock()

	// Wait outside db.mu and db.compactMu so flusherLoop and compactorLoop cannot deadlock.
	<-db.flushDone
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
	if firstErr == nil && db.wal != nil {
		firstErr = db.wal.Err()
	}
	if db.wal != nil {
		if err := db.wal.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, sst := range db.sstables {
		if err := sst.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	db.sstables = nil
	db.frozen = nil
	if err := db.lock.release(); err != nil && firstErr == nil {
		firstErr = err
	}
	close(db.closedDone)
	return firstErr
}
