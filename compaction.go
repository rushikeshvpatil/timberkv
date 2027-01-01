package timberkv

import (
	"container/heap"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const compactCommitFile = "compact.commit"

type compactOps struct {
	remove         func(string) error
	rename         func(string, string) error
	open           func(string, int) (*SSTable, error)
	syncDir        func(string) error
	writeSST       func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error)
	onFlushBackoff func(time.Duration)
}

func defaultCompactOps() compactOps {
	return compactOps{
		remove:   os.Remove,
		rename:   os.Rename,
		open:     OpenSSTable,
		syncDir:  defaultSyncDir,
		writeSST: WriteSSTableWithDirSync,
	}
}

func (o compactOps) writeSSTable(path string, id int, entries []*Node) (*SSTable, error) {
	fn := o.writeSST
	if fn == nil {
		fn = WriteSSTableWithDirSync
	}
	return fn(path, id, entries, o.syncDir)
}

func (o compactOps) removeFile(path string) error {
	if o.remove != nil {
		return o.remove(path)
	}
	return os.Remove(path)
}

type mergeCursor struct {
	node *Node
	rank int // higher rank = newer SSTable
	it   *SSTableIterator
}

type mergeMinHeap []*mergeCursor

func (h mergeMinHeap) Len() int { return len(h) }

func (h mergeMinHeap) Less(i, j int) bool {
	if h[i].node.Key != h[j].node.Key {
		return h[i].node.Key < h[j].node.Key
	}
	// Newer rank pops first when keys match so the winning value is immediately known.
	return h[i].rank > h[j].rank
}

func (h mergeMinHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *mergeMinHeap) Push(x any)   { *h = append(*h, x.(*mergeCursor)) }
func (h *mergeMinHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// streamMergeSSTables runs a streaming k-way merge across tables (ordered oldest -> newest),
// feeding each winning entry directly into w without buffering output entries in memory.
func streamMergeSSTables(tables []*SSTable, dropTombstones bool, w *SSTableWriter) error {
	h := make(mergeMinHeap, 0, len(tables))
	for rank, tbl := range tables {
		it := tbl.NewIterator()
		node, err := it.Next()
		if errors.Is(err, io.EOF) {
			continue
		}
		if err != nil {
			return err
		}
		h = append(h, &mergeCursor{node: node, rank: rank, it: it})
	}
	heap.Init(&h)

	for h.Len() > 0 {
		// Highest-rank (newest) cursor for this key pops first because Less breaks ties by rank.
		top := heap.Pop(&h).(*mergeCursor)
		winner := top.node
		currentKey := winner.Key

		if nextNode, err := top.it.Next(); err == nil {
			top.node = nextNode
			heap.Push(&h, top)
		} else if !errors.Is(err, io.EOF) {
			return err
		}

		// Drain any older versions of the same key from the other SSTables.
		for h.Len() > 0 && h[0].node.Key == currentKey {
			dup := heap.Pop(&h).(*mergeCursor)
			if nextNode, err := dup.it.Next(); err == nil {
				dup.node = nextNode
				heap.Push(&h, dup)
			} else if !errors.Is(err, io.EOF) {
				return err
			}
		}

		if dropTombstones && winner.Tombstone {
			continue
		}
		if err := w.Add(winner); err != nil {
			return err
		}
	}
	return nil
}

// Compact merges all currently flushed SSTables into a single clean SSTable,
// removing overwritten duplicates and tombstones. Safe to call concurrently with reads/writes.
func (db *DB) Compact() error {
	db.compactMu.Lock()
	defer db.compactMu.Unlock()

	// Snapshot the SSTables under a short read lock so concurrent Put/Get/Flush aren't stalled.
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
	if len(db.sstables) < 2 {
		db.mu.RUnlock()
		return nil
	}
	tables := make([]*SSTable, len(db.sstables))
	copy(tables, db.sstables)
	ops := db.ops
	db.mu.RUnlock()

	totalExpected := 0
	for _, tbl := range tables {
		totalExpected += tbl.entryCount
	}

	targetID := tables[len(tables)-1].id
	targetName := fmt.Sprintf("sst_%06d.sst", targetID)
	targetPath := filepath.Join(db.dir, targetName)
	stageName := targetName + ".compact"
	stagePath := filepath.Join(db.dir, stageName)

	writer, err := NewSSTableWriterWithDirSync(stagePath, totalExpected, ops.syncDir)
	if err != nil {
		return err
	}
	defer writer.Abort()

	// Compacting from tables[0] (oldest) guarantees no older SSTable exists underneath.
	if err := streamMergeSSTables(tables, true, writer); err != nil {
		return err
	}

	if writer.Count() == 0 {
		// Every entry was a dropped tombstone; discard the staged file and write no SSTable.
		writer.Abort()
		targetName = ""
		stageName = ""
		stagePath = ""
	} else {
		if err := writer.Finish(); err != nil {
			return err
		}
		// Validate the staged table opens cleanly before closing or removing old handles.
		probe, err := ops.open(stagePath, targetID)
		if err != nil {
			_ = ops.remove(stagePath)
			return err
		}
		_ = probe.Close()
	}

	oldNames := make([]string, len(tables))
	for i, tbl := range tables {
		oldNames[i] = filepath.Base(tbl.path)
	}

	// Write commit marker atomically before modifying any committed SSTable on disk.
	commitPath := filepath.Join(db.dir, compactCommitFile)
	if err := writeCommitMarkerWithDirSync(commitPath, targetName, stageName, oldNames, ops.syncDir); err != nil {
		if stagePath != "" {
			_ = ops.remove(stagePath)
		}
		return err
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	if db.failedErr != nil {
		return db.failedErr
	}
	if db.closed {
		return ErrDBClosed
	}

	// Windows requires closing old SSTable handles before removing or overwriting them.
	closeSSTables(tables)

	removedAny := false
	for _, name := range oldNames {
		oldPath := filepath.Join(db.dir, name)
		if err := ops.remove(oldPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			if !removedAny {
				if recErr := db.restoreOldTablesLocked(tables, commitPath, stagePath, ops); recErr != nil {
					return db.markFailedLocked(fmt.Errorf("remove failed (%w); rollback failed (%w)", err, recErr))
				}
				return err
			}
			return db.markFailedLocked(err)
		}
		removedAny = true
	}
	if ops.syncDir != nil {
		if err := ops.syncDir(db.dir); err != nil {
			return db.markFailedLocked(err)
		}
	}

	var compacted *SSTable
	if targetName != "" {
		if err := ops.rename(stagePath, targetPath); err != nil {
			return db.markFailedLocked(err)
		}
		if ops.syncDir != nil {
			if err := ops.syncDir(db.dir); err != nil {
				return db.markFailedLocked(err)
			}
		}
		compacted, err = ops.open(targetPath, targetID)
		if err != nil {
			return db.markFailedLocked(err)
		}
	}

	if err := ops.remove(commitPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		if compacted != nil {
			_ = compacted.Close()
		}
		return db.markFailedLocked(err)
	}
	if ops.syncDir != nil {
		if err := ops.syncDir(db.dir); err != nil {
			if compacted != nil {
				_ = compacted.Close()
			}
			return db.markFailedLocked(err)
		}
	}

	// Replace the compacted prefix while preserving any newer SSTables flushed mid-merge.
	remaining := db.sstables[len(tables):]
	if compacted != nil {
		updated := make([]*SSTable, 0, 1+len(remaining))
		updated = append(updated, compacted)
		updated = append(updated, remaining...)
		db.sstables = updated
	} else {
		updated := make([]*SSTable, len(remaining))
		copy(updated, remaining)
		db.sstables = updated
	}
	return nil
}

func (db *DB) restoreOldTablesLocked(tables []*SSTable, commitPath, stagePath string, ops compactOps) error {
	if err := ops.remove(commitPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if stagePath != "" {
		if err := ops.remove(stagePath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	reopened := make([]*SSTable, 0, len(tables))
	for _, tbl := range tables {
		sst, err := ops.open(tbl.path, tbl.id)
		if err != nil {
			closeSSTables(reopened)
			return err
		}
		reopened = append(reopened, sst)
	}
	remaining := db.sstables[len(tables):]
	updated := make([]*SSTable, 0, len(reopened)+len(remaining))
	updated = append(updated, reopened...)
	updated = append(updated, remaining...)
	db.sstables = updated
	return nil
}

func (db *DB) markFailedLocked(err error) error {
	wrapped := fmt.Errorf("%w: %w", ErrDBFailed, err)
	db.failedErr = wrapped
	closeSSTables(db.sstables)
	db.sstables = nil
	db.signalStopFlushLocked()
	if db.flushCond != nil {
		db.flushCond.Broadcast()
	}
	return wrapped
}

func writeCommitMarker(commitPath, targetName, stageName string, oldNames []string) error {
	return writeCommitMarkerWithDirSync(commitPath, targetName, stageName, oldNames, defaultSyncDir)
}

func writeCommitMarkerWithDirSync(commitPath, targetName, stageName string, oldNames []string, syncDir func(string) error) error {
	var b strings.Builder
	b.WriteString(targetName)
	b.WriteByte('\n')
	b.WriteString(stageName)
	b.WriteByte('\n')
	for _, name := range oldNames {
		b.WriteString(name)
		b.WriteByte('\n')
	}

	tmp := commitPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(b.String()); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, commitPath); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if syncDir != nil {
		if err := syncDir(filepath.Dir(commitPath)); err != nil {
			_ = os.Remove(commitPath)
			return err
		}
	}
	return nil
}

// recoverCompaction completes an interrupted committed compaction on startup so old
// SSTables cannot resurrect deleted keys after a crash.
func recoverCompaction(dir string) error {
	return recoverCompactionWithOps(dir, defaultCompactOps())
}

func recoverCompactionWithOps(dir string, ops compactOps) error {
	commitPath := filepath.Join(dir, compactCommitFile)
	raw, err := os.ReadFile(commitPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}

	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) < 2 {
		return fmt.Errorf("compaction: corrupt commit marker %s", commitPath)
	}
	targetName := lines[0]
	stageName := lines[1]
	oldNames := lines[2:]

	removeOld := func() error {
		removedAny := false
		for _, oldName := range oldNames {
			if oldName == "" {
				continue
			}
			if err := ops.remove(filepath.Join(dir, oldName)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			removedAny = true
		}
		if removedAny && ops.syncDir != nil {
			return ops.syncDir(dir)
		}
		return nil
	}

	if targetName == "" {
		// All merged entries were tombstones: finish deleting the old SSTables.
		if err := removeOld(); err != nil {
			return err
		}
		if err := ops.remove(commitPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if ops.syncDir != nil {
			return ops.syncDir(dir)
		}
		return nil
	}

	stagePath := filepath.Join(dir, stageName)
	targetPath := filepath.Join(dir, targetName)
	// Only remove old files if the staged file hasn't already been promoted to targetName.
	if _, err := os.Stat(stagePath); err == nil {
		if err := removeOld(); err != nil {
			return err
		}
		if err := ops.rename(stagePath, targetPath); err != nil {
			return err
		}
		if ops.syncDir != nil {
			if err := ops.syncDir(dir); err != nil {
				return err
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := ops.remove(commitPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if ops.syncDir != nil {
		return ops.syncDir(dir)
	}
	return nil
}

func (db *DB) compactorLoop() {
	defer close(db.compactDone)
	for {
		select {
		case <-db.stopCompact:
			return
		case <-db.compactCh:
			select {
			case <-db.stopCompact:
				return
			default:
			}
			if err := db.Compact(); err != nil && !errors.Is(err, ErrDBClosed) {
				db.mu.Lock()
				if db.bgErr == nil {
					db.bgErr = err
				}
				db.mu.Unlock()
			}
		}
	}
}
