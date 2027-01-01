package timberkv

import (
	"container/heap"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const compactCommitFile = "compact.commit"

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
	if db.closed || len(db.sstables) < 2 {
		db.mu.RUnlock()
		return nil
	}
	tables := make([]*SSTable, len(db.sstables))
	copy(tables, db.sstables)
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

	writer, err := NewSSTableWriter(stagePath, totalExpected)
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
	} else if err := writer.Finish(); err != nil {
		return err
	}

	oldNames := make([]string, len(tables))
	for i, tbl := range tables {
		oldNames[i] = filepath.Base(tbl.path)
	}

	// Write commit marker atomically before modifying any committed SSTable on disk.
	commitPath := filepath.Join(db.dir, compactCommitFile)
	if err := writeCommitMarker(commitPath, targetName, stageName, oldNames); err != nil {
		if stagePath != "" {
			_ = os.Remove(stagePath)
		}
		return err
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrDBClosed
	}

	// Close old SSTable file handles first so Windows permits deleting them.
	closeSSTables(tables)
	for _, name := range oldNames {
		if err := os.Remove(filepath.Join(db.dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}

	var compacted *SSTable
	if targetName != "" {
		if err := os.Rename(stagePath, targetPath); err != nil {
			return err
		}
		compacted, err = OpenSSTable(targetPath, targetID)
		if err != nil {
			return err
		}
	}

	_ = os.Remove(commitPath)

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

func writeCommitMarker(commitPath, targetName, stageName string, oldNames []string) error {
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
	return os.Rename(tmp, commitPath)
}

// recoverCompaction completes an interrupted committed compaction on startup so old
// SSTables cannot resurrect deleted keys after a crash.
func recoverCompaction(dir string) error {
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
		return os.Remove(commitPath)
	}
	targetName := lines[0]
	stageName := lines[1]
	oldNames := lines[2:]

	if targetName == "" {
		// All merged entries were tombstones: finish deleting the old SSTables.
		for _, oldName := range oldNames {
			if oldName != "" {
				_ = os.Remove(filepath.Join(dir, oldName))
			}
		}
		return os.Remove(commitPath)
	}

	stagePath := filepath.Join(dir, stageName)
	targetPath := filepath.Join(dir, targetName)
	// Only remove old files if the staged file hasn't already been promoted to targetName.
	if _, err := os.Stat(stagePath); err == nil {
		for _, oldName := range oldNames {
			if oldName != "" {
				_ = os.Remove(filepath.Join(dir, oldName))
			}
		}
		if err := os.Rename(stagePath, targetPath); err != nil {
			return err
		}
	}
	return os.Remove(commitPath)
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
			_ = db.Compact()
		}
	}
}
