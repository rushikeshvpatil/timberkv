package timberkv

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestDirSyncCallSitesVerifyAllTransitions(t *testing.T) {
	dir := t.TempDir()

	// 1. Fresh WAL creation must syncDir; reopening existing WAL must not.
	walSyncs := 0
	walPath := filepath.Join(dir, "wal.log")
	w, err := OpenWALWithDirSync(walPath, true, func(d string) error {
		if d != dir {
			t.Fatalf("unexpected sync dir %q, want %q", d, dir)
		}
		walSyncs++
		return nil
	})
	if err != nil {
		t.Fatalf("OpenWALWithDirSync create failed: %v", err)
	}
	_ = w.Close()
	if walSyncs != 1 {
		t.Fatalf("expected 1 dir sync on WAL creation, got %d", walSyncs)
	}

	w2, err := OpenWALWithDirSync(walPath, true, func(string) error {
		walSyncs++
		return nil
	})
	if err != nil {
		t.Fatalf("OpenWALWithDirSync reopen failed: %v", err)
	}
	_ = w2.Close()
	if walSyncs != 1 {
		t.Fatalf("expected no extra dir sync when reopening existing WAL, got %d", walSyncs)
	}

	// 2. Flush and Compact must syncDir on SSTable rename, commit marker, and old table removal.
	dbDir := t.TempDir()
	db, err := OpenDBWithOptions(dbDir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	dbSyncs := 0
	db.mu.Lock()
	db.ops.syncDir = func(d string) error {
		if d != dbDir {
			t.Fatalf("unexpected sync dir %q, want %q", d, dbDir)
		}
		dbSyncs++
		return nil
	}
	db.mu.Unlock()

	_ = db.Put("a", "1")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	// Each Flush cycle performs 3 dir syncs: new WAL creation, SSTable rename, old WAL unlink.
	if dbSyncs != 3 {
		t.Fatalf("expected 3 dir syncs after Flush (new WAL, SSTable rename, old WAL unlink), got %d", dbSyncs)
	}

	_ = db.Put("b", "2")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if dbSyncs != 6 {
		t.Fatalf("expected 6 dir syncs after second Flush, got %d", dbSyncs)
	}

	beforeCompact := dbSyncs
	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	// Expect at least 4 syncs during compaction: .compact rename, commit marker rename,
	// old tables removal, and final SSTable rename.
	if dbSyncs-beforeCompact < 4 {
		t.Fatalf("expected >= 4 dir syncs during compaction, got %d", dbSyncs-beforeCompact)
	}
}

func TestDirSyncFailureOnWALCreate(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	errSync := errors.New("injected wal dir sync error")

	w, err := OpenWALWithDirSync(walPath, true, func(string) error {
		return errSync
	})
	if !errors.Is(err, errSync) {
		if w != nil {
			_ = w.Close()
		}
		t.Fatalf("expected injected error on WAL creation dir sync, got %v", err)
	}

	// Ensure handle was closed and retrying with healthy syncDir succeeds.
	w2, err := OpenWALWithDirSync(walPath, true, defaultSyncDir)
	if err != nil {
		t.Fatalf("retry OpenWALWithDirSync failed: %v", err)
	}
	_ = w2.Close()

	// Also verify OpenDB releases dirLock if WAL-creation dir sync fails.
	dbDir := t.TempDir()
	ops := defaultCompactOps()
	ops.syncDir = func(string) error { return errSync }
	if db, err := openDBWithOps(dbDir, Options{}, ops); !errors.Is(err, errSync) {
		if db != nil {
			_ = db.Close()
		}
		t.Fatalf("expected openDBWithOps to return WAL sync error, got %v", err)
	}
	db2, err := OpenDB(dbDir)
	if err != nil {
		t.Fatalf("OpenDB after failed WAL dir sync failed (lock leaked?): %v", err)
	}
	_ = db2.Close()
}

func TestDirSyncFailurePreservesDataAndWALOnFlush(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatal(err)
	}

	if err := db.Put("k1", "v1"); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("dead", "stale"); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("k1", "v1_new"); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("k2", "v2"); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete("dead"); err != nil {
		t.Fatal(err)
	}

	errSync := errors.New("injected flush dir sync error")
	db.mu.Lock()
	db.ops.syncDir = func(string) error {
		return errSync
	}
	db.mu.Unlock()

	if err := db.Flush(); !errors.Is(err, errSync) {
		_ = db.Close()
		t.Fatalf("expected injected dir sync error from Flush, got %v", err)
	}

	// Data must remain readable in active MemTable and WAL records must NOT be discarded.
	for k, want := range map[string]string{"k1": "v1_new", "k2": "v2"} {
		if got, ok, err := db.Get(k); err != nil || !ok || got != want {
			_ = db.Close()
			t.Fatalf("after failed Flush %s: got (%q, %v, %v), want (%q, true, nil)", k, got, ok, err, want)
		}
	}
	if v, ok, err := db.Get("dead"); err != nil || ok {
		_ = db.Close()
		t.Fatalf("after failed Flush dead key resurrected: (%q, %v, %v)", v, ok, err)
	}

	walFiles, _, err := listWALFiles(dir)
	if err != nil || len(walFiles) == 0 {
		_ = db.Close()
		t.Fatalf("expected active WAL preserved after failed Flush dir sync, files=%v err=%v", walFiles, err)
	}
	walInfo, err := os.Stat(walFiles[len(walFiles)-1].path)
	if err != nil || walInfo.Size() == 0 {
		_ = db.Close()
		t.Fatalf("expected non-empty WAL preserved after failed Flush dir sync, info=%v err=%v", walInfo, err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen and verify WAL replays every acknowledged write & delete.
	db2, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer db2.Close()

	for k, want := range map[string]string{"k1": "v1_new", "k2": "v2"} {
		if got, ok, err := db2.Get(k); err != nil || !ok || got != want {
			t.Fatalf("after reopen %s: got (%q, %v, %v), want (%q, true, nil)", k, got, ok, err, want)
		}
	}
	if v, ok, err := db2.Get("dead"); err != nil || ok {
		t.Fatalf("after reopen dead key resurrected: (%q, %v, %v)", v, ok, err)
	}
}

func TestDirSyncFailuresDuringCompactionAndRecovery(t *testing.T) {
	errSync := errors.New("injected compaction dir sync failure")

	setupTwoTables := func(t *testing.T) (string, *DB) {
		t.Helper()
		dir := t.TempDir()
		db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		_ = db.Put("k1", "old")
		_ = db.Put("dead", "stale")
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		_ = db.Put("k1", "new")
		_ = db.Delete("dead")
		_ = db.Put("k2", "v2")
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := db.Put("in_mem", "mem_val"); err != nil {
			t.Fatal(err)
		}
		return dir, db
	}

	verifyReopened := func(t *testing.T, dir string) {
		t.Helper()
		db2, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatalf("reopen failed: %v", err)
		}
		defer db2.Close()

		for k, want := range map[string]string{"k1": "new", "k2": "v2", "in_mem": "mem_val"} {
			if got, ok, err := db2.Get(k); err != nil || !ok || got != want {
				t.Fatalf("reopened %s: got (%q, %v, %v), want (%q, true, nil)", k, got, ok, err, want)
			}
		}
		if v, ok, err := db2.Get("dead"); err != nil || ok {
			t.Fatalf("reopened dead key resurrected: (%q, %v, %v)", v, ok, err)
		}
	}

	t.Run("dir sync failure on commit marker rename keeps old handles usable", func(t *testing.T) {
		dir, db := setupTwoTables(t)
		calls := 0
		db.mu.Lock()
		db.ops.syncDir = func(string) error {
			calls++
			if calls == 2 { // 1: staged .compact rename, 2: compact.commit rename
				return errSync
			}
			return nil
		}
		db.mu.Unlock()

		if err := db.Compact(); !errors.Is(err, errSync) {
			_ = db.Close()
			t.Fatalf("expected errSync, got %v", err)
		}
		if v, ok, err := db.Get("k1"); err != nil || !ok || v != "new" {
			_ = db.Close()
			t.Fatalf("old handles should remain usable: (%q, %v, %v)", v, ok, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		verifyReopened(t, dir)
	})

	t.Run("dir sync failure after removing old tables marks DB failed and recovers on reopen", func(t *testing.T) {
		dir, db := setupTwoTables(t)
		calls := 0
		db.mu.Lock()
		db.ops.syncDir = func(string) error {
			calls++
			if calls == 3 { // 3: after removing old SSTables
				return errSync
			}
			return nil
		}
		db.mu.Unlock()

		if err := db.Compact(); !errors.Is(err, errSync) {
			t.Fatalf("expected errSync, got %v", err)
		}
		if _, _, err := db.Get("k1"); !errors.Is(err, ErrDBFailed) {
			t.Fatalf("expected ErrDBFailed after post-remove sync failure, got %v", err)
		}
		if err := db.Close(); !errors.Is(err, ErrDBFailed) {
			t.Fatalf("expected Close to return ErrDBFailed, got %v", err)
		}
		verifyReopened(t, dir)
	})

	t.Run("dir sync failure after renaming new SSTable marks DB failed and recovers on reopen", func(t *testing.T) {
		dir, db := setupTwoTables(t)
		calls := 0
		db.mu.Lock()
		db.ops.syncDir = func(string) error {
			calls++
			if calls == 4 { // 4: after renaming .compact -> .sst
				return errSync
			}
			return nil
		}
		db.mu.Unlock()

		if err := db.Compact(); !errors.Is(err, errSync) {
			t.Fatalf("expected errSync, got %v", err)
		}
		if _, _, err := db.Get("k1"); !errors.Is(err, ErrDBFailed) {
			t.Fatalf("expected ErrDBFailed after post-rename sync failure, got %v", err)
		}
		if err := db.Close(); !errors.Is(err, ErrDBFailed) {
			t.Fatalf("expected Close to return ErrDBFailed, got %v", err)
		}
		verifyReopened(t, dir)
	})

	t.Run("recoverCompaction surfaces dir sync error and succeeds on retry", func(t *testing.T) {
		dir := t.TempDir()
		s1, err := WriteSSTable(filepath.Join(dir, "sst_000001.sst"), 1, []*Node{{Key: "dead", Value: "old"}, {Key: "keep", Value: "1"}})
		if err != nil {
			t.Fatal(err)
		}
		_ = s1.Close()
		s2, err := WriteSSTable(filepath.Join(dir, "sst_000002.sst"), 2, []*Node{{Key: "dead", Tombstone: true}, {Key: "keep", Value: "2"}})
		if err != nil {
			t.Fatal(err)
		}
		_ = s2.Close()
		staged, err := WriteSSTable(filepath.Join(dir, "sst_000002.sst.compact"), 2, []*Node{{Key: "keep", Value: "2"}})
		if err != nil {
			t.Fatal(err)
		}
		_ = staged.Close()

		commitPath := filepath.Join(dir, compactCommitFile)
		if err := writeCommitMarker(commitPath, "sst_000002.sst", "sst_000002.sst.compact", []string{"sst_000001.sst", "sst_000002.sst"}); err != nil {
			t.Fatal(err)
		}

		ops := compactOps{
			remove:  os.Remove,
			rename:  os.Rename,
			open:    OpenSSTable,
			syncDir: func(string) error { return errSync },
		}
		if err := recoverCompactionWithOps(dir, ops); !errors.Is(err, errSync) {
			t.Fatalf("expected recoverCompactionWithOps to surface dir sync error, got %v", err)
		}
		if _, err := os.Stat(commitPath); err != nil {
			t.Fatalf("expected compact.commit preserved after failed recovery sync: %v", err)
		}

		db2, err := OpenDB(dir)
		if err != nil {
			t.Fatalf("retry OpenDB failed: %v", err)
		}
		defer db2.Close()
		if v, ok, err := db2.Get("keep"); err != nil || !ok || v != "2" {
			t.Fatalf("keep mismatch: (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db2.Get("dead"); err != nil || ok {
			t.Fatalf("dead resurrected: (%q, %v, %v)", v, ok, err)
		}
	})
}
