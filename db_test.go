package timberkv

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestDBCRUD(t *testing.T) {
	db, err := OpenDB(t.TempDir())
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer db.Close()

	// Missing key lookup
	if val, ok, err := db.Get("nope"); err != nil || ok || val != "" {
		t.Fatalf("expected missing key, got (%q, %v, %v)", val, ok, err)
	}

	// Put + Get
	if err := db.Put("name", "timberkv"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if val, ok, err := db.Get("name"); err != nil || !ok || val != "timberkv" {
		t.Fatalf("Get name: got (%q, %v, %v), want (\"timberkv\", true, nil)", val, ok, err)
	}

	// Overwrite
	if err := db.Put("name", "v2"); err != nil {
		t.Fatalf("overwrite Put failed: %v", err)
	}
	if val, ok, err := db.Get("name"); err != nil || !ok || val != "v2" {
		t.Fatalf("Get name after overwrite: got (%q, %v, %v), want (\"v2\", true, nil)", val, ok, err)
	}

	// Empty string value (must be distinct from missing/deleted)
	if err := db.Put("empty_val", ""); err != nil {
		t.Fatalf("Put empty value failed: %v", err)
	}
	if val, ok, err := db.Get("empty_val"); err != nil || !ok || val != "" {
		t.Fatalf("Get empty_val: got (%q, %v, %v), want (\"\", true, nil)", val, ok, err)
	}

	// Delete + verify hidden from Get
	if err := db.Delete("name"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if val, ok, err := db.Get("name"); err != nil || ok || val != "" {
		t.Fatalf("Get deleted key: got (%q, %v, %v), want (\"\", false, nil)", val, ok, err)
	}

	// Reinsert deleted key
	if err := db.Put("name", "reborn"); err != nil {
		t.Fatalf("reinsert Put failed: %v", err)
	}
	if val, ok, err := db.Get("name"); err != nil || !ok || val != "reborn" {
		t.Fatalf("Get reborn key: got (%q, %v, %v), want (\"reborn\", true, nil)", val, ok, err)
	}
}

func TestDBCrashRecoveryReopen(t *testing.T) {
	dir := t.TempDir()

	db, err := OpenDB(dir)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}

	const total = 500
	for i := 0; i < total; i++ {
		if err := db.Put(fmt.Sprintf("k_%04d", i), fmt.Sprintf("v_%04d", i)); err != nil {
			t.Fatalf("Put %d failed: %v", i, err)
		}
	}
	for i := 0; i < total; i += 3 {
		if err := db.Put(fmt.Sprintf("k_%04d", i), fmt.Sprintf("updated_%04d", i)); err != nil {
			t.Fatalf("overwrite %d failed: %v", i, err)
		}
	}
	for i := 0; i < total; i += 5 {
		if err := db.Delete(fmt.Sprintf("k_%04d", i)); err != nil {
			t.Fatalf("Delete %d failed: %v", i, err)
		}
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen DB on same folder and verify full state recovered from WAL
	reopened, err := OpenDB(dir)
	if err != nil {
		t.Fatalf("reopen OpenDB failed: %v", err)
	}
	defer reopened.Close()

	for i := 0; i < total; i++ {
		key := fmt.Sprintf("k_%04d", i)
		val, ok, err := reopened.Get(key)
		if err != nil {
			t.Fatalf("key %s Get error: %v", key, err)
		}
		if i%5 == 0 {
			if ok {
				t.Fatalf("key %s should stay deleted after reopen, got %q", key, val)
			}
			continue
		}
		want := fmt.Sprintf("v_%04d", i)
		if i%3 == 0 {
			want = fmt.Sprintf("updated_%04d", i)
		}
		if !ok || val != want {
			t.Fatalf("key %s after reopen: got (%q, %v), want (%q, true)", key, val, ok, want)
		}
	}
}

func TestDBRecoveryAfterTornWAL(t *testing.T) {
	dir := t.TempDir()

	db, err := OpenDB(dir)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	if err := db.Put("alpha", "1"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if err := db.Put("beta", "2"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	_ = db.Close()

	// Append torn partial bytes to active WAL segment to simulate crash mid-write
	walFiles, _, err := listWALFiles(dir)
	if err != nil || len(walFiles) == 0 {
		t.Fatalf("listWALFiles failed: files=%v err=%v", walFiles, err)
	}
	walPath := walFiles[len(walFiles)-1].path
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open wal failed: %v", err)
	}
	if _, err := f.Write([]byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02}); err != nil {
		t.Fatalf("write torn tail failed: %v", err)
	}
	_ = f.Close()

	db2, err := OpenDB(dir)
	if err != nil {
		t.Fatalf("reopen after torn WAL failed: %v", err)
	}
	defer db2.Close()

	if val, ok, err := db2.Get("alpha"); err != nil || !ok || val != "1" {
		t.Fatalf("alpha mismatch: (%q, %v, %v)", val, ok, err)
	}
	if val, ok, err := db2.Get("beta"); err != nil || !ok || val != "2" {
		t.Fatalf("beta mismatch: (%q, %v, %v)", val, ok, err)
	}

	// Subsequent writes must still persist cleanly after tail truncation
	if err := db2.Put("gamma", "3"); err != nil {
		t.Fatalf("Put after torn recovery failed: %v", err)
	}
	if val, ok, err := db2.Get("gamma"); err != nil || !ok || val != "3" {
		t.Fatalf("gamma mismatch: (%q, %v, %v)", val, ok, err)
	}
}

func TestDBClosedBehavior(t *testing.T) {
	db, err := OpenDB(t.TempDir())
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	if err := db.Put("k", "v"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close should be safe/idempotent, got: %v", err)
	}

	if err := db.Put("k2", "v2"); !errors.Is(err, ErrDBClosed) {
		t.Fatalf("Put after Close: got %v, want ErrDBClosed", err)
	}
	if err := db.Delete("k"); !errors.Is(err, ErrDBClosed) {
		t.Fatalf("Delete after Close: got %v, want ErrDBClosed", err)
	}
	if val, ok, err := db.Get("k"); !errors.Is(err, ErrDBClosed) || ok || val != "" {
		t.Fatalf("Get after Close: got (%q, %v, %v), want (\"\", false, ErrDBClosed)", val, ok, err)
	}
}

func TestDBConcurrentReadWrite(t *testing.T) {
	db, err := OpenDB(t.TempDir())
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer db.Close()

	const writers = 4
	const readers = 4
	const opsPerWriter = 40

	var wg sync.WaitGroup
	errCh := make(chan error, writers*opsPerWriter)

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWriter; i++ {
				key := fmt.Sprintf("w%d_k%d", id, i)
				if err := db.Put(key, fmt.Sprintf("val_%d_%d", id, i)); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWriter; i++ {
				if _, _, err := db.Get(fmt.Sprintf("w%d_k%d", id%writers, i)); err != nil {
					errCh <- err
					return
				}
			}
		}(r)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent Put/Get error: %v", err)
	}

	for w := 0; w < writers; w++ {
		for i := 0; i < opsPerWriter; i++ {
			key := fmt.Sprintf("w%d_k%d", w, i)
			want := fmt.Sprintf("val_%d_%d", w, i)
			if got, ok, err := db.Get(key); err != nil || !ok || got != want {
				t.Fatalf("key %s: got (%q, %v, %v), want (%q, true, nil)", key, got, ok, err, want)
			}
		}
	}
}

func sstableCount(db *DB) int {
	db.mu.RLock()
	defer db.mu.RUnlock()
	return len(db.sstables)
}

func TestDBFlushAndMultiSSTableReads(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 256, CompactionThreshold: -1})
	if err != nil {
		t.Fatalf("OpenDBWithOptions failed: %v", err)
	}

	const total = 200
	for i := 0; i < total; i++ {
		if err := db.Put(fmt.Sprintf("k_%04d", i), fmt.Sprintf("v1_%04d", i)); err != nil {
			t.Fatalf("Put %d failed: %v", i, err)
		}
	}
	if sstableCount(db) < 5 {
		t.Fatalf("expected multiple SSTables to be flushed, got %d", sstableCount(db))
	}

	// Overwrite subset and leave latest mutations inside active MemTable + WAL
	for i := 0; i < total; i += 4 {
		if err := db.Put(fmt.Sprintf("k_%04d", i), fmt.Sprintf("v2_%04d", i)); err != nil {
			t.Fatalf("overwrite %d failed: %v", i, err)
		}
	}
	for i := 0; i < total; i += 10 {
		if err := db.Delete(fmt.Sprintf("k_%04d", i)); err != nil {
			t.Fatalf("Delete %d failed: %v", i, err)
		}
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen DB and verify SSTables + WAL combine seamlessly
	db2, err := OpenDBWithOptions(dir, Options{MemtableLimit: 256})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer db2.Close()

	for i := 0; i < total; i++ {
		k := fmt.Sprintf("k_%04d", i)
		got, ok, err := db2.Get(k)
		if err != nil {
			t.Fatalf("key %s Get error: %v", k, err)
		}
		if i%10 == 0 {
			if ok {
				t.Fatalf("key %s should be deleted, got %q", k, got)
			}
			continue
		}
		want := fmt.Sprintf("v1_%04d", i)
		if i%4 == 0 {
			want = fmt.Sprintf("v2_%04d", i)
		}
		if !ok || got != want {
			t.Fatalf("key %s: got (%q, %v), want (%q, true)", k, got, ok, want)
		}
	}
}

func TestDBTombstoneShadowsOlderSSTables(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDB(dir)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}

	if err := db.Put("target", "v1"); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("target", "v2"); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete("target"); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	if sstableCount(db) != 3 {
		t.Fatalf("expected 3 SSTables, got %d", sstableCount(db))
	}
	if val, ok, err := db.Get("target"); err != nil || ok {
		t.Fatalf("expected tombstone in newest SSTable to hide older values, got (%q, %v, %v)", val, ok, err)
	}
	_ = db.Close()

	// Reopen and verify delete persists, then re-insert in MemTable
	db2, err := OpenDB(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	if val, ok, err := db2.Get("target"); err != nil || ok {
		t.Fatalf("expected target deleted after reopen, got (%q, %v, %v)", val, ok, err)
	}
	if err := db2.Put("target", "v3"); err != nil {
		t.Fatal(err)
	}
	if val, ok, err := db2.Get("target"); err != nil || !ok || val != "v3" {
		t.Fatalf("expected target=v3 after reinsert, got (%q, %v, %v)", val, ok, err)
	}
}

func TestDBTempFileCleanupOnOpen(t *testing.T) {
	dir := t.TempDir()
	tmpLeftover := filepath.Join(dir, "sst_000099.sst.tmp")
	if err := os.WriteFile(tmpLeftover, []byte("incomplete flush"), 0644); err != nil {
		t.Fatal(err)
	}

	db, err := OpenDB(dir)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer db.Close()

	if _, err := os.Stat(tmpLeftover); !os.IsNotExist(err) {
		t.Fatalf("expected leftover .sst.tmp to be removed on open")
	}
	db.mu.RLock()
	nextID := db.nextSSTID
	db.mu.RUnlock()
	if nextID != 1 {
		t.Fatalf("expected nextSSTID=1 after ignoring .tmp file, got %d", nextID)
	}
}

func TestDBRandomizedOracleWithFlushes(t *testing.T) {
	dir := t.TempDir()
	opts := Options{MemtableLimit: 256}

	db, err := OpenDBWithOptions(dir, opts)
	if err != nil {
		t.Fatalf("OpenDBWithOptions failed: %v", err)
	}

	oracle := make(map[string]string)
	rng := rand.New(rand.NewPCG(2026, 77))

	const ops = 1200
	const keySpace = 120

	for step := 0; step < ops; step++ {
		key := fmt.Sprintf("key_%03d", rng.IntN(keySpace))
		switch op := rng.IntN(100); {
		case op < 55:
			val := fmt.Sprintf("val_%d_%d", step, rng.IntN(10000))
			if err := db.Put(key, val); err != nil {
				t.Fatalf("step %d Put failed: %v", step, err)
			}
			oracle[key] = val
		case op < 75:
			if err := db.Delete(key); err != nil {
				t.Fatalf("step %d Delete failed: %v", step, err)
			}
			delete(oracle, key)
		default:
			got, ok, err := db.Get(key)
			if err != nil {
				t.Fatalf("step %d Get(%s) failed: %v", step, key, err)
			}
			want, exists := oracle[key]
			if ok != exists || got != want {
				t.Fatalf("step %d Get(%s): got (%q, %v), want (%q, %v)", step, key, got, ok, want, exists)
			}
		}

		// Periodically restart DB to test mixed SSTable + WAL recovery
		if step > 0 && step%300 == 0 {
			if err := db.Close(); err != nil {
				t.Fatalf("step %d Close failed: %v", step, err)
			}
			db, err = OpenDBWithOptions(dir, opts)
			if err != nil {
				t.Fatalf("step %d Reopen failed: %v", step, err)
			}
		}
	}

	if sstableCount(db) == 0 {
		t.Fatalf("expected flushes during oracle test, got 0 SSTables")
	}

	// Verify every key in keySpace matches oracle
	for i := 0; i < keySpace; i++ {
		key := fmt.Sprintf("key_%03d", i)
		got, ok, err := db.Get(key)
		if err != nil {
			t.Fatalf("final check %s Get failed: %v", key, err)
		}
		want, exists := oracle[key]
		if ok != exists || got != want {
			t.Fatalf("final check %s: got (%q, %v), want (%q, %v)", key, got, ok, want, exists)
		}
	}
	_ = db.Close()
}

func TestDBConcurrentReadsAndFlushes(t *testing.T) {
	db, err := OpenDBWithOptions(t.TempDir(), Options{MemtableLimit: 128})
	if err != nil {
		t.Fatalf("OpenDBWithOptions failed: %v", err)
	}
	defer db.Close()

	const writers = 3
	const readers = 4
	const opsPerWriter = 30

	var wg sync.WaitGroup
	errCh := make(chan error, writers*opsPerWriter)

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWriter; i++ {
				k := fmt.Sprintf("cw_%d_%02d", id, i)
				v := fmt.Sprintf("val_%d_%02d", id, i)
				if err := db.Put(k, v); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWriter*2; i++ {
				if _, _, err := db.Get(fmt.Sprintf("cw_%d_%02d", id%writers, i%opsPerWriter)); err != nil {
					errCh <- err
					return
				}
			}
		}(r)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent write/flush/read error: %v", err)
	}
	if sstableCount(db) == 0 {
		t.Fatalf("expected concurrent writes to trigger SSTable flushes")
	}

	for w := 0; w < writers; w++ {
		for i := 0; i < opsPerWriter; i++ {
			k := fmt.Sprintf("cw_%d_%02d", w, i)
			want := fmt.Sprintf("val_%d_%02d", w, i)
			if got, ok, err := db.Get(k); err != nil || !ok || got != want {
				t.Fatalf("key %s: got (%q, %v, %v), want (%q, true, nil)", k, got, ok, err, want)
			}
		}
	}
}

func TestDBDisableSyncPersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{DisableSync: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put("fast", "val"); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, err := OpenDB(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	if v, ok, err := db2.Get("fast"); err != nil || !ok || v != "val" {
		t.Fatalf("expected fast=val after reopen, got (%q, %v, %v)", v, ok, err)
	}
}

func TestDBDirectoryLockPreventsDoubleOpenAndReleasesOnClose(t *testing.T) {
	dir := t.TempDir()

	db1, err := OpenDB(dir)
	if err != nil {
		t.Fatalf("first OpenDB failed: %v", err)
	}
	if err := db1.Put("k", "v"); err != nil {
		_ = db1.Close()
		t.Fatalf("Put failed: %v", err)
	}

	// Second open on the same directory must fail while db1 is active.
	db2, err := OpenDB(dir)
	if !errors.Is(err, ErrDirLocked) {
		if db2 != nil {
			_ = db2.Close()
		}
		_ = db1.Close()
		t.Fatalf("expected ErrDirLocked on second OpenDB, got db=%v, err=%v", db2, err)
	}
	if db2 != nil {
		_ = db2.Close()
		t.Fatalf("expected nil DB on locked open")
	}

	if err := db1.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen after Close must succeed and retain data.
	db3, err := OpenDB(dir)
	if err != nil {
		t.Fatalf("OpenDB after Close failed: %v", err)
	}
	defer db3.Close()

	if v, ok, err := db3.Get("k"); err != nil || !ok || v != "v" {
		t.Fatalf("Get(k) after reopen: got (%q, %v, %v), want (\"v\", true, nil)", v, ok, err)
	}
}

func TestDBDirectoryLockReleasedOnFailedOpen(t *testing.T) {
	t.Run("releases lock when recoverCompaction fails", func(t *testing.T) {
		dir := t.TempDir()
		commitPath := filepath.Join(dir, compactCommitFile)
		// Single-line compact.commit triggers corrupt commit marker error.
		if err := os.WriteFile(commitPath, []byte("corrupt_only_one_line"), 0644); err != nil {
			t.Fatal(err)
		}

		if db, err := OpenDB(dir); err == nil {
			_ = db.Close()
			t.Fatalf("expected OpenDB to fail on corrupt compact.commit")
		}

		// Fix the bad file and verify directory lock was released.
		if err := os.Remove(commitPath); err != nil {
			t.Fatal(err)
		}
		db, err := OpenDB(dir)
		if err != nil {
			t.Fatalf("expected OpenDB to succeed after failed open released lock, got: %v", err)
		}
		_ = db.Close()
	})

	t.Run("releases lock when loadSSTables fails", func(t *testing.T) {
		dir := t.TempDir()
		badSST := filepath.Join(dir, "sst_000001.sst")
		if err := os.WriteFile(badSST, []byte("bad_sst"), 0644); err != nil {
			t.Fatal(err)
		}

		if db, err := OpenDB(dir); !errors.Is(err, ErrCorruptSSTable) {
			if db != nil {
				_ = db.Close()
			}
			t.Fatalf("expected ErrCorruptSSTable, got: %v", err)
		}

		if err := os.Remove(badSST); err != nil {
			t.Fatal(err)
		}
		db, err := OpenDB(dir)
		if err != nil {
			t.Fatalf("expected OpenDB to succeed after failed loadSSTables released lock, got: %v", err)
		}
		_ = db.Close()
	})

	t.Run("releases lock when WAL replay fails", func(t *testing.T) {
		dir := t.TempDir()
		db, err := OpenDB(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Put("k", "secret"); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		_ = db.Close()

		// Corrupt WAL payload to trigger ErrCorruptWAL during Replay.
		walFiles, _, err := listWALFiles(dir)
		if err != nil || len(walFiles) == 0 {
			t.Fatalf("listWALFiles failed: files=%v err=%v", walFiles, err)
		}
		walPath := walFiles[len(walFiles)-1].path
		raw, err := os.ReadFile(walPath)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 0xFF
		if err := os.WriteFile(walPath, raw, 0644); err != nil {
			t.Fatal(err)
		}

		if db2, err := OpenDB(dir); !errors.Is(err, ErrCorruptWAL) {
			if db2 != nil {
				_ = db2.Close()
			}
			t.Fatalf("expected ErrCorruptWAL, got: %v", err)
		}

		if err := os.Remove(walPath); err != nil {
			t.Fatal(err)
		}
		db3, err := OpenDB(dir)
		if err != nil {
			t.Fatalf("expected OpenDB to succeed after failed wal.Replay released lock, got: %v", err)
		}
		_ = db3.Close()
	})
}

func TestDBFlushFailureSurfacedAndMemtableBounded(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 128, CompactionThreshold: -1, DisableSync: true})
	if err != nil {
		t.Fatal(err)
	}

	errFlush := errors.New("injected flush sync failure")
	db.mu.Lock()
	db.ops.syncDir = func(string) error { return errFlush }
	db.mu.Unlock()

	// Write entries until the triggering Put pushes memtable >= 128 bytes and fails to flush.
	accepted := make(map[string]string)
	for i := 0; i < 20; i++ {
		k := fmt.Sprintf("acc_%03d", i)
		v := fmt.Sprintf("value_%03d_padding", i)
		if err := db.Put(k, v); err != nil {
			_ = db.Close()
			t.Fatalf("Put(%s) should succeed when WAL+MemTable accepted it even if auto-flush failed: %v", k, err)
		}
		accepted[k] = v
		if db.BackgroundError() != nil {
			break
		}
	}

	if err := db.BackgroundError(); !errors.Is(err, errFlush) {
		_ = db.Close()
		t.Fatalf("expected BackgroundError=%v after auto-flush failure, got %v", errFlush, err)
	}

	db.mu.RLock()
	boundedSize := db.memtable.Size()
	db.mu.RUnlock()

	// While flushes keep failing, subsequent writes must be rejected and MemTable size must stay bounded.
	for i := 0; i < 200; i++ {
		k := fmt.Sprintf("rej_%03d", i)
		if err := db.Put(k, "rejected_payload"); !errors.Is(err, errFlush) {
			_ = db.Close()
			t.Fatalf("Put(%s) while flush failing: expected errFlush, got %v", k, err)
		}
		if err := db.Delete("acc_000"); !errors.Is(err, errFlush) {
			_ = db.Close()
			t.Fatalf("Delete while flush failing: expected errFlush, got %v", err)
		}
	}

	db.mu.RLock()
	finalSize := db.memtable.Size()
	db.mu.RUnlock()
	if finalSize != boundedSize {
		_ = db.Close()
		t.Fatalf("memtable grew while flushes kept failing: %d -> %d", boundedSize, finalSize)
	}

	// Flush() and Close() must both surface the flush error.
	if err := db.Flush(); !errors.Is(err, errFlush) {
		_ = db.Close()
		t.Fatalf("Flush() expected errFlush, got %v", err)
	}
	if err := db.Close(); !errors.Is(err, errFlush) {
		t.Fatalf("Close() expected errFlush, got %v", err)
	}

	// Reopen with healthy disk: all accepted writes survive, rejected writes do not exist.
	db2, err := OpenDBWithOptions(dir, Options{MemtableLimit: 128, CompactionThreshold: -1})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer db2.Close()

	for k, want := range accepted {
		if got, ok, err := db2.Get(k); err != nil || !ok || got != want {
			t.Fatalf("accepted key %s: got (%q, %v, %v), want (%q, true, nil)", k, got, ok, err, want)
		}
	}
	if v, ok, err := db2.Get("rej_000"); err != nil || ok {
		t.Fatalf("rejected key rej_000 should not exist: (%q, %v, %v)", v, ok, err)
	}
}

func TestDBGetSurfacesSSTableError(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatal(err)
	}

	// Older SSTable holds the stale value.
	if err := db.Put("target", "stale_old"); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	// Newer SSTable holds the updated value.
	if err := db.Put("target", "fresh_new"); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt the entry length header inside the newer SSTable's data section while keeping
	// its Bloom filter, sparse index, and footer intact so OpenDB succeeds.
	newerPath := filepath.Join(dir, "sst_000002.sst")
	raw, err := os.ReadFile(newerPath)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		raw[i] = 0xFF
	}
	if err := os.WriteFile(newerPath, raw, 0644); err != nil {
		t.Fatal(err)
	}

	db2, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer db2.Close()

	val, ok, err := db2.Get("target")
	if err == nil {
		t.Fatalf("expected Get to return error on corrupt newer SSTable, got (%q, %v, nil)", val, ok)
	}
	if ok || val != "" {
		t.Fatalf("expected empty/false on error, never stale old value; got (%q, %v)", val, ok)
	}
}

func TestDBOpenFailsOnCorruptFirstRecordKeyLenAndKeepsLegacyWALs(t *testing.T) {
	t.Run("corrupt first record KeyLen causes OpenDB to fail and preserves WAL file", func(t *testing.T) {
		dir := t.TempDir()
		db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		_ = db.Put("k1", "v1")
		_ = db.Put("k2", "v2")
		_ = db.Put("k3", "v3")
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}

		walPath := filepath.Join(dir, "wal_000001.log")
		raw, err := os.ReadFile(walPath)
		if err != nil {
			t.Fatal(err)
		}
		corrupt := bytes.Clone(raw)
		// Corrupt KeyLen MSB of the first v2 record ([12B file hdr][4B HdrCRC][4B KeyLen]).
		corrupt[walFileHeaderSize+7] ^= 0x80
		if err := os.WriteFile(walPath, corrupt, 0644); err != nil {
			t.Fatal(err)
		}

		if db2, err := OpenDB(dir); !errors.Is(err, ErrCorruptWAL) {
			if db2 != nil {
				_ = db2.Close()
			}
			t.Fatalf("expected OpenDB to return ErrCorruptWAL on corrupt first KeyLen, got db=%v err=%v", db2, err)
		}

		// File must NOT be truncated to 0 bytes.
		after, err := os.ReadFile(walPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(after, corrupt) {
			t.Fatalf("expected WAL preserved unchanged after failed OpenDB (len before=%d after=%d)", len(corrupt), len(after))
		}
	})

	t.Run("recovers existing legacy v1 wal.log and wal_*.log files", func(t *testing.T) {
		dir := t.TempDir()
		v1Log := buildLegacyV1WALBytes([]struct {
			key, val  string
			tombstone bool
		}{
			{key: "a", val: "from_legacy_wal"},
			{key: "b", val: "stale"},
		})
		v1Seg := buildLegacyV1WALBytes([]struct {
			key, val  string
			tombstone bool
		}{
			{key: "b", val: "", tombstone: true},
			{key: "c", val: "from_legacy_seg"},
		})
		if err := os.WriteFile(filepath.Join(dir, "wal.log"), v1Log, 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "wal_000001.log"), v1Seg, 0644); err != nil {
			t.Fatal(err)
		}

		db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatalf("OpenDB failed on legacy v1 WALs: %v", err)
		}
		defer db.Close()

		for k, want := range map[string]string{"a": "from_legacy_wal", "c": "from_legacy_seg"} {
			if got, ok, err := db.Get(k); err != nil || !ok || got != want {
				t.Fatalf("legacy %s mismatch: (%q, %v, %v)", k, got, ok, err)
			}
		}
		if v, ok, err := db.Get("b"); err != nil || ok {
			t.Fatalf("legacy tombstone resurrected: (%q, %v, %v)", v, ok, err)
		}
	})
}
