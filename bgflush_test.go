package timberkv

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func copyCrashDir(t *testing.T, src, dst string) {
	t.Helper()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.IsDir() || entry.Name() == dirLockFile {
			continue
		}
		data, err := os.ReadFile(filepath.Join(src, entry.Name()))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		if err == nil {
			if err := os.WriteFile(filepath.Join(dst, entry.Name()), data, 0644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestBGFlushNonBlockingWritesAndSequentialWALs(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 64, CompactionThreshold: -1, DisableSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	writeStarted := make(chan struct{})
	releaseWrite := make(chan struct{})
	var pauseOnce sync.Once

	db.mu.Lock()
	db.ops.writeSST = func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
		pauseOnce.Do(func() {
			close(writeStarted)
			<-releaseWrite
		})
		return WriteSSTableWithDirSync(path, id, entries, syncDir)
	}
	db.mu.Unlock()

	// Fill first memtable so it rotates to frozen and pauses inside background SSTable write.
	for i := 0; i < 10; i++ {
		if err := db.Put(fmt.Sprintf("f1_%02d", i), "payload_padding_0123456789"); err != nil {
			t.Fatal(err)
		}
		db.mu.RLock()
		rotated := db.frozen != nil
		db.mu.RUnlock()
		if rotated {
			break
		}
	}
	<-writeStarted

	// Writes to the second active memtable must proceed without blocking on paused SSTable I/O.
	doneWrite := make(chan error, 1)
	go func() {
		doneWrite <- db.Put("active_k", "active_v")
	}()
	select {
	case err := <-doneWrite:
		if err != nil {
			t.Fatalf("write to second memtable failed while frozen SSTable write paused: %v", err)
		}
	case <-time.After(1 * time.Second):
		close(releaseWrite)
		t.Fatalf("writer blocked on second memtable even though it was below MemtableLimit")
	}

	// Verify frozen memtable and active memtable are both readable while flush is paused.
	if v, ok, err := db.Get("f1_00"); err != nil || !ok || v != "payload_padding_0123456789" {
		close(releaseWrite)
		t.Fatalf("frozen memtable read failed: (%q, %v, %v)", v, ok, err)
	}
	if v, ok, err := db.Get("active_k"); err != nil || !ok || v != "active_v" {
		close(releaseWrite)
		t.Fatalf("active memtable read failed: (%q, %v, %v)", v, ok, err)
	}

	// Confirm numbered WAL files exist while flush is paused.
	db.mu.RLock()
	hasFrozen := db.frozen != nil
	curWALName := filepath.Base(db.walPath)
	db.mu.RUnlock()
	if !hasFrozen {
		close(releaseWrite)
		t.Fatalf("expected frozen memtable to be active during paused flush")
	}
	if curWALName != "wal_000002.log" {
		close(releaseWrite)
		t.Fatalf("expected active WAL wal_000002.log after rotation, got %s", curWALName)
	}
	if _, err := os.Stat(filepath.Join(dir, "wal_000001.log")); err != nil {
		close(releaseWrite)
		t.Fatalf("expected old wal_000001.log preserved while flush paused: %v", err)
	}

	close(releaseWrite)
	if err := db.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "wal_000001.log")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected wal_000001.log deleted after flush completed, stat err=%v", err)
	}
}

func TestBGFlushLegacyWALLOGStillRecovered(t *testing.T) {
	t.Run("legacy wal.log only upgrades cleanly on flush", func(t *testing.T) {
		dir := t.TempDir()
		legacyWAL, err := OpenWAL(filepath.Join(dir, "wal.log"))
		if err != nil {
			t.Fatal(err)
		}
		_ = legacyWAL.Append("k1", "v1", false)
		_ = legacyWAL.Append("dead", "old", false)
		_ = legacyWAL.Append("dead", "", true)
		_ = legacyWAL.Close()

		db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatalf("OpenDB failed on legacy wal.log: %v", err)
		}

		if v, ok, err := db.Get("k1"); err != nil || !ok || v != "v1" {
			_ = db.Close()
			t.Fatalf("legacy k1 mismatch: (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db.Get("dead"); err != nil || ok {
			_ = db.Close()
			t.Fatalf("legacy tombstone resurrected: (%q, %v, %v)", v, ok, err)
		}

		// Explicit Flush should rotate away from wal.log into wal_000001.log and delete wal.log.
		if err := db.Flush(); err != nil {
			_ = db.Close()
			t.Fatalf("Flush failed: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "wal.log")); !errors.Is(err, os.ErrNotExist) {
			_ = db.Close()
			t.Fatalf("expected legacy wal.log deleted after Flush, err=%v", err)
		}
		if err := db.Put("after", "val"); err != nil {
			_ = db.Close()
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
		for k, want := range map[string]string{"k1": "v1", "after": "val"} {
			if got, ok, err := db2.Get(k); err != nil || !ok || got != want {
				t.Fatalf("reopen %s: (%q, %v, %v)", k, got, ok, err)
			}
		}
		if v, ok, err := db2.Get("dead"); err != nil || ok {
			t.Fatalf("dead resurrected after reopen: (%q, %v, %v)", v, ok, err)
		}
	})

	t.Run("legacy wal.log combined with numbered WAL replays strictly in order", func(t *testing.T) {
		dir := t.TempDir()
		w0, err := OpenWAL(filepath.Join(dir, "wal.log"))
		if err != nil {
			t.Fatal(err)
		}
		_ = w0.Append("k", "from_legacy", false)
		_ = w0.Append("del", "stale", false)
		_ = w0.Close()

		w1, err := OpenWAL(filepath.Join(dir, "wal_000001.log"))
		if err != nil {
			t.Fatal(err)
		}
		_ = w1.Append("k", "from_numbered", false)
		_ = w1.Append("del", "", true)
		_ = w1.Append("new", "v2", false)
		_ = w1.Close()

		db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		if v, ok, err := db.Get("k"); err != nil || !ok || v != "from_numbered" {
			t.Fatalf("expected wal_000001.log to overwrite legacy wal.log, got (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db.Get("del"); err != nil || ok {
			t.Fatalf("expected tombstone in wal_000001.log to shadow legacy wal.log, got (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db.Get("new"); err != nil || !ok || v != "v2" {
			t.Fatalf("expected new=v2, got (%q, %v, %v)", v, ok, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "wal.log")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected legacy wal.log cleaned up after recovery flush, err=%v", err)
		}
	})
}

func TestBGFlushFailurePreservesFrozenReadableWALAndRetriesWithBackoff(t *testing.T) {
	t.Run("backoff doubles on repeated failures, resets on success, and keeps frozen WAL intact", func(t *testing.T) {
		dir := t.TempDir()
		var backoffs []time.Duration
		var backoffMu sync.Mutex

		var attempts atomic.Int32
		errDisk := errors.New("injected sstable write failure")

		ops := defaultCompactOps()
		ops.writeSST = func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
			n := attempts.Add(1)
			if n <= 3 || n == 5 {
				return nil, errDisk
			}
			return WriteSSTableWithDirSync(path, id, entries, syncDir)
		}
		ops.onFlushBackoff = func(d time.Duration) {
			backoffMu.Lock()
			backoffs = append(backoffs, d)
			backoffMu.Unlock()
		}

		db, err := openDBWithOps(dir, Options{MemtableLimit: 64, CompactionThreshold: -1, DisableSync: true}, ops)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()

		// Fill first memtable to trigger rotation and background failure attempts 1..3 -> success on 4.
		for i := 0; i < 10; i++ {
			if err := db.Put(fmt.Sprintf("k_%02d", i), "val_payload_1234567890"); err != nil {
				t.Fatal(err)
			}
			db.mu.RLock()
			rotated := db.frozen != nil
			db.mu.RUnlock()
			if rotated {
				break
			}
		}

		// Wait until at least one failure sets BackgroundError and verify frozen readable & WAL kept.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if db.BackgroundError() != nil {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		if gotErr := db.BackgroundError(); gotErr != nil && !errors.Is(gotErr, errDisk) {
			t.Fatalf("unexpected BackgroundError: %v", gotErr)
		}
		if v, ok, err := db.Get("k_00"); err != nil || !ok || v != "val_payload_1234567890" {
			t.Fatalf("frozen memtable must stay readable on flush failure: (%q, %v, %v)", v, ok, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "wal_000001.log")); err != nil && attempts.Load() < 4 {
			t.Fatalf("expected wal_000001.log preserved while retries in progress: %v", err)
		}

		// Wait for automatic retry #4 to clear frozen and BackgroundError.
		deadline = time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			db.mu.RLock()
			done := db.frozen == nil && db.flushErr == nil
			db.mu.RUnlock()
			if done && attempts.Load() >= 4 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := db.BackgroundError(); err != nil {
			t.Fatalf("expected BackgroundError cleared after retry succeeded, got %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "wal_000001.log")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected wal_000001.log deleted once retry succeeded, err=%v", err)
		}

		// Trigger a second flush cycle that fails once (attempt #5) then succeeds (#6): backoff must reset.
		if err := db.Put("second_round", "payload"); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err == nil {
			// Either attempt #5 failed or retry #6 already healed on explicit Flush; trigger wait if needed.
		}
		deadline = time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if attempts.Load() >= 6 && db.BackgroundError() == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}

		backoffMu.Lock()
		gotBackoffs := slices.Clone(backoffs)
		backoffMu.Unlock()

		want := []time.Duration{
			25 * time.Millisecond,
			50 * time.Millisecond,
			100 * time.Millisecond,
			25 * time.Millisecond, // reset after success!
		}
		if len(gotBackoffs) < len(want) {
			t.Fatalf("expected backoff sequence %v, got %v", want, gotBackoffs)
		}
		for i, w := range want {
			if gotBackoffs[i] != w {
				t.Fatalf("backoff[%d] = %v, want %v (full=%v)", i, gotBackoffs[i], w, gotBackoffs)
			}
		}
	})

	t.Run("Flush retries immediately during backoff and Close interrupts long backoff", func(t *testing.T) {
		dir := t.TempDir()
		var failMode atomic.Bool
		failMode.Store(true)
		var attemptCount atomic.Int32
		errDisk := errors.New("injected fail")

		ops := defaultCompactOps()
		ops.writeSST = func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
			attemptCount.Add(1)
			if failMode.Load() {
				return nil, errDisk
			}
			return WriteSSTableWithDirSync(path, id, entries, syncDir)
		}

		db, err := openDBWithOps(dir, Options{MemtableLimit: 64, CompactionThreshold: -1, DisableSync: true}, ops)
		if err != nil {
			t.Fatal(err)
		}
		// Override initial retry interval upward after reaching failure state so we can test immediate Flush/Close.
		db.mu.Lock()
		db.flushRetryBase = 500 * time.Millisecond
		db.flushRetryMax = 2 * time.Second
		db.mu.Unlock()

		if err := db.Put("a", "1"); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		if err := db.Flush(); !errors.Is(err, errDisk) {
			_ = db.Close()
			t.Fatalf("expected initial Flush error errDisk, got %v", err)
		}

		// Fix disk and call Flush(): must succeed well under the 500ms backoff!
		failMode.Store(false)
		start := time.Now()
		if err := db.Flush(); err != nil {
			_ = db.Close()
			t.Fatalf("Flush retry failed: %v", err)
		}
		if elapsed := time.Since(start); elapsed >= 350*time.Millisecond {
			_ = db.Close()
			t.Fatalf("Flush waited %v instead of retrying immediately during backoff", elapsed)
		}

		// Now fail again with 2s backoff and verify Close() interrupts immediately.
		failMode.Store(true)
		db.mu.Lock()
		db.flushRetryBase = 2 * time.Second
		db.mu.Unlock()
		if err := db.Put("b", "2"); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		_ = db.Flush()

		closeStart := time.Now()
		err = db.Close()
		if !errors.Is(err, errDisk) {
			t.Fatalf("expected Close to surface errDisk, got %v", err)
		}
		if elapsed := time.Since(closeStart); elapsed >= 500*time.Millisecond {
			t.Fatalf("Close took %v; did not interrupt retry backoff promptly", elapsed)
		}
	})
}

func TestBGFlushWALDeletedOnlyAfterSSTableAndDirSynced(t *testing.T) {
	dir := t.TempDir()
	var events []string
	var evMu sync.Mutex
	record := func(e string) {
		evMu.Lock()
		events = append(events, e)
		evMu.Unlock()
	}

	var failWALRemove atomic.Bool
	failWALRemove.Store(true)
	errRemove := errors.New("injected wal remove failure")

	ops := defaultCompactOps()
	ops.writeSST = func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
		record("writeSST:" + filepath.Base(path))
		return WriteSSTableWithDirSync(path, id, entries, syncDir)
	}
	ops.syncDir = func(d string) error {
		record("syncDir")
		return defaultSyncDir(d)
	}
	ops.remove = func(path string) error {
		base := filepath.Base(path)
		if strings.HasPrefix(base, "wal_") {
			record("removeWAL:" + base)
			if failWALRemove.Load() {
				return errRemove
			}
		}
		return os.Remove(path)
	}

	db, err := openDBWithOps(dir, Options{CompactionThreshold: -1, DisableSync: true}, ops)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Put("k1", "v1"); err != nil {
		t.Fatal(err)
	}

	if err := db.Flush(); !errors.Is(err, errRemove) {
		t.Fatalf("expected errRemove when WAL deletion fails, got %v", err)
	}
	if v, ok, err := db.Get("k1"); err != nil || !ok || v != "v1" {
		t.Fatalf("expected frozen memtable readable after WAL delete fail: (%q, %v, %v)", v, ok, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "wal_000001.log")); err != nil {
		t.Fatalf("expected wal_000001.log still on disk after failed remove: %v", err)
	}

	// Allow WAL delete and retry immediately via Flush: pendingSST should NOT be rewritten,
	// WAL delete succeeds, and dirSync runs after delete.
	failWALRemove.Store(false)
	if err := db.Flush(); err != nil {
		t.Fatalf("retry Flush after WAL delete fix failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "wal_000001.log")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected wal_000001.log deleted after retry, err=%v", err)
	}

	evMu.Lock()
	gotEvents := slices.Clone(events)
	evMu.Unlock()

	// Find writeSST:sst_000001.sst, confirm syncDir precedes first removeWAL, and writeSST ran only once.
	sstWrites := 0
	writeIdx, walDelSuccessIdx, postDelSyncIdx := -1, -1, -1
	for i, ev := range gotEvents {
		if ev == "writeSST:sst_000001.sst" {
			sstWrites++
			writeIdx = i
		}
		if ev == "removeWAL:wal_000001.log" {
			walDelSuccessIdx = i
		}
		if walDelSuccessIdx >= 0 && i > walDelSuccessIdx && ev == "syncDir" && postDelSyncIdx < 0 {
			postDelSyncIdx = i
		}
	}
	if sstWrites != 1 {
		t.Fatalf("expected pendingSST written once across WAL-delete retry, got %d (%v)", sstWrites, gotEvents)
	}
	// OpenWAL for wal_000001.log + wal_000002.log + WriteSSTable dirSync must all precede removeWAL.
	hasPreRemoveSSTSync := false
	for i := writeIdx + 1; i < walDelSuccessIdx; i++ {
		if gotEvents[i] == "syncDir" {
			hasPreRemoveSSTSync = true
			break
		}
	}
	if !hasPreRemoveSSTSync || postDelSyncIdx < 0 {
		t.Fatalf("expected dir sync both after SSTable write and after WAL removal, events=%v", gotEvents)
	}
}

func TestBGFlushBlockedWritersWakeOnSuccessFailureAndClose(t *testing.T) {
	setupBlockedWriters := func(t *testing.T, writeFn func(string, int, []*Node, func(string) error) (*SSTable, error)) (*DB, chan error, int) {
		t.Helper()
		dir := t.TempDir()
		ops := defaultCompactOps()
		ops.writeSST = writeFn

		db, err := openDBWithOps(dir, Options{MemtableLimit: 64, CompactionThreshold: -1, DisableSync: true}, ops)
		if err != nil {
			t.Fatal(err)
		}

		// Trigger first rotation -> paused in writeSST.
		for i := 0; i < 10; i++ {
			if err := db.Put(fmt.Sprintf("init1_%02d", i), "padding_0123456789_padding"); err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
			db.mu.RLock()
			rotated := db.frozen != nil
			db.mu.RUnlock()
			if rotated {
				break
			}
		}

		// Fill second active memtable to >= MemtableLimit while frozen flush is paused.
		for i := 0; i < 10; i++ {
			if err := db.Put(fmt.Sprintf("init2_%02d", i), "padding_0123456789_padding"); err != nil {
				_ = db.Close()
				t.Fatal(err)
			}
			db.mu.RLock()
			full := db.memtable.Size() >= db.memtableLimit
			db.mu.RUnlock()
			if full {
				break
			}
		}

		const blockedCount = 4
		errCh := make(chan error, blockedCount)
		for w := 0; w < blockedCount; w++ {
			go func(id int) {
				errCh <- db.Put(fmt.Sprintf("blocked_%02d", id), "blocked_value")
			}(w)
		}

		// Give blocked goroutines a brief moment to enter Wait; confirm none complete prematurely.
		select {
		case e := <-errCh:
			_ = db.Close()
			t.Fatalf("writer did not block on full second memtable: returned %v early", e)
		case <-time.After(40 * time.Millisecond):
		}
		return db, errCh, blockedCount
	}

	t.Run("blocked writers wake up on flush success", func(t *testing.T) {
		release := make(chan struct{})
		var once sync.Once
		db, errCh, n := setupBlockedWriters(t, func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
			once.Do(func() { <-release })
			return WriteSSTableWithDirSync(path, id, entries, syncDir)
		})
		defer db.Close()

		close(release)
		for i := 0; i < n; i++ {
			select {
			case err := <-errCh:
				if err != nil {
					t.Fatalf("blocked writer returned unexpected error on flush success: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("blocked writer #%d hung after flush succeeded", i)
			}
		}
		for i := 0; i < n; i++ {
			if v, ok, err := db.Get(fmt.Sprintf("blocked_%02d", i)); err != nil || !ok || v != "blocked_value" {
				t.Fatalf("blocked_%02d missing: (%q, %v, %v)", i, v, ok, err)
			}
		}
	})

	t.Run("blocked writers wake up on flush failure without partial writes", func(t *testing.T) {
		release := make(chan struct{})
		errFlush := errors.New("injected blocked flush failure")
		db, errCh, n := setupBlockedWriters(t, func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
			<-release
			return nil, errFlush
		})

		close(release)
		for i := 0; i < n; i++ {
			select {
			case err := <-errCh:
				if !errors.Is(err, errFlush) {
					_ = db.Close()
					t.Fatalf("blocked writer expected errFlush, got %v", err)
				}
			case <-time.After(2 * time.Second):
				_ = db.Close()
				t.Fatalf("blocked writer #%d hung after flush failed", i)
			}
		}
		// Ensure blocked writes did NOT land in WAL or MemTable.
		for i := 0; i < n; i++ {
			if v, ok, err := db.Get(fmt.Sprintf("blocked_%02d", i)); err != nil || ok {
				_ = db.Close()
				t.Fatalf("rejected blocked_%02d leaked into MemTable: (%q, %v, %v)", i, v, ok, err)
			}
		}
		dir := db.dir
		_ = db.Close()

		db2, err := OpenDB(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		for i := 0; i < n; i++ {
			if v, ok, err := db2.Get(fmt.Sprintf("blocked_%02d", i)); err != nil || ok {
				t.Fatalf("rejected blocked_%02d leaked into WAL: (%q, %v, %v)", i, v, ok, err)
			}
		}
	})

	t.Run("blocked writers wake up on Close without hanging", func(t *testing.T) {
		release := make(chan struct{})
		db, errCh, n := setupBlockedWriters(t, func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
			<-release
			return WriteSSTableWithDirSync(path, id, entries, syncDir)
		})
		dir := db.dir

		closeDone := make(chan error, 1)
		go func() {
			// Unblock SSTable write right after Close broadcasts flushCond and requests stop.
			time.Sleep(20 * time.Millisecond)
			close(release)
			closeDone <- db.Close()
		}()

		for i := 0; i < n; i++ {
			select {
			case err := <-errCh:
				if !errors.Is(err, ErrDBClosed) {
					t.Fatalf("blocked writer expected ErrDBClosed on Close, got %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("blocked writer #%d hung across Close", i)
			}
		}
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close returned unexpected error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("Close hung while writers were blocked")
		}

		// Verify accepted writes remain intact and blocked writes were not accepted.
		db2, err := OpenDB(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		if v, ok, err := db2.Get("init1_00"); err != nil || !ok || v != "padding_0123456789_padding" {
			t.Fatalf("accepted init1_00 lost: (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db2.Get("init2_00"); err != nil || !ok || v != "padding_0123456789_padding" {
			t.Fatalf("accepted init2_00 lost: (%q, %v, %v)", v, ok, err)
		}
		for i := 0; i < n; i++ {
			if v, ok, err := db2.Get(fmt.Sprintf("blocked_%02d", i)); err != nil || ok {
				t.Fatalf("rejected blocked_%02d leaked across Close: (%q, %v, %v)", i, v, ok, err)
			}
		}
	})
}

func TestBGFlushRotationOldWALCloseAndDisableSyncFsyncFailures(t *testing.T) {
	t.Run("old WAL close failure during rotation latches ErrWALFailed and rejects writes", func(t *testing.T) {
		dir := t.TempDir()
		db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1, DisableSync: true})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Put("keep", "val"); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}

		errClose := errors.New("injected wal close error")
		db.mu.Lock()
		rawOSFile := db.wal.file.(*os.File)
		fw := &failingWALFile{
			File: rawOSFile,
			closeHook: func() error {
				_ = rawOSFile.Close()
				return errClose
			},
		}
		db.wal.file = fw
		db.mu.Unlock()

		if err := db.Flush(); !errors.Is(err, ErrWALFailed) || !errors.Is(err, errClose) {
			_ = db.Close()
			t.Fatalf("expected ErrWALFailed wrapping errClose on Flush, got %v", err)
		}

		// Subsequent writes must be rejected with ErrWALFailed (never appending to unusable handle).
		if err := db.Put("after", "nope"); !errors.Is(err, ErrWALFailed) {
			_ = db.Close()
			t.Fatalf("expected Put rejected with ErrWALFailed after WAL close failure, got %v", err)
		}
		if err := db.Delete("keep"); !errors.Is(err, ErrWALFailed) {
			_ = db.Close()
			t.Fatalf("expected Delete rejected with ErrWALFailed after WAL close failure, got %v", err)
		}

		// Data stays readable in memory; Close must not panic or double-close.
		if v, ok, err := db.Get("keep"); err != nil || !ok || v != "val" {
			_ = db.Close()
			t.Fatalf("expected keep readable: (%q, %v, %v)", v, ok, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "wal_000002.log")); !errors.Is(err, os.ErrNotExist) {
			_ = db.Close()
			t.Fatalf("expected unused new WAL removed on failed rotation, stat err=%v", err)
		}
		_ = db.Close()

		db2, err := OpenDB(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		if v, ok, err := db2.Get("keep"); err != nil || !ok || v != "val" {
			t.Fatalf("keep lost after reopen: (%q, %v, %v)", v, ok, err)
		}
	})

	t.Run("DisableSync fsyncs old WAL before rotation and latches ErrWALFailed on fsync error", func(t *testing.T) {
		dir := t.TempDir()
		db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 64, CompactionThreshold: -1, DisableSync: true})
		if err != nil {
			t.Fatal(err)
		}

		var syncCount atomic.Int32
		db.mu.Lock()
		rawOSFile := db.wal.file.(*os.File)
		fw := &failingWALFile{
			File: rawOSFile,
			syncHook: func() error {
				syncCount.Add(1)
				return rawOSFile.Sync()
			},
		}
		db.wal.file = fw
		db.mu.Unlock()

		if err := db.Put("k1", "v1"); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		if syncCount.Load() != 0 {
			_ = db.Close()
			t.Fatalf("expected 0 WAL syncs on buffered Put, got %d", syncCount.Load())
		}

		// Explicit Flush (rotation) MUST fsync old WAL before switching even under DisableSync.
		if err := db.Flush(); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		if syncCount.Load() < 1 {
			_ = db.Close()
			t.Fatalf("expected >=1 fsync of old WAL on rotation under DisableSync, got %d", syncCount.Load())
		}

		// Now test fsync failure on the active WAL during auto-rotation: behaves like Step 7 fsync error.
		errSync := errors.New("injected rotation fsync EIO")
		db.mu.Lock()
		rawOSFile2 := db.wal.file.(*os.File)
		db.wal.file = &failingWALFile{
			File: rawOSFile2,
			syncHook: func() error {
				return errSync
			},
		}
		db.mu.Unlock()

		// Write enough to trigger auto-rotation; the triggering write itself entered WAL+memtable (returns nil).
		for i := 0; i < 10; i++ {
			if err := db.Put(fmt.Sprintf("trigger_%02d", i), "padding_payload_12345678"); err != nil {
				_ = db.Close()
				t.Fatalf("expected triggering write accepted (Step 7 fsync rule), got %v", err)
			}
			if db.BackgroundError() != nil {
				break
			}
		}

		if err := db.BackgroundError(); !errors.Is(err, ErrWALFailed) || !errors.Is(err, errSync) {
			_ = db.Close()
			t.Fatalf("expected BackgroundError ErrWALFailed wrapping errSync, got %v", err)
		}
		if err := db.Put("rejected", "val"); !errors.Is(err, ErrWALFailed) {
			_ = db.Close()
			t.Fatalf("expected subsequent Put rejected with ErrWALFailed, got %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "wal_000003.log")); !errors.Is(err, os.ErrNotExist) {
			_ = db.Close()
			t.Fatalf("expected unused wal_000003.log cleaned up when old WAL fsync failed, err=%v", err)
		}
		if err := db.Close(); !errors.Is(err, ErrWALFailed) {
			t.Fatalf("expected Close to return ErrWALFailed, got %v", err)
		}
	})
}

func TestBGFlushCompactionMarkFailedStopsFlusherAndPreventsPublishAndWALDelete(t *testing.T) {
	dir := t.TempDir()
	flushStarted := make(chan struct{})
	releaseFlush := make(chan struct{})
	var pauseOnce sync.Once
	var failCompactRename atomic.Bool
	errCompact := errors.New("injected compaction failure")

	ops := defaultCompactOps()
	ops.writeSST = func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
		if id == 3 {
			pauseOnce.Do(func() {
				close(flushStarted)
				<-releaseFlush
			})
		}
		return WriteSSTableWithDirSync(path, id, entries, syncDir)
	}
	ops.rename = func(oldPath, newPath string) error {
		if failCompactRename.Load() && strings.HasSuffix(oldPath, ".compact") {
			return errCompact
		}
		return os.Rename(oldPath, newPath)
	}

	db, err := openDBWithOps(dir, Options{MemtableLimit: 64, CompactionThreshold: -1, DisableSync: true}, ops)
	if err != nil {
		t.Fatal(err)
	}

	// Create 2 SSTables before pausing flusher on the 3rd memtable.
	_ = db.Put("s1", "one")
	if err := db.Flush(); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	_ = db.Put("s2", "two")
	if err := db.Flush(); err != nil {
		_ = db.Close()
		t.Fatal(err)
	}

	// Fill 3rd memtable -> freezes and pauses inside flusher's writeSST.
	for i := 0; i < 10; i++ {
		if err := db.Put(fmt.Sprintf("f3_%02d", i), "padding_payload_12345678"); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		db.mu.RLock()
		rotated := db.frozen != nil
		db.mu.RUnlock()
		if rotated {
			break
		}
	}
	<-flushStarted

	db.mu.RLock()
	frozenWAL := db.frozenWALPath
	db.mu.RUnlock()

	// Fill 2nd active memtable and block a writer on it.
	for i := 0; i < 10; i++ {
		if err := db.Put(fmt.Sprintf("f4_%02d", i), "padding_payload_12345678"); err != nil {
			close(releaseFlush)
			_ = db.Close()
			t.Fatal(err)
		}
		db.mu.RLock()
		full := db.memtable.Size() >= db.memtableLimit
		db.mu.RUnlock()
		if full {
			break
		}
	}

	blockedErr := make(chan error, 1)
	go func() {
		blockedErr <- db.Put("blocked", "after_fail")
	}()
	time.Sleep(30 * time.Millisecond)

	// Trigger compaction failure calling markFailedLocked while flusher is still running!
	failCompactRename.Store(true)
	if err := db.Compact(); !errors.Is(err, ErrDBFailed) || !errors.Is(err, errCompact) {
		close(releaseFlush)
		_ = db.Close()
		t.Fatalf("expected ErrDBFailed wrapping errCompact from Compact, got %v", err)
	}

	// Blocked writer MUST wake up immediately from markFailedLocked's flushCond broadcast!
	select {
	case err := <-blockedErr:
		if !errors.Is(err, ErrDBFailed) {
			close(releaseFlush)
			_ = db.Close()
			t.Fatalf("expected blocked writer to wake with ErrDBFailed, got %v", err)
		}
	case <-time.After(1 * time.Second):
		close(releaseFlush)
		_ = db.Close()
		t.Fatalf("blocked writer hung after compaction markFailedLocked")
	}

	// Now allow paused writeSST to return: flusher must exit immediately, MUST NOT publish SSTable, MUST NOT delete WAL.
	close(releaseFlush)
	select {
	case <-db.flushDone:
	case <-time.After(2 * time.Second):
		_ = db.Close()
		t.Fatalf("flusherLoop did not stop after markFailedLocked")
	}

	if _, err := os.Stat(frozenWAL); err != nil {
		_ = db.Close()
		t.Fatalf("expected frozen WAL %s NOT deleted after markFailedLocked, err=%v", frozenWAL, err)
	}
	db.mu.RLock()
	sstLen := len(db.sstables)
	db.mu.RUnlock()
	if sstLen != 0 {
		_ = db.Close()
		t.Fatalf("expected flusher not to publish SSTable into failed DB, got len=%d", sstLen)
	}

	if err := db.Close(); !errors.Is(err, ErrDBFailed) {
		t.Fatalf("expected Close ErrDBFailed, got %v", err)
	}

	// Reopen cleanly finishes recovery (including committed compaction + pending WALs).
	db2, err := OpenDB(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for _, k := range []string{"s1", "s2", "f3_00", "f4_00"} {
		if _, ok, err := db2.Get(k); err != nil || !ok {
			t.Fatalf("expected key %s preserved across markFailedLocked reopen: ok=%v err=%v", k, ok, err)
		}
	}
}

func TestBGFlushCrashPointsAndRecovery(t *testing.T) {
	t.Run("crash before rotation", func(t *testing.T) {
		live := t.TempDir()
		db, err := OpenDBWithOptions(live, Options{MemtableLimit: 1024, CompactionThreshold: -1, DisableSync: false})
		if err != nil {
			t.Fatal(err)
		}
		_ = db.Put("a", "1")
		_ = db.Put("b", "2")

		snap := t.TempDir()
		copyCrashDir(t, live, snap)
		_ = db.Close()

		db2, err := OpenDBWithOptions(snap, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		if v, ok, err := db2.Get("a"); err != nil || !ok || v != "1" {
			t.Fatalf("a mismatch: (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db2.Get("b"); err != nil || !ok || v != "2" {
			t.Fatalf("b mismatch: (%q, %v, %v)", v, ok, err)
		}
	})

	t.Run("crash after rotation before SSTable finishes and cleans stale tmp", func(t *testing.T) {
		snap := t.TempDir()
		live := t.TempDir()

		paused := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		ops := defaultCompactOps()
		ops.writeSST = func(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
			once.Do(func() {
				// Leave a partial .sst.tmp on disk to emulate crash mid-write.
				_ = os.WriteFile(path+".tmp", []byte("partial_sst"), 0644)
				close(paused)
			})
			<-release
			return nil, errors.New("aborted")
		}

		db, err := openDBWithOps(live, Options{MemtableLimit: 64, CompactionThreshold: -1, DisableSync: false}, ops)
		if err != nil {
			t.Fatal(err)
		}

		_ = db.Put("dead", "stale")
		_ = db.Put("k1", "v1")
		for i := 0; i < 10; i++ {
			_ = db.Put(fmt.Sprintf("pad1_%02d", i), "padding_value_12345678")
			db.mu.RLock()
			rotated := db.frozen != nil
			db.mu.RUnlock()
			if rotated {
				break
			}
		}
		<-paused

		_ = db.Put("k1", "v2")
		_ = db.Delete("dead")
		_ = db.Put("k2", "val2")

		copyCrashDir(t, live, snap)
		close(release)
		_ = db.Close()

		db2, err := OpenDBWithOptions(snap, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()

		if _, err := os.Stat(filepath.Join(snap, "sst_000001.sst.tmp")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected stale .sst.tmp cleaned on reopen, err=%v", err)
		}
		if v, ok, err := db2.Get("k1"); err != nil || !ok || v != "v2" {
			t.Fatalf("k1 expected v2 from newer WAL, got (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db2.Get("dead"); err != nil || ok {
			t.Fatalf("deleted key resurrected: (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db2.Get("k2"); err != nil || !ok || v != "val2" {
			t.Fatalf("k2 expected val2, got (%q, %v, %v)", v, ok, err)
		}
	})

	t.Run("crash after SSTable write and dirSync before WAL deletion", func(t *testing.T) {
		snap := t.TempDir()
		live := t.TempDir()

		beforeWALDel := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		ops := defaultCompactOps()
		ops.remove = func(path string) error {
			if strings.HasPrefix(filepath.Base(path), "wal_") {
				once.Do(func() { close(beforeWALDel) })
				<-release
				return errors.New("crashed")
			}
			return os.Remove(path)
		}

		db, err := openDBWithOps(live, Options{MemtableLimit: 64, CompactionThreshold: -1, DisableSync: false}, ops)
		if err != nil {
			t.Fatal(err)
		}
		_ = db.Put("k1", "v1")
		_ = db.Put("del1", "stale")
		_ = db.Put("pad1_00", "padding_value_1234567890_padding_value_extra_bytes")

		<-beforeWALDel
		_ = db.Put("del1", "should_be_deleted_soon")
		_ = db.Delete("del1")
		_ = db.Put("k1", "v2")
		_ = db.Put("k2", "val2")

		// Confirm SSTable AND old WAL AND new WAL all coexist in crash snapshot.
		copyCrashDir(t, live, snap)
		close(release)
		_ = db.Close()

		if _, err := os.Stat(filepath.Join(snap, "sst_000001.sst")); err != nil {
			t.Fatalf("expected sst_000001.sst in crash snapshot: %v", err)
		}
		if _, err := os.Stat(filepath.Join(snap, "wal_000001.log")); err != nil {
			t.Fatalf("expected wal_000001.log in crash snapshot: %v", err)
		}
		if _, err := os.Stat(filepath.Join(snap, "wal_000002.log")); err != nil {
			t.Fatalf("expected wal_000002.log in crash snapshot: %v", err)
		}

		db2, err := OpenDBWithOptions(snap, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		if v, ok, err := db2.Get("k1"); err != nil || !ok || v != "v2" {
			t.Fatalf("k1 mismatch: (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db2.Get("del1"); err != nil || ok {
			t.Fatalf("del1 resurrected: (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db2.Get("k2"); err != nil || !ok || v != "val2" {
			t.Fatalf("k2 mismatch: (%q, %v, %v)", v, ok, err)
		}
	})

	t.Run("crash after WAL deletion", func(t *testing.T) {
		snap := t.TempDir()
		live := t.TempDir()

		db, err := OpenDBWithOptions(live, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		_ = db.Put("a", "1")
		if err := db.Flush(); err != nil {
			_ = db.Close()
			t.Fatal(err)
		}
		_ = db.Put("b", "2")
		copyCrashDir(t, live, snap)
		_ = db.Close()

		if _, err := os.Stat(filepath.Join(snap, "wal_000001.log")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected wal_000001.log already removed: %v", err)
		}
		db2, err := OpenDBWithOptions(snap, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()
		for k, want := range map[string]string{"a": "1", "b": "2"} {
			if got, ok, err := db2.Get(k); err != nil || !ok || got != want {
				t.Fatalf("%s mismatch: (%q, %v, %v)", k, got, ok, err)
			}
		}
	})
}

func TestBGFlushReturnsOnlyAfterDurability(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 128, CompactionThreshold: -1, DisableSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Write enough batches and call Flush(): immediately after Flush returns nil,
	// no frozen memtable may remain, and removing all active WAL files must lose ZERO acknowledged keys!
	for i := 0; i < 60; i++ {
		if err := db.Put(fmt.Sprintf("dur_%03d", i), "value_padding_0123456789"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	db.mu.RLock()
	hasFrozen := db.frozen != nil
	memEmpty := db.memtable.Empty()
	db.mu.RUnlock()
	if hasFrozen || !memEmpty {
		t.Fatalf("expected zero unflushed memtables after Flush(), frozen=%v memEmpty=%v", hasFrozen, memEmpty)
	}

	// Verify all keys are already durable in SSTables without relying on WAL.
	snap := t.TempDir()
	copyCrashDir(t, dir, snap)
	entries, err := os.ReadDir(snap)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "wal") {
			if err := os.Remove(filepath.Join(snap, e.Name())); err != nil {
				t.Fatal(err)
			}
		}
	}

	db2, err := OpenDB(snap)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	for i := 0; i < 60; i++ {
		k := fmt.Sprintf("dur_%03d", i)
		if got, ok, err := db2.Get(k); err != nil || !ok || got != "value_padding_0123456789" {
			t.Fatalf("SSTable durability check failed for %s: (%q, %v, %v)", k, got, ok, err)
		}
	}
}

func TestBGFlushConcurrentWritersReadersFlushesAndClose(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 96, CompactionThreshold: 3, DisableSync: true})
	if err != nil {
		t.Fatal(err)
	}

	const writers = 4
	const readers = 4
	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				k := fmt.Sprintf("c_%d_%02d", id, i%15)
				v := fmt.Sprintf("v_%d_%02d_payload_pad", id, i)
				err := db.Put(k, v)
				if errors.Is(err, ErrDBClosed) {
					return
				}
				if err != nil {
					errCh <- err
					return
				}
				if i%12 == 0 {
					if err := db.Flush(); err != nil && !errors.Is(err, ErrDBClosed) {
						errCh <- err
						return
					}
				}
			}
		}(w)
	}

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 80; i++ {
				_, _, err := db.Get(fmt.Sprintf("c_%d_%02d", id%writers, i%15))
				if errors.Is(err, ErrDBClosed) {
					return
				}
				if err != nil {
					errCh <- err
					return
				}
			}
		}(r)
	}

	// Trigger Close mid-flight while writers/readers/flush/compaction run concurrently.
	time.Sleep(5 * time.Millisecond)
	if err := db.Close(); err != nil && !errors.Is(err, ErrDBClosed) {
		t.Fatalf("Close failed: %v", err)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent error: %v", err)
	}

	db2, err := OpenDB(dir)
	if err != nil {
		t.Fatalf("reopen after concurrent stress Close failed: %v", err)
	}
	_ = db2.Close()
}
