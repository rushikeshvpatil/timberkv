package timberkv

import (
	"errors"
	"fmt"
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
	if val, ok := db.Get("nope"); ok || val != "" {
		t.Fatalf("expected missing key, got (%q, %v)", val, ok)
	}

	// Put + Get
	if err := db.Put("name", "timberkv"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if val, ok := db.Get("name"); !ok || val != "timberkv" {
		t.Fatalf("Get name: got (%q, %v), want (\"timberkv\", true)", val, ok)
	}

	// Overwrite
	if err := db.Put("name", "v2"); err != nil {
		t.Fatalf("overwrite Put failed: %v", err)
	}
	if val, ok := db.Get("name"); !ok || val != "v2" {
		t.Fatalf("Get name after overwrite: got (%q, %v), want (\"v2\", true)", val, ok)
	}

	// Empty string value (must be distinct from missing/deleted)
	if err := db.Put("empty_val", ""); err != nil {
		t.Fatalf("Put empty value failed: %v", err)
	}
	if val, ok := db.Get("empty_val"); !ok || val != "" {
		t.Fatalf("Get empty_val: got (%q, %v), want (\"\", true)", val, ok)
	}

	// Delete + verify hidden from Get
	if err := db.Delete("name"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if val, ok := db.Get("name"); ok || val != "" {
		t.Fatalf("Get deleted key: got (%q, %v), want (\"\", false)", val, ok)
	}

	// Reinsert deleted key
	if err := db.Put("name", "reborn"); err != nil {
		t.Fatalf("reinsert Put failed: %v", err)
	}
	if val, ok := db.Get("name"); !ok || val != "reborn" {
		t.Fatalf("Get reborn key: got (%q, %v), want (\"reborn\", true)", val, ok)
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
		val, ok := reopened.Get(key)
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

	// Append torn partial bytes to wal.log to simulate crash mid-write
	walPath := filepath.Join(dir, "wal.log")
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

	if val, ok := db2.Get("alpha"); !ok || val != "1" {
		t.Fatalf("alpha mismatch: (%q, %v)", val, ok)
	}
	if val, ok := db2.Get("beta"); !ok || val != "2" {
		t.Fatalf("beta mismatch: (%q, %v)", val, ok)
	}

	// Subsequent writes must still persist cleanly after tail truncation
	if err := db2.Put("gamma", "3"); err != nil {
		t.Fatalf("Put after torn recovery failed: %v", err)
	}
	if val, ok := db2.Get("gamma"); !ok || val != "3" {
		t.Fatalf("gamma mismatch: (%q, %v)", val, ok)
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
	if val, ok := db.Get("k"); ok || val != "" {
		t.Fatalf("Get after Close: got (%q, %v), want (\"\", false)", val, ok)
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
				db.Get(fmt.Sprintf("w%d_k%d", id%writers, i))
			}
		}(r)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent Put error: %v", err)
	}

	for w := 0; w < writers; w++ {
		for i := 0; i < opsPerWriter; i++ {
			key := fmt.Sprintf("w%d_k%d", w, i)
			want := fmt.Sprintf("val_%d_%d", w, i)
			if got, ok := db.Get(key); !ok || got != want {
				t.Fatalf("key %s: got (%q, %v), want (%q, true)", key, got, ok, want)
			}
		}
	}
}
