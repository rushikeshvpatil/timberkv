package timberkv

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func countSSTFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir failed: %v", err)
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), "sst_") && strings.HasSuffix(e.Name(), ".sst") {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestCompactionMergesRemovesDuplicatesAndDropsTombstones(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 4096, CompactionThreshold: -1})
	if err != nil {
		t.Fatalf("OpenDBWithOptions failed: %v", err)
	}

	// SST1: initial keys
	_ = db.Put("a", "1")
	_ = db.Put("b", "2")
	_ = db.Put("c", "3")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	// SST2: overwrite "b" and delete "a"
	_ = db.Put("b", "22")
	_ = db.Delete("a")
	_ = db.Put("d", "4")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	// SST3: overwrite "b" again and delete "c"
	_ = db.Put("b", "222")
	_ = db.Delete("c")
	_ = db.Put("e", "5")
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	if got := len(countSSTFiles(t, dir)); got != 3 {
		t.Fatalf("expected 3 SSTable files before compaction, got %d", got)
	}

	if err := db.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}

	if got := len(db.sstables); got != 1 {
		t.Fatalf("expected 1 SSTable in memory after compaction, got %d", got)
	}
	if files := countSSTFiles(t, dir); len(files) != 1 {
		t.Fatalf("expected 1 SSTable on disk after compaction, got %v", files)
	}

	// Verify physical entries in compacted SSTable contain ONLY live deduplicated keys
	entries, err := db.sstables[0].Entries()
	if err != nil {
		t.Fatalf("Entries failed: %v", err)
	}
	wantEntries := map[string]string{"b": "222", "d": "4", "e": "5"}
	if len(entries) != len(wantEntries) {
		t.Fatalf("expected %d physical entries (tombstones dropped), got %d", len(wantEntries), len(entries))
	}
	for _, e := range entries {
		if e.Tombstone || wantEntries[e.Key] != e.Value {
			t.Fatalf("unexpected entry after compaction: %+v", e)
		}
	}

	_ = db.Close()

	// Reopen and confirm deletions did not resurrect
	db2, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	for _, dead := range []string{"a", "c"} {
		if v, ok, err := db2.Get(dead); err != nil || ok {
			t.Fatalf("deleted key %q resurrected or errored: (%q, %v, %v)", dead, v, ok, err)
		}
	}
	for k, want := range wantEntries {
		if got, ok, err := db2.Get(k); err != nil || !ok || got != want {
			t.Fatalf("key %q: got (%q, %v, %v), want (%q, true, nil)", k, got, ok, err, want)
		}
	}
}

func TestCompactionAllTombstonesProducesZeroSSTables(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 20; i++ {
		_ = db.Put(fmt.Sprintf("k_%02d", i), "val")
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		_ = db.Delete(fmt.Sprintf("k_%02d", i))
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}

	if err := db.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if len(db.sstables) != 0 {
		t.Fatalf("expected 0 SSTables after all-tombstone compaction, got %d", len(db.sstables))
	}
	if files := countSSTFiles(t, dir); len(files) != 0 {
		t.Fatalf("expected 0 .sst files on disk, got %v", files)
	}
	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range dirEntries {
		if strings.Contains(e.Name(), ".tmp") || strings.Contains(e.Name(), ".compact") {
			t.Fatalf("unexpected temp/compact file left after all-tombstone compaction: %s", e.Name())
		}
	}
	_ = db.Close()

	db2, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	for i := 0; i < 20; i++ {
		if v, ok, err := db2.Get(fmt.Sprintf("k_%02d", i)); err != nil || ok {
			t.Fatalf("key k_%02d resurrected or errored: (%q, %v, %v)", i, v, ok, err)
		}
	}
}

func TestAutoCompactionTriggeredByThreshold(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 128, CompactionThreshold: 4})
	if err != nil {
		t.Fatal(err)
	}

	// Write enough data to trigger well over 4 flushes
	for i := 0; i < 120; i++ {
		if err := db.Put(fmt.Sprintf("k_%03d", i%30), fmt.Sprintf("val_%03d", i)); err != nil {
			t.Fatal(err)
		}
	}

	// Wait briefly for background compactor to reduce SSTable count below threshold
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		db.mu.RLock()
		count := len(db.sstables)
		db.mu.RUnlock()
		if count < 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	db.mu.RLock()
	finalCount := len(db.sstables)
	db.mu.RUnlock()
	if finalCount >= 4 {
		t.Fatalf("expected auto-compaction to keep SSTables < 4, got %d", finalCount)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Verify latest values survived auto-compaction and reopen
	db2, err := OpenDB(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	for i := 90; i < 120; i++ {
		k := fmt.Sprintf("k_%03d", i%30)
		want := fmt.Sprintf("val_%03d", i)
		if got, ok, err := db2.Get(k); err != nil || !ok || got != want {
			t.Fatalf("key %s: got (%q, %v, %v), want (%q, true, nil)", k, got, ok, err, want)
		}
	}
}

func TestCompactionRecoveryFromCrashMarker(t *testing.T) {
	t.Run("aborted compaction before commit marker leaves old tables intact", func(t *testing.T) {
		dir := t.TempDir()
		db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
		if err != nil {
			t.Fatal(err)
		}
		_ = db.Put("x", "old")
		_ = db.Flush()
		_ = db.Close()

		// Simulate partial .compact file left behind before commit marker existed
		aborted := filepath.Join(dir, "sst_000001.sst.compact")
		if err := os.WriteFile(aborted, []byte("partial"), 0644); err != nil {
			t.Fatal(err)
		}

		db2, err := OpenDB(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer db2.Close()

		if _, err := os.Stat(aborted); !os.IsNotExist(err) {
			t.Fatalf("expected leftover .compact file to be cleaned up")
		}
		if v, ok, err := db2.Get("x"); err != nil || !ok || v != "old" {
			t.Fatalf("expected x=old intact, got (%q, %v, %v)", v, ok, err)
		}
	})

	t.Run("crash after commit marker completes compaction on reopen", func(t *testing.T) {
		dir := t.TempDir()
		s1, err := WriteSSTable(filepath.Join(dir, "sst_000001.sst"), 1, []*Node{{Key: "dead", Value: "stale"}, {Key: "keep", Value: "1"}})
		if err != nil {
			t.Fatal(err)
		}
		_ = s1.Close()

		s2, err := WriteSSTable(filepath.Join(dir, "sst_000002.sst"), 2, []*Node{{Key: "dead", Tombstone: true}, {Key: "keep", Value: "2"}})
		if err != nil {
			t.Fatal(err)
		}
		_ = s2.Close()

		// Staged compacted file already wrote cleanly, commit marker exists, crash occurred before cleanup
		staged, err := WriteSSTable(filepath.Join(dir, "sst_000002.sst.compact"), 2, []*Node{{Key: "keep", Value: "2"}})
		if err != nil {
			t.Fatal(err)
		}
		_ = staged.Close()

		commitPath := filepath.Join(dir, compactCommitFile)
		if err := writeCommitMarker(commitPath, "sst_000002.sst", "sst_000002.sst.compact", []string{"sst_000001.sst", "sst_000002.sst"}); err != nil {
			t.Fatal(err)
		}

		db, err := OpenDB(dir)
		if err != nil {
			t.Fatalf("OpenDB recovery failed: %v", err)
		}
		defer db.Close()

		if files := countSSTFiles(t, dir); len(files) != 1 || files[0] != "sst_000002.sst" {
			t.Fatalf("expected only sst_000002.sst after recovery, got %v", files)
		}
		if _, err := os.Stat(commitPath); !os.IsNotExist(err) {
			t.Fatalf("expected compact.commit to be removed after recovery")
		}
		if v, ok, err := db.Get("dead"); err != nil || ok {
			t.Fatalf("deleted key resurrected or errored: (%q, %v, %v)", v, ok, err)
		}
		if v, ok, err := db.Get("keep"); err != nil || !ok || v != "2" {
			t.Fatalf("keep mismatch: (%q, %v, %v)", v, ok, err)
		}
	})

	t.Run("crash after rename but before removing commit marker keeps new table", func(t *testing.T) {
		dir := t.TempDir()
		s, err := WriteSSTable(filepath.Join(dir, "sst_000002.sst"), 2, []*Node{{Key: "keep", Value: "final"}})
		if err != nil {
			t.Fatal(err)
		}
		_ = s.Close()

		commitPath := filepath.Join(dir, compactCommitFile)
		if err := writeCommitMarker(commitPath, "sst_000002.sst", "sst_000002.sst.compact", []string{"sst_000001.sst", "sst_000002.sst"}); err != nil {
			t.Fatal(err)
		}

		db, err := OpenDB(dir)
		if err != nil {
			t.Fatalf("OpenDB recovery failed: %v", err)
		}
		defer db.Close()

		if v, ok, err := db.Get("keep"); err != nil || !ok || v != "final" {
			t.Fatalf("expected keep=final preserved, got (%q, %v, %v)", v, ok, err)
		}
	})
}

func TestCompactionConcurrentReadsWritesFlushes(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 128, CompactionThreshold: 3})
	if err != nil {
		t.Fatal(err)
	}

	const keySpace = 80
	var mu sync.Mutex
	oracle := make(map[string]string)

	var wg sync.WaitGroup
	errCh := make(chan error, 32)

	// Writers + periodic manual Compact calls running alongside background auto-compaction
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(id+1), 999))
			for step := 0; step < 120; step++ {
				k := fmt.Sprintf("key_%03d", (id*30+rng.IntN(keySpace))%keySpace)
				if step%5 == 0 {
					mu.Lock()
					if err := db.Delete(k); err != nil {
						mu.Unlock()
						errCh <- err
						return
					}
					delete(oracle, k)
					mu.Unlock()
				} else {
					v := fmt.Sprintf("w%d_s%d", id, step)
					mu.Lock()
					if err := db.Put(k, v); err != nil {
						mu.Unlock()
						errCh <- err
						return
					}
					oracle[k] = v
					mu.Unlock()
				}
				if step%25 == 0 {
					if err := db.Compact(); err != nil {
						errCh <- err
						return
					}
				}
			}
		}(w)
	}

	// Concurrent readers querying keys while flushes & compactions run
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				if _, _, err := db.Get(fmt.Sprintf("key_%03d", (id+i)%keySpace)); err != nil {
					errCh <- err
					return
				}
			}
		}(r)
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent compaction error: %v", err)
	}

	if err := db.Compact(); err != nil {
		t.Fatalf("final Compact failed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen and verify every key against oracle
	db2, err := OpenDB(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	for i := 0; i < keySpace; i++ {
		k := fmt.Sprintf("key_%03d", i)
		got, ok, err := db2.Get(k)
		if err != nil {
			t.Fatalf("key %s Get error: %v", k, err)
		}
		want, exists := oracle[k]
		if ok != exists || got != want {
			t.Fatalf("key %s: got (%q, %v), want (%q, %v)", k, got, ok, want, exists)
		}
	}
}

func TestCompactionRejectsCorruptDataBlock(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put("alpha", "clean_payload_one"); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Put("beta", "clean_payload_two"); err != nil {
		t.Fatal(err)
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	// Flip 1 byte inside sst_000001.sst's Value payload ("clean_payload_one") so OpenDB still opens.
	sst1Path := filepath.Join(dir, "sst_000001.sst")
	raw, err := os.ReadFile(sst1Path)
	if err != nil {
		t.Fatal(err)
	}
	raw[9+len("alpha")+2] ^= 0x01
	if err := os.WriteFile(sst1Path, raw, 0644); err != nil {
		t.Fatal(err)
	}

	db2, err := OpenDBWithOptions(dir, Options{CompactionThreshold: -1})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer db2.Close()

	if err := db2.Compact(); !errors.Is(err, ErrCorruptSSTable) {
		t.Fatalf("expected ErrCorruptSSTable from Compact on corrupt data block, got %v", err)
	}
}

func TestCompactionBloomSizedFromInputEntries(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenDBWithOptions(dir, Options{MemtableLimit: 64 * 1024, CompactionThreshold: -1, DisableSync: true})
	if err != nil {
		t.Fatal(err)
	}

	const tables = 3
	const perTable = 500
	for tbl := 0; tbl < tables; tbl++ {
		for j := 0; j < perTable; j++ {
			k := fmt.Sprintf("bloom_%02d_%04d", tbl, j)
			if err := db.Put(k, "val"); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}

	if err := db.Compact(); err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if len(db.sstables) != 1 {
		t.Fatalf("expected 1 SSTable, got %d", len(db.sstables))
	}
	compacted := db.sstables[0]
	// 1,500 keys at 1% FP needs ~14,378 bits (~1,800 bytes); verify Bloom isn't tiny.
	if compacted.bloom.m < 10000 {
		t.Fatalf("compacted Bloom filter too small (m=%d); expected sized from %d input entries",
			compacted.bloom.m, tables*perTable)
	}

	for tbl := 0; tbl < tables; tbl++ {
		for j := 0; j < perTable; j++ {
			k := fmt.Sprintf("bloom_%02d_%04d", tbl, j)
			if got, ok, err := db.Get(k); err != nil || !ok || got != "val" {
				t.Fatalf("key %s: got (%q, %v, %v)", k, got, ok, err)
			}
		}
	}
}
