package timberkv

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestSSTableWriteReadAndSparseBoundaries(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sst_000001.sst")

	const total = 100 // spans 7 sparse blocks (16 entries/block -> indices 0,16,32,48,64,80,96)
	entries := make([]*Node, total)
	for i := 0; i < total; i++ {
		val := fmt.Sprintf("val_%03d_%s", i, strings.Repeat("x", i%17))
		tomb := i%7 == 0
		if tomb {
			val = ""
		}
		// Double-number spacing ("k_000", "k_002", ...) leaves missing keys strictly between entries.
		entries[i] = &Node{
			Key:       fmt.Sprintf("k_%04d", i*2),
			Value:     val,
			Tombstone: tomb,
		}
	}

	sst, err := WriteSSTable(path, 1, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}
	defer sst.Close()

	// Ensure no leftover .tmp file remains
	if _, err := os.Stat(path + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("expected no .tmp file after atomic rename, got err=%v", err)
	}

	// Verify exact lookup for every entry (especially sparse boundaries 0, 15, 16, 31, 32, 95, 96, 99)
	for i, want := range entries {
		got, ok, err := sst.Get(want.Key)
		if err != nil {
			t.Fatalf("Get(%s) error: %v", want.Key, err)
		}
		if !ok || got.Value != want.Value || got.Tombstone != want.Tombstone {
			t.Fatalf("entry %d (%s): got (%+v, ok=%v), want (val=%q, tomb=%v)",
				i, want.Key, got, ok, want.Value, want.Tombstone)
		}
	}

	// Missing keys: before minKey, strictly between keys (odd numbers), and after maxKey
	missingKeys := []string{"a_before_min", "k_0001", "k_0031", "k_0033", "k_0197", "z_after_max"}
	for _, mk := range missingKeys {
		got, ok, err := sst.Get(mk)
		if err != nil {
			t.Fatalf("Get(%s) missing key error: %v", mk, err)
		}
		if ok || got != nil {
			t.Fatalf("expected missing key %q, got (%+v, %v)", mk, got, ok)
		}
	}

	// Verify full round-trip via Entries()
	roundTrip, err := sst.Entries()
	if err != nil {
		t.Fatalf("Entries() failed: %v", err)
	}
	if len(roundTrip) != total {
		t.Fatalf("Entries() len=%d, want %d", len(roundTrip), total)
	}
	for i := range entries {
		if roundTrip[i].Key != entries[i].Key ||
			roundTrip[i].Value != entries[i].Value ||
			roundTrip[i].Tombstone != entries[i].Tombstone {
			t.Fatalf("Entries[%d] mismatch: got %+v, want %+v", i, roundTrip[i], entries[i])
		}
	}
}

func TestSSTableReopenAndCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sst_000002.sst")

	if _, err := WriteSSTable(path, 2, nil); err == nil {
		t.Fatalf("expected WriteSSTable(nil) to fail")
	}

	// Unsorted entries must be rejected
	if _, err := WriteSSTable(path, 2, []*Node{{Key: "b"}, {Key: "a"}}); err == nil {
		t.Fatalf("expected WriteSSTable with unsorted keys to fail")
	}

	entries := []*Node{
		{Key: "alpha", Value: "1"},
		{Key: "omega", Value: "2"},
	}
	sst, err := WriteSSTable(path, 2, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}
	if err := sst.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	reopened, err := OpenSSTable(path, 2)
	if err != nil {
		t.Fatalf("OpenSSTable failed: %v", err)
	}
	if node, ok, err := reopened.Get("omega"); err != nil || !ok || node.Value != "2" {
		t.Fatalf("reopened Get(omega): got (%+v, %v, %v)", node, ok, err)
	}
	_ = reopened.Close()

	// Corrupt footer magic bytes
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	raw[len(raw)-1] ^= 0xFF
	if err := os.WriteFile(path, raw, 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if _, err := OpenSSTable(path, 2); !errors.Is(err, ErrCorruptSSTable) {
		t.Fatalf("expected ErrCorruptSSTable for bad magic, got %v", err)
	}

	// File smaller than footer
	shortPath := filepath.Join(dir, "tiny.sst")
	if err := os.WriteFile(shortPath, []byte("tiny"), 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if _, err := OpenSSTable(shortPath, 3); !errors.Is(err, ErrCorruptSSTable) {
		t.Fatalf("expected ErrCorruptSSTable for tiny file, got %v", err)
	}
}

func TestSSTableConcurrentReads(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sst_000003.sst")

	const n = 200
	entries := make([]*Node, n)
	for i := 0; i < n; i++ {
		entries[i] = &Node{
			Key:   fmt.Sprintf("key_%04d", i),
			Value: fmt.Sprintf("val_%04d", i),
		}
	}
	sst, err := WriteSSTable(path, 3, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}
	defer sst.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 8*n)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < n; i++ {
				k := fmt.Sprintf("key_%04d", i)
				node, ok, err := sst.Get(k)
				if err != nil || !ok || node.Value != fmt.Sprintf("val_%04d", i) {
					errCh <- fmt.Errorf("key %s: got (%+v, ok=%v, err=%v)", k, node, ok, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}
}

func TestSSTableBloomSkipsDiskRead(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sst_bloom.sst")

	const n = 200
	entries := make([]*Node, n)
	for i := 0; i < n; i++ {
		entries[i] = &Node{
			Key:   fmt.Sprintf("k_%04d", i*2),
			Value: fmt.Sprintf("v_%04d", i),
		}
	}

	sst, err := WriteSSTable(path, 4, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}

	// Find a key strictly inside [minKey, maxKey] that the Bloom filter rejects.
	var bloomRejected string
	for i := 0; i < n; i++ {
		cand := fmt.Sprintf("k_%04d", i*2+1)
		if cand > sst.minKey && cand < sst.maxKey && !sst.bloom.MayContain(cand) {
			bloomRejected = cand
			break
		}
	}
	if bloomRejected == "" {
		_ = sst.Close()
		t.Fatalf("expected at least one absent key inside range to be rejected by Bloom filter")
	}

	// Close the underlying file handle: if Get touches disk, ReadAt returns an error.
	if err := sst.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	if node, ok, err := sst.Get(bloomRejected); err != nil || ok || node != nil {
		t.Fatalf("expected Bloom-rejected key %q to skip disk cleanly, got (%+v, ok=%v, err=%v)",
			bloomRejected, node, ok, err)
	}

	// Confirm a real present key would indeed hit disk (returning closed-file error).
	if _, _, err := sst.Get("k_0000"); err == nil {
		t.Fatalf("expected present key lookup on closed SSTable to fail on disk read")
	}
}

func TestSSTableChecksumsFlipOneBytePerSection(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sst_crc.sst")

	const n = 40 // spans 3 sparse blocks (0..15, 16..31, 32..39)
	entries := make([]*Node, n)
	for i := 0; i < n; i++ {
		entries[i] = &Node{
			Key:   fmt.Sprintf("k_%04d", i),
			Value: fmt.Sprintf("value_payload_%04d", i),
		}
	}

	sst, err := WriteSSTable(path, 10, entries)
	if err != nil {
		t.Fatalf("WriteSSTable failed: %v", err)
	}

	// Capture section boundaries before closing.
	dataEnd := sst.dataEnd
	block1Off := sst.index[1].Offset
	_ = sst.Close()

	orig, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	copyAndFlip := func(name string, offset int64) string {
		p := filepath.Join(dir, name+".sst")
		buf := append([]byte(nil), orig...)
		buf[offset] ^= 0x01
		if err := os.WriteFile(p, buf, 0644); err != nil {
			t.Fatal(err)
		}
		return p
	}

	t.Run("flip byte in data block 0 payload breaks Get and Entries", func(t *testing.T) {
		// Byte 9 + len("k_0000") + 2 is strictly inside entry 0's Value string (not lengths).
		p := copyAndFlip("corrupt_block0", 9+6+2)
		s, err := OpenSSTable(p, 10)
		if err != nil {
			t.Fatalf("OpenSSTable should still open when only data block 0 is corrupt: %v", err)
		}
		defer s.Close()

		if _, _, err := s.Get("k_0000"); !errors.Is(err, ErrCorruptSSTable) {
			t.Fatalf("expected ErrCorruptSSTable from Get on block 0, got %v", err)
		}
		// Block 1 must still read cleanly if only block 0 is corrupted.
		if node, ok, err := s.Get("k_0016"); err != nil || !ok || node.Value != "value_payload_0016" {
			t.Fatalf("expected unaffected block 1 to succeed, got (%+v, %v, %v)", node, ok, err)
		}
		if _, err := s.Entries(); !errors.Is(err, ErrCorruptSSTable) {
			t.Fatalf("expected ErrCorruptSSTable from Entries/iterator, got %v", err)
		}
	})

	t.Run("flip byte in data block 1 payload breaks Get", func(t *testing.T) {
		p := copyAndFlip("corrupt_block1", block1Off+9+6+2)
		s, err := OpenSSTable(p, 10)
		if err != nil {
			t.Fatalf("OpenSSTable failed: %v", err)
		}
		defer s.Close()

		if _, _, err := s.Get("k_0016"); !errors.Is(err, ErrCorruptSSTable) {
			t.Fatalf("expected ErrCorruptSSTable from Get on block 1, got %v", err)
		}
	})

	t.Run("flip byte in bloom filter bitset breaks OpenSSTable", func(t *testing.T) {
		// dataEnd + 5 lands inside the raw Bloom filter bitset (not its header).
		p := copyAndFlip("corrupt_bloom", dataEnd+5)
		if s, err := OpenSSTable(p, 10); !errors.Is(err, ErrCorruptSSTable) {
			if s != nil {
				_ = s.Close()
			}
			t.Fatalf("expected ErrCorruptSSTable for flipped bloom bitset byte, got %v", err)
		}
	})

	t.Run("flip byte in sparse index section breaks OpenSSTable", func(t *testing.T) {
		// Flip 1 byte inside maxKey (right before the 4B index CRC) so only index CRC catches it.
		indexFlip := int64(len(orig)) - int64(sstFooterSize) - int64(sstCRCSize) - 2
		p := copyAndFlip("corrupt_index", indexFlip)
		if s, err := OpenSSTable(p, 10); !errors.Is(err, ErrCorruptSSTable) {
			if s != nil {
				_ = s.Close()
			}
			t.Fatalf("expected ErrCorruptSSTable for flipped sparse index byte, got %v", err)
		}
	})

	t.Run("flip byte in footer breaks OpenSSTable", func(t *testing.T) {
		// Byte 17 of footer is inside entryCount (still > 0 after flipping bit 0, so only footer CRC catches it!).
		footerFlip := int64(len(orig)) - int64(sstFooterSize) + 17
		p := copyAndFlip("corrupt_footer", footerFlip)
		if s, err := OpenSSTable(p, 10); !errors.Is(err, ErrCorruptSSTable) {
			if s != nil {
				_ = s.Close()
			}
			t.Fatalf("expected ErrCorruptSSTable for flipped footer byte, got %v", err)
		}
	})
}

func TestSSTableRejectsLegacyMagic(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name  string
		magic uint32
	}{
		{"v1_TMBR", 0x544D4252},
		{"v2_TMBS", 0x544D4253},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, tc.name+".sst")
			buf := make([]byte, 80)
			// Put legacy magic in final 4 bytes just like v1/v2 SSTables.
			buf[len(buf)-4] = byte(tc.magic)
			buf[len(buf)-3] = byte(tc.magic >> 8)
			buf[len(buf)-2] = byte(tc.magic >> 16)
			buf[len(buf)-1] = byte(tc.magic >> 24)
			if err := os.WriteFile(p, buf, 0644); err != nil {
				t.Fatal(err)
			}

			_, err := OpenSSTable(p, 1)
			if !errors.Is(err, ErrCorruptSSTable) {
				t.Fatalf("expected ErrCorruptSSTable, got %v", err)
			}
			if !strings.Contains(strings.ToLower(err.Error()), "legacy") &&
				!strings.Contains(strings.ToLower(err.Error()), "unsupported") {
				t.Fatalf("expected clear legacy format message, got: %v", err)
			}
		})
	}
}

func TestSSTableWriterIncremental(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "inc.sst")

	// Empty writer cannot Finish and cleans up .tmp.
	emptyW, err := NewSSTableWriter(filepath.Join(dir, "empty.sst"), 10)
	if err != nil {
		t.Fatalf("NewSSTableWriter failed: %v", err)
	}
	if err := emptyW.Finish(); err == nil {
		t.Fatalf("expected empty Finish to fail")
	}
	if _, err := os.Stat(filepath.Join(dir, "empty.sst.tmp")); !os.IsNotExist(err) {
		t.Fatalf("expected empty .tmp cleaned up")
	}

	// Abort cleans up partial .tmp file.
	abortPath := filepath.Join(dir, "aborted.sst")
	abortW, err := NewSSTableWriter(abortPath, 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := abortW.Add(&Node{Key: "a", Value: "1"}); err != nil {
		t.Fatal(err)
	}
	abortW.Abort()
	if _, err := os.Stat(abortPath + ".tmp"); !os.IsNotExist(err) {
		t.Fatalf("expected aborted .tmp removed")
	}

	// Incremental stream across multiple sparse blocks + unsorted key guard.
	w, err := NewSSTableWriter(path, 40)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Abort()

	for i := 0; i < 40; i++ {
		if err := w.Add(&Node{
			Key:   fmt.Sprintf("k_%04d", i),
			Value: fmt.Sprintf("v_%04d", i),
		}); err != nil {
			t.Fatalf("Add(%d) failed: %v", i, err)
		}
	}
	if err := w.Add(&Node{Key: "k_0039", Value: "dup"}); err == nil {
		t.Fatalf("expected duplicate key Add to fail")
	}
	if err := w.Add(&Node{Key: "k_0010", Value: "out_of_order"}); err == nil {
		t.Fatalf("expected out-of-order key Add to fail")
	}
	if w.Count() != 40 {
		t.Fatalf("expected Count()=40, got %d", w.Count())
	}
	if err := w.Finish(); err != nil {
		t.Fatalf("Finish failed: %v", err)
	}
	// Abort after Finish must be a safe no-op.
	w.Abort()

	sst, err := OpenSSTable(path, 1)
	if err != nil {
		t.Fatalf("OpenSSTable failed: %v", err)
	}
	defer sst.Close()

	for i := 0; i < 40; i++ {
		k := fmt.Sprintf("k_%04d", i)
		node, ok, err := sst.Get(k)
		if err != nil || !ok || node.Value != fmt.Sprintf("v_%04d", i) {
			t.Fatalf("Get(%s): got (%+v, ok=%v, err=%v)", k, node, ok, err)
		}
	}
}
