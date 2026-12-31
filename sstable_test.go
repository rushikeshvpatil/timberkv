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
