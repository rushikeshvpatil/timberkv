package timberkv

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestWALAppendAndReplayRecovery(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	w, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL failed: %v", err)
	}

	// Simulate mutations arriving in order (including overwrites, empty values, and deletes)
	if err := w.Append("user:1", "alice", false); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := w.Append("user:2", "bob\nwith\nnewlines", false); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := w.Append("user:1", "alice_v2", false); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := w.Append("user:2", "", true); err != nil {
		t.Fatalf("Append delete failed: %v", err)
	}
	if err := w.Append("empty", "", false); err != nil {
		t.Fatalf("Append empty value failed: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen WAL into a brand-new SkipList (simulating restart after crash)
	w2, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("reopen OpenWAL failed: %v", err)
	}
	defer w2.Close()

	recovered := NewSkipList()
	if err := w2.Replay(recovered); err != nil {
		t.Fatalf("Replay failed: %v", err)
	}

	if n, ok := recovered.Get("user:1"); !ok || n.Value != "alice_v2" || n.Tombstone {
		t.Fatalf("user:1 mismatch: got (%+v, ok=%v)", n, ok)
	}
	if n, ok := recovered.Get("user:2"); !ok || !n.Tombstone {
		t.Fatalf("user:2 should be tombstone: got (%+v, ok=%v)", n, ok)
	}
	if n, ok := recovered.Get("empty"); !ok || n.Value != "" || n.Tombstone {
		t.Fatalf("empty key mismatch: got (%+v, ok=%v)", n, ok)
	}
}

func TestWALTornWriteRecovery(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	w, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL failed: %v", err)
	}
	if err := w.Append("good_1", "value_1", false); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := w.Append("good_2", "value_2", false); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	_ = w.Close()

	// Simulate crash mid-write by appending partial truncated bytes to the end of wal.log
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open raw wal failed: %v", err)
	}
	if _, err := f.Write([]byte{0x01, 0x02, 0x03, 0x04, 0x05}); err != nil {
		t.Fatalf("append torn tail failed: %v", err)
	}
	_ = f.Close()

	w2, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer w2.Close()

	recovered := NewSkipList()
	if err := w2.Replay(recovered); err != nil {
		t.Fatalf("Replay should survive torn tail: %v", err)
	}

	// Verify both valid records survived and we can cleanly append new records after truncation
	if n, ok := recovered.Get("good_1"); !ok || n.Value != "value_1" {
		t.Fatalf("missing good_1: (%+v, ok=%v)", n, ok)
	}
	if n, ok := recovered.Get("good_2"); !ok || n.Value != "value_2" {
		t.Fatalf("missing good_2: (%+v, ok=%v)", n, ok)
	}
	if err := w2.Append("good_3", "value_3", false); err != nil {
		t.Fatalf("append after torn recovery failed: %v", err)
	}

	recoveredAgain := NewSkipList()
	if err := w2.Replay(recoveredAgain); err != nil {
		t.Fatalf("second Replay failed: %v", err)
	}
	if n, ok := recoveredAgain.Get("good_3"); !ok || n.Value != "value_3" {
		t.Fatalf("missing good_3 after recovery append: (%+v, ok=%v)", n, ok)
	}
}

func TestWALDetectsBitCorruption(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	w, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL failed: %v", err)
	}
	if err := w.Append("key", "secret_data", false); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	_ = w.Close()

	// Flip 1 byte in the payload
	data, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	data[len(data)-1] ^= 0xFF
	if err := os.WriteFile(walPath, data, 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	w2, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer w2.Close()

	if err := w2.Replay(NewSkipList()); !errors.Is(err, ErrCorruptWAL) {
		t.Fatalf("expected ErrCorruptWAL, got %v", err)
	}
}

func TestWALReset(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	w, err := OpenWAL(walPath)
	if err != nil {
		t.Fatalf("OpenWAL failed: %v", err)
	}
	defer w.Close()

	if err := w.Append("old_key", "old_val", false); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	if err := w.Reset(); err != nil {
		t.Fatalf("Reset failed: %v", err)
	}

	sl := NewSkipList()
	if err := w.Replay(sl); err != nil {
		t.Fatalf("Replay after Reset failed: %v", err)
	}
	if len(sl.Entries()) != 0 {
		t.Fatalf("expected empty skiplist after Reset, got %d entries", len(sl.Entries()))
	}

	if err := w.Append("fresh_key", "fresh_val", false); err != nil {
		t.Fatalf("Append after Reset failed: %v", err)
	}
	sl2 := NewSkipList()
	if err := w.Replay(sl2); err != nil {
		t.Fatalf("Replay after Reset+Append failed: %v", err)
	}
	if n, ok := sl2.Get("fresh_key"); !ok || n.Value != "fresh_val" {
		t.Fatalf("fresh_key mismatch: (%+v, ok=%v)", n, ok)
	}
}

type failingWALFile struct {
	*os.File
	writeHook    func(p []byte) (int, error)
	truncateHook func(size int64) error
	syncHook     func() error
	closeHook    func() error
}

func (f *failingWALFile) Write(p []byte) (int, error) {
	if f.writeHook != nil {
		return f.writeHook(p)
	}
	return f.File.Write(p)
}

func (f *failingWALFile) Truncate(size int64) error {
	if f.truncateHook != nil {
		return f.truncateHook(size)
	}
	return f.File.Truncate(size)
}

func (f *failingWALFile) Sync() error {
	if f.syncHook != nil {
		return f.syncHook()
	}
	return f.File.Sync()
}

func (f *failingWALFile) Close() error {
	if f.closeHook != nil {
		return f.closeHook()
	}
	return f.File.Close()
}

func TestWALAppendPartialAndFailedWriteRollback(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	rawFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	fw := &failingWALFile{File: rawFile}
	w, err := newWALFromFile(fw, true)
	if err != nil {
		_ = rawFile.Close()
		t.Fatal(err)
	}

	// 1. Write a clean record first and record its offset.
	if err := w.Append("k1", "v1", false); err != nil {
		_ = w.Close()
		t.Fatal(err)
	}
	info1, err := rawFile.Stat()
	if err != nil {
		_ = w.Close()
		t.Fatal(err)
	}
	goodSize := info1.Size()

	// 2. Inject a partial write (writes 5 garbage bytes, then returns error).
	errWrite := errors.New("injected partial write failure")
	fw.writeHook = func(p []byte) (int, error) {
		n, _ := rawFile.Write(p[:5])
		return n, errWrite
	}
	if err := w.Append("k2", "v2_should_rollback", false); !errors.Is(err, errWrite) {
		_ = w.Close()
		t.Fatalf("expected injected write error, got %v", err)
	}

	// Partial bytes must have been truncated back to goodSize.
	infoAfter, err := rawFile.Stat()
	if err != nil {
		_ = w.Close()
		t.Fatal(err)
	}
	if infoAfter.Size() != goodSize {
		_ = w.Close()
		t.Fatalf("expected file truncated back to %d bytes, got %d", goodSize, infoAfter.Size())
	}

	// 3. Subsequent healthy Append must succeed cleanly right after goodSize.
	fw.writeHook = nil
	if err := w.Append("k3", "v3", false); err != nil {
		_ = w.Close()
		t.Fatalf("Append after rollback failed: %v", err)
	}
	_ = w.Close()

	// Reopen and replay: k1 and k3 must recover without corruption; k2 must be absent.
	w2, err := OpenWAL(walPath)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()

	sl := NewSkipList()
	if err := w2.Replay(sl); err != nil {
		t.Fatalf("Replay failed after partial write rollback: %v", err)
	}
	if n, ok := sl.Get("k1"); !ok || n.Value != "v1" {
		t.Fatalf("k1 mismatch: (%+v, ok=%v)", n, ok)
	}
	if _, ok := sl.Get("k2"); ok {
		t.Fatalf("rolled-back k2 should not exist")
	}
	if n, ok := sl.Get("k3"); !ok || n.Value != "v3" {
		t.Fatalf("k3 mismatch: (%+v, ok=%v)", n, ok)
	}
}

func TestWALAppendTruncateAndSyncFailuresRejectFurtherWrites(t *testing.T) {
	t.Run("truncate failure during rollback rejects all further writes", func(t *testing.T) {
		dir := t.TempDir()
		walPath := filepath.Join(dir, "wal.log")
		rawFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0644)
		if err != nil {
			t.Fatal(err)
		}
		fw := &failingWALFile{File: rawFile}
		w, err := newWALFromFile(fw, true)
		if err != nil {
			_ = rawFile.Close()
			t.Fatal(err)
		}
		defer w.Close()

		if err := w.Append("k1", "v1", false); err != nil {
			t.Fatal(err)
		}

		fw.writeHook = func(p []byte) (int, error) {
			n, _ := rawFile.Write(p[:4])
			return n, errors.New("write failed")
		}
		fw.truncateHook = func(int64) error {
			return errors.New("truncate failed")
		}

		if err := w.Append("k2", "v2", false); !errors.Is(err, ErrWALFailed) {
			t.Fatalf("expected ErrWALFailed when rollback truncate fails, got %v", err)
		}

		// Even after clearing hooks, all further writes must be rejected.
		fw.writeHook = nil
		fw.truncateHook = nil
		if err := w.Append("k3", "v3", false); !errors.Is(err, ErrWALFailed) {
			t.Fatalf("expected subsequent Append rejected with ErrWALFailed, got %v", err)
		}
	})

	t.Run("fsync failure rejects all further writes", func(t *testing.T) {
		dir := t.TempDir()
		walPath := filepath.Join(dir, "wal.log")
		rawFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0644)
		if err != nil {
			t.Fatal(err)
		}
		fw := &failingWALFile{File: rawFile}
		w, err := newWALFromFile(fw, true)
		if err != nil {
			_ = rawFile.Close()
			t.Fatal(err)
		}
		defer w.Close()

		if err := w.Append("k1", "v1", false); err != nil {
			t.Fatal(err)
		}

		fw.syncHook = func() error {
			return errors.New("fsync EIO")
		}
		if err := w.Append("k2", "v2", false); !errors.Is(err, ErrWALFailed) {
			t.Fatalf("expected ErrWALFailed on fsync failure, got %v", err)
		}

		// Even after clearing syncHook, further writes must still be rejected.
		fw.syncHook = nil
		if err := w.Append("k3", "v3", false); !errors.Is(err, ErrWALFailed) {
			t.Fatalf("expected subsequent Append rejected with ErrWALFailed after fsync error, got %v", err)
		}
	})
}
