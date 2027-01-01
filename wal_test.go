package timberkv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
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

func buildLegacyV1WALBytes(records []struct {
	key, val  string
	tombstone bool
}) []byte {
	var out []byte
	for _, r := range records {
		buf := make([]byte, 13+len(r.key)+len(r.val))
		binary.LittleEndian.PutUint32(buf[4:8], uint32(len(r.key)))
		binary.LittleEndian.PutUint32(buf[8:12], uint32(len(r.val)))
		if r.tombstone {
			buf[12] = 1
		}
		copy(buf[13:], r.key)
		copy(buf[13+len(r.key):], r.val)
		crc := crc32.ChecksumIEEE(buf[4:])
		binary.LittleEndian.PutUint32(buf[0:4], crc)
		out = append(out, buf...)
	}
	return out
}

func TestWALRejectsCorruptKeyLenAndHeaderPreservingRecords(t *testing.T) {
	t.Run("new format corrupt KeyLen of first record returns ErrCorruptWAL and leaves file unchanged", func(t *testing.T) {
		dir := t.TempDir()
		walPath := filepath.Join(dir, "wal_000001.log")

		w, err := OpenWAL(walPath)
		if err != nil {
			t.Fatal(err)
		}
		_ = w.Append("k1", "val1", false)
		_ = w.Append("k2", "val2", false)
		_ = w.Append("k3", "val3", false)
		_ = w.Close()

		raw, err := os.ReadFile(walPath)
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) <= walFileHeaderSize+17 {
			t.Fatalf("expected versioned WAL larger than file+record headers, got %d bytes", len(raw))
		}
		// Corrupt KeyLen MSB in the first v2 record ([12B file header][4B HeaderCRC][4B KeyLen]).
		corrupt := bytes.Clone(raw)
		corrupt[walFileHeaderSize+7] ^= 0x80
		if err := os.WriteFile(walPath, corrupt, 0644); err != nil {
			t.Fatal(err)
		}

		w2, err := OpenWAL(walPath)
		if err != nil {
			t.Fatal(err)
		}
		defer w2.Close()

		if err := w2.Replay(NewSkipList()); !errors.Is(err, ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL when first record KeyLen corrupted, got %v", err)
		}

		after, err := os.ReadFile(walPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(after, corrupt) {
			t.Fatalf("corrupt WAL file must remain unchanged (len before=%d after=%d)", len(corrupt), len(after))
		}
	})

	t.Run("new format rejects corrupt ValLen, Tombstone, HeaderCRC, PayloadCRC, mid-file zeros, and bad file headers", func(t *testing.T) {
		makeWAL := func(t *testing.T) (string, []byte) {
			t.Helper()
			p := filepath.Join(t.TempDir(), "wal_000001.log")
			w, err := OpenWAL(p)
			if err != nil {
				t.Fatal(err)
			}
			_ = w.Append("k1", "v1", false)
			_ = w.Append("k2", "v2", false)
			_ = w.Close()
			raw, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			return p, raw
		}

		cases := []struct {
			name   string
			mutate func([]byte) []byte
		}{
			{
				name: "corrupt ValLen MSB in record 1",
				mutate: func(b []byte) []byte {
					out := bytes.Clone(b)
					out[walFileHeaderSize+11] ^= 0x80
					return out
				},
			},
			{
				name: "corrupt Tombstone in record 1",
				mutate: func(b []byte) []byte {
					out := bytes.Clone(b)
					out[walFileHeaderSize+12] = 1
					return out
				},
			},
			{
				name: "corrupt HeaderCRC in record 1",
				mutate: func(b []byte) []byte {
					out := bytes.Clone(b)
					out[walFileHeaderSize] ^= 0x01
					return out
				},
			},
			{
				name: "corrupt PayloadCRC in record 1",
				mutate: func(b []byte) []byte {
					out := bytes.Clone(b)
					out[walFileHeaderSize+13] ^= 0x01
					return out
				},
			},
			{
				name: "mid-file zeroed header followed by non-zero bytes",
				mutate: func(b []byte) []byte {
					out := bytes.Clone(b)
					out = append(out, make([]byte, 20)...)
					out = append(out, 0x42)
					return out
				},
			},
			{
				name: "bad WAL version in file header",
				mutate: func(b []byte) []byte {
					out := bytes.Clone(b)
					out[4] = 99
					return out
				},
			},
			{
				name: "flipped bit in WAL magic",
				mutate: func(b []byte) []byte {
					out := bytes.Clone(b)
					out[0] ^= 0x01
					return out
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				p, raw := makeWAL(t)
				mutated := tc.mutate(raw)
				if err := os.WriteFile(p, mutated, 0644); err != nil {
					t.Fatal(err)
				}
				w, err := OpenWAL(p)
				if err != nil {
					t.Fatal(err)
				}
				defer w.Close()

				if err := w.Replay(NewSkipList()); !errors.Is(err, ErrCorruptWAL) {
					t.Fatalf("expected ErrCorruptWAL, got %v", err)
				}
				after, err := os.ReadFile(p)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(after, mutated) {
					t.Fatalf("expected corrupt file left unchanged (len %d vs %d)", len(after), len(mutated))
				}
			})
		}
	})

	t.Run("new format truncates only real torn tails", func(t *testing.T) {
		buildTwoRecords := func(t *testing.T) (string, int64) {
			t.Helper()
			p := filepath.Join(t.TempDir(), "wal_000001.log")
			w, err := OpenWAL(p)
			if err != nil {
				t.Fatal(err)
			}
			_ = w.Append("a", "one", false)
			_ = w.Append("b", "two", false)
			_ = w.Close()
			info, err := os.Stat(p)
			if err != nil {
				t.Fatal(err)
			}
			return p, info.Size()
		}

		t.Run("incomplete header tail", func(t *testing.T) {
			p, goodSize := buildTwoRecords(t)
			f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND, 0644)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = f.Write([]byte{1, 2, 3, 4, 5, 6, 7, 8})
			_ = f.Close()

			w, err := OpenWAL(p)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			sl := NewSkipList()
			if err := w.Replay(sl); err != nil {
				t.Fatal(err)
			}
			info, _ := os.Stat(p)
			if info.Size() != goodSize {
				t.Fatalf("expected truncation to %d, got %d", goodSize, info.Size())
			}
			if n, ok := sl.Get("a"); !ok || n.Value != "one" {
				t.Fatalf("a missing: %+v", n)
			}
			if n, ok := sl.Get("b"); !ok || n.Value != "two" {
				t.Fatalf("b missing: %+v", n)
			}
		})

		t.Run("incomplete payload with valid header tail", func(t *testing.T) {
			p, goodSize := buildTwoRecords(t)
			// Append a 3rd complete record, then chop off its last 3 bytes to create a torn payload with valid HeaderCRC.
			w, err := OpenWAL(p)
			if err != nil {
				t.Fatal(err)
			}
			_ = w.Append("c", "longer_value_payload", false)
			_ = w.Close()

			info, _ := os.Stat(p)
			if err := os.Truncate(p, info.Size()-3); err != nil {
				t.Fatal(err)
			}

			w2, err := OpenWAL(p)
			if err != nil {
				t.Fatal(err)
			}
			defer w2.Close()
			sl := NewSkipList()
			if err := w2.Replay(sl); err != nil {
				t.Fatalf("expected valid-header torn payload truncated cleanly, got %v", err)
			}
			infoAfter, _ := os.Stat(p)
			if infoAfter.Size() != goodSize {
				t.Fatalf("expected truncation to %d, got %d", goodSize, infoAfter.Size())
			}
			if _, ok := sl.Get("c"); ok {
				t.Fatalf("torn record c should not be replayed")
			}
		})

		t.Run("zero-filled tail", func(t *testing.T) {
			p, goodSize := buildTwoRecords(t)
			f, err := os.OpenFile(p, os.O_WRONLY|os.O_APPEND, 0644)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = f.Write(make([]byte, 64))
			_ = f.Close()

			w, err := OpenWAL(p)
			if err != nil {
				t.Fatal(err)
			}
			defer w.Close()
			sl := NewSkipList()
			if err := w.Replay(sl); err != nil {
				t.Fatalf("expected zero-filled tail truncated cleanly, got %v", err)
			}
			info, _ := os.Stat(p)
			if info.Size() != goodSize {
				t.Fatalf("expected truncation to %d, got %d", goodSize, info.Size())
			}
			if err := w.Append("c", "three", false); err != nil {
				t.Fatalf("Append after zero-tail truncation failed: %v", err)
			}
		})
	})

	t.Run("legacy v1 format still recovers valid files, torn tails, and detects corruption", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		legacyBytes := buildLegacyV1WALBytes([]struct {
			key, val  string
			tombstone bool
		}{
			{key: "k1", val: "v1"},
			{key: "del", val: "old"},
			{key: "del", val: "", tombstone: true},
			{key: "k2", val: ""},
		})
		if err := os.WriteFile(p, append(bytes.Clone(legacyBytes), make([]byte, 32)...), 0644); err != nil {
			t.Fatal(err)
		}

		w, err := OpenWAL(p)
		if err != nil {
			t.Fatal(err)
		}
		sl := NewSkipList()
		if err := w.Replay(sl); err != nil {
			_ = w.Close()
			t.Fatalf("legacy Replay failed: %v", err)
		}
		if n, ok := sl.Get("k1"); !ok || n.Value != "v1" {
			_ = w.Close()
			t.Fatalf("legacy k1 mismatch: %+v", n)
		}
		if n, ok := sl.Get("del"); !ok || !n.Tombstone {
			_ = w.Close()
			t.Fatalf("legacy tombstone mismatch: %+v", n)
		}
		if n, ok := sl.Get("k2"); !ok || n.Value != "" {
			_ = w.Close()
			t.Fatalf("legacy empty value mismatch: %+v", n)
		}
		// Continuing to append before rotation/reset keeps legacy segment consistent.
		if err := w.Append("k3", "v3", false); err != nil {
			_ = w.Close()
			t.Fatalf("legacy Append failed: %v", err)
		}
		_ = w.Close()

		w2, err := OpenWAL(p)
		if err != nil {
			t.Fatal(err)
		}
		sl2 := NewSkipList()
		if err := w2.Replay(sl2); err != nil {
			_ = w2.Close()
			t.Fatalf("reopened legacy Replay failed: %v", err)
		}
		_ = w2.Close()
		if n, ok := sl2.Get("k3"); !ok || n.Value != "v3" {
			t.Fatalf("legacy k3 lost after append+reopen: %+v", n)
		}

		// Invalid legacy tombstone flag must return ErrCorruptWAL without truncating.
		badLegacy := bytes.Clone(legacyBytes)
		badLegacy[12] = 7
		if err := os.WriteFile(p, badLegacy, 0644); err != nil {
			t.Fatal(err)
		}
		w3, err := OpenWAL(p)
		if err != nil {
			t.Fatal(err)
		}
		defer w3.Close()
		if err := w3.Replay(NewSkipList()); !errors.Is(err, ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL on bad legacy tombstone, got %v", err)
		}
		after, _ := os.ReadFile(p)
		if !bytes.Equal(after, badLegacy) {
			t.Fatalf("expected bad legacy file left unchanged")
		}

		// Legacy payload byte flip must also return ErrCorruptWAL without modifying the file.
		badPayloadLegacy := bytes.Clone(legacyBytes)
		badPayloadLegacy[14] ^= 0xFF
		if err := os.WriteFile(p, badPayloadLegacy, 0644); err != nil {
			t.Fatal(err)
		}
		w4, err := OpenWAL(p)
		if err != nil {
			t.Fatal(err)
		}
		defer w4.Close()
		if err := w4.Replay(NewSkipList()); !errors.Is(err, ErrCorruptWAL) {
			t.Fatalf("expected ErrCorruptWAL on corrupt legacy payload, got %v", err)
		}
		afterPayload, _ := os.ReadFile(p)
		if !bytes.Equal(afterPayload, badPayloadLegacy) {
			t.Fatalf("expected corrupt legacy file left unchanged")
		}
	})
}
