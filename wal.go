package timberkv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

// walHeaderSize is the fixed 13-byte prefix of every WAL record:
// [4B CRC32][4B KeyLen][4B ValLen][1B Tombstone]
const walHeaderSize = 13

var (
	// ErrCorruptWAL indicates a WAL record failed checksum verification.
	ErrCorruptWAL = errors.New("wal: corrupt record checksum")
	// ErrWALFailed indicates the WAL entered a failed state after an unrecoverable
	// truncation or fsync error and rejects all subsequent writes.
	ErrWALFailed = errors.New("wal: write failed")
)

type walFile interface {
	io.Reader
	io.Writer
	io.Seeker
	Stat() (os.FileInfo, error)
	Truncate(size int64) error
	Sync() error
	Close() error
}

// WAL is an append-only binary log that persists writes before they hit the MemTable.
// Version compatibility note: downgrading a database directory containing wal_*.log
// segments to an older build is unsupported because older builds only replay wal.log
// and ignore numbered wal_*.log files.
type WAL struct {
	file       walFile
	sync       bool
	goodOffset int64
	writeErr   error
	closed     bool
}

// OpenWAL opens an existing WAL file or creates a new one with fsync enabled on every write.
func OpenWAL(path string) (*WAL, error) {
	return OpenWALWithSync(path, true)
}

// OpenWALWithSync opens or creates a WAL file, optionally skipping per-write fsync when syncWrites is false.
func OpenWALWithSync(path string, syncWrites bool) (*WAL, error) {
	return OpenWALWithDirSync(path, syncWrites, defaultSyncDir)
}

// OpenWALWithDirSync opens or creates a WAL file and calls syncDir if the file was newly created.
func OpenWALWithDirSync(path string, syncWrites bool, syncDir func(string) error) (*WAL, error) {
	_, statErr := os.Stat(path)
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return nil, statErr
	}
	created := errors.Is(statErr, os.ErrNotExist)

	// Open without O_APPEND so Truncate succeeds on Windows; position cursor at EOF for writes.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	w, err := newWALFromFile(f, syncWrites)
	if err != nil {
		_ = f.Close()
		if created {
			_ = os.Remove(path)
		}
		return nil, err
	}
	if created && syncDir != nil {
		if err := syncDir(filepath.Dir(path)); err != nil {
			_ = f.Close()
			_ = os.Remove(path)
			return nil, err
		}
	}
	return w, nil
}

func newWALFromFile(f walFile, syncWrites bool) (*WAL, error) {
	endOffset, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, err
	}
	return &WAL{
		file:       f,
		sync:       syncWrites,
		goodOffset: endOffset,
	}, nil
}

// Append writes one mutation record to disk and fsyncs it when sync is enabled.
// A failed or partial write is truncated back to the last good offset so later
// writes do not follow torn bytes. If rollback truncation or fsync fails, all
// subsequent writes are rejected; if fsync fails after a write to the OS page
// cache, that record may or may not survive a restart.
func (w *WAL) Append(key, value string, tombstone bool) error {
	if w.writeErr != nil {
		return w.writeErr
	}
	if w.closed {
		return ErrWALFailed
	}

	keyLen := len(key)
	valLen := len(value)
	buf := make([]byte, walHeaderSize+keyLen+valLen)

	// Pack payload metadata + bytes starting at offset 4; bytes 0..3 hold CRC32 of buf[4:].
	binary.LittleEndian.PutUint32(buf[4:8], uint32(keyLen))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(valLen))
	if tombstone {
		buf[12] = 1
	}
	copy(buf[walHeaderSize:], key)
	copy(buf[walHeaderSize+keyLen:], value)

	crc := crc32.ChecksumIEEE(buf[4:])
	binary.LittleEndian.PutUint32(buf[0:4], crc)

	n, err := w.file.Write(buf)
	if err == nil && n != len(buf) {
		err = io.ErrShortWrite
	}
	if err != nil {
		if truncErr := w.truncateTail(w.goodOffset); truncErr != nil {
			w.writeErr = fmt.Errorf("%w: write failed (%w); rollback truncate failed (%w)", ErrWALFailed, err, truncErr)
			return w.writeErr
		}
		return err
	}

	if w.sync {
		if syncErr := w.file.Sync(); syncErr != nil {
			// The write already hit the OS page cache; it may or may not survive restart.
			w.writeErr = fmt.Errorf("%w: fsync failed: %w", ErrWALFailed, syncErr)
			return w.writeErr
		}
	}

	w.goodOffset += int64(len(buf))
	return nil
}

// Replay reads all valid records from the start of the WAL into sl.
// If the tail ends in an incomplete (torn) write from a crash, it truncates the partial tail.
func (w *WAL) Replay(sl *Skiplist) error {
	info, err := w.file.Stat()
	if err != nil {
		return err
	}
	fileSize := info.Size()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	var validOffset int64
	var header [walHeaderSize]byte

	for validOffset < fileSize {
		if _, err := io.ReadFull(w.file, header[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				// Crash cut off mid-header; discard the incomplete tail.
				return w.truncateTail(validOffset)
			}
			return err
		}

		expectedCRC := binary.LittleEndian.Uint32(header[0:4])
		keyLen := binary.LittleEndian.Uint32(header[4:8])
		valLen := binary.LittleEndian.Uint32(header[8:12])
		tombstone := header[12] == 1

		payloadLen := int64(keyLen) + int64(valLen)
		// Guard against oversized/corrupt length headers before allocating memory.
		if validOffset+walHeaderSize+payloadLen > fileSize {
			return w.truncateTail(validOffset)
		}

		// Recompute CRC over [4B KeyLen | 4B ValLen | 1B Tombstone | Key | Value].
		frame := make([]byte, (walHeaderSize-4)+int(payloadLen))
		copy(frame[0:walHeaderSize-4], header[4:])
		if _, err := io.ReadFull(w.file, frame[walHeaderSize-4:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return w.truncateTail(validOffset)
			}
			return err
		}

		if crc32.ChecksumIEEE(frame) != expectedCRC {
			return fmt.Errorf("%w at offset %d", ErrCorruptWAL, validOffset)
		}

		keyStart := walHeaderSize - 4
		key := string(frame[keyStart : keyStart+int(keyLen)])
		val := string(frame[keyStart+int(keyLen):])
		sl.Put(key, val, tombstone)

		validOffset += walHeaderSize + payloadLen
	}
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	w.goodOffset = validOffset
	return nil
}

func (w *WAL) truncateTail(offset int64) error {
	if err := w.file.Truncate(offset); err != nil {
		return err
	}
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	w.goodOffset = offset
	return nil
}

// Reset clears the WAL after the MemTable has been safely flushed to an SSTable.
func (w *WAL) Reset() error {
	if w.writeErr != nil {
		return w.writeErr
	}
	if err := w.truncateTail(0); err != nil {
		w.writeErr = fmt.Errorf("%w: reset failed: %w", ErrWALFailed, err)
		return w.writeErr
	}
	return nil
}

// Err returns the permanent failure error latched on the WAL, if any.
func (w *WAL) Err() error {
	return w.writeErr
}

// SyncAndClose fsyncs the WAL (even when DisableSync skipped per-write fsyncs)
// and closes its file handle before rotating to a newer WAL segment.
// Any fsync or close failure latches ErrWALFailed and rejects all further writes.
func (w *WAL) SyncAndClose() error {
	if w.writeErr != nil {
		return w.writeErr
	}
	if w.closed {
		return ErrWALFailed
	}
	// Always fsync the frozen WAL before switching to a new segment so older writes
	// cannot be lost ahead of newer records on power failure under DisableSync.
	if syncErr := w.file.Sync(); syncErr != nil {
		w.writeErr = fmt.Errorf("%w: fsync failed: %w", ErrWALFailed, syncErr)
		return w.writeErr
	}
	w.closed = true
	if closeErr := w.file.Close(); closeErr != nil {
		w.writeErr = fmt.Errorf("%w: close failed: %w", ErrWALFailed, closeErr)
		return w.writeErr
	}
	return nil
}

// Close closes the underlying WAL file handle cleanly (idempotent if already closed).
func (w *WAL) Close() error {
	if w == nil || w.closed {
		return nil
	}
	w.closed = true
	return w.file.Close()
}
