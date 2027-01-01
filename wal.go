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

// ErrCorruptWAL indicates a WAL record failed checksum verification.
var ErrCorruptWAL = errors.New("wal: corrupt record checksum")

// WAL is an append-only binary log that persists writes before they hit the MemTable.
type WAL struct {
	file *os.File
	sync bool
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
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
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
	return &WAL{file: f, sync: syncWrites}, nil
}

// Append writes one mutation record to disk and fsyncs it when sync is enabled.
func (w *WAL) Append(key, value string, tombstone bool) error {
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

	if _, err := w.file.Write(buf); err != nil {
		return err
	}
	if w.sync {
		return w.file.Sync()
	}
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
	_, err = w.file.Seek(0, io.SeekEnd)
	return err
}

func (w *WAL) truncateTail(offset int64) error {
	if err := w.file.Truncate(offset); err != nil {
		return err
	}
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	return w.file.Sync()
}

// Reset clears the WAL after the MemTable has been safely flushed to an SSTable.
func (w *WAL) Reset() error {
	return w.truncateTail(0)
}

// Close closes the underlying WAL file handle.
func (w *WAL) Close() error {
	return w.file.Close()
}
