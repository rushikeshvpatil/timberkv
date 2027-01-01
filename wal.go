package timberkv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const (
	walFormatVersion1 = 1
	// walV1HeaderSize is the legacy 13-byte prefix of v1 WAL records:
	// [4B RecordCRC32][4B KeyLen][4B ValLen][1B Tombstone]
	walV1HeaderSize = 13

	walFormatVersion2 = 2
	walFileMagicV2    = 0x4C574D54 // "TMWL" little-endian
	// walFileHeaderSize is the 12-byte header on versioned WAL files:
	// [4B Magic][4B Version=2][4B FileHeaderCRC32]
	walFileHeaderSize = 12
	// walV2HeaderSize is the 17-byte record header in versioned v2 WAL files:
	// [4B HeaderCRC32][4B KeyLen][4B ValLen][1B Tombstone][4B PayloadCRC32]
	walV2HeaderSize = 17
)

var walV2FileHeader = func() [walFileHeaderSize]byte {
	var h [walFileHeaderSize]byte
	binary.LittleEndian.PutUint32(h[0:4], walFileMagicV2)
	binary.LittleEndian.PutUint32(h[4:8], walFormatVersion2)
	binary.LittleEndian.PutUint32(h[8:12], crc32.ChecksumIEEE(h[0:8]))
	return h
}()

var (
	// ErrCorruptWAL indicates a WAL file header or record failed integrity verification.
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
// New WAL segments use format v2 (12-byte versioned header + 17-byte per-record headers
// with separate header and payload CRC32 checksums), while existing v1 wal.log and
// wal_*.log segments remain readable via Replay.
//
// Version compatibility note: downgrading a database directory containing wal_*.log
// segments or v2 WAL files to an older build is unsupported.
type WAL struct {
	file       walFile
	sync       bool
	version    int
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
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	fileSize := info.Size()
	if fileSize == 0 {
		w := &WAL{
			file:    f,
			sync:    syncWrites,
			version: walFormatVersion2,
		}
		if err := w.writeFileHeaderV2(); err != nil {
			return nil, err
		}
		return w, nil
	}

	version := walFormatVersion1
	if fileSize >= walFileHeaderSize {
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, err
		}
		var hdr [walFileHeaderSize]byte
		if _, err := io.ReadFull(f, hdr[:]); err != nil {
			return nil, err
		}
		if looksLikeVersionedWAL(hdr[:]) {
			version = walFormatVersion2
		}
	}

	endOffset, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, err
	}
	return &WAL{
		file:       f,
		sync:       syncWrites,
		version:    version,
		goodOffset: endOffset,
	}, nil
}

func looksLikeVersionedWAL(hdr []byte) bool {
	if len(hdr) < walFileHeaderSize {
		return false
	}
	if bytes.Equal(hdr[:walFileHeaderSize], walV2FileHeader[:]) {
		return true
	}
	if binary.LittleEndian.Uint32(hdr[0:4]) == walFileMagicV2 {
		return true
	}
	// Detect single-bit corruption of magic when version and header CRC still match v2.
	v2CRC := binary.LittleEndian.Uint32(walV2FileHeader[8:12])
	return binary.LittleEndian.Uint32(hdr[4:8]) == walFormatVersion2 &&
		binary.LittleEndian.Uint32(hdr[8:12]) == v2CRC
}

func (w *WAL) writeFileHeaderV2() error {
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	n, err := w.file.Write(walV2FileHeader[:])
	if err == nil && n != len(walV2FileHeader) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return err
	}
	if w.sync {
		if err := w.file.Sync(); err != nil {
			return err
		}
	}
	w.version = walFormatVersion2
	w.goodOffset = walFileHeaderSize
	return nil
}

func encodeWALRecordV1(key, value string, tombstone bool) []byte {
	keyLen, valLen := len(key), len(value)
	buf := make([]byte, walV1HeaderSize+keyLen+valLen)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(keyLen))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(valLen))
	if tombstone {
		buf[12] = 1
	}
	copy(buf[walV1HeaderSize:], key)
	copy(buf[walV1HeaderSize+keyLen:], value)
	binary.LittleEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:]))
	return buf
}

func encodeWALRecordV2(key, value string, tombstone bool) []byte {
	keyLen, valLen := len(key), len(value)
	buf := make([]byte, walV2HeaderSize+keyLen+valLen)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(keyLen))
	binary.LittleEndian.PutUint32(buf[8:12], uint32(valLen))
	if tombstone {
		buf[12] = 1
	}
	copy(buf[walV2HeaderSize:], key)
	copy(buf[walV2HeaderSize+keyLen:], value)

	// Separate header CRC validates KeyLen/ValLen/Tombstone before lengths are trusted.
	binary.LittleEndian.PutUint32(buf[0:4], crc32.ChecksumIEEE(buf[4:13]))
	binary.LittleEndian.PutUint32(buf[13:17], crc32.ChecksumIEEE(buf[walV2HeaderSize:]))
	return buf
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

	var buf []byte
	if w.version == walFormatVersion1 {
		buf = encodeWALRecordV1(key, value, tombstone)
	} else {
		buf = encodeWALRecordV2(key, value, tombstone)
	}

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

// Replay reads all valid records from the WAL (auto-detecting v2 or legacy v1 format)
// into sl. Only real torn tails (incomplete header, incomplete payload with a valid
// header, or a zero-filled tail reaching EOF) are truncated; any other bad header or
// CRC returns ErrCorruptWAL and leaves the file unchanged.
func (w *WAL) Replay(sl *Skiplist) error {
	info, err := w.file.Stat()
	if err != nil {
		return err
	}
	fileSize := info.Size()

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	if fileSize == 0 {
		return w.writeFileHeaderV2()
	}

	var fileHdr [walFileHeaderSize]byte
	n, err := io.ReadFull(w.file, fileHdr[:])
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		return err
	}

	if n < walFileHeaderSize {
		// Shorter than a v2 file header or a 13B legacy v1 record header.
		if n >= 4 && binary.LittleEndian.Uint32(fileHdr[0:4]) == walFileMagicV2 &&
			!bytes.Equal(fileHdr[:n], walV2FileHeader[:n]) {
			return fmt.Errorf("%w: invalid WAL file header", ErrCorruptWAL)
		}
		if err := w.truncateTail(0); err != nil {
			return err
		}
		return w.writeFileHeaderV2()
	}

	if bytes.Equal(fileHdr[:], walV2FileHeader[:]) {
		w.version = walFormatVersion2
		return w.replayV2(sl, fileSize)
	}
	if looksLikeVersionedWAL(fileHdr[:]) {
		return fmt.Errorf("%w: invalid or unsupported WAL file header", ErrCorruptWAL)
	}

	if isZeroBytes(fileHdr[:]) {
		zeroTail, err := isAllZeroToEOF(w.file)
		if err != nil {
			return err
		}
		if zeroTail {
			if err := w.truncateTail(0); err != nil {
				return err
			}
			return w.writeFileHeaderV2()
		}
		return fmt.Errorf("%w at offset 0", ErrCorruptWAL)
	}

	// Legacy v1 WAL without a file header.
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	w.version = walFormatVersion1
	return w.replayV1(sl, fileSize)
}

func (w *WAL) replayV2(sl *Skiplist, fileSize int64) error {
	validOffset := int64(walFileHeaderSize)
	var header [walV2HeaderSize]byte

	for validOffset < fileSize {
		if _, err := io.ReadFull(w.file, header[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				// Incomplete record header at EOF.
				return w.truncateTail(validOffset)
			}
			return err
		}

		if isZeroBytes(header[:]) {
			zeroTail, err := isAllZeroToEOF(w.file)
			if err != nil {
				return err
			}
			if zeroTail {
				return w.truncateTail(validOffset)
			}
			return fmt.Errorf("%w: zeroed record header at offset %d", ErrCorruptWAL, validOffset)
		}

		expectedHdrCRC := binary.LittleEndian.Uint32(header[0:4])
		if crc32.ChecksumIEEE(header[4:13]) != expectedHdrCRC {
			// Header lengths are not valid: refuse to trust them or truncate the file.
			return fmt.Errorf("%w: corrupt record header at offset %d", ErrCorruptWAL, validOffset)
		}
		if header[12] > 1 {
			return fmt.Errorf("%w: invalid tombstone byte at offset %d", ErrCorruptWAL, validOffset)
		}

		keyLen := binary.LittleEndian.Uint32(header[4:8])
		valLen := binary.LittleEndian.Uint32(header[8:12])
		tombstone := header[12] == 1
		expectedPayloadCRC := binary.LittleEndian.Uint32(header[13:17])

		payloadLen := int64(keyLen) + int64(valLen)
		remaining := fileSize - validOffset - walV2HeaderSize
		if payloadLen > remaining {
			// HeaderCRC32 succeeded, so this is a real incomplete payload at EOF.
			return w.truncateTail(validOffset)
		}

		payload := make([]byte, int(payloadLen))
		if _, err := io.ReadFull(w.file, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return w.truncateTail(validOffset)
			}
			return err
		}

		if crc32.ChecksumIEEE(payload) != expectedPayloadCRC {
			return fmt.Errorf("%w at offset %d", ErrCorruptWAL, validOffset)
		}

		key := string(payload[:keyLen])
		val := string(payload[keyLen:])
		sl.Put(key, val, tombstone)
		validOffset += walV2HeaderSize + payloadLen
	}

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	w.goodOffset = validOffset
	return nil
}

func (w *WAL) replayV1(sl *Skiplist, fileSize int64) error {
	var validOffset int64
	var header [walV1HeaderSize]byte

	for validOffset < fileSize {
		if _, err := io.ReadFull(w.file, header[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return w.truncateTail(validOffset)
			}
			return err
		}

		if isZeroBytes(header[:]) {
			zeroTail, err := isAllZeroToEOF(w.file)
			if err != nil {
				return err
			}
			if zeroTail {
				return w.truncateTail(validOffset)
			}
			return fmt.Errorf("%w: zeroed record header at offset %d", ErrCorruptWAL, validOffset)
		}

		if header[12] > 1 {
			return fmt.Errorf("%w: invalid tombstone byte at offset %d", ErrCorruptWAL, validOffset)
		}

		expectedCRC := binary.LittleEndian.Uint32(header[0:4])
		keyLen := binary.LittleEndian.Uint32(header[4:8])
		valLen := binary.LittleEndian.Uint32(header[8:12])
		tombstone := header[12] == 1

		payloadLen := int64(keyLen) + int64(valLen)
		remaining := fileSize - validOffset - walV1HeaderSize
		if payloadLen > remaining {
			return w.truncateTail(validOffset)
		}

		// Recompute v1 CRC over [4B KeyLen | 4B ValLen | 1B Tombstone | Key | Value].
		frame := make([]byte, (walV1HeaderSize-4)+int(payloadLen))
		copy(frame[0:walV1HeaderSize-4], header[4:])
		if _, err := io.ReadFull(w.file, frame[walV1HeaderSize-4:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return w.truncateTail(validOffset)
			}
			return err
		}

		if crc32.ChecksumIEEE(frame) != expectedCRC {
			return fmt.Errorf("%w at offset %d", ErrCorruptWAL, validOffset)
		}

		keyStart := walV1HeaderSize - 4
		key := string(frame[keyStart : keyStart+int(keyLen)])
		val := string(frame[keyStart+int(keyLen):])
		sl.Put(key, val, tombstone)
		validOffset += walV1HeaderSize + payloadLen
	}

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	w.goodOffset = validOffset
	return nil
}

func isZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func isAllZeroToEOF(r io.Reader) (bool, error) {
	var buf [4096]byte
	for {
		n, err := r.Read(buf[:])
		if n > 0 && !isZeroBytes(buf[:n]) {
			return false, nil
		}
		if errors.Is(err, io.EOF) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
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

// Reset clears the WAL after the MemTable has been safely flushed and writes a fresh v2 file header.
func (w *WAL) Reset() error {
	if w.writeErr != nil {
		return w.writeErr
	}
	if err := w.file.Truncate(0); err != nil {
		w.writeErr = fmt.Errorf("%w: reset failed: %w", ErrWALFailed, err)
		return w.writeErr
	}
	if err := w.writeFileHeaderV2(); err != nil {
		w.writeErr = fmt.Errorf("%w: reset header failed: %w", ErrWALFailed, err)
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
