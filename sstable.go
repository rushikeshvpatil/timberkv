package timberkv

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const (
	sstMagicV1 uint32 = 0x544D4252 // "TMBR"
	sstMagicV2 uint32 = 0x544D4253 // "TMBS"
	// sstMagic identifies valid timberkv v3 SSTables (CRC32-checksummed sections).
	sstMagic uint32 = 0x544D4233 // "TMB3"
	// sstFooterSize is [8B filterOffset][8B indexOffset][4B entryCount][4B footerCRC32][4B magic].
	sstFooterSize = 28
	// sstSparseInterval indexes every 16th sorted entry (one data block per interval).
	sstSparseInterval = 16
	sstCRCSize        = 4
)

var ErrCorruptSSTable = errors.New("sstable: invalid or corrupt file")

type sstIndexEntry struct {
	Key    string
	Offset int64
}

// SSTable represents an immutable, sorted on-disk table with CRC32-verified
// data blocks, Bloom filter, sparse index, and footer.
type SSTable struct {
	id         int
	path       string
	file       *os.File
	bloom      *BloomFilter
	index      []sstIndexEntry
	dataEnd    int64
	entryCount int
	minKey     string
	maxKey     string
}

// SSTableWriter streams strictly sorted entries to a temporary SSTable file and
// promotes it atomically to the destination path on Finish.
type SSTableWriter struct {
	path       string
	tmpPath    string
	file       *os.File
	bw         *bufio.Writer
	bloom      *BloomFilter
	sparse     []sstIndexEntry
	blockBuf   bytes.Buffer
	hdrBuf     [9]byte // [4B KeyLen][4B ValLen][1B Tombstone]
	offset     int64
	entryCount int
	lastKey    string
	hasLastKey bool
	closed     bool
	syncDir    func(string) error
}

// NewSSTableWriter creates an incremental SSTable writer sized for expectedKeys.
func NewSSTableWriter(path string, expectedKeys int) (*SSTableWriter, error) {
	return NewSSTableWriterWithDirSync(path, expectedKeys, defaultSyncDir)
}

// NewSSTableWriterWithDirSync creates an incremental SSTable writer using syncDir after rename.
func NewSSTableWriterWithDirSync(path string, expectedKeys int, syncDir func(string) error) (*SSTableWriter, error) {
	tmpPath := path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return nil, err
	}
	sparseCap := 0
	if expectedKeys > 0 {
		sparseCap = (expectedKeys + sstSparseInterval - 1) / sstSparseInterval
	}
	return &SSTableWriter{
		path:    path,
		tmpPath: tmpPath,
		file:    f,
		bw:      bufio.NewWriterSize(f, 64*1024),
		bloom:   NewBloomFilter(expectedKeys, defaultBloomFPRate),
		sparse:  make([]sstIndexEntry, 0, sparseCap),
		syncDir: syncDir,
	}, nil
}

// Add appends one entry in strictly ascending key order.
func (w *SSTableWriter) Add(e *Node) error {
	if w.closed {
		return errors.New("sstable: writer is closed")
	}
	if w.hasLastKey && e.Key <= w.lastKey {
		return errors.New("sstable: entries must be strictly sorted with unique keys")
	}
	if w.entryCount%sstSparseInterval == 0 {
		if err := w.flushBlock(); err != nil {
			return err
		}
		w.sparse = append(w.sparse, sstIndexEntry{Key: e.Key, Offset: w.offset})
	}
	w.bloom.Add(e.Key)

	binary.LittleEndian.PutUint32(w.hdrBuf[0:4], uint32(len(e.Key)))
	binary.LittleEndian.PutUint32(w.hdrBuf[4:8], uint32(len(e.Value)))
	if e.Tombstone {
		w.hdrBuf[8] = 1
	} else {
		w.hdrBuf[8] = 0
	}

	w.blockBuf.Write(w.hdrBuf[:])
	w.blockBuf.WriteString(e.Key)
	w.blockBuf.WriteString(e.Value)
	w.lastKey = e.Key
	w.hasLastKey = true
	w.entryCount++
	return nil
}

func (w *SSTableWriter) flushBlock() error {
	if w.blockBuf.Len() == 0 {
		return nil
	}
	if _, err := w.bw.Write(w.blockBuf.Bytes()); err != nil {
		return err
	}
	if err := writeCRC32(w.bw, w.blockBuf.Bytes()); err != nil {
		return err
	}
	w.offset += int64(w.blockBuf.Len()) + sstCRCSize
	w.blockBuf.Reset()
	return nil
}

// Count returns the number of entries added so far.
func (w *SSTableWriter) Count() int {
	return w.entryCount
}

// Abort closes and deletes the temporary SSTable file if Finish has not succeeded.
func (w *SSTableWriter) Abort() {
	if w.closed {
		return
	}
	w.closed = true
	_ = w.file.Close()
	_ = os.Remove(w.tmpPath)
}

// Finish writes the Bloom filter, sparse index, and footer, fsyncs, and renames to path.
func (w *SSTableWriter) Finish() error {
	if w.closed {
		return errors.New("sstable: writer is closed")
	}
	if w.entryCount == 0 {
		w.Abort()
		return errors.New("sstable: cannot write empty table")
	}

	if err := w.flushBlock(); err != nil {
		w.Abort()
		return err
	}

	filterOffset := w.offset

	// 2. Write Bloom filter section + trailing CRC32.
	bloomBytes := w.bloom.Encode()
	if _, err := w.bw.Write(bloomBytes); err != nil {
		w.Abort()
		return err
	}
	if err := writeCRC32(w.bw, bloomBytes); err != nil {
		w.Abort()
		return err
	}
	indexOffset := filterOffset + int64(len(bloomBytes)) + sstCRCSize

	// 3. Write sparse index section + trailing CRC32.
	indexBytes := encodeSparseIndex(w.sparse, w.lastKey)
	if _, err := w.bw.Write(indexBytes); err != nil {
		w.Abort()
		return err
	}
	if err := writeCRC32(w.bw, indexBytes); err != nil {
		w.Abort()
		return err
	}

	// 4. Write fixed 28-byte footer: [filterOffset][indexOffset][entryCount][footerCRC32][magic].
	var footer [sstFooterSize]byte
	binary.LittleEndian.PutUint64(footer[0:8], uint64(filterOffset))
	binary.LittleEndian.PutUint64(footer[8:16], uint64(indexOffset))
	binary.LittleEndian.PutUint32(footer[16:20], uint32(w.entryCount))
	binary.LittleEndian.PutUint32(footer[20:24], crc32.ChecksumIEEE(footer[0:20]))
	binary.LittleEndian.PutUint32(footer[24:28], sstMagic)
	if _, err := w.bw.Write(footer[:]); err != nil {
		w.Abort()
		return err
	}

	if err := w.bw.Flush(); err != nil {
		w.Abort()
		return err
	}
	if err := w.file.Sync(); err != nil {
		w.Abort()
		return err
	}
	w.closed = true
	if err := w.file.Close(); err != nil {
		_ = os.Remove(w.tmpPath)
		return err
	}
	if err := os.Rename(w.tmpPath, w.path); err != nil {
		_ = os.Remove(w.tmpPath)
		return err
	}
	if w.syncDir != nil {
		if err := w.syncDir(filepath.Dir(w.path)); err != nil {
			_ = os.Remove(w.path)
			return err
		}
	}
	return nil
}

// WriteSSTable writes strictly sorted entries atomically to path (via a .tmp file + rename)
// and returns the opened SSTable ready for reads.
func WriteSSTable(path string, id int, entries []*Node) (*SSTable, error) {
	return WriteSSTableWithDirSync(path, id, entries, defaultSyncDir)
}

// WriteSSTableWithDirSync writes sorted entries using syncDir after renaming to path.
func WriteSSTableWithDirSync(path string, id int, entries []*Node, syncDir func(string) error) (*SSTable, error) {
	if len(entries) == 0 {
		return nil, errors.New("sstable: cannot write empty table")
	}
	w, err := NewSSTableWriterWithDirSync(path, len(entries), syncDir)
	if err != nil {
		return nil, err
	}
	defer w.Abort()

	for _, e := range entries {
		if err := w.Add(e); err != nil {
			return nil, err
		}
	}
	if err := w.Finish(); err != nil {
		return nil, err
	}
	return OpenSSTable(path, id)
}

func writeCRC32(w io.Writer, data []byte) error {
	var buf [sstCRCSize]byte
	binary.LittleEndian.PutUint32(buf[:], crc32.ChecksumIEEE(data))
	_, err := w.Write(buf[:])
	return err
}

func encodeSparseIndex(sparse []sstIndexEntry, maxKey string) []byte {
	var b bytes.Buffer
	var scratch [12]byte

	binary.LittleEndian.PutUint32(scratch[0:4], uint32(len(sparse)))
	b.Write(scratch[0:4])

	for _, ie := range sparse {
		binary.LittleEndian.PutUint32(scratch[0:4], uint32(len(ie.Key)))
		binary.LittleEndian.PutUint64(scratch[4:12], uint64(ie.Offset))
		b.Write(scratch[0:4])
		b.WriteString(ie.Key)
		b.Write(scratch[4:12])
	}

	binary.LittleEndian.PutUint32(scratch[0:4], uint32(len(maxKey)))
	b.Write(scratch[0:4])
	b.WriteString(maxKey)
	return b.Bytes()
}

// OpenSSTable opens an existing SSTable file, checks format version and section CRCs,
// and loads its Bloom filter and sparse index into memory.
func OpenSSTable(path string, id int) (*SSTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	closeOnErr := func() { _ = f.Close() }

	info, err := f.Stat()
	if err != nil {
		closeOnErr()
		return nil, err
	}
	fileSize := info.Size()
	if fileSize < sstFooterSize {
		closeOnErr()
		return nil, fmt.Errorf("%w: file too small", ErrCorruptSSTable)
	}

	var footer [sstFooterSize]byte
	if _, err := f.ReadAt(footer[:], fileSize-sstFooterSize); err != nil {
		closeOnErr()
		return nil, err
	}

	magic := binary.LittleEndian.Uint32(footer[24:28])
	if magic == sstMagicV1 || magic == sstMagicV2 {
		closeOnErr()
		return nil, fmt.Errorf("%w: unsupported legacy SSTable format (magic 0x%08x, expected 0x%08x)", ErrCorruptSSTable, magic, sstMagic)
	}
	if magic != sstMagic {
		closeOnErr()
		return nil, fmt.Errorf("%w: invalid footer magic 0x%08x", ErrCorruptSSTable, magic)
	}

	footerCRC := binary.LittleEndian.Uint32(footer[20:24])
	if crc32.ChecksumIEEE(footer[0:20]) != footerCRC {
		closeOnErr()
		return nil, fmt.Errorf("%w: footer checksum mismatch", ErrCorruptSSTable)
	}

	filterOffset := int64(binary.LittleEndian.Uint64(footer[0:8]))
	indexOffset := int64(binary.LittleEndian.Uint64(footer[8:16]))
	entryCount := int(binary.LittleEndian.Uint32(footer[16:20]))

	if entryCount <= 0 ||
		filterOffset <= sstCRCSize ||
		indexOffset < filterOffset+bloomHeaderSize+sstCRCSize ||
		indexOffset > fileSize-sstFooterSize-sstCRCSize {
		closeOnErr()
		return nil, fmt.Errorf("%w: bad footer offsets", ErrCorruptSSTable)
	}

	filterPayload, err := readVerifiedSection(f, filterOffset, indexOffset-filterOffset, "bloom filter")
	if err != nil {
		closeOnErr()
		return nil, err
	}
	bloom, err := DecodeBloomFilter(filterPayload)
	if err != nil {
		closeOnErr()
		return nil, fmt.Errorf("%w: %v", ErrCorruptSSTable, err)
	}

	indexLen := fileSize - sstFooterSize - indexOffset
	indexPayload, err := readVerifiedSection(f, indexOffset, indexLen, "sparse index")
	if err != nil {
		closeOnErr()
		return nil, err
	}

	sparse, maxKey, err := decodeSparseIndex(indexPayload)
	if err != nil || len(sparse) == 0 {
		closeOnErr()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: empty sparse index", ErrCorruptSSTable)
	}

	return &SSTable{
		id:         id,
		path:       path,
		file:       f,
		bloom:      bloom,
		index:      sparse,
		dataEnd:    filterOffset,
		entryCount: entryCount,
		minKey:     sparse[0].Key,
		maxKey:     maxKey,
	}, nil
}

func readVerifiedSection(f *os.File, offset, length int64, sectionName string) ([]byte, error) {
	if length <= sstCRCSize {
		return nil, fmt.Errorf("%w: %s section too small", ErrCorruptSSTable, sectionName)
	}
	raw := make([]byte, length)
	if _, err := f.ReadAt(raw, offset); err != nil {
		return nil, err
	}
	payload := raw[:len(raw)-sstCRCSize]
	expectedCRC := binary.LittleEndian.Uint32(raw[len(raw)-sstCRCSize:])
	if crc32.ChecksumIEEE(payload) != expectedCRC {
		return nil, fmt.Errorf("%w: %s checksum mismatch", ErrCorruptSSTable, sectionName)
	}
	return payload, nil
}

func decodeSparseIndex(buf []byte) ([]sstIndexEntry, string, error) {
	r := bytes.NewReader(buf)
	var u32 [4]byte
	if _, err := io.ReadFull(r, u32[:]); err != nil {
		return nil, "", fmt.Errorf("%w: %v", ErrCorruptSSTable, err)
	}
	count := int(binary.LittleEndian.Uint32(u32[:]))
	if count < 0 || count*12 > r.Len() {
		return nil, "", fmt.Errorf("%w: invalid sparse index count", ErrCorruptSSTable)
	}

	sparse := make([]sstIndexEntry, count)
	var offBuf [8]byte
	for i := 0; i < count; i++ {
		if _, err := io.ReadFull(r, u32[:]); err != nil {
			return nil, "", fmt.Errorf("%w: %v", ErrCorruptSSTable, err)
		}
		kLen := int(binary.LittleEndian.Uint32(u32[:]))
		if kLen < 0 || kLen+8 > r.Len() {
			return nil, "", fmt.Errorf("%w: invalid sparse key length", ErrCorruptSSTable)
		}
		kBuf := make([]byte, kLen)
		if _, err := io.ReadFull(r, kBuf); err != nil {
			return nil, "", fmt.Errorf("%w: %v", ErrCorruptSSTable, err)
		}
		if _, err := io.ReadFull(r, offBuf[:]); err != nil {
			return nil, "", fmt.Errorf("%w: %v", ErrCorruptSSTable, err)
		}
		sparse[i] = sstIndexEntry{
			Key:    string(kBuf),
			Offset: int64(binary.LittleEndian.Uint64(offBuf[:])),
		}
	}

	if _, err := io.ReadFull(r, u32[:]); err != nil {
		return nil, "", fmt.Errorf("%w: missing maxKey length: %v", ErrCorruptSSTable, err)
	}
	maxKeyLen := int(binary.LittleEndian.Uint32(u32[:]))
	if maxKeyLen < 0 || maxKeyLen > r.Len() {
		return nil, "", fmt.Errorf("%w: invalid maxKey length", ErrCorruptSSTable)
	}
	maxBuf := make([]byte, maxKeyLen)
	if _, err := io.ReadFull(r, maxBuf); err != nil {
		return nil, "", fmt.Errorf("%w: %v", ErrCorruptSSTable, err)
	}
	if r.Len() != 0 {
		return nil, "", fmt.Errorf("%w: trailing bytes in sparse index", ErrCorruptSSTable)
	}
	return sparse, string(maxBuf), nil
}

func (s *SSTable) readBlock(blockIdx int) ([]byte, error) {
	startOffset := s.index[blockIdx].Offset
	endOffset := s.dataEnd
	if blockIdx+1 < len(s.index) {
		endOffset = s.index[blockIdx+1].Offset
	}
	return readVerifiedSection(s.file, startOffset, endOffset-startOffset, fmt.Sprintf("data block %d", blockIdx))
}

// Get checks the key range and Bloom filter in memory first, then binary-searches
// the sparse index and reads and verifies only the target block via ReadAt.
func (s *SSTable) Get(key string) (*Node, bool, error) {
	if s.entryCount == 0 || len(s.index) == 0 || key < s.minKey || key > s.maxKey {
		return nil, false, nil
	}
	if !s.bloom.MayContain(key) {
		return nil, false, nil
	}

	pos := sort.Search(len(s.index), func(i int) bool {
		return s.index[i].Key > key
	}) - 1
	if pos < 0 {
		return nil, false, nil
	}

	payload, err := s.readBlock(pos)
	if err != nil {
		return nil, false, err
	}

	r := bytes.NewReader(payload)
	for r.Len() > 0 {
		node, err := decodeSSTEntry(r, int64(r.Len()))
		if err != nil {
			return nil, false, err
		}
		if node.Key == key {
			return node, true, nil
		}
		if node.Key > key {
			return nil, false, nil
		}
	}
	return nil, false, nil
}

// SSTableIterator streams checksum-verified entries sequentially from the SSTable data blocks.
type SSTableIterator struct {
	sst      *SSTable
	blockIdx int
	reader   *bytes.Reader
}

// NewIterator creates a forward sequential iterator over all entries in this SSTable.
func (s *SSTable) NewIterator() *SSTableIterator {
	return &SSTableIterator{sst: s}
}

// Next returns the next sorted entry, verifying each block's CRC32 before yielding entries,
// or io.EOF when all data blocks are exhausted.
func (it *SSTableIterator) Next() (*Node, error) {
	for it.reader == nil || it.reader.Len() == 0 {
		if it.blockIdx >= len(it.sst.index) {
			return nil, io.EOF
		}
		payload, err := it.sst.readBlock(it.blockIdx)
		if err != nil {
			return nil, err
		}
		it.blockIdx++
		it.reader = bytes.NewReader(payload)
	}
	return decodeSSTEntry(it.reader, int64(it.reader.Len()))
}

// Entries reads and returns all sorted entries stored in this SSTable.
func (s *SSTable) Entries() ([]*Node, error) {
	it := s.NewIterator()
	entries := make([]*Node, 0, s.entryCount)
	for {
		node, err := it.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		entries = append(entries, node)
	}
	return entries, nil
}

func decodeSSTEntry(r io.Reader, remaining int64) (*Node, error) {
	var hdr [9]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	keyLen := int64(binary.LittleEndian.Uint32(hdr[0:4]))
	valLen := int64(binary.LittleEndian.Uint32(hdr[4:8]))
	tombstone := hdr[8] == 1

	// Guard against oversized/corrupt entry lengths before allocating memory.
	if 9+keyLen+valLen > remaining {
		return nil, fmt.Errorf("%w: entry length exceeds block bounds", ErrCorruptSSTable)
	}

	buf := make([]byte, int(keyLen+valLen))
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return &Node{
		Key:       string(buf[:keyLen]),
		Value:     string(buf[keyLen:]),
		Tombstone: tombstone,
	}, nil
}

// Close closes the underlying SSTable file handle.
func (s *SSTable) Close() error {
	if s.file == nil {
		return nil
	}
	return s.file.Close()
}
