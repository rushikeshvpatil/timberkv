package timberkv

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
)

const (
	// sstMagic identifies valid timberkv v2 SSTables (with Bloom filter section).
	sstMagic uint32 = 0x544D4253
	// sstFooterSize is [8B filterOffset][8B indexOffset][4B entryCount][4B magic].
	sstFooterSize = 24
	// sstSparseInterval indexes every 16th sorted entry for binary-search block jumps.
	sstSparseInterval = 16
)

var ErrCorruptSSTable = errors.New("sstable: invalid or corrupt file")

type sstIndexEntry struct {
	Key    string
	Offset int64
}

// SSTable represents an immutable, sorted on-disk table with a Bloom filter and sparse index.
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

// WriteSSTable writes strictly sorted entries atomically to path (via a .tmp file + rename)
// and returns the opened SSTable ready for reads.
func WriteSSTable(path string, id int, entries []*Node) (*SSTable, error) {
	if len(entries) == 0 {
		return nil, errors.New("sstable: cannot write empty table")
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Key <= entries[i-1].Key {
			return nil, errors.New("sstable: entries must be strictly sorted with unique keys")
		}
	}

	tmpPath := path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return nil, err
	}
	cleanupTmp := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}

	bw := bufio.NewWriterSize(f, 64*1024)
	var offset int64
	sparse := make([]sstIndexEntry, 0, (len(entries)+sstSparseInterval-1)/sstSparseInterval)
	bloom := NewBloomFilter(len(entries), defaultBloomFPRate)

	// 1. Write sorted data entries while building the sparse index and Bloom filter.
	var hdr [9]byte // [4B KeyLen][4B ValLen][1B Tombstone]
	for i, e := range entries {
		if i%sstSparseInterval == 0 {
			sparse = append(sparse, sstIndexEntry{Key: e.Key, Offset: offset})
		}
		bloom.Add(e.Key)

		binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(e.Key)))
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(e.Value)))
		if e.Tombstone {
			hdr[8] = 1
		} else {
			hdr[8] = 0
		}

		if _, err := bw.Write(hdr[:]); err != nil {
			cleanupTmp()
			return nil, err
		}
		if _, err := bw.WriteString(e.Key); err != nil {
			cleanupTmp()
			return nil, err
		}
		if _, err := bw.WriteString(e.Value); err != nil {
			cleanupTmp()
			return nil, err
		}

		offset += int64(len(hdr)) + int64(len(e.Key)) + int64(len(e.Value))
	}

	filterOffset := offset

	// 2. Write Bloom filter section.
	bloomBytes := bloom.Encode()
	if _, err := bw.Write(bloomBytes); err != nil {
		cleanupTmp()
		return nil, err
	}
	indexOffset := filterOffset + int64(len(bloomBytes))

	// 3. Write sparse index section: [4B count][entries...][4B maxKeyLen][maxKey].
	var u32 [4]byte
	binary.LittleEndian.PutUint32(u32[:], uint32(len(sparse)))
	if _, err := bw.Write(u32[:]); err != nil {
		cleanupTmp()
		return nil, err
	}

	var idxEntryBuf [12]byte // reused scratch buffer: [4B keyLen][8B offset]
	for _, ie := range sparse {
		binary.LittleEndian.PutUint32(idxEntryBuf[0:4], uint32(len(ie.Key)))
		binary.LittleEndian.PutUint64(idxEntryBuf[4:12], uint64(ie.Offset))
		if _, err := bw.Write(idxEntryBuf[0:4]); err != nil {
			cleanupTmp()
			return nil, err
		}
		if _, err := bw.WriteString(ie.Key); err != nil {
			cleanupTmp()
			return nil, err
		}
		if _, err := bw.Write(idxEntryBuf[4:12]); err != nil {
			cleanupTmp()
			return nil, err
		}
	}

	maxKey := entries[len(entries)-1].Key
	binary.LittleEndian.PutUint32(u32[:], uint32(len(maxKey)))
	if _, err := bw.Write(u32[:]); err != nil {
		cleanupTmp()
		return nil, err
	}
	if _, err := bw.WriteString(maxKey); err != nil {
		cleanupTmp()
		return nil, err
	}

	// 4. Write fixed 24-byte footer.
	var footer [sstFooterSize]byte
	binary.LittleEndian.PutUint64(footer[0:8], uint64(filterOffset))
	binary.LittleEndian.PutUint64(footer[8:16], uint64(indexOffset))
	binary.LittleEndian.PutUint32(footer[16:20], uint32(len(entries)))
	binary.LittleEndian.PutUint32(footer[20:24], sstMagic)
	if _, err := bw.Write(footer[:]); err != nil {
		cleanupTmp()
		return nil, err
	}

	if err := bw.Flush(); err != nil {
		cleanupTmp()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		cleanupTmp()
		return nil, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}

	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return nil, err
	}

	return OpenSSTable(path, id)
}

// OpenSSTable opens an existing SSTable file and loads its Bloom filter and sparse index into memory.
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

	filterOffset := int64(binary.LittleEndian.Uint64(footer[0:8]))
	indexOffset := int64(binary.LittleEndian.Uint64(footer[8:16]))
	entryCount := int(binary.LittleEndian.Uint32(footer[16:20]))
	magic := binary.LittleEndian.Uint32(footer[20:24])

	if magic != sstMagic || entryCount <= 0 ||
		filterOffset <= 0 || indexOffset <= filterOffset ||
		indexOffset > fileSize-sstFooterSize {
		closeOnErr()
		return nil, fmt.Errorf("%w: bad footer metadata", ErrCorruptSSTable)
	}

	filterBuf := make([]byte, indexOffset-filterOffset)
	if _, err := f.ReadAt(filterBuf, filterOffset); err != nil {
		closeOnErr()
		return nil, err
	}
	bloom, err := DecodeBloomFilter(filterBuf)
	if err != nil {
		closeOnErr()
		return nil, fmt.Errorf("%w: %v", ErrCorruptSSTable, err)
	}

	indexLen := fileSize - sstFooterSize - indexOffset
	indexBuf := make([]byte, indexLen)
	if _, err := f.ReadAt(indexBuf, indexOffset); err != nil {
		closeOnErr()
		return nil, err
	}

	sparse, maxKey, err := decodeSparseIndex(indexBuf)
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
	return sparse, string(maxBuf), nil
}

// Get checks the key range and Bloom filter in memory first, then binary-searches
// the sparse index and reads only the target block via ReadAt.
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

	startOffset := s.index[pos].Offset
	endOffset := s.dataEnd
	if pos+1 < len(s.index) {
		endOffset = s.index[pos+1].Offset
	}

	block := make([]byte, endOffset-startOffset)
	if _, err := s.file.ReadAt(block, startOffset); err != nil {
		return nil, false, err
	}

	r := bytes.NewReader(block)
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

// SSTableIterator streams entries sequentially from the SSTable data section.
type SSTableIterator struct {
	br        *bufio.Reader
	remaining int64
}

// NewIterator creates a forward sequential iterator over all entries in this SSTable.
func (s *SSTable) NewIterator() *SSTableIterator {
	sr := io.NewSectionReader(s.file, 0, s.dataEnd)
	return &SSTableIterator{
		br:        bufio.NewReaderSize(sr, 32*1024),
		remaining: s.dataEnd,
	}
}

// Next returns the next sorted entry, or io.EOF when the data section ends.
func (it *SSTableIterator) Next() (*Node, error) {
	if it.remaining <= 0 {
		return nil, io.EOF
	}
	node, err := decodeSSTEntry(it.br, it.remaining)
	if err != nil {
		return nil, err
	}
	it.remaining -= 9 + int64(len(node.Key)) + int64(len(node.Value))
	return node, nil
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
		return nil, fmt.Errorf("%w: entry length exceeds data section", ErrCorruptSSTable)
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
