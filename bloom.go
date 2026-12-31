package timberkv

import (
	"encoding/binary"
	"errors"
	"math"
)

const (
	defaultBloomFPRate = 0.01 // 1% target false-positive rate (~10 bits per key)
	bloomHeaderSize    = 5    // [4B m (bit count)][1B k (hash count)]
)

var ErrCorruptBloom = errors.New("bloom: invalid or corrupt filter data")

// BloomFilter is a probabilistic bitset used to skip disk reads for absent SSTable keys.
type BloomFilter struct {
	bits []byte
	m    uint32 // total bit count (len(bits) * 8)
	k    uint8  // number of hash probes per key
}

// NewBloomFilter sizes and allocates a Bloom filter for expectedKeys at fpRate (0 < fpRate < 1).
func NewBloomFilter(expectedKeys int, fpRate float64) *BloomFilter {
	if expectedKeys < 1 {
		expectedKeys = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = defaultBloomFPRate
	}

	mFloat := -float64(expectedKeys) * math.Log(fpRate) / (math.Ln2 * math.Ln2)
	bitsNeeded := uint32(math.Ceil(mFloat))
	if bitsNeeded < 64 {
		bitsNeeded = 64
	}
	byteCount := (bitsNeeded + 7) / 8
	m := byteCount * 8

	kFloat := (float64(m) / float64(expectedKeys)) * math.Ln2
	kVal := int(math.Round(kFloat))
	if kVal < 1 {
		kVal = 1
	} else if kVal > 30 {
		kVal = 30
	}

	return &BloomFilter{
		bits: make([]byte, byteCount),
		m:    m,
		k:    uint8(kVal),
	}
}

// Add inserts key into the Bloom filter.
func (bf *BloomFilter) Add(key string) {
	h1, h2 := bloomHashPair(key)
	m := uint64(bf.m)
	for i := uint64(0); i < uint64(bf.k); i++ {
		idx := (h1 + i*h2) % m
		bf.bits[idx/8] |= 1 << (idx % 8)
	}
}

// MayContain returns false if key is definitely absent, or true if it might be present.
func (bf *BloomFilter) MayContain(key string) bool {
	h1, h2 := bloomHashPair(key)
	m := uint64(bf.m)
	for i := uint64(0); i < uint64(bf.k); i++ {
		idx := (h1 + i*h2) % m
		if bf.bits[idx/8]&(1<<(idx%8)) == 0 {
			return false
		}
	}
	return true
}

// Encode serializes the Bloom filter into [4B m][1B k][bitset bytes].
func (bf *BloomFilter) Encode() []byte {
	out := make([]byte, bloomHeaderSize+len(bf.bits))
	binary.LittleEndian.PutUint32(out[0:4], bf.m)
	out[4] = bf.k
	copy(out[bloomHeaderSize:], bf.bits)
	return out
}

// DecodeBloomFilter reconstructs a BloomFilter from serialized bytes.
func DecodeBloomFilter(data []byte) (*BloomFilter, error) {
	if len(data) < bloomHeaderSize {
		return nil, ErrCorruptBloom
	}
	m := binary.LittleEndian.Uint32(data[0:4])
	k := data[4]
	if m == 0 || m%8 != 0 || k == 0 {
		return nil, ErrCorruptBloom
	}
	expectedBytes := int(m / 8)
	if len(data)-bloomHeaderSize != expectedBytes {
		return nil, ErrCorruptBloom
	}

	bits := make([]byte, expectedBytes)
	copy(bits, data[bloomHeaderSize:])
	return &BloomFilter{
		bits: bits,
		m:    m,
		k:    k,
	}, nil
}

// bloomHashPair computes two deterministic 64-bit hashes using FNV-1a and seeded FNV-1
// (Kirsch-Mitzenmacher double hashing) with zero heap allocations.
func bloomHashPair(key string) (uint64, uint64) {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	var h1 uint64 = offset64
	var h2 uint64 = offset64 ^ 0x9e3779b97f4a7c15
	for i := 0; i < len(key); i++ {
		b := uint64(key[i])
		h1 ^= b
		h1 *= prime64

		h2 *= prime64
		h2 ^= b
	}
	h2 |= 1 // keep odd and non-zero for full bitset coverage
	return h1, h2
}
