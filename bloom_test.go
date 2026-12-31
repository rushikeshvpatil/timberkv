package timberkv

import (
	"errors"
	"fmt"
	"testing"
)

func TestBloomFilterNoFalseNegativesAndFPRate(t *testing.T) {
	const n = 10000
	bf := NewBloomFilter(n, 0.01)

	for i := 0; i < n; i++ {
		bf.Add(fmt.Sprintf("present_key_%06d", i))
	}

	// Zero false negatives allowed
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("present_key_%06d", i)
		if !bf.MayContain(k) {
			t.Fatalf("false negative on inserted key %q", k)
		}
	}

	// Measure false positive rate over 50,000 absent keys
	const probes = 50000
	falsePositives := 0
	for i := 0; i < probes; i++ {
		if bf.MayContain(fmt.Sprintf("absent_key_%06d", i)) {
			falsePositives++
		}
	}
	fpRate := float64(falsePositives) / float64(probes)
	if fpRate > 0.025 {
		t.Fatalf("false positive rate too high: %.4f (got %d/%d)", fpRate, falsePositives, probes)
	}
}

func TestBloomFilterEncodeDecodeAndCorruption(t *testing.T) {
	bf := NewBloomFilter(250, 0.01)
	keys := []string{"", "alpha", "beta", "gamma", "key\x00null", "🔑"}
	for _, k := range keys {
		bf.Add(k)
	}

	raw := bf.Encode()
	decoded, err := DecodeBloomFilter(raw)
	if err != nil {
		t.Fatalf("DecodeBloomFilter failed: %v", err)
	}
	for _, k := range keys {
		if !decoded.MayContain(k) {
			t.Fatalf("decoded filter false negative on %q", k)
		}
	}

	// Corrupt payloads must fail with ErrCorruptBloom
	badInputs := [][]byte{
		nil,
		{1, 2, 3},                              // truncated header
		{0, 0, 0, 0, 7, 0, 0, 0, 0},            // m == 0
		{64, 0, 0, 0, 0, 0, 0, 0, 0},           // k == 0
		{65, 0, 0, 0, 7, 0, 0, 0, 0},           // m not multiple of 8
		raw[:len(raw)-1],                       // truncated bitset
		append(append([]byte{}, raw...), 0x00), // trailing byte
	}
	for idx, bad := range badInputs {
		if _, err := DecodeBloomFilter(bad); !errors.Is(err, ErrCorruptBloom) {
			t.Fatalf("case %d: expected ErrCorruptBloom, got %v", idx, err)
		}
	}
}

func BenchmarkBloomMayContain(b *testing.B) {
	bf := NewBloomFilter(50000, 0.01)
	for i := 0; i < 50000; i++ {
		bf.Add(fmt.Sprintf("bench_key_%06d", i))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		bf.MayContain("missing_key_999999")
	}
}
