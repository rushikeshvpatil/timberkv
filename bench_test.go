package timberkv

import (
	"fmt"
	"testing"
)

func BenchmarkDBPutSync(b *testing.B) {
	db, err := OpenDBWithOptions(b.TempDir(), Options{DisableSync: false})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	keys := make([]string, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = fmt.Sprintf("key_%08d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Put(keys[i], "benchmark_payload_value_12345678"); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
}

func BenchmarkDBPutBuffered(b *testing.B) {
	db, err := OpenDBWithOptions(b.TempDir(), Options{DisableSync: true})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	keys := make([]string, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = fmt.Sprintf("key_%08d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Put(keys[i], "benchmark_payload_value_12345678"); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
}

func BenchmarkDBGetMemtable(b *testing.B) {
	const count = 10000
	db, err := OpenDBWithOptions(b.TempDir(), Options{DisableSync: true})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	keys := make([]string, count)
	for i := 0; i < count; i++ {
		keys[i] = fmt.Sprintf("mem_key_%06d", i)
		if err := db.Put(keys[i], "benchmark_payload_value_12345678"); err != nil {
			b.Fatal(err)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := db.Get(keys[i%count]); !ok {
			b.Fatalf("missing key %s", keys[i%count])
		}
	}
	b.StopTimer()
}

func BenchmarkDBGetSSTableHit(b *testing.B) {
	const count = 10000
	db, err := OpenDBWithOptions(b.TempDir(), Options{
		MemtableLimit:       64 * 1024,
		CompactionThreshold: -1,
		DisableSync:         true,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	keys := make([]string, count)
	for i := 0; i < count; i++ {
		// Even keys allow testing absent keys strictly inside [minKey, maxKey].
		keys[i] = fmt.Sprintf("sst_key_%06d", i*2)
		if err := db.Put(keys[i], "benchmark_payload_value_12345678"); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := db.Get(keys[i%count]); !ok {
			b.Fatalf("missing key %s", keys[i%count])
		}
	}
	b.StopTimer()
}

func BenchmarkDBGetSSTableMiss(b *testing.B) {
	const count = 10000
	db, err := OpenDBWithOptions(b.TempDir(), Options{
		MemtableLimit:       64 * 1024,
		CompactionThreshold: -1,
		DisableSync:         true,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	for i := 0; i < count; i++ {
		if err := db.Put(fmt.Sprintf("sst_key_%06d", i*2), "benchmark_payload_value_12345678"); err != nil {
			b.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		b.Fatal(err)
	}

	missKeys := make([]string, count)
	for i := 0; i < count; i++ {
		missKeys[i] = fmt.Sprintf("sst_key_%06d", i*2+1)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := db.Get(missKeys[i%count]); ok {
			b.Fatalf("unexpected hit for %s", missKeys[i%count])
		}
	}
	b.StopTimer()
}
