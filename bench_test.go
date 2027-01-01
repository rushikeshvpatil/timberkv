package timberkv

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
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

// BenchmarkDBPutLatencyDuringFlushes measures per-Put p50 and p99 latencies
// while MemTables continuously rotate and flush in the background.
func BenchmarkDBPutLatencyDuringFlushes(b *testing.B) {
	run := func(b *testing.B, disableSync bool, memLimit int) {
		db, err := OpenDBWithOptions(b.TempDir(), Options{
			MemtableLimit:       memLimit,
			CompactionThreshold: -1,
			DisableSync:         disableSync,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer db.Close()

		keys := make([]string, b.N)
		for i := 0; i < b.N; i++ {
			keys[i] = fmt.Sprintf("lat_%08d", i)
		}
		val := strings.Repeat("p", 256)
		latencies := make([]int64, b.N)

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			t0 := time.Now()
			if err := db.Put(keys[i], val); err != nil {
				b.Fatal(err)
			}
			latencies[i] = time.Since(t0).Nanoseconds()
		}
		b.StopTimer()

		slices.Sort(latencies)
		p50Idx := (len(latencies) - 1) * 50 / 100
		p99Idx := (len(latencies) - 1) * 99 / 100
		b.ReportMetric(float64(latencies[p50Idx]), "p50-ns/op")
		b.ReportMetric(float64(latencies[p99Idx]), "p99-ns/op")
	}

	b.Run("Buffered_WAL", func(b *testing.B) {
		run(b, true, 32*1024)
	})
	b.Run("Sync_WAL", func(b *testing.B) {
		run(b, false, 4*1024)
	})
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
		if _, ok, err := db.Get(keys[i%count]); err != nil || !ok {
			b.Fatalf("missing key %s (ok=%v, err=%v)", keys[i%count], ok, err)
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
		if _, ok, err := db.Get(keys[i%count]); err != nil || !ok {
			b.Fatalf("missing key %s (ok=%v, err=%v)", keys[i%count], ok, err)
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
		if _, ok, err := db.Get(missKeys[i%count]); err != nil || ok {
			b.Fatalf("unexpected hit/error for %s (ok=%v, err=%v)", missKeys[i%count], ok, err)
		}
	}
	b.StopTimer()
}

func BenchmarkCompaction(b *testing.B) {
	// Prepare 4 template SSTables (2,000 entries x 1 KB each = ~8 MB total input).
	tmplDir := b.TempDir()
	const (
		numTables      = 4
		entriesPerFile = 2000
	)
	val := strings.Repeat("x", 1024)
	for tIdx := 1; tIdx <= numTables; tIdx++ {
		entries := make([]*Node, entriesPerFile)
		for j := 0; j < entriesPerFile; j++ {
			// Overlap half the keyspace across tables so merge handles duplicates & unique keys.
			keyNum := (tIdx-1)*(entriesPerFile/2) + j
			entries[j] = &Node{
				Key:   fmt.Sprintf("cmp_key_%06d", keyNum),
				Value: val,
			}
		}
		path := filepath.Join(tmplDir, fmt.Sprintf("sst_%06d.sst", tIdx))
		sst, err := WriteSSTable(path, tIdx, entries)
		if err != nil {
			b.Fatal(err)
		}
		_ = sst.Close()
	}

	var totalPeakDelta uint64
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		b.StopTimer()
		workDir := filepath.Join(b.TempDir(), "run")
		if err := os.MkdirAll(workDir, 0755); err != nil {
			b.Fatal(err)
		}
		for tIdx := 1; tIdx <= numTables; tIdx++ {
			name := fmt.Sprintf("sst_%06d.sst", tIdx)
			raw, err := os.ReadFile(filepath.Join(tmplDir, name))
			if err != nil {
				b.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(workDir, name), raw, 0644); err != nil {
				b.Fatal(err)
			}
		}
		db, err := OpenDBWithOptions(workDir, Options{CompactionThreshold: -1})
		if err != nil {
			b.Fatal(err)
		}

		runtime.GC()
		var baseStats runtime.MemStats
		runtime.ReadMemStats(&baseStats)

		var peakHeap atomic.Uint64
		peakHeap.Store(baseStats.HeapAlloc)
		stopSample := make(chan struct{})
		sampleDone := make(chan struct{})
		go func() {
			defer close(sampleDone)
			var ms runtime.MemStats
			for {
				runtime.ReadMemStats(&ms)
				for {
					cur := peakHeap.Load()
					if ms.HeapAlloc <= cur || peakHeap.CompareAndSwap(cur, ms.HeapAlloc) {
						break
					}
				}
				select {
				case <-stopSample:
					return
				case <-time.After(100 * time.Microsecond):
				}
			}
		}()

		b.StartTimer()
		err = db.Compact()
		b.StopTimer()

		close(stopSample)
		<-sampleDone
		if err != nil {
			_ = db.Close()
			b.Fatal(err)
		}

		var endStats runtime.MemStats
		runtime.ReadMemStats(&endStats)
		peak := peakHeap.Load()
		if endStats.HeapAlloc > peak {
			peak = endStats.HeapAlloc
		}
		if peak > baseStats.HeapAlloc {
			totalPeakDelta += peak - baseStats.HeapAlloc
		}
		_ = db.Close()
	}

	b.ReportMetric(float64(totalPeakDelta)/float64(b.N), "peak-heap-B/op")
}
