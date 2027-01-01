package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/rushikeshvpatil/timberkv"
)

func main() {
	dir, err := os.MkdirTemp("", "timberkv-bench-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	fmt.Println("timberkv End-to-End Benchmark")
	fmt.Println("=============================")

	// 1. Durable fsync-per-write benchmark
	runSyncWriteBench(filepath.Join(dir, "sync"))

	// 2. Buffered WAL writes + flushes + reads + Bloom misses + compaction
	runMainWorkload(filepath.Join(dir, "main"))
}

func runSyncWriteBench(dir string) {
	db, err := timberkv.OpenDBWithOptions(dir, timberkv.Options{DisableSync: false})
	if err != nil {
		panic(err)
	}
	defer db.Close()

	const n = 500
	start := time.Now()
	for i := 0; i < n; i++ {
		if err := db.Put(fmt.Sprintf("sync_%06d", i), "value_payload_32_bytes_0123456789"); err != nil {
			panic(err)
		}
	}
	printStats(fmt.Sprintf("Put (fsync/write, %d ops)", n), n, time.Since(start))
}

func runMainWorkload(dir string) {
	db, err := timberkv.OpenDBWithOptions(dir, timberkv.Options{
		MemtableLimit:       256 * 1024,
		CompactionThreshold: -1,
		DisableSync:         true,
	})
	if err != nil {
		panic(err)
	}

	const totalKeys = 20000
	val := strings.Repeat("v", 64)

	// Writes
	start := time.Now()
	for i := 0; i < totalKeys; i++ {
		if err := db.Put(fmt.Sprintf("k_%06d", i*2), val); err != nil {
			panic(err)
		}
	}
	printStats(fmt.Sprintf("Put (WAL buffered, %d ops)", totalKeys), totalKeys, time.Since(start))

	// Overwrite 5,000 + delete 5,000 to create duplicate versions & tombstones across SSTables
	for i := 0; i < 5000; i++ {
		if err := db.Put(fmt.Sprintf("k_%06d", i*2), val+"_v2"); err != nil {
			panic(err)
		}
	}
	for i := 5000; i < 10000; i++ {
		if err := db.Delete(fmt.Sprintf("k_%06d", i*2)); err != nil {
			panic(err)
		}
	}
	if err := db.Flush(); err != nil {
		panic(err)
	}

	// Point reads (SSTable hits)
	const readOps = 10000
	start = time.Now()
	for i := 0; i < readOps; i++ {
		k := fmt.Sprintf("k_%06d", (10000+i)*2)
		if _, ok, err := db.Get(k); err != nil || !ok {
			panic(fmt.Sprintf("expected key %s failed: ok=%v err=%v", k, ok, err))
		}
	}
	printStats(fmt.Sprintf("Get SSTable Hit (%d ops)", readOps), readOps, time.Since(start))

	// Absent-key reads inside key range (Bloom filter path)
	start = time.Now()
	for i := 0; i < readOps; i++ {
		k := fmt.Sprintf("k_%06d", i*2+1)
		if _, ok, err := db.Get(k); err != nil || ok {
			panic(fmt.Sprintf("unexpected hit/err for %s: ok=%v err=%v", k, ok, err))
		}
	}
	printStats(fmt.Sprintf("Get SSTable Miss / Bloom (%d ops)", readOps), readOps, time.Since(start))

	// Compaction before/after disk footprint
	filesBefore, bytesBefore := sstStats(dir)
	tCompact := time.Now()
	if err := db.Compact(); err != nil {
		panic(err)
	}
	compactDur := time.Since(tCompact)
	filesAfter, bytesAfter := sstStats(dir)
	savedPct := 100.0 * float64(bytesBefore-bytesAfter) / float64(bytesBefore)

	fmt.Printf("Compaction: %d SSTables (%.2f KB) -> %d SSTable (%.2f KB) in %s (saved %.1f%% disk)\n",
		filesBefore, float64(bytesBefore)/1024, filesAfter, float64(bytesAfter)/1024, compactDur.Round(time.Millisecond), savedPct)

	_ = db.Close()

	// Reopen verification
	db2, err := timberkv.OpenDB(dir)
	if err != nil {
		panic(err)
	}
	defer db2.Close()

	if v, ok, err := db2.Get("k_000000"); err != nil || !ok || v != val+"_v2" {
		panic(fmt.Sprintf("overwrite verification failed after reopen: ok=%v err=%v", ok, err))
	}
	if _, ok, err := db2.Get("k_010000"); err != nil || ok {
		panic(fmt.Sprintf("tombstone verification failed after reopen: ok=%v err=%v", ok, err))
	}
	fmt.Println("Recovery check after reopen: PASS")
}

func printStats(label string, count int, total time.Duration) {
	avg := total / time.Duration(count)
	opsPerSec := float64(count) / total.Seconds()
	fmt.Printf("%-36s %9.0f ops/sec | avg: %-10s | total: %s\n",
		label, opsPerSec, avg.Round(100*time.Nanosecond), total.Round(time.Millisecond))
}

func sstStats(dir string) (int, int64) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		panic(err)
	}
	var count int
	var totalBytes int64
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".sst") {
			count++
			info, err := e.Info()
			if err == nil {
				totalBytes += info.Size()
			}
		}
	}
	return count, totalBytes
}
