# timberkv

A persistent Log-Structured Merge-Tree (LSM-Tree) key-value storage engine written in Go from scratch using only the standard library.

## Architecture

```text
  Put / Delete
       │
       ├──► 1. Append to WAL (CRC32 + optional fsync)
       └──► 2. Insert into SkipList MemTable (RAM)
                 │
                 ▼ (when size >= MemtableLimit, default 4 MB)
           Flush sorted entries to SSTable (.tmp + Sync + Rename) & reset WAL
                 │
                 ▼ (when SSTable count >= CompactionThreshold, default 4)
           Background k-way merge compaction (2-phase compact.commit marker)

  Get(key)
       ├──► 1. Active SkipList MemTable
       └──► 2. SSTables (newest ──► oldest)
                 ├── [minKey, maxKey] range check (RAM)
                 ├── Bloom filter check (RAM, 0 disk I/O on miss)
                 └── Binary search sparse index ──► ReadAt single block
```

### On-Disk SSTable Layout
```text
[ Sorted Data Entries ]  [ Bloom Filter ]  [ Sparse Index (every 16th key) + maxKey ]  [ 24B Footer ]
```

## Key Engineering Details

* **SkipList MemTable (`skiplist.go`):** 32-level probabilistic SkipList tracking approximate byte size, in-place updates, and tombstone markers.
* **WAL (`wal.go`):** Segmented binary logs (`wal_%06d.log`, with legacy `wal.log` still recovered and rotated on flush) framed with a 4-byte `CRC32` checksum (`[4B CRC32][4B KeyLen][4B ValLen][1B Tombstone][Key][Value]`). Downgrading a database directory containing `wal_*.log` segments to an older build is unsupported because older builds ignore `wal_*.log` files. Truncates half-written crash tails on recovery and rejects corrupted records (`ErrCorruptWAL`). Failed or partial appends truncate back to the last good offset; if rollback truncation or `fsync` fails, further writes are rejected (`ErrWALFailed`). If `fsync` fails after writing to the OS page cache, that record may or may not survive a restart. Supports per-write `file.Sync()` (default) or OS page-cache buffered writes (`DisableSync: true`); rotating WAL segments always `fsync`s the frozen segment before switching to a new one. Note: Windows does not support `fsync` on directory handles, so directory metadata durability (WAL creation, SSTable renames, and unlinks) applies to Unix only.
* **Immutable SSTables (`sstable.go`):** Written atomically via `.sst.tmp` + `Sync` + `Rename`. Reads use `os.File.ReadAt`, allowing concurrent `Get` calls under `sync.RWMutex` without shared cursor locks.
* **Zero-Alloc Bloom Filters (`bloom.go`):** Double-hashing (FNV-1a + seeded FNV-1) sized for a 1% target false-positive rate (~10 bits/key), serialized inside each SSTable.
* **Crash-Safe Background Compaction (`compaction.go`):** Streaming $O(N \log K)$ k-way min-heap merge (`container/heap`) over `SSTableIterator`s. Deduplicates overwritten keys, purges tombstones when merging from the oldest SSTable, runs merge I/O outside `db.mu`, and uses a 2-phase `compact.commit` marker so crashes mid-compaction cannot resurrect deleted keys.

## Usage

```go
package main

import (
	"fmt"
	"github.com/rushikeshvpatil/timberkv"
)

func main() {
	db, err := timberkv.OpenDB("./mydata")
	if err != nil {
		panic(err)
	}
	defer db.Close()

	_ = db.Put("user:1", "alice")
	if val, ok, err := db.Get("user:1"); err != nil {
		panic(err)
	} else if ok {
		fmt.Println("got:", val)
	}
	_ = db.Delete("user:1")
}
```

Custom thresholds can be passed via `OpenDBWithOptions`:

```go
db, err := timberkv.OpenDBWithOptions("./mydata", timberkv.Options{
	MemtableLimit:       256 * 1024, // flush at 256 KB
	CompactionThreshold: 4,          // auto-compact at 4 SSTables (-1 disables)
	DisableSync:         false,      // true skips per-write fsync for buffered throughput
})
```

## Benchmarks

Measured on Windows (`amd64`, 13th Gen Intel Core i5-13420H):

### End-to-End Workload (`go run ./cmd/demo`)

| Operation | Throughput | Avg Latency | Notes |
| --- | ---: | ---: | --- |
| `Put` (`fsync` per write, 500 ops) | 101 ops/sec | 9.933 ms | Calls `file.Sync()` on every mutation (directory fsync is Unix-only) |
| `Put` (WAL buffered, 20,000 ops) | 13,020 ops/sec | 76.8 µs | ~129x faster via OS page cache |
| `Get` SSTable Hit (10,000 ops) | 10,287 ops/sec | 97.2 µs | Sparse index binary search + `ReadAt` block |
| `Get` SSTable Miss (10,000 ops) | 73,708 ops/sec | 13.6 µs | Bloom filter skips disk reads (~7.2x faster than hits) |

* **Compaction:** Merged **8 SSTables (2147.33 KB)** into **1 SSTable (1237.09 KB)** in **539 ms** (**42.4% disk space saved** after 5,000 overwrites + 5,000 deletes).

### Go Microbenchmarks (`go test -run=^$ -bench=. -benchmem ./...`)

| Benchmark | Time / op | Bytes / op | Allocs / op |
| --- | ---: | ---: | ---: |
| `BenchmarkDBPutSync-12` | 15,489,585 ns/op | 153 B/op | 3 |
| `BenchmarkDBPutBuffered-12` | 52,309 ns/op | 144 B/op | 3 |
| `BenchmarkDBGetMemtable-12` | 1,413 ns/op | 0 B/op | 0 |
| `BenchmarkDBGetSSTableHit-12` | 388,188 ns/op | 2,439 B/op | 44 |
| `BenchmarkDBGetSSTableMiss-12` | 7,524 ns/op | 29 B/op | 0 |
| `BenchmarkBloomMayContain-12` | 293.2 ns/op | 0 B/op | 0 |

## Run Tests & Benchmarks

```powershell
# Run all unit, crash-recovery, invariant, and concurrency tests
go test -v ./...

# Run microbenchmarks (PowerShell requires quoting -bench=.)
go test "-run=^$" "-bench=." "-benchmem" ./...

# Run the end-to-end workload & compaction demo
go run ./cmd/demo
```
