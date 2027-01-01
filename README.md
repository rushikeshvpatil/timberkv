# timberkv

A persistent Log-Structured Merge-Tree (LSM-Tree) key-value storage engine written in Go using only the standard library.

## Architecture

```text
  Put(k, v) / Delete(k)
       │  (acquires db.mu; blocks on flushCond only if a second MemTable fills)
       ├──► 1. Append CRC32 frame to active WAL segment (wal_%06d.log) + optional fsync
       └──► 2. Insert into active 32-level SkipList MemTable (RAM)
                 │
                 ▼ (when active MemTable size >= MemtableLimit, default 4 MB)
           Rotate under db.mu:
             - Create & dir-sync next wal_%06d.log
             - fsync & close old WAL (even when DisableSync=true)
             - Freeze active MemTable, open fresh active MemTable, wake flusherLoop
                 │
                 ▼ (off db.mu in background flusherLoop; exponential backoff 25ms..2s on error)
           Write & sync sst_%06d.sst (.sst.tmp -> Sync -> Rename -> dirSync)
           Delete frozen WAL + dirSync ONLY after SSTable & dir entry are synced
           Publish SSTable to db.sstables, clear frozen MemTable, wake blocked writers
                 │
                 ▼ (when SSTable count >= CompactionThreshold, default 4)
           Background k-way streaming merge compaction (compact.commit 2-phase protocol)

  Get(key)  [under db.mu.RLock]
       ├──► 1. Active SkipList MemTable
       ├──► 2. Frozen SkipList MemTable (if flush is in progress / retrying)
       └──► 3. SSTables (newest ──► oldest; errors surface immediately)
                 ├── [minKey, maxKey] range check (RAM)
                 ├── Bloom filter check (RAM, 0 disk I/O on miss)
                 └── Binary search sparse index ──► ReadAt single block + verify CRC32
```

### Lock Ordering

`DB` enforces a strict two-lock hierarchy (`compactMu` -> `mu`):
1. `compactMu` (outermost) — held by `Compact()` and `Close()` teardown.
2. `mu` (inner, paired with `flushCond`) — protects in-memory MemTables, WAL rotation/appends, `sstables`, and lifecycle flags.

`flusherLoop` never acquires `compactMu`, and neither `flusherLoop` nor `Compact()` holds `mu` while writing SSTables or unlinking old WALs. `Close()` marks `closed = true`, signals both background goroutines, broadcasts `flushCond` under `mu`, waits for `<-flushDone` and `<-compactDone` outside all locks, then acquires `compactMu -> mu` to close open file handles and release `LOCK`.

## On-Disk Format

A database directory contains:

* **`LOCK`**: Exclusive directory lock (`flock` `LOCK_EX|LOCK_NB` on Unix, exclusive `CreateFile` with `shareMode=0` on Windows).
* **`wal_%06d.log`** (and legacy **`wal.log`**): Append-only WAL segments.
  * **Version 2 (new segments)**: Starts with a 12-byte file header `[4B magic "TMWL" (0x4C574D54)][4B version = 2][4B fileHeaderCRC32]`. Each record has a 17-byte header + payload: `[4B HeaderCRC32][4B KeyLen][4B ValLen][1B Tombstone][4B PayloadCRC32][Key][Value]`, where `HeaderCRC32` covers `[KeyLen..Tombstone]` and `PayloadCRC32` covers `[Key..Value]`.
  * **Legacy v1 (existing `wal.log` / `wal_*.log`)**: No file header; 13-byte prefix + payload `[4B CRC32][4B KeyLen][4B ValLen][1B Tombstone][Key][Value]` (CRC32-IEEE covers `[KeyLen..Value]`), still recovered automatically on open.
* **`sst_%06d.sst`** (format v3, magic `0x544D4233` / `"TMB3"`; legacy `"TMBR"` / `"TMBS"` tables are rejected with `ErrCorruptSSTable`):
  ```text
  [ Block 0 (<=16 entries) + 4B CRC32 ] ... [ Block N-1 + 4B CRC32 ]
  [ Bloom Filter + 4B CRC32 ]
  [ Sparse Index (every 16th key + maxKey) + 4B CRC32 ]
  [ 28B Footer: 8B filterOffset | 8B indexOffset | 4B entryCount | 4B footerCRC32 | 4B magic ]
  ```
  * Each sorted entry inside a block is encoded as `[4B KeyLen][4B ValLen][1B Tombstone][Key][Value]`.
  * Bloom filter payload encodes `[4B m bits][4B k hashes][bitset]` using FNV-1a + seeded FNV-1 double hashing for a 1% target false-positive rate.
* **`compact.commit`**: 2-phase compaction commit marker listing `targetName`, `stageName`, and replaced SSTable filenames.
* **Transient files**: `*.sst.tmp`, `*.sst.compact`, and `compact.commit.tmp` (automatically deleted on recovery if a crash interrupted staging).

## Startup Recovery Order (`OpenDB` / `OpenDBWithOptions`)

1. Acquire `LOCK` (`ErrDirLocked` if already open elsewhere; released on any open failure).
2. `recoverCompaction`: if `compact.commit` exists, finish deleting old SSTables (if `.sst.compact` has not yet been promoted), rename `.sst.compact` -> `sst_XXXXXX.sst`, sync directory (Unix), and remove `compact.commit`.
3. `loadSSTables`: remove leftover `.sst.tmp`, `.sst.compact`, and `compact.commit.tmp`, then open `sst_*.sst` in ascending ID order while verifying footer magic, footer CRC32, Bloom filter CRC32, and sparse index CRC32.
4. `listWALFiles`: discover WAL segments ordered strictly oldest to newest—legacy `wal.log` first if present, followed by `wal_%06d.log` sorted ascending by sequence ID.
5. Replay WALs in order:
   * If multiple segments remain after a crash mid-flush, each older segment (`0 .. len-2`) is replayed in order, written to a synced SSTable (when non-empty), and removed (+ dir-synced on Unix) before proceeding to the next segment.
   * The newest segment is replayed into the active MemTable (truncating any torn partial tail) and kept open for subsequent writes; if no WAL exists, `wal_000001.log` is created (+ dir-synced on Unix).

## Guarantees

* **Write admission semantics**: `Put`/`Delete` returns `nil` only once the mutation is accepted in both the active WAL and MemTable, and returns a non-nil error only when rejected—with the documented caveat that if post-write `fsync` fails after bytes enter the OS page cache, that record may or may not survive a restart.
* **WAL rollback, header validation & failure latching**: During replay, v2 validates `HeaderCRC32` before trusting `KeyLen`/`ValLen`/`Tombstone`. Only real torn tails (incomplete header, incomplete payload with a valid header, or a zero-filled tail reaching EOF) are truncated; any other bad header, bad CRC, or mid-file zeros returns `ErrCorruptWAL` and leaves the WAL file unchanged. Failed or partial `Append`s roll back to `goodOffset` (`Truncate` + `Sync`); rollback failure, `fsync` failure, or rotation `SyncAndClose` failure latches `ErrWALFailed` and rejects further writes.
* **Checksummed SSTables & error surfacing**: Corruption in WAL records (`ErrCorruptWAL`) or any SSTable section (`ErrCorruptSSTable`) returns an error immediately instead of falling through to older tables.
* **Bounded MemTables & safe backpressure**: At most one `frozen` MemTable is buffered while background flushing runs. Writers only block when a second MemTable fills, and wake immediately on flush completion, flush error, fatal DB error (`ErrDBFailed`), or `Close()`.
* **Failed flush preservation & retries**: If a background flush fails, `frozen` remains readable in RAM and its WAL stays on disk while `flusherLoop` retries with exponential backoff (`25ms` doubling up to `2s`, resetting on success; `Flush()` retries immediately and `Close()` interrupts backoff).
* **Durable WAL removal & synchronous `Flush()`**: A frozen WAL is unlinked only after its SSTable and directory entry are synced. `Flush()` returns `nil` only after every write preceding the call is synced into SSTables and prior WAL segments are removed.
* **Fatal compaction containment**: Unrecoverable errors after old SSTables are closed mark the DB failed (`ErrDBFailed`), close table handles safely, stop the background flusher (preventing SSTable publication or WAL removal), broadcast `flushCond`, and preserve recovery markers/WALs on disk for reopen recovery.

## Limitations

* **Full compaction & write amplification**: Compaction merges all existing SSTables into one table (`O(total database size)` rewrite cost per cycle), increasing write amplification as cold data grows compared to leveled or tiered compaction.
* **`fsync` under lock during WAL rotation**: Rotating to a new WAL segment (`rotateLocked`) creates the new segment and calls `SyncAndClose()` (fsyncing the frozen WAL even when `DisableSync=true`) while holding `db.mu.Lock()`, briefly stalling reads and writes once per `MemtableLimit`.
* **No power-loss directory durability on Windows**: Directory `fsync` (`defaultSyncDir`) is a documented no-op on Windows because `os.File.Sync` does not flush directory metadata handles; power loss around file creation, renames, or unlinks is only directory-durable on Unix.
* **No downgrade support**: Older builds only read `wal.log` and ignore `wal_%06d.log` segments. Opening a database directory created or rotated by this version with an older build is unsupported.
* **Single-process & point-API scope**: Provides point `Put`/`Delete`/`Get` and `Flush`/`Compact`/`BackgroundError`/`Close` with single-process locking (`LOCK`), without range iterators, compression, or replication.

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
	MemtableLimit:       256 * 1024, // rotate/flush at 256 KB
	CompactionThreshold: 4,          // auto-compact at 4 SSTables (-1 disables)
	DisableSync:         false,      // true skips per-write fsync (still fsyncs old WAL on rotation)
})
```

## Benchmarks

* **Machine**: Windows (`amd64`), 13th Gen Intel(R) Core(TM) i5-13420H, 15.6 GB RAM
* **Toolchain**: `go version go1.27.5 windows/amd64` (`go.mod` targets `go 1.22.0`)
* **Sync notes**: `DisableSync: false` calls `file.Sync()` on every WAL `Append` and on rotation; `DisableSync: true` writes buffered to the OS page cache and still calls `file.Sync()` on old WAL segments when rotating. Directory entry `fsync` is a no-op on Windows.

### End-to-End Workload (`go run ./cmd/demo`)

| Operation | Sync Mode | Throughput | Avg Latency | Total |
| --- | --- | ---: | ---: | ---: |
| `Put` (500 ops) | `DisableSync: false` (`fsync`/write) | 1,134 ops/sec | 882.2 µs | 441 ms |
| `Put` (20,000 ops) | `DisableSync: true` (buffered WAL) | 67,412 ops/sec | 14.8 µs | 297 ms |
| `Get` SSTable Hit (10,000 ops) | n/a | 52,780 ops/sec | 18.9 µs | 189 ms |
| `Get` SSTable Miss / Bloom (10,000 ops) | n/a | 726,570 ops/sec | 1.4 µs | 14 ms |

* **Compaction**: Merged **8 SSTables (2154.76 KB)** into **1 SSTable (1258.31 KB)** in **72 ms** (**41.6% disk saved** after 5,000 overwrites + 5,000 tombstones).

### Go Microbenchmarks (`go test -run=^$ -bench=. -benchmem ./...`)

| Benchmark | Sync / Config | Time / op | Percentiles | Memory / op | Allocs / op |
| --- | --- | ---: | --- | ---: | ---: |
| `BenchmarkDBPutSync-12` | `DisableSync: false` (`fsync`/write) | 1,111,304 ns/op | — | 145 B/op | 3 |
| `BenchmarkDBPutBuffered-12` | `DisableSync: true` (4 MB MemTable) | 14,239 ns/op | — | 144 B/op | 3 |
| `BenchmarkDBPutLatencyDuringFlushes/Buffered_WAL-12` | `DisableSync: true`, 32 KB limit | 78,986 ns/op | —* | 1,041 B/op | 3 |
| `BenchmarkDBPutLatencyDuringFlushes/Sync_WAL-12` | `DisableSync: false`, 4 KB limit | 1,798,093 ns/op | `p50`: 1,352,900 ns, `p99`: 6,228,200 ns | 5,244 B/op | 6 |
| `BenchmarkDBGetMemtable-12` | Active SkipList lookup | 611.8 ns/op | — | 0 B/op | 0 |
| `BenchmarkDBGetSSTableHit-12` | `MemtableLimit: 64 KB`, uniform across all 10k keys | 21,012 ns/op | — | 2,456 B/op | 45 |
| `BenchmarkDBGetSSTableMiss-12` | `MemtableLimit: 64 KB`, Bloom miss | 583.4 ns/op | — | 29 B/op | 0 |
| `BenchmarkCompaction-12` | 4 × 2,000 entries (1 KB values), streaming merge | 97,035,350 ns/op | — | 27,748,060 B/op (`peak-heap`: 3,606,285 B/op) | 43,675 |
| `BenchmarkBloomMayContain-12` | In-RAM Bloom check | 66.79 ns/op | — | 0 B/op | 0 |
| `BenchmarkSkiplistPut-12` | Pure SkipList insert | 818.1 ns/op | — | 80 B/op | 2 |
| `BenchmarkSkiplistGet-12` | Pure SkipList lookup | 548.8 ns/op | — | 0 B/op | 0 |

*\*Per-operation `p50`/`p99` percentiles for `Buffered_WAL` are omitted on Windows because Go's `time.Now()` clock tick granularity cannot resolve sub-millisecond operations without timer quantization artifacts.*

### Demo vs. Microbenchmark SSTable Hit Latency

`BenchmarkDBGetSSTableHit-12` measured **21.0 µs/op** (`21,012 ns/op`) versus **18.9 µs/op** in `cmd/demo`. While the two runs differ in setup (`cmd/demo` uses `MemtableLimit = 256 KB` and sequentially reads `k_020000..k_039998`, whereas `BenchmarkDBGetSSTableHit` uses `MemtableLimit = 64 KB` and loops across all 10,000 keys), individual factors have not been isolated or measured, so the cause of the gap is not confirmed.

## Run Tests & Benchmarks

```powershell
# Vet and run all tests
go vet ./...
go test -count=1 -v ./...

# Run microbenchmarks (PowerShell requires quoting -bench=.)
go test "-run=^$" "-bench=." "-benchmem" ./...

# Run end-to-end workload & compaction demo
go run ./cmd/demo
```
