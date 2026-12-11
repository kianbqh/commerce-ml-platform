# LSM-tree engine

This C++17 library backs the optional purchase-history store in [the commerce platform](../README.md).

```
Put/Delete -> CRC WAL -> skiplist memtable -> L0 SSTables
                                            |
                                            v
                                 leveled compaction, L1+
Get -> memtable -> overlapping L0 newest first -> disjoint higher levels
                  Bloom filter -> sparse block index -> data block
```

The default memtable is 4 MiB, data blocks are approximately 4 KiB, and Bloom filters use 10 bits per key. A manifest names the active WAL and tables. Manifest replacement uses a temporary file, rename and directory synchronization. Compaction merges sorted sources with newer values winning; non-overlapping files can move between levels without rewriting data.

Tombstones stay whenever a deeper level can overlap the entire merged range, including the full bounds of selected next-level tables. A regression covers the case where an incoming narrow table merges a wider table; checking only the incoming range can resurrect a deleted deeper key. A zero-bit Bloom setting emits no filter and skips key hashing.

## Build

Linux/WSL2 or macOS with a C++17 compiler and CMake 3.16+:

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4
ctest --test-dir build --output-on-failure
```

GoogleTest 1.14 is fetched when absent. The 24 cases include a randomized `std::map` oracle across flushes/compactions, range scans, WAL corruption/truncation, reopen, Bloom behavior and the fixed-width C ABI. The `SIGKILL` case acknowledges writes only after `fdatasync`; it checks every acknowledged key after reopening. It does not simulate hardware power loss.

`LSMKV_SANITIZE=ON` enables AddressSanitizer and UBSan. The parent module documents the complete build and Python feature checks.

## Engine benchmark

Use an owned native Linux directory for `--db`; fill benchmarks remove that directory before creating a fresh database. The program removes its owned benchmark database when done.

```bash
./build/db_bench --num=1000000 --db="$RUNTIME/db-bench"
./build/db_bench --num=1000000 --db="$RUNTIME/db-bench" --bloom_bits=0 \
  --benchmarks=fillrandom,readrandom,readmissing
./build/db_bench --num=200 --db="$RUNTIME/db-bench" --sync=1 \
  --benchmarks=fillrandom
```

Output includes throughput, sampled read p50/p99 (one in 16 operations), cumulative write amplification, table counts and Bloom probe counters. The default sequence measures reads after both a random fill and an overwrite workload; a no-Bloom comparison must use the same sequence for a fair ratio. Asynchronous WAL throughput does not establish per-write power-loss durability. Synchronized writes expose its cost separately.

Local measurements are linked from the parent module. `../docs/reference_db_bench_build_box.txt` preserves an original reference from another host. It predates the disabled-Bloom correction and is not used for the current comparison.

## Local engine run

The [complete log](../results/db-bench.txt) records one run on the documented WSL2 host, with 16-byte keys and 100-byte values:

| Workload | Size | Recorded result |
|---|---:|---:|
| Sequential fill, asynchronous WAL | 1,000,000 writes | 37,050 ops/s; WA 2.13, SST-only 1.04 |
| Random fill, asynchronous WAL | 1,000,000 writes | 13,734 ops/s; WA 7.11, SST-only 6.01 |
| Random read after fill and overwrite | 1,000,000 reads | 103,853 ops/s; sampled p99 4.81 µs |
| Matched missing reads, Bloom on | 1,000,000 reads | 1,823,284 ops/s |
| Matched missing reads, Bloom off | 1,000,000 reads | 336,540 ops/s |
| Random writes with fdatasync per write | 200 writes | about 10 ops/s; 100.604 ms/write |

The matched missing-read comparison was **5.42×** faster with Bloom filtering. It skipped 99.1% of table probes, with a measured 0.92% false-positive rate. These matched runs both used `fillrandom,readrandom,readmissing`; the default read result above additionally includes an overwrite workload and is separate.

The synchronized probe is deliberately small because the host exhibited slow journal commits. Its 200 writes fit in the memtable, so it measures WAL synchronization and includes no SSTable flush. The original synchronized `SIGKILL` recovery case separately verified all acknowledged writes after reopening. These timing results describe this host and protocol; they are separate from the real feature lookup results.

The implementation serializes operations within a DB object. Background compaction, a block cache, prefix compression, MVCC, snapshots and cross-process locking are outside this experiment.
