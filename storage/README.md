# Online purchase-history store

I wanted to try a durable, updatable alternative to the recommendation pipeline’s sorted NumPy arrays. This module implements a C++17 LSM-tree and a small Python adapter for the ranker’s `(user, product)` purchase-history lookup. A write can replace one pair without rebuilding the feature export.

The default recommendation API continues to use its array backend. `KVContext` is an explicit adapter for the same `make_features` function; this module measures its lookup behavior and checks feature equivalence separately from the existing HTTP measurements.

```mermaid
flowchart LR
  A[Existing dbt feature export] --> B[Sorted pair keys and float32 values]
  B --> C[PairHistoryStore bulk load]
  C --> D[C++ LSM-tree]
  D --> E[KVContext.pair_history]
  E --> F[Unchanged ranker feature function]
```

Each key is an eight-byte big-endian integer, `user_index * catalog_size + product_index`. Each value contains three little-endian float32 values: purchase count, last order number and reorder count. One C ABI call serves a batch of candidate lookups. Missing pairs return zeros.

The engine has a skiplist memtable, CRC-framed WAL, SSTables with Bloom filters and sparse indexes, and leveled compaction. Writes and reads are serialized inside a DB instance. WAL synchronization is optional; the crash-recovery test uses synchronized acknowledgments. This is a local storage experiment, with no background compaction, cross-process writer lock, replication or production deployment.

## Local cache result

The accepted Instacart test export contains **12,984,631 purchase-history pairs** over a catalog of 49,688 products. Loading, flushing and compacting them took **242.14 s**, or **53,625 pairs/s**; the database files totaled **316,438,929 bytes**. This reused the existing export without another warehouse or model run.

The single-thread lookup run checked every one of 5,000 requests, each with 100 candidate lookups:

| Backend | Request p50 | Request p99 | Request mean |
|---|---:|---:|---:|
| LSM | 47.29 µs | 48.50 ms | 2.48 ms |
| NumPy searchsorted | 13.21 µs | 76.54 µs | 21.06 µs |

The LSM backend was slower and had a substantial long tail. The raw samples are retained in [the lookup result](results/real-feature-bench.json); this one-machine, one-pass microbenchmark measures local feature lookups separately from the platform's HTTP results. The workload and timer boundaries are described below.

![Empirical latency upper tail for the real purchase-history lookup run. LSM has a substantial millisecond tail; all NumPy requests finish below one millisecond.](results/feature-latency.png)

Of these 5,000 requests, 618 LSM requests exceeded 1 ms and 377 exceeded 10 ms; none of the NumPy requests exceeded 1 ms. The [plot script](bench/plot_feature_latency.py) independently recomputes percentiles and means from every saved sample.

All 12,984,631 loaded pairs matched after reopening. A separate real-cache check compared 51,200 feature rows across all 16 columns with seeded synthetic candidates/scores, and verified online replacement, restoration and another reopen. [Exact parity](results/real-feature-parity.json) · [local checks and version boundaries](results/validation.json).

A separate [current-engine synthetic run](results/synthetic-feature-bench.json) used 1,999,791 unique pairs. It loaded in 68.29 s at 29,286 pairs/s; LSM request p50/p99 was 36.26/73.19 µs, versus NumPy 9.47/30.50 µs, with all 5,000 requests equal. These timings belong to the smaller synthetic workload.

The earlier synthetic trial remains [explicitly provisional](results/synthetic-feature-bench-provisional.json): it overlapped the original engine's fsync-heavy checks and predates the engine corrections. Both original and corrected records are retained separately; neither replaces the real-cache result above.

The separate 1M-key engine workload used 16-byte keys and 100-byte values. It recorded 13,734 asynchronous random writes/s (WA 7.11, SST-only 6.01) and 103,853 random reads/s after an overwrite workload, with sampled p99 4.81 µs. Matched missing-key reads were 5.42× faster with Bloom filtering. A bounded 200-write probe with fdatasync per write managed about 10 writes/s on this host. [Engine protocol and results](lsmkv/README.md#local-engine-run) · [complete raw log](results/db-bench.txt).

## Build and checks

Linux or WSL2, C++17, CMake 3.16+, Python 3.11+, NumPy and pytest are needed. GoogleTest 1.14 is fetched if an installed copy is unavailable.

```bash
make -C storage test
```

The 24 engine cases cover random operations against `std::map`, ordering, deletes, compaction, torn WAL tails, synchronized writes followed by `SIGKILL`, and the C ABI. They include regressions for a wider-table tombstone merge and truly disabled Bloom filters. Five adapter tests compare purchase-history values and all ranker feature columns, reopen the database and exercise online replacement. Two additional cases check the benchmark’s advertised hit/miss mixture. A separate CI job runs the complete current suite in release and ASan/UBSan builds, plus the Python checks.

To keep build files and test databases in a native Linux directory on a G-backed WSL disk:

```bash
export TMPDIR=/path/to/owned/native/tmp
mkdir -p "$TMPDIR"
make -C storage test BUILD=/path/to/owned/native/build JOBS=4
```

For ASan/UBSan:

```bash
cmake -S storage/lsmkv -B /path/to/owned/native/build-asan \
  -DCMAKE_BUILD_TYPE=Debug -DLSMKV_SANITIZE=ON
cmake --build /path/to/owned/native/build-asan --target lsmkv_tests -j4
/path/to/owned/native/build-asan/lsmkv_tests
```

## Existing feature exports

The loader reads exported arrays directly; it does not rerun dbt or train models. Keep the database and temporary files in an owned writable directory. The accepted cache used for local verification is unchanged.

Run the real-cache verifier in the platform's Python environment: it uses `recsys.data.Dataset`, including its DuckDB dependency. The synthetic adapter tests need only NumPy and pytest.

```bash
export PYTHONPATH=recsys:storage
export LSMKV_LIB=/path/to/native/build/liblsmkv_c.so
python storage/tools/load_features.py --features "$FEATURES" \
  --stage test --db "$RUNTIME/pairs" --compact
python storage/tools/verify_features.py --features "$FEATURES" \
  --stage test --db "$RUNTIME/pairs" --out storage/results/parity.json
```

The verifier checks source array hashes against the existing manifest and reads every loaded pair after reopening. It also computes 51,200 ranker feature rows from the real cache, using 512 seeded users and synthetic candidate lists/scores, and compares all 16 columns exactly. It then replaces and restores one value and reopens again. Only counts and feature identities are exported; customer and product rows remain local.

## Lookup benchmark

```bash
python storage/bench/bench_feature_store.py --pairs 2000000 --requests 5000 \
  --db "$RUNTIME/synthetic-new" --out storage/results/synthetic-feature-bench.json
python storage/bench/bench_feature_store.py --features "$FEATURES" \
  --stage test --requests 5000 --db "$RUNTIME/real-new" \
  --out storage/results/real-feature-bench.json
```

Both commands require a new or empty database. A uniformly sampled historical pair selects each request’s user, so users are weighted by history size. Each request contains 20 historical product draws and 80 distinct products absent from that user’s history. Historical draws use replacement when fewer than 20 pairs exist. These are controlled lookup requests, separate from actual model candidates and HTTP traffic. Every request checks exact values and the 20/80 mix.

The request timer includes key construction, one batch lookup and output materialization. LSM is timed before NumPy on each request; there are no excluded warmups. Bulk loading includes flush and full compaction, and excludes database opening, mmap setup and source-file hashing. Results retain every per-request latency, source hashes and engine counters. This is one machine and one repetition. Reads followed the bulk load in the same process without an explicit cache-reset step.

A static sorted array is an efficient baseline. The reason to use this engine is durable per-key updates; performance comparisons are reported as measured, without assuming an LSM speedup. Original reference artifacts from another host remain in `docs/reference_*`. They predate the corrected workload and engine checks and are not used as comparison baselines.
