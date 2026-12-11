#!/usr/bin/env bash
# Builds in Release, runs unit tests, then the benchmark suite. Results -> results/
set -euo pipefail
cd "$(dirname "$0")/.."
NUM=${NUM:-1000000}
DB_DIR=${DB_DIR:-/tmp/lsmkv_bench}
mkdir -p results
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release >/dev/null
cmake --build build -j"$(nproc)"
(cd build && ctest --output-on-failure) | tee results/tests.log
{
  echo "# $(date -Iseconds)  $(uname -srm)  $(lscpu | awk -F: '/Model name/{gsub(/^ +/,"",$2);print $2}')"
  echo "## default (async WAL, bloom 10 bits/key)"
  ./build/db_bench --num="$NUM" --db="$DB_DIR"
  echo
  echo "## bloom enabled: controlled fillrandom/readrandom/readmissing comparison"
  ./build/db_bench --num="$NUM" --db="$DB_DIR" --benchmarks=fillrandom,readrandom,readmissing
  echo
  echo "## bloom filter disabled (for comparison)"
  ./build/db_bench --num="$NUM" --db="$DB_DIR" --bloom_bits=0 --benchmarks=fillrandom,readrandom,readmissing
  echo
  echo "## durable writes: fdatasync per Put (smaller N, it is slow by design)"
  ./build/db_bench --num=$((NUM / 50)) --db="$DB_DIR" --sync=1 --benchmarks=fillrandom
} | tee results/bench.txt
echo "Saved results/bench.txt"
