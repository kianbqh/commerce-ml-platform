// db_bench-style benchmark for lsmkv.
// Usage: db_bench [--num=N] [--reads=N] [--value_size=B] [--db=/path] [--sync=0|1] [--bloom_bits=10]
//                 [--benchmarks=fillseq,fillrandom,overwrite,readrandom,readmissing,readseq,deleterandom]
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <random>
#include <sstream>
#include <string>
#include <vector>

#include "lsmkv/db.h"

using namespace lsmkv;
using Clock = std::chrono::steady_clock;

struct Flags {
  long num = 1000000;
  int value_size = 100;
  std::string db = "/tmp/lsmkv_bench";
  bool sync = false;
  std::string benchmarks = "fillseq,fillrandom,overwrite,readrandom,readmissing,readseq,deleterandom";
  long reads = -1;
  int bloom_bits = 10;
};

static std::string Key(long i) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%016ld", i);
  return buf;
}

struct Result {
  double secs;
  long ops;
  uint64_t bytes;
  std::vector<double> lat_us;
};

static double Pct(std::vector<double>& v, double p) {
  if (v.empty()) return 0;
  std::sort(v.begin(), v.end());
  return v[std::min(v.size() - 1, static_cast<size_t>(p * v.size()))];
}

static void Report(const char* name, Result r, const DBStats* st) {
  double ops = r.ops / r.secs;
  double mbs = r.bytes / r.secs / 1048576.0;
  std::printf("%-13s : %10.0f ops/s  %8.2f MB/s  %9.3f us/op", name, ops, mbs, 1e6 * r.secs / r.ops);
  if (!r.lat_us.empty())
    std::printf("  p50 %.2f us  p99 %.2f us", Pct(r.lat_us, 0.50), Pct(r.lat_us, 0.99));
  if (st) std::printf("  WA %.2f (SST-only %.2f)", st->WriteAmplification(), st->SSTWriteAmplification());
  std::printf("\n");
}

static void PrintShape(const DBStats& s) {
  std::printf("  levels (files/MB):");
  for (size_t l = 0; l < s.files_per_level.size(); ++l)
    if (s.files_per_level[l]) std::printf("  L%zu=%d/%.1f", l, s.files_per_level[l], s.bytes_per_level[l] / 1048576.0);
  std::printf("  | flushes %lu compactions %lu trivial moves %lu\n", (unsigned long)s.flushes,
              (unsigned long)s.compactions, (unsigned long)s.trivial_moves);
}

int main(int argc, char** argv) {
  Flags f;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto val = [&](const char* p) { return a.substr(std::strlen(p)); };
    if (a.rfind("--num=", 0) == 0) f.num = std::stol(val("--num="));
    else if (a.rfind("--reads=", 0) == 0) f.reads = std::stol(val("--reads="));
    else if (a.rfind("--value_size=", 0) == 0) f.value_size = std::stoi(val("--value_size="));
    else if (a.rfind("--bloom_bits=", 0) == 0) f.bloom_bits = std::stoi(val("--bloom_bits="));
    else if (a.rfind("--db=", 0) == 0) f.db = val("--db=");
    else if (a.rfind("--sync=", 0) == 0) f.sync = val("--sync=") == "1";
    else if (a.rfind("--benchmarks=", 0) == 0) f.benchmarks = val("--benchmarks=");
    else { std::fprintf(stderr, "unknown flag %s\n", argv[i]); return 1; }
  }
  if (f.reads < 0) f.reads = f.num;
  if (f.num <= 0 || f.reads <= 0 || f.value_size < 0) {
    std::fprintf(stderr, "num and reads must be positive; value_size must be nonnegative\n");
    return 1;
  }
  std::printf("lsmkv db_bench  keys=%ld  key=16B  value=%dB  sync_wal=%d  bloom_bits=%d  raw data=%.1f MB\n", f.num,
              f.value_size, f.sync, f.bloom_bits, f.num * (16.0 + f.value_size) / 1048576.0);
  std::printf("------------------------------------------------------------------------------------------\n");

  Options opts;
  opts.sync_wal = f.sync;
  opts.bloom_bits_per_key = f.bloom_bits;
  std::mt19937_64 rng(301);
  std::string value(f.value_size, 'v');
  for (auto& c : value) c = static_cast<char>('a' + rng() % 26);
  std::unique_ptr<DB> db;
  auto fresh = [&]() {
    db.reset();
    std::filesystem::remove_all(f.db);
    db = DB::Open(f.db, opts);
    if (!db) std::fprintf(stderr, "could not open benchmark database: %s\n", f.db.c_str());
    return bool(db);
  };
  const long sample_every = 16;

  std::stringstream ss(f.benchmarks);
  std::string name;
  while (std::getline(ss, name, ',')) {
    Result r{0, 0, 0, {}};
    std::string extra;
    DBStats before = db ? db->Stats() : DBStats();
    bool writes = false;
    auto t0 = Clock::now();
    if (name == "fillseq" || name == "fillrandom") {
      if (!fresh()) return 1;
      std::vector<long> order(f.num);
      for (long i = 0; i < f.num; ++i) order[i] = i;
      if (name == "fillrandom") std::shuffle(order.begin(), order.end(), rng);
      t0 = Clock::now();
      for (long i = 0; i < f.num; ++i)
        if (!db->Put(Key(order[i]), value)) {
          std::fprintf(stderr, "write failed after %ld completed operations\n", i);
          return 1;
        }
      r.ops = f.num;
      r.bytes = f.num * (16 + f.value_size);
      writes = true;
    } else if (name == "overwrite") {
      if (!db && !fresh()) return 1;
      for (long i = 0; i < f.num; ++i)
        if (!db->Put(Key(rng() % f.num), value)) {
          std::fprintf(stderr, "overwrite failed after %ld completed operations\n", i);
          return 1;
        }
      r.ops = f.num;
      r.bytes = f.num * (16 + f.value_size);
      writes = true;
    } else if (name == "readrandom" || name == "readmissing") {
      if (!db) { std::fprintf(stderr, "run a fill benchmark first\n"); return 1; }
      long found = 0;
      bool missing = name == "readmissing";
      for (long i = 0; i < f.reads; ++i) {
        std::string k = missing ? Key(rng() % f.num) + "x" : Key(rng() % f.num);
        if (i % sample_every == 0) {
          auto a = Clock::now();
          found += db->Get(k).has_value();
          r.lat_us.push_back(std::chrono::duration<double, std::micro>(Clock::now() - a).count());
        } else {
          found += db->Get(k).has_value();
        }
      }
      r.ops = f.reads;
      r.bytes = found * (16 + f.value_size);
      char buf[64];
      std::snprintf(buf, sizeof(buf), "  found %ld of %ld keys\n", found, f.reads);
      extra = buf;
    } else if (name == "readseq") {
      if (!db) { std::fprintf(stderr, "run a fill benchmark first\n"); return 1; }
      auto all = db->Scan("", "");
      r.ops = static_cast<long>(all.size());
      for (auto& kv : all) r.bytes += kv.first.size() + kv.second.size();
    } else if (name == "deleterandom") {
      if (!db && !fresh()) return 1;
      for (long i = 0; i < f.num / 10; ++i)
        if (!db->Delete(Key(rng() % f.num))) {
          std::fprintf(stderr, "delete failed after %ld completed operations\n", i);
          return 1;
        }
      r.ops = f.num / 10;
      r.bytes = r.ops * 16;
      writes = true;
    } else {
      std::fprintf(stderr, "unknown benchmark %s\n", name.c_str());
      return 1;
    }
    r.secs = std::chrono::duration<double>(Clock::now() - t0).count();
    if (r.ops == 0) r.ops = 1;
    DBStats st = db->Stats();
    Report(name.c_str(), r, writes ? &st : nullptr);
    if (writes) PrintShape(st);
    std::printf("%s", extra.c_str());
    if (name == "readmissing" || name == "readrandom") {
      // Per-benchmark deltas. A probe is "absent" when the key is not in that table:
      // absent = checks - true hits, true hits = block reads - false positives.
      double checks = double(st.bloom_checks - before.bloom_checks);
      double neg = double(st.bloom_negatives - before.bloom_negatives);
      double fp = double(st.bloom_false_positives - before.bloom_false_positives);
      double reads = double(st.block_reads - before.block_reads);
      double absent = checks - (reads - fp);
      std::printf("  bloom: %.0f table probes, %.0f skipped by filter (%.1f%%), false-positive rate %.2f%%, "
                  "data blocks read per Get %.2f\n",
                  checks, neg, checks ? 100.0 * neg / checks : 0.0, absent ? 100.0 * fp / absent : 0.0,
                  reads / double(r.ops));
    }
  }
  db.reset();
  std::filesystem::remove_all(f.db);
  return 0;
}
