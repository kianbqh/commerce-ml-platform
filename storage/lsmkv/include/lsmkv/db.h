#pragma once
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace lsmkv {

struct Options {
  size_t memtable_bytes = 4 << 20;         // flush threshold
  size_t block_bytes = 4 << 10;            // SSTable data block size (sparse index granularity)
  int bloom_bits_per_key = 10;             // ~1% false positive rate; 0 disables
  int l0_compaction_trigger = 4;           // number of L0 files that triggers L0->L1
  uint64_t level1_max_bytes = 10ull << 20; // Ln budget = level1_max_bytes * 10^(n-1)
  uint64_t target_file_bytes = 2ull << 20; // split compaction output at this size
  int num_levels = 7;
  bool sync_wal = false;                   // fdatasync after every write
  bool allow_trivial_move = true;          // move non-overlapping files down without rewriting
};

struct DBStats {
  uint64_t user_bytes_written = 0;     // key+value bytes passed to Put/Delete
  uint64_t wal_bytes_written = 0;
  uint64_t flush_bytes_written = 0;    // memtable -> L0
  uint64_t compaction_bytes_read = 0;
  uint64_t compaction_bytes_written = 0;
  uint64_t flushes = 0;
  uint64_t compactions = 0;
  uint64_t trivial_moves = 0;
  uint64_t bloom_checks = 0;
  uint64_t bloom_negatives = 0;
  uint64_t bloom_false_positives = 0;
  uint64_t block_reads = 0;
  uint64_t wal_records_recovered = 0;
  bool wal_tail_corrupted = false;
  std::vector<int> files_per_level;
  std::vector<uint64_t> bytes_per_level;

  // (WAL + flush + compaction writes) / user bytes
  double WriteAmplification() const {
    if (user_bytes_written == 0) return 0;
    return double(wal_bytes_written + flush_bytes_written + compaction_bytes_written) / double(user_bytes_written);
  }
  // Excludes the WAL: SSTable bytes written per user byte.
  double SSTWriteAmplification() const {
    if (user_bytes_written == 0) return 0;
    return double(flush_bytes_written + compaction_bytes_written) / double(user_bytes_written);
  }
};

class DB {
 public:
  // Opens (creating if needed) a database in `dir`, recovering from MANIFEST + WAL.
  static std::unique_ptr<DB> Open(const std::string& dir, const Options& opts = Options());
  ~DB();  // closes the WAL; un-flushed writes stay in the WAL and are replayed on next Open

  bool Put(std::string_view key, std::string_view value);
  bool Delete(std::string_view key);
  std::optional<std::string> Get(std::string_view key);
  // All live pairs with start <= key < end (end empty = unbounded), up to `limit`.
  std::vector<std::pair<std::string, std::string>> Scan(std::string_view start, std::string_view end,
                                                        size_t limit = SIZE_MAX);
  bool Flush();                 // force memtable -> L0
  void CompactAll();            // push everything down (manual full compaction)
  DBStats Stats();

  DB(const DB&) = delete;
  DB& operator=(const DB&) = delete;

 private:
  struct Impl;
  explicit DB(std::unique_ptr<Impl> impl);
  std::unique_ptr<Impl> impl_;
};

}  // namespace lsmkv
