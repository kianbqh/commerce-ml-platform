#pragma once
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "skiplist.h"

namespace lsmkv {

// SSTable file layout
//   [data block 0] ... [data block N-1]
//   [index block]  varint num_entries | len-prefixed largest_key | per block:
//                  len-prefixed first_key, fixed64 offset, fixed32 size
//   [bloom filter] (see bloom.h)
//   [footer : 40B] fixed64 index_off, index_size, bloom_off, bloom_size, magic
// Data block entry: len-prefixed key | type : 1 | len-prefixed value
// The index is sparse: one entry per ~block_size bytes of data.
class SSTableWriter {
 public:
  SSTableWriter(const std::string& path, size_t block_size, int bloom_bits_per_key);
  ~SSTableWriter();
  bool ok() const { return fd_ >= 0; }
  // Keys must be added in strictly increasing order.
  void Add(std::string_view key, ValueType type, std::string_view value);
  bool Finish(bool sync);  // returns false on IO error
  uint64_t FileSize() const { return offset_ + buffer_.size(); }
  uint64_t NumEntries() const { return num_entries_; }
  const std::string& smallest() const { return smallest_; }
  const std::string& largest() const { return largest_; }

 private:
  void FlushBlock();
  bool WriteAll(const std::string& s);

  int fd_ = -1;
  size_t block_size_;
  int bloom_bits_;
  std::string block_;
  std::string block_first_key_;
  std::string index_entries_;
  std::string buffer_;  // pending file bytes
  uint64_t offset_ = 0;
  uint64_t num_entries_ = 0;
  std::string smallest_, largest_;
  std::vector<uint32_t> unused_;
  struct BloomState;
  std::unique_ptr<BloomState> bloom_;
  bool io_error_ = false;
};

struct ReadStats {
  uint64_t bloom_checks = 0;
  uint64_t bloom_negatives = 0;       // reads avoided thanks to the bloom filter
  uint64_t bloom_false_positives = 0; // bloom said "maybe" but key absent
  uint64_t block_reads = 0;
};

class SSTableReader {
 public:
  static std::shared_ptr<SSTableReader> Open(const std::string& path);
  ~SSTableReader();

  enum class GetResult { kNotFound, kFound, kDeleted };
  GetResult Get(std::string_view key, std::string* value, ReadStats* stats) const;

  const std::string& smallest() const { return blocks_.front().first_key; }
  const std::string& largest() const { return largest_; }
  uint64_t num_entries() const { return num_entries_; }
  uint64_t file_size() const { return file_size_; }

  class Iterator {
   public:
    explicit Iterator(std::shared_ptr<const SSTableReader> t) : t_(std::move(t)) {}
    bool Valid() const { return valid_; }
    void SeekToFirst() { LoadBlock(0); }
    void Seek(std::string_view target);
    void Next();
    std::string_view key() const { return key_; }
    std::string_view value() const { return value_; }
    ValueType type() const { return type_; }

   private:
    void LoadBlock(size_t idx);
    bool ParseNext();
    std::shared_ptr<const SSTableReader> t_;
    size_t block_idx_ = 0;
    std::string block_;
    size_t pos_ = 0;
    bool valid_ = false;
    std::string_view key_, value_;
    ValueType type_ = ValueType::kValue;
  };

 private:
  struct BlockHandle {
    std::string first_key;
    uint64_t offset;
    uint32_t size;
  };
  SSTableReader() = default;
  bool ReadBlock(size_t idx, std::string* out) const;
  size_t FindBlock(std::string_view key) const;  // last block with first_key <= key

  int fd_ = -1;
  uint64_t file_size_ = 0;
  uint64_t num_entries_ = 0;
  std::string largest_;
  std::vector<BlockHandle> blocks_;
  std::string bloom_;
};

}  // namespace lsmkv
