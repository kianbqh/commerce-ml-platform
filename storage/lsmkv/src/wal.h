#pragma once
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

#include "skiplist.h"

namespace lsmkv {

// Write-ahead log. Record framing: [crc32 of payload : 4][payload length : 4][payload]
// payload = [type : 1][varint klen][key][varint vlen][value]
class WalWriter {
 public:
  WalWriter() = default;
  ~WalWriter();
  bool Open(const std::string& path);  // append mode
  bool Append(ValueType type, std::string_view key, std::string_view value, bool sync);
  bool Sync();
  void Close();
  uint64_t bytes_written() const { return bytes_written_; }

 private:
  int fd_ = -1;
  uint64_t bytes_written_ = 0;
};

struct WalReplayResult {
  uint64_t records = 0;
  bool tail_corrupted = false;  // a torn / corrupt record was found and ignored
  uint64_t valid_bytes = 0;
};

// Replays every intact record in order; stops at the first torn or corrupt record.
WalReplayResult ReplayWal(const std::string& path,
                          const std::function<void(ValueType, std::string_view, std::string_view)>& fn);

}  // namespace lsmkv
