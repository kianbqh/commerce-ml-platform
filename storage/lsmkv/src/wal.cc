#include "wal.h"

#include <fcntl.h>
#include <unistd.h>

#include <fstream>
#include <iterator>
#include <vector>

#include "coding.h"
#include "crc32.h"

namespace lsmkv {

WalWriter::~WalWriter() { Close(); }

bool WalWriter::Open(const std::string& path) {
  Close();
  fd_ = ::open(path.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  return fd_ >= 0;
}

bool WalWriter::Append(ValueType type, std::string_view key, std::string_view value, bool sync) {
  std::string payload;
  payload.reserve(key.size() + value.size() + 11);
  payload.push_back(static_cast<char>(type));
  PutLengthPrefixed(&payload, key);
  PutLengthPrefixed(&payload, value);
  std::string rec;
  rec.reserve(payload.size() + 8);
  PutFixed32(&rec, Crc32(payload.data(), payload.size()));
  PutFixed32(&rec, static_cast<uint32_t>(payload.size()));
  rec += payload;
  size_t off = 0;
  while (off < rec.size()) {
    ssize_t n = ::write(fd_, rec.data() + off, rec.size() - off);
    if (n <= 0) return false;
    off += static_cast<size_t>(n);
  }
  bytes_written_ += rec.size();
  return sync ? Sync() : true;
}

bool WalWriter::Sync() { return fd_ >= 0 && ::fdatasync(fd_) == 0; }

void WalWriter::Close() {
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

WalReplayResult ReplayWal(const std::string& path,
                          const std::function<void(ValueType, std::string_view, std::string_view)>& fn) {
  WalReplayResult r;
  std::ifstream in(path, std::ios::binary);
  if (!in) return r;
  std::string data((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  const char* p = data.data();
  const char* end = p + data.size();
  while (p < end) {
    if (end - p < 8) {
      r.tail_corrupted = true;
      break;
    }
    uint32_t crc = DecodeFixed32(p);
    uint32_t len = DecodeFixed32(p + 4);
    if (static_cast<size_t>(end - p - 8) < len) {
      r.tail_corrupted = true;
      break;
    }
    const char* payload = p + 8;
    if (Crc32(payload, len) != crc || len < 1) {
      r.tail_corrupted = true;
      break;
    }
    const char* q = payload + 1;
    const char* lim = payload + len;
    std::string_view k, v;
    q = GetLengthPrefixed(q, lim, &k);
    if (q) q = GetLengthPrefixed(q, lim, &v);
    uint8_t t = static_cast<uint8_t>(payload[0]);
    if (!q || (t != 1 && t != 2)) {
      r.tail_corrupted = true;
      break;
    }
    fn(static_cast<ValueType>(t), k, v);
    ++r.records;
    p = payload + len;
    r.valid_bytes = static_cast<uint64_t>(p - data.data());
  }
  return r;
}

}  // namespace lsmkv
