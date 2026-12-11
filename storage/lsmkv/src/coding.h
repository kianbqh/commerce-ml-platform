#pragma once
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

namespace lsmkv {

inline void PutFixed32(std::string* dst, uint32_t v) {
  char buf[4];
  std::memcpy(buf, &v, 4);  // little-endian hosts (x86/ARM)
  dst->append(buf, 4);
}
inline void PutFixed64(std::string* dst, uint64_t v) {
  char buf[8];
  std::memcpy(buf, &v, 8);
  dst->append(buf, 8);
}
inline uint32_t DecodeFixed32(const char* p) {
  uint32_t v;
  std::memcpy(&v, p, 4);
  return v;
}
inline uint64_t DecodeFixed64(const char* p) {
  uint64_t v;
  std::memcpy(&v, p, 8);
  return v;
}

inline void PutVarint32(std::string* dst, uint32_t v) {
  while (v >= 0x80) {
    dst->push_back(static_cast<char>(v | 0x80));
    v >>= 7;
  }
  dst->push_back(static_cast<char>(v));
}

// Returns pointer past the varint, or nullptr on malformed/truncated input.
inline const char* GetVarint32(const char* p, const char* limit, uint32_t* out) {
  uint32_t result = 0;
  for (int shift = 0; shift <= 28 && p < limit; shift += 7) {
    uint32_t byte = static_cast<unsigned char>(*p++);
    result |= (byte & 0x7f) << shift;
    if (!(byte & 0x80)) {
      *out = result;
      return p;
    }
  }
  return nullptr;
}

inline void PutLengthPrefixed(std::string* dst, std::string_view s) {
  PutVarint32(dst, static_cast<uint32_t>(s.size()));
  dst->append(s.data(), s.size());
}

inline const char* GetLengthPrefixed(const char* p, const char* limit, std::string_view* out) {
  uint32_t len;
  p = GetVarint32(p, limit, &len);
  if (!p || static_cast<size_t>(limit - p) < len) return nullptr;
  *out = std::string_view(p, len);
  return p + len;
}

}  // namespace lsmkv
