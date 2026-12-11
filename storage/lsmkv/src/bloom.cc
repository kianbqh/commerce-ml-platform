#include "bloom.h"

#include <algorithm>
#include <cmath>
#include <iterator>
#include <cstdint>

namespace lsmkv {

uint32_t BloomHash(std::string_view key) {
  // 32-bit FNV-1a followed by a murmur3 finalizer for better avalanche.
  uint32_t h = 2166136261u;
  for (unsigned char c : key) {
    h ^= c;
    h *= 16777619u;
  }
  h ^= h >> 16;
  h *= 0x85ebca6bu;
  h ^= h >> 13;
  h *= 0xc2b2ae35u;
  h ^= h >> 16;
  return h;
}

void BloomFilterBuilder::AddKey(std::string_view key) {
  if (bits_per_key_ > 0) hashes_.push_back(BloomHash(key));
}

std::string BloomFilterBuilder::Finish() {
  if (bits_per_key_ <= 0) {
    hashes_.clear();
    return {};  // Empty filters deliberately never reject a lookup.
  }
  // Optimal k = bits_per_key * ln(2).
  int k = static_cast<int>(bits_per_key_ * 0.69);
  k = std::clamp(k, 1, 30);
  size_t bits = std::max<size_t>(64, hashes_.size() * static_cast<size_t>(bits_per_key_));
  size_t bytes = (bits + 7) / 8;
  bits = bytes * 8;
  std::string out(bytes, '\0');
  for (uint32_t h : hashes_) {
    const uint32_t delta = (h >> 17) | (h << 15);
    for (int j = 0; j < k; ++j) {
      const uint32_t pos = h % bits;
      out[pos / 8] |= static_cast<char>(1 << (pos % 8));
      h += delta;
    }
  }
  out.push_back(static_cast<char>(k));
  hashes_.clear();
  return out;
}

bool BloomMayContain(std::string_view filter, std::string_view key) {
  if (filter.size() < 2) return true;
  const size_t bytes = filter.size() - 1;
  const size_t bits = bytes * 8;
  const int k = static_cast<unsigned char>(filter.back());
  if (k > 30) return true;
  uint32_t h = BloomHash(key);
  const uint32_t delta = (h >> 17) | (h << 15);
  for (int j = 0; j < k; ++j) {
    const uint32_t pos = h % bits;
    if ((filter[pos / 8] & (1 << (pos % 8))) == 0) return false;
    h += delta;
  }
  return true;
}

}  // namespace lsmkv
