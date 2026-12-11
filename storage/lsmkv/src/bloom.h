#pragma once
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace lsmkv {

// Classic Bloom filter with double hashing (Kirsch–Mitzenmacher).
// Serialized form: [bit array bytes][1 byte: k].
class BloomFilterBuilder {
 public:
  explicit BloomFilterBuilder(int bits_per_key) : bits_per_key_(bits_per_key) {}
  void AddKey(std::string_view key);
  std::string Finish();  // builds the filter for all added keys
 private:
  int bits_per_key_;
  std::vector<uint32_t> hashes_;
};

bool BloomMayContain(std::string_view filter, std::string_view key);
uint32_t BloomHash(std::string_view key);

}  // namespace lsmkv
