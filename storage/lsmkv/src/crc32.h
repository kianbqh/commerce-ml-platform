#pragma once
#include <cstddef>
#include <cstdint>

namespace lsmkv {
// CRC-32 (IEEE 802.3 polynomial), table driven.
uint32_t Crc32(const char* data, size_t n, uint32_t seed = 0);
}  // namespace lsmkv
