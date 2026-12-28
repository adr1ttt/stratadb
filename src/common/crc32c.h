#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace strata::crc32c {

uint32_t Extend(uint32_t crc, const char* data, size_t n);

inline uint32_t Value(std::string_view s) { return Extend(0, s.data(), s.size()); }

// A CRC computed over data that itself contains CRCs is weak, so stored values are masked.
inline uint32_t Mask(uint32_t crc) { return ((crc >> 15) | (crc << 17)) + 0xa282ead8u; }
inline uint32_t Unmask(uint32_t masked) {
  uint32_t rot = masked - 0xa282ead8u;
  return (rot >> 17) | (rot << 15);
}

}  // namespace strata::crc32c
