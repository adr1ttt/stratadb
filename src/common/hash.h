#pragma once

#include <cstdint>
#include <cstring>
#include <string_view>

namespace strata {

// MurmurHash64A. Bloom filters are written to disk, so this must never change.
inline uint64_t Hash64(std::string_view s, uint64_t seed = 0x9ae16a3b2f90404fULL) {
  constexpr uint64_t m = 0xc6a4a7935bd1e995ULL;
  constexpr int r = 47;
  const char* p = s.data();
  size_t n = s.size();
  uint64_t h = seed ^ (n * m);
  while (n >= 8) {
    uint64_t k;
    std::memcpy(&k, p, 8);
    k *= m;
    k ^= k >> r;
    k *= m;
    h ^= k;
    h *= m;
    p += 8;
    n -= 8;
  }
  if (n > 0) {
    uint64_t k = 0;
    std::memcpy(&k, p, n);
    h ^= k;
    h *= m;
  }
  h ^= h >> r;
  h *= m;
  h ^= h >> r;
  return h;
}

}  // namespace strata
