#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace strata {

// Blocked Bloom filter: all probes for a key land in one 64-byte cache line, so a negative
// lookup costs at most one cache miss. Layout: [lines : n * 64 bytes][probe count : 1 byte].
class BloomBuilder {
 public:
  explicit BloomBuilder(int bits_per_key) : bits_per_key_(bits_per_key) {}
  void Add(std::string_view user_key);
  std::string Finish();

 private:
  int bits_per_key_;
  std::vector<uint64_t> hashes_;
};

bool BloomMayContain(std::string_view filter, std::string_view user_key);

}  // namespace strata
