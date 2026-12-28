#include "storage/bloom.h"

#include <algorithm>

#include "common/hash.h"

namespace strata {
namespace {

constexpr size_t kLineBytes = 64;
constexpr uint32_t kLineBits = kLineBytes * 8;

// Maps the high half of the hash onto [0, n) without a modulo.
size_t LineIndex(uint64_t hash, size_t lines) { return ((hash >> 32) * lines) >> 32; }

}  // namespace

void BloomBuilder::Add(std::string_view user_key) {
  const uint64_t h = Hash64(user_key);
  if (hashes_.empty() || hashes_.back() != h) hashes_.push_back(h);
}

std::string BloomBuilder::Finish() {
  const size_t bits = hashes_.size() * static_cast<size_t>(bits_per_key_);
  const size_t lines = std::max<size_t>(1, (bits + kLineBits - 1) / kLineBits);
  const int probes = std::clamp(static_cast<int>(bits_per_key_ * 0.69), 1, 30);
  std::string out(lines * kLineBytes, '\0');
  for (uint64_t hash : hashes_) {
    char* line = out.data() + LineIndex(hash, lines) * kLineBytes;
    auto h = static_cast<uint32_t>(hash);
    for (int i = 0; i < probes; i++) {
      const uint32_t bit = h >> 23;  // top 9 bits pick one of 512
      line[bit / 8] |= static_cast<char>(1 << (bit % 8));
      h *= 0x9e3779b9u;
    }
  }
  out.push_back(static_cast<char>(probes));
  hashes_.clear();
  return out;
}

bool BloomMayContain(std::string_view filter, std::string_view user_key) {
  if (filter.size() <= kLineBytes) return true;
  const size_t lines = (filter.size() - 1) / kLineBytes;
  const int probes = filter.back();
  const uint64_t hash = Hash64(user_key);
  const char* line = filter.data() + LineIndex(hash, lines) * kLineBytes;
  auto h = static_cast<uint32_t>(hash);
  for (int i = 0; i < probes; i++) {
    const uint32_t bit = h >> 23;
    if ((line[bit / 8] & (1 << (bit % 8))) == 0) return false;
    h *= 0x9e3779b9u;
  }
  return true;
}

}  // namespace strata
