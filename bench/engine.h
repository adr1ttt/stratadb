#pragma once

#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace strata::bench {

// The smallest interface both databases can sit behind.
class Engine {
 public:
  virtual ~Engine() = default;
  virtual void Put(std::string_view key, std::string_view value, bool sync) = 0;
  virtual bool Get(std::string_view key, std::string* value) = 0;
  // Visits up to limit entries from start and returns how many there were.
  virtual size_t Scan(std::string_view start, size_t limit) = 0;
  // Flushes and waits until no compaction is running or due.
  virtual void Settle() = 0;
  // Bytes written to tables by flushes and compactions, for write amplification.
  virtual uint64_t TableBytesWritten() = 0;
};

std::unique_ptr<Engine> OpenStrata(const std::string& dir);
std::unique_ptr<Engine> OpenRocks(const std::string& dir);

inline constexpr size_t kMemtableBytes = 64 << 20;
inline constexpr size_t kCacheBytes = 64 << 20;
inline constexpr size_t kBlockBytes = 4096;
inline constexpr size_t kFileBytes = 64 << 20;
inline constexpr size_t kLevel1Bytes = 256 << 20;
inline constexpr int kBloomBits = 10;

}  // namespace strata::bench
