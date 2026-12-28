#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <unordered_map>

#include "storage/block.h"

namespace strata {

// LRU cache of data blocks, split into shards so readers rarely contend on the same mutex.
// Eviction only drops the cache's reference; a reader holding a block keeps it alive.
class BlockCache {
 public:
  explicit BlockCache(size_t capacity) : shard_capacity_(capacity / kShards) {}

  std::shared_ptr<const Block> Lookup(uint64_t file, uint64_t offset);
  void Insert(uint64_t file, uint64_t offset, std::shared_ptr<const Block> block);

  uint64_t hits() const { return hits_.load(std::memory_order_relaxed); }
  uint64_t misses() const { return misses_.load(std::memory_order_relaxed); }
  size_t usage() const;

 private:
  static constexpr size_t kShards = 16;

  struct Key {
    uint64_t file;
    uint64_t offset;
    bool operator==(const Key&) const = default;
  };
  struct KeyHash {
    size_t operator()(const Key& k) const {
      uint64_t h = (k.file * 0x9e3779b97f4a7c15ULL) ^ (k.offset * 0xc2b2ae3d27d4eb4fULL);
      return h ^ (h >> 29);
    }
  };
  struct Entry {
    Key key;
    std::shared_ptr<const Block> block;
  };
  struct alignas(64) Shard {
    mutable std::mutex mu;
    std::list<Entry> lru;  // most recent at the front
    std::unordered_map<Key, std::list<Entry>::iterator, KeyHash> map;
    size_t usage = 0;
  };

  Shard& ShardFor(const Key& k) { return shards_[(KeyHash{}(k) >> 48) % kShards]; }

  const size_t shard_capacity_;
  std::array<Shard, kShards> shards_;
  std::atomic<uint64_t> hits_{0};
  std::atomic<uint64_t> misses_{0};
};

}  // namespace strata
