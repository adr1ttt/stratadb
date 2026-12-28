#include "storage/cache.h"

namespace strata {

std::shared_ptr<const Block> BlockCache::Lookup(uint64_t file, uint64_t offset) {
  const Key key{file, offset};
  Shard& shard = ShardFor(key);
  {
    std::lock_guard lock(shard.mu);
    auto it = shard.map.find(key);
    if (it != shard.map.end()) {
      shard.lru.splice(shard.lru.begin(), shard.lru, it->second);
      hits_.fetch_add(1, std::memory_order_relaxed);
      return it->second->block;
    }
  }
  misses_.fetch_add(1, std::memory_order_relaxed);
  return nullptr;
}

void BlockCache::Insert(uint64_t file, uint64_t offset, std::shared_ptr<const Block> block) {
  const Key key{file, offset};
  const size_t charge = block->MemoryUsage();
  Shard& shard = ShardFor(key);
  std::list<Entry> evicted;  // freed after the lock is released
  std::lock_guard lock(shard.mu);
  if (shard.map.contains(key)) return;
  shard.lru.push_front({key, std::move(block)});
  shard.map.emplace(key, shard.lru.begin());
  shard.usage += charge;
  while (shard.usage > shard_capacity_ && !shard.lru.empty()) {
    auto last = std::prev(shard.lru.end());
    shard.usage -= last->block->MemoryUsage();
    shard.map.erase(last->key);
    evicted.splice(evicted.begin(), shard.lru, last);
  }
}

size_t BlockCache::usage() const {
  size_t total = 0;
  for (const Shard& s : shards_) {
    std::lock_guard lock(s.mu);
    total += s.usage;
  }
  return total;
}

}  // namespace strata
