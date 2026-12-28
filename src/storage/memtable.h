#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "storage/iterator.h"
#include "storage/keys.h"

namespace strata {

// Bump allocator. Everything in a memtable is freed at once when the table is dropped.
class Arena {
 public:
  explicit Arena(size_t block_size) : block_size_(block_size) {}
  char* Allocate(size_t bytes);
  size_t MemoryUsage() const { return usage_.load(std::memory_order_relaxed); }

 private:
  const size_t block_size_;
  std::vector<std::unique_ptr<char[]>> blocks_;
  char* ptr_ = nullptr;
  size_t left_ = 0;
  std::atomic<size_t> usage_{0};
};

// Skip list ordered by internal key. One writer at a time; readers never lock, because a node is
// fully built before a release-store links it in and nodes are never removed.
class MemTable {
 public:
  explicit MemTable(size_t arena_block_size = 256 << 10);
  MemTable(const MemTable&) = delete;
  MemTable& operator=(const MemTable&) = delete;

  void Add(SequenceNumber seq, ValueType type, std::string_view key, std::string_view value);
  LookupResult Get(const LookupKey& key, std::string* value) const;

  // The iterator keeps the memtable alive.
  static std::unique_ptr<Iterator> NewIterator(std::shared_ptr<const MemTable> mem);

  size_t MemoryUsage() const { return arena_.MemoryUsage(); }
  uint64_t entries() const { return entries_.load(std::memory_order_relaxed); }
  bool empty() const { return entries() == 0; }
  SequenceNumber last_sequence() const { return last_sequence_.load(std::memory_order_relaxed); }

 private:
  friend class MemTableIterator;
  static constexpr int kMaxHeight = 12;

  struct Node {
    // First 8 bytes of the user key as a big-endian integer. Most comparisons are decided here
    // without touching the key bytes, which saves a cache miss per step.
    uint64_t prefix;
    const char* data;
    uint32_t key_size;
    uint32_t value_size;
    std::atomic<Node*> next[1];

    std::string_view key() const { return {data, key_size}; }
    std::string_view value() const { return {data + key_size, value_size}; }
  };

  static uint64_t Prefix(std::string_view user_key);
  Node* NewNode(int height, size_t payload);
  bool Before(const Node* n, uint64_t prefix, std::string_view ikey) const;
  Node* FindGreaterOrEqual(std::string_view ikey, Node** prev) const;
  int RandomHeight();

  Arena arena_;
  Node* head_;
  std::atomic<int> max_height_{1};
  std::atomic<uint64_t> entries_{0};
  std::atomic<SequenceNumber> last_sequence_{0};
  uint64_t rng_ = 0x2545f4914f6cdd1dULL;
};

}  // namespace strata
