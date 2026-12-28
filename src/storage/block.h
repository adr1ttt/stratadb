#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"

namespace strata {

// Keys in a block share prefixes with their predecessor:
//
//   entry    := shared : varint | unshared : varint | value_size : varint | key suffix | value
//   block    := entry* | restart offsets : fixed32* | restart count : fixed32
//
// Every restart_interval entries the full key is stored, which gives Seek points to binary
// search over.
class BlockBuilder {
 public:
  explicit BlockBuilder(int restart_interval) : restart_interval_(restart_interval) { Reset(); }

  void Add(std::string_view key, std::string_view value);
  std::string_view Finish();
  void Reset();

  size_t SizeEstimate() const { return buffer_.size() + restarts_.size() * 4 + 4; }
  bool empty() const { return buffer_.empty(); }
  const std::string& last_key() const { return last_key_; }

 private:
  const int restart_interval_;
  std::string buffer_;
  std::vector<uint32_t> restarts_;
  int since_restart_ = 0;
  std::string last_key_;
};

class Block {
 public:
  static Status Create(std::string contents, std::shared_ptr<const Block>* out);

  size_t MemoryUsage() const { return data_.size() + sizeof(Block); }

 private:
  friend class BlockIterator;
  Block() = default;

  std::string data_;
  uint32_t restarts_offset_ = 0;
  uint32_t num_restarts_ = 0;
};

// Not virtual: this sits on the point-lookup path.
class BlockIterator {
 public:
  BlockIterator() = default;
  explicit BlockIterator(std::shared_ptr<const Block> block) { Reset(std::move(block)); }

  void Reset(std::shared_ptr<const Block> block);
  bool Valid() const { return current_ < limit_; }
  void SeekToFirst();
  void Seek(std::string_view target);  // first entry >= target in internal key order
  void Next() { ParseAt(next_); }
  std::string_view key() const { return key_; }
  std::string_view value() const { return value_; }
  bool corrupted() const { return corrupted_; }

 private:
  void ParseAt(uint32_t offset);
  bool RestartKey(uint32_t index, std::string_view* key);
  uint32_t RestartOffset(uint32_t index) const;
  void MarkCorrupted();

  std::shared_ptr<const Block> block_;
  const char* base_ = nullptr;
  uint32_t limit_ = 0;
  uint32_t current_ = 0;
  uint32_t next_ = 0;
  std::string key_;
  std::string_view value_;
  bool corrupted_ = false;
};

}  // namespace strata
