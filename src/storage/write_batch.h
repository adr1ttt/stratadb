#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "common/status.h"
#include "storage/keys.h"

namespace strata {

class MemTable;

// A set of updates applied atomically. The encoding doubles as the WAL record:
//
//   [first sequence : 8][count : 4] then count * [type : 1][key][value if put]
class WriteBatch {
 public:
  WriteBatch() { Clear(); }

  void Put(std::string_view key, std::string_view value);
  void Delete(std::string_view key);
  void Clear();
  void Append(const WriteBatch& other);

  uint32_t count() const;
  size_t size_bytes() const { return rep_.size(); }
  bool empty() const { return count() == 0; }

  SequenceNumber sequence() const;
  void set_sequence(SequenceNumber seq);
  std::string_view rep() const { return rep_; }

  static Status FromRep(std::string_view rep, WriteBatch* out);
  Status InsertInto(MemTable* mem) const;

 private:
  static constexpr size_t kHeaderSize = 12;
  void set_count(uint32_t n);

  std::string rep_;
};

}  // namespace strata
