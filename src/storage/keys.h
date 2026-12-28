#pragma once

#include <algorithm>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "common/coding.h"

namespace strata {

// An internal key is the user key followed by an 8-byte tag: (sequence << 8) | type. Internal
// keys sort by user key ascending, then tag descending, so the newest version comes first.
using SequenceNumber = uint64_t;
inline constexpr SequenceNumber kMaxSequence = (1ULL << 56) - 1;

enum class ValueType : uint8_t { kDelete = 0, kPut = 1 };

inline uint64_t PackTag(SequenceNumber seq, ValueType type) {
  return (seq << 8) | static_cast<uint8_t>(type);
}

inline void AppendInternalKey(std::string* dst, std::string_view user_key, uint64_t tag) {
  dst->append(user_key);
  PutFixed64(dst, tag);
}

inline std::string_view UserKey(std::string_view ikey) { return ikey.substr(0, ikey.size() - 8); }
inline uint64_t Tag(std::string_view ikey) { return DecodeFixed64(ikey.data() + ikey.size() - 8); }
inline SequenceNumber TagSequence(uint64_t tag) { return tag >> 8; }
inline ValueType TagType(uint64_t tag) { return static_cast<ValueType>(tag & 0xff); }

inline int CompareInternal(std::string_view a, std::string_view b) {
  if (int c = UserKey(a).compare(UserKey(b)); c != 0) return c;
  uint64_t ta = Tag(a), tb = Tag(b);
  return ta > tb ? -1 : (ta < tb ? 1 : 0);
}

// Finds the newest version of user_key visible at seq when passed to Seek.
class LookupKey {
 public:
  LookupKey(std::string_view user_key, SequenceNumber seq) : size_(user_key.size() + 8) {
    char* dst = inline_;
    if (size_ > sizeof(inline_)) {
      heap_ = std::make_unique_for_overwrite<char[]>(size_);
      dst = heap_.get();
    }
    user_key.copy(dst, user_key.size());
    EncodeFixed64(dst + user_key.size(), PackTag(seq, ValueType::kPut));
    data_ = dst;
  }
  LookupKey(const LookupKey&) = delete;
  LookupKey& operator=(const LookupKey&) = delete;

  std::string_view internal_key() const { return {data_, size_}; }
  std::string_view user_key() const { return {data_, size_ - 8}; }

 private:
  size_t size_;
  const char* data_;
  std::unique_ptr<char[]> heap_;
  char inline_[120];
};

enum class LookupResult { kMissing, kFound, kDeleted };

}  // namespace strata
