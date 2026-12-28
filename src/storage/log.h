#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "storage/env.h"

namespace strata {

// Record framing shared by the write-ahead log, the manifest and the Raft log:
//
//   [masked crc32c : 4][length : 4][payload : length]
//
// The checksum covers the length and the payload.
inline constexpr size_t kLogHeaderSize = 8;

void AppendLogRecord(std::string* dst, std::string_view payload);

// Yields records until the end of the data or the first record that fails its checksum. A crash
// during an append leaves exactly that kind of torn tail, so stopping there is not an error.
class LogReader {
 public:
  explicit LogReader(std::string contents) : contents_(std::move(contents)) {}

  bool Next(std::string_view* payload);

  size_t consumed() const { return pos_; }
  bool torn() const { return torn_; }

 private:
  std::string contents_;
  size_t pos_ = 0;
  bool torn_ = false;
};

}  // namespace strata
