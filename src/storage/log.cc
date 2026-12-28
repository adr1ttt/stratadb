#include "storage/log.h"

#include "common/coding.h"
#include "common/crc32c.h"

namespace strata {

void AppendLogRecord(std::string* dst, std::string_view payload) {
  char header[kLogHeaderSize];
  EncodeFixed32(header + 4, static_cast<uint32_t>(payload.size()));
  uint32_t crc = crc32c::Extend(0, header + 4, 4);
  crc = crc32c::Extend(crc, payload.data(), payload.size());
  EncodeFixed32(header, crc32c::Mask(crc));
  dst->append(header, kLogHeaderSize);
  dst->append(payload);
}

bool LogReader::Next(std::string_view* payload) {
  if (torn_ || pos_ == contents_.size()) return false;
  const size_t left = contents_.size() - pos_;
  const char* p = contents_.data() + pos_;
  if (left < kLogHeaderSize) {
    torn_ = true;
    return false;
  }
  const uint32_t length = DecodeFixed32(p + 4);
  if (length > left - kLogHeaderSize ||
      crc32c::Extend(0, p + 4, 4 + static_cast<size_t>(length)) !=
          crc32c::Unmask(DecodeFixed32(p))) {
    torn_ = true;
    return false;
  }
  *payload = std::string_view(p + kLogHeaderSize, length);
  pos_ += kLogHeaderSize + length;
  return true;
}

}  // namespace strata
