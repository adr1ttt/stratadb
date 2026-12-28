#include "storage/block.h"

#include <algorithm>

#include "common/coding.h"
#include "storage/keys.h"

namespace strata {

void BlockBuilder::Reset() {
  buffer_.clear();
  restarts_.assign(1, 0);
  since_restart_ = 0;
  last_key_.clear();
}

void BlockBuilder::Add(std::string_view key, std::string_view value) {
  size_t shared = 0;
  if (since_restart_ < restart_interval_) {
    const size_t limit = std::min(last_key_.size(), key.size());
    while (shared < limit && last_key_[shared] == key[shared]) shared++;
  } else {
    restarts_.push_back(static_cast<uint32_t>(buffer_.size()));
    since_restart_ = 0;
  }
  PutVarint(&buffer_, shared);
  PutVarint(&buffer_, key.size() - shared);
  PutVarint(&buffer_, value.size());
  buffer_.append(key.substr(shared));
  buffer_.append(value);
  last_key_.resize(shared);
  last_key_.append(key.substr(shared));
  since_restart_++;
}

std::string_view BlockBuilder::Finish() {
  for (uint32_t r : restarts_) PutFixed32(&buffer_, r);
  PutFixed32(&buffer_, static_cast<uint32_t>(restarts_.size()));
  return buffer_;
}

Status Block::Create(std::string contents, std::shared_ptr<const Block>* out) {
  if (contents.size() < 8) return Status::Corruption("block too small");
  std::shared_ptr<Block> block(new Block);
  block->data_ = std::move(contents);
  const std::string& d = block->data_;
  block->num_restarts_ = DecodeFixed32(d.data() + d.size() - 4);
  if (block->num_restarts_ == 0 || block->num_restarts_ > (d.size() - 4) / 4) {
    return Status::Corruption("bad restart count in block");
  }
  block->restarts_offset_ = static_cast<uint32_t>(d.size() - 4 - 4 * size_t{block->num_restarts_});
  *out = std::move(block);
  return Status::OK();
}

void BlockIterator::Reset(std::shared_ptr<const Block> block) {
  block_ = std::move(block);
  base_ = block_ ? block_->data_.data() : nullptr;
  limit_ = block_ ? block_->restarts_offset_ : 0;
  current_ = next_ = limit_;
  corrupted_ = false;
}

void BlockIterator::MarkCorrupted() {
  corrupted_ = true;
  current_ = next_ = limit_;
}

uint32_t BlockIterator::RestartOffset(uint32_t index) const {
  return DecodeFixed32(base_ + limit_ + 4 * size_t{index});
}

void BlockIterator::ParseAt(uint32_t offset) {
  current_ = offset;
  if (offset >= limit_) {
    current_ = limit_;
    return;
  }
  const char* p = base_ + offset;
  const char* end = base_ + limit_;
  uint32_t shared, unshared, value_size;
  if ((p = DecodeVarint32(p, end, &shared)) == nullptr ||
      (p = DecodeVarint32(p, end, &unshared)) == nullptr ||
      (p = DecodeVarint32(p, end, &value_size)) == nullptr ||
      static_cast<uint64_t>(end - p) < uint64_t{unshared} + value_size || shared > key_.size() ||
      shared + uint64_t{unshared} < 8) {
    MarkCorrupted();
    return;
  }
  key_.resize(shared);
  key_.append(p, unshared);
  value_ = std::string_view(p + unshared, value_size);
  next_ = static_cast<uint32_t>(p + unshared + value_size - base_);
}

bool BlockIterator::RestartKey(uint32_t index, std::string_view* key) {
  const uint32_t offset = RestartOffset(index);
  const char* end = base_ + limit_;
  uint32_t shared, unshared, value_size;
  const char* p = offset < limit_ ? base_ + offset : nullptr;
  if (p == nullptr || (p = DecodeVarint32(p, end, &shared)) == nullptr ||
      (p = DecodeVarint32(p, end, &unshared)) == nullptr ||
      (p = DecodeVarint32(p, end, &value_size)) == nullptr || shared != 0 || unshared < 8 ||
      static_cast<uint64_t>(end - p) < unshared) {
    return false;
  }
  *key = std::string_view(p, unshared);
  return true;
}

void BlockIterator::SeekToFirst() {
  key_.clear();
  ParseAt(0);
}

void BlockIterator::Seek(std::string_view target) {
  if (block_ == nullptr || limit_ == 0) return;
  // Last restart point whose key is < target.
  uint32_t left = 0, right = block_->num_restarts_ - 1;
  while (left < right) {
    const uint32_t mid = left + (right - left + 1) / 2;
    std::string_view key;
    if (!RestartKey(mid, &key)) {
      MarkCorrupted();
      return;
    }
    if (CompareInternal(key, target) < 0) {
      left = mid;
    } else {
      right = mid - 1;
    }
  }
  key_.clear();
  ParseAt(RestartOffset(left));
  while (Valid() && CompareInternal(key_, target) < 0) Next();
}

}  // namespace strata
