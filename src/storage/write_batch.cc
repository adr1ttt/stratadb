#include "storage/write_batch.h"

#include "common/coding.h"
#include "storage/memtable.h"

namespace strata {

void WriteBatch::Clear() { rep_.assign(kHeaderSize, '\0'); }

uint32_t WriteBatch::count() const { return DecodeFixed32(rep_.data() + 8); }
void WriteBatch::set_count(uint32_t n) { EncodeFixed32(rep_.data() + 8, n); }
SequenceNumber WriteBatch::sequence() const { return DecodeFixed64(rep_.data()); }
void WriteBatch::set_sequence(SequenceNumber seq) { EncodeFixed64(rep_.data(), seq); }

void WriteBatch::Put(std::string_view key, std::string_view value) {
  rep_.push_back(static_cast<char>(ValueType::kPut));
  PutLengthPrefixed(&rep_, key);
  PutLengthPrefixed(&rep_, value);
  set_count(count() + 1);
}

void WriteBatch::Delete(std::string_view key) {
  rep_.push_back(static_cast<char>(ValueType::kDelete));
  PutLengthPrefixed(&rep_, key);
  set_count(count() + 1);
}

void WriteBatch::Append(const WriteBatch& other) {
  rep_.append(other.rep_, kHeaderSize);
  set_count(count() + other.count());
}

Status WriteBatch::FromRep(std::string_view rep, WriteBatch* out) {
  if (rep.size() < kHeaderSize) return Status::Corruption("write batch too small");
  out->rep_.assign(rep);
  return Status::OK();
}

Status WriteBatch::InsertInto(MemTable* mem) const {
  std::string_view in = rep_;
  in.remove_prefix(kHeaderSize);
  SequenceNumber seq = sequence();
  uint32_t seen = 0;
  while (!in.empty()) {
    const auto type = static_cast<ValueType>(in[0]);
    in.remove_prefix(1);
    std::string_view key, value;
    if (type != ValueType::kPut && type != ValueType::kDelete) {
      return Status::Corruption("unknown record type in write batch");
    }
    if (!GetLengthPrefixed(&in, &key) ||
        (type == ValueType::kPut && !GetLengthPrefixed(&in, &value))) {
      return Status::Corruption("malformed write batch");
    }
    mem->Add(seq++, type, key, value);
    seen++;
  }
  return seen == count() ? Status::OK() : Status::Corruption("write batch count mismatch");
}

}  // namespace strata
