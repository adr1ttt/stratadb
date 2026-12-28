#include "storage/table.h"

#include <algorithm>

#include "common/coding.h"
#include "common/crc32c.h"
#include "storage/cache.h"

namespace strata {
namespace {

constexpr uint64_t kTableMagic = 0x3154535341525453ULL;  // "STRASST1"
constexpr size_t kFooterSize = 44;
constexpr size_t kChecksumSize = 4;
constexpr size_t kReadahead = 256 * 1024;

bool DecodeHandle(std::string_view in, BlockHandle* handle) {
  return GetVarint(&in, &handle->offset) && GetVarint(&in, &handle->size);
}

Status VerifyChecksum(std::string_view block, const char* trailer) {
  if (crc32c::Value(block) != crc32c::Unmask(DecodeFixed32(trailer))) {
    return Status::Corruption("block checksum mismatch");
  }
  return Status::OK();
}

}  // namespace

TableBuilder::TableBuilder(WritableFile* file, size_t block_size, int bloom_bits_per_key)
    : file_(file), block_size_(block_size), data_(16), index_(1), bloom_(bloom_bits_per_key) {}

Status TableBuilder::Add(std::string_view ikey, std::string_view value) {
  data_.Add(ikey, value);
  bloom_.Add(UserKey(ikey));
  entries_++;
  return data_.SizeEstimate() >= block_size_ ? FlushDataBlock() : Status::OK();
}

Status TableBuilder::FlushDataBlock() {
  if (data_.empty()) return Status::OK();
  const std::string last_key = data_.last_key();
  BlockHandle handle;
  STRATA_RETURN_IF_ERROR(WriteBlock(data_.Finish(), &handle));
  data_.Reset();
  std::string encoded;
  PutVarint(&encoded, handle.offset);
  PutVarint(&encoded, handle.size);
  index_.Add(last_key, encoded);
  return Status::OK();
}

Status TableBuilder::WriteBlock(std::string_view contents, BlockHandle* handle) {
  handle->offset = offset_;
  handle->size = contents.size();
  char trailer[kChecksumSize];
  EncodeFixed32(trailer, crc32c::Mask(crc32c::Value(contents)));
  STRATA_RETURN_IF_ERROR(file_->Append(contents));
  STRATA_RETURN_IF_ERROR(file_->Append({trailer, kChecksumSize}));
  offset_ += contents.size() + kChecksumSize;
  return Status::OK();
}

Status TableBuilder::Finish() {
  STRATA_RETURN_IF_ERROR(FlushDataBlock());
  BlockHandle filter, index;
  STRATA_RETURN_IF_ERROR(WriteBlock(bloom_.Finish(), &filter));
  STRATA_RETURN_IF_ERROR(WriteBlock(index_.Finish(), &index));
  std::string footer;
  PutFixed64(&footer, filter.offset);
  PutFixed64(&footer, filter.size);
  PutFixed64(&footer, index.offset);
  PutFixed64(&footer, index.size);
  PutFixed32(&footer, crc32c::Mask(crc32c::Value(footer)));
  PutFixed64(&footer, kTableMagic);
  STRATA_RETURN_IF_ERROR(file_->Append(footer));
  offset_ += footer.size();
  return Status::OK();
}

Status Table::Open(Env* env, const std::string& path, uint64_t file_number, uint64_t file_size,
                   BlockCache* cache, std::shared_ptr<const Table>* out) {
  if (file_size < kFooterSize) return Status::Corruption("table too small: " + path);
  std::shared_ptr<Table> table(new Table);
  STRATA_RETURN_IF_ERROR(env->NewRandomAccessFile(path, &table->file_));
  table->number_ = file_number;
  table->file_size_ = file_size;
  table->cache_ = cache;

  char footer[kFooterSize];
  STRATA_RETURN_IF_ERROR(table->file_->Read(file_size - kFooterSize, kFooterSize, footer));
  if (DecodeFixed64(footer + 36) != kTableMagic) {
    return Status::Corruption("not a table file: " + path);
  }
  STRATA_RETURN_IF_ERROR(VerifyChecksum({footer, 32}, footer + 32));
  const BlockHandle filter{DecodeFixed64(footer), DecodeFixed64(footer + 8)};
  const BlockHandle index{DecodeFixed64(footer + 16), DecodeFixed64(footer + 24)};
  STRATA_RETURN_IF_ERROR(table->ReadRaw(filter, &table->filter_));
  std::string contents;
  STRATA_RETURN_IF_ERROR(table->ReadRaw(index, &contents));
  STRATA_RETURN_IF_ERROR(Block::Create(std::move(contents), &table->index_));
  *out = std::move(table);
  return Status::OK();
}

Status Table::ReadRaw(const BlockHandle& handle, std::string* out) const {
  if (handle.offset > file_size_ || handle.size + kChecksumSize > file_size_ - handle.offset) {
    return Status::Corruption("block handle out of range");
  }
  out->resize(handle.size + kChecksumSize);
  STRATA_RETURN_IF_ERROR(file_->Read(handle.offset, out->size(), out->data()));
  STRATA_RETURN_IF_ERROR(VerifyChecksum({out->data(), handle.size}, out->data() + handle.size));
  out->resize(handle.size);
  return Status::OK();
}

Status Table::ReadBlock(const BlockHandle& handle, std::shared_ptr<const Block>* out) const {
  if (cache_ != nullptr && (*out = cache_->Lookup(number_, handle.offset)) != nullptr) {
    return Status::OK();
  }
  std::string contents;
  STRATA_RETURN_IF_ERROR(ReadRaw(handle, &contents));
  STRATA_RETURN_IF_ERROR(Block::Create(std::move(contents), out));
  if (cache_ != nullptr) cache_->Insert(number_, handle.offset, *out);
  return Status::OK();
}

Status Table::Get(const LookupKey& key, LookupResult* result, std::string* value,
                  TableReadStats* stats) const {
  *result = LookupResult::kMissing;
  if (!BloomMayContain(filter_, key.user_key())) {
    stats->filtered = true;
    return Status::OK();
  }
  BlockIterator index(index_);
  index.Seek(key.internal_key());
  if (!index.Valid()) {
    return index.corrupted() ? Status::Corruption("bad index block") : Status::OK();
  }
  BlockHandle handle;
  if (!DecodeHandle(index.value(), &handle)) return Status::Corruption("bad index entry");
  std::shared_ptr<const Block> block;
  STRATA_RETURN_IF_ERROR(ReadBlock(handle, &block));
  BlockIterator it(std::move(block));
  it.Seek(key.internal_key());
  if (it.corrupted()) return Status::Corruption("bad data block");
  if (!it.Valid() || UserKey(it.key()) != key.user_key()) return Status::OK();
  if (TagType(Tag(it.key())) == ValueType::kDelete) {
    *result = LookupResult::kDeleted;
  } else {
    *result = LookupResult::kFound;
    value->assign(it.value());
  }
  return Status::OK();
}

class TableIterator final : public Iterator {
 public:
  TableIterator(std::shared_ptr<const Table> table, bool sequential)
      : table_(std::move(table)), sequential_(sequential), index_(table_->index_) {}

  bool Valid() const override { return data_.Valid(); }

  void SeekToFirst() override {
    status_ = Status::OK();
    index_.SeekToFirst();
    LoadBlock();
    data_.SeekToFirst();
    SkipExhausted();
  }

  void Seek(std::string_view target) override {
    status_ = Status::OK();
    index_.Seek(target);
    LoadBlock();
    data_.Seek(target);
    SkipExhausted();
  }

  void Next() override {
    data_.Next();
    SkipExhausted();
  }

  std::string_view key() const override { return data_.key(); }
  std::string_view value() const override { return data_.value(); }
  Status status() const override { return status_; }

 private:
  void SkipExhausted() {
    while (!data_.Valid() && status_.ok()) {
      if (data_.corrupted() || index_.corrupted()) {
        status_ = Status::Corruption("bad block in table");
        return;
      }
      if (!index_.Valid()) return;
      index_.Next();
      LoadBlock();
      data_.SeekToFirst();
    }
  }

  void LoadBlock() {
    data_.Reset(nullptr);
    if (!index_.Valid()) return;
    BlockHandle handle;
    if (!DecodeHandle(index_.value(), &handle)) {
      status_ = Status::Corruption("bad index entry");
      return;
    }
    std::shared_ptr<const Block> block;
    status_ = sequential_ ? ReadSequential(handle, &block) : table_->ReadBlock(handle, &block);
    if (status_.ok()) data_.Reset(std::move(block));
  }

  Status ReadSequential(const BlockHandle& handle, std::shared_ptr<const Block>* out) {
    const uint64_t need = handle.size + kChecksumSize;
    if (handle.offset > table_->file_size_ || need > table_->file_size_ - handle.offset) {
      return Status::Corruption("block handle out of range");
    }
    if (handle.offset < buffer_offset_ ||
        handle.offset + need > buffer_offset_ + buffer_.size()) {
      const uint64_t n =
          std::min<uint64_t>(std::max<uint64_t>(need, kReadahead), table_->file_size_ - handle.offset);
      buffer_.resize(n);
      buffer_offset_ = handle.offset;
      STRATA_RETURN_IF_ERROR(table_->file_->Read(handle.offset, n, buffer_.data()));
    }
    const char* p = buffer_.data() + (handle.offset - buffer_offset_);
    STRATA_RETURN_IF_ERROR(VerifyChecksum({p, handle.size}, p + handle.size));
    return Block::Create(std::string(p, handle.size), out);
  }

  std::shared_ptr<const Table> table_;
  const bool sequential_;
  BlockIterator index_;
  BlockIterator data_;
  std::string buffer_;
  uint64_t buffer_offset_ = 0;
  Status status_;
};

std::unique_ptr<Iterator> Table::NewIterator(std::shared_ptr<const Table> table, bool sequential) {
  return std::make_unique<TableIterator>(std::move(table), sequential);
}

}  // namespace strata
