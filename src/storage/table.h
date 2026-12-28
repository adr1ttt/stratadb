#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "storage/block.h"
#include "storage/bloom.h"
#include "storage/env.h"
#include "storage/iterator.h"
#include "storage/keys.h"

namespace strata {

class BlockCache;

// Sorted string table: immutable, sorted by internal key.
//
//   [data block][crc] ... [bloom filter][crc][index block][crc][footer]
//
// The index maps the last key of each data block to its position. Index and filter are held in
// memory while the table is open, so a lookup reads at most one data block from disk.
struct BlockHandle {
  uint64_t offset = 0;
  uint64_t size = 0;  // excludes the 4-byte checksum
};

class TableBuilder {
 public:
  TableBuilder(WritableFile* file, size_t block_size, int bloom_bits_per_key);

  // Keys must arrive in strictly increasing internal key order.
  Status Add(std::string_view ikey, std::string_view value);
  Status Finish();

  uint64_t file_size() const { return offset_; }
  uint64_t EstimatedSize() const { return offset_ + data_.SizeEstimate(); }
  uint64_t entries() const { return entries_; }

 private:
  Status FlushDataBlock();
  Status WriteBlock(std::string_view contents, BlockHandle* handle);

  WritableFile* file_;
  const size_t block_size_;
  uint64_t offset_ = 0;
  uint64_t entries_ = 0;
  BlockBuilder data_;
  BlockBuilder index_;
  BloomBuilder bloom_;
};

struct TableReadStats {
  bool filtered = false;
};

class Table {
 public:
  static Status Open(Env* env, const std::string& path, uint64_t file_number, uint64_t file_size,
                     BlockCache* cache, std::shared_ptr<const Table>* out);

  Status Get(const LookupKey& key, LookupResult* result, std::string* value,
             TableReadStats* stats) const;

  // Sequential iterators read ahead in large chunks and bypass the cache; compaction uses them
  // so that rewriting a file does not evict the blocks readers care about.
  static std::unique_ptr<Iterator> NewIterator(std::shared_ptr<const Table> table,
                                               bool sequential = false);

  size_t MemoryUsage() const { return index_->MemoryUsage() + filter_.size(); }

 private:
  friend class TableIterator;
  Table() = default;

  Status ReadRaw(const BlockHandle& handle, std::string* out) const;
  Status ReadBlock(const BlockHandle& handle, std::shared_ptr<const Block>* out) const;

  std::unique_ptr<RandomAccessFile> file_;
  uint64_t number_ = 0;
  uint64_t file_size_ = 0;
  BlockCache* cache_ = nullptr;
  std::shared_ptr<const Block> index_;
  std::string filter_;
};

}  // namespace strata
