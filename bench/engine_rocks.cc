#include <rocksdb/db.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/statistics.h>
#include <rocksdb/table.h>

#include <cstdio>
#include <cstdlib>

#include "engine.h"

namespace strata::bench {
namespace {

void Check(const rocksdb::Status& s) {
  if (s.ok()) return;
  std::fprintf(stderr, "rocksdb: %s\n", s.ToString().c_str());
  std::exit(1);
}

// Same memory, block, filter and level sizes as StrataDB, one flush and one compaction thread,
// and no compression because StrataDB has none.
class RocksEngine final : public Engine {
 public:
  explicit RocksEngine(const std::string& dir) {
    rocksdb::Options o;
    o.create_if_missing = true;
    o.compression = rocksdb::kNoCompression;
    o.write_buffer_size = kMemtableBytes;
    o.max_write_buffer_number = 3;
    o.level0_file_num_compaction_trigger = 4;
    o.level0_slowdown_writes_trigger = 20;
    o.level0_stop_writes_trigger = 36;
    o.target_file_size_base = kFileBytes;
    o.max_bytes_for_level_base = kLevel1Bytes;
    o.level_compaction_dynamic_level_bytes = false;
    o.max_background_flushes = 1;
    o.max_background_compactions = 1;
    o.max_subcompactions = 1;
    rocksdb::BlockBasedTableOptions t;
    t.block_size = kBlockBytes;
    t.block_cache = rocksdb::NewLRUCache(kCacheBytes);
    t.filter_policy.reset(rocksdb::NewBloomFilterPolicy(kBloomBits));
    o.table_factory.reset(rocksdb::NewBlockBasedTableFactory(t));
    rocksdb::DB* raw;
    Check(rocksdb::DB::Open(o, dir, &raw));
    db_.reset(raw);
  }

  void Put(std::string_view key, std::string_view value, bool sync) override {
    rocksdb::WriteOptions o;
    o.sync = sync;
    Check(db_->Put(o, key, value));
  }
  bool Get(std::string_view key, std::string* value) override {
    rocksdb::Status s = db_->Get(rocksdb::ReadOptions(), key, value);
    if (!s.IsNotFound()) Check(s);
    return s.ok();
  }
  size_t Scan(std::string_view start, size_t limit) override {
    std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions()));
    size_t n = 0, bytes = 0;
    for (it->Seek(start); n < limit && it->Valid(); it->Next(), n++) {
      bytes += it->key().size() + it->value().size();
    }
    Check(it->status());
    return bytes > 0 ? n : 0;
  }
  void Settle() override {
    Check(db_->Flush(rocksdb::FlushOptions()));
    Check(db_->WaitForCompact(rocksdb::WaitForCompactOptions()));
  }
  uint64_t TableBytesWritten() override {
    std::map<std::string, std::string> stats;
    db_->GetMapProperty("rocksdb.cfstats", &stats);
    // Level "Sum" covers flushes and compactions.
    return static_cast<uint64_t>(std::stod(stats["compaction.Sum.WriteGB"]) * (1 << 30));
  }

 private:
  std::unique_ptr<rocksdb::DB> db_;
};

}  // namespace

std::unique_ptr<Engine> OpenRocks(const std::string& dir) {
  return std::make_unique<RocksEngine>(dir);
}

}  // namespace strata::bench
