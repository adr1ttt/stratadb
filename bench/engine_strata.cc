#include <cstdio>
#include <cstdlib>

#include "engine.h"
#include "storage/db.h"

namespace strata::bench {
namespace {

void Check(const Status& s) {
  if (s.ok()) return;
  std::fprintf(stderr, "stratadb: %s\n", s.ToString().c_str());
  std::exit(1);
}

class StrataEngine final : public Engine {
 public:
  explicit StrataEngine(const std::string& dir) {
    Options o;
    o.memtable_size = kMemtableBytes;
    o.block_cache_size = kCacheBytes;
    o.block_size = kBlockBytes;
    o.target_file_size = kFileBytes;
    o.level1_size = kLevel1Bytes;
    o.bloom_bits_per_key = kBloomBits;
    Check(DB::Open(o, dir, &db_));
  }

  void Put(std::string_view key, std::string_view value, bool sync) override {
    WriteOptions o;
    o.sync = sync;
    Check(db_->Put(o, key, value));
  }
  bool Get(std::string_view key, std::string* value) override {
    Status s = db_->Get({}, key, value);
    if (!s.IsNotFound()) Check(s);
    return s.ok();
  }
  size_t Scan(std::string_view start, size_t limit) override {
    auto it = db_->NewIterator({});
    size_t n = 0, bytes = 0;
    for (it->Seek(start); n < limit && it->Valid(); it->Next(), n++) {
      bytes += it->key().size() + it->value().size();
    }
    Check(it->status());
    return bytes > 0 ? n : 0;
  }
  void Settle() override {
    Check(db_->Flush());
    Check(db_->WaitForCompactions());
  }
  uint64_t TableBytesWritten() override {
    const DBStats s = db_->GetStats();
    return s.flush_bytes + s.compaction_write_bytes;
  }

 private:
  std::unique_ptr<DB> db_;
};

}  // namespace

std::unique_ptr<Engine> OpenStrata(const std::string& dir) {
  return std::make_unique<StrataEngine>(dir);
}

}  // namespace strata::bench
