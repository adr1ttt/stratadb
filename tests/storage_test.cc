#include <atomic>
#include <map>
#include <random>
#include <thread>

#include "common/crc32c.h"
#include "storage/bloom.h"
#include "storage/db.h"
#include "storage/log.h"
#include "test_util.h"

namespace strata {
namespace {

Options SmallOptions() {
  Options o;
  o.memtable_size = 64 << 10;
  o.target_file_size = 64 << 10;
  o.level1_size = 256 << 10;
  o.level_size_multiplier = 4;
  o.block_cache_size = 256 << 10;
  return o;
}

TEST(Crc32c, MatchesPublishedVectors) {
  EXPECT_EQ(crc32c::Value("123456789"), 0xe3069283u);
  EXPECT_EQ(crc32c::Value(std::string(32, '\0')), 0x8a9136aau);
  EXPECT_EQ(crc32c::Unmask(crc32c::Mask(0xdeadbeef)), 0xdeadbeefu);
}

TEST(Log, StopsAtTornTail) {
  std::string data;
  AppendLogRecord(&data, "first");
  AppendLogRecord(&data, "");
  AppendLogRecord(&data, "third");
  for (size_t cut = 0; cut <= data.size(); cut++) {
    LogReader reader(data.substr(0, cut));
    std::string_view payload;
    int records = 0;
    while (reader.Next(&payload)) records++;
    EXPECT_EQ(records, cut >= data.size() ? 3 : cut >= 21 ? 2 : cut >= 13 ? 1 : 0) << cut;
  }
}

TEST(Bloom, NoFalseNegativesAndFewFalsePositives) {
  BloomBuilder builder(10);
  for (int i = 0; i < 100000; i++) builder.Add(Key(i));
  const std::string filter = builder.Finish();
  for (int i = 0; i < 100000; i++) ASSERT_TRUE(BloomMayContain(filter, Key(i)));
  int hits = 0;
  for (int i = 100000; i < 200000; i++) hits += BloomMayContain(filter, Key(i));
  EXPECT_LT(hits, 1800);  // about 1.2% expected for a blocked filter at 10 bits per key
}

TEST(MemTable, ReturnsNewestVisibleVersion) {
  auto mem = std::make_shared<MemTable>();
  mem->Add(1, ValueType::kPut, "a", "one");
  mem->Add(2, ValueType::kPut, "a", "two");
  mem->Add(3, ValueType::kDelete, "a", "");
  mem->Add(4, ValueType::kPut, std::string("a\0", 2), "nul");
  std::string v;
  EXPECT_EQ(mem->Get(LookupKey("a", 1), &v), LookupResult::kFound);
  EXPECT_EQ(v, "one");
  EXPECT_EQ(mem->Get(LookupKey("a", 2), &v), LookupResult::kFound);
  EXPECT_EQ(v, "two");
  EXPECT_EQ(mem->Get(LookupKey("a", 9), &v), LookupResult::kDeleted);
  EXPECT_EQ(mem->Get(LookupKey(std::string("a\0", 2), 9), &v), LookupResult::kFound);
  EXPECT_EQ(mem->Get(LookupKey("b", 9), &v), LookupResult::kMissing);
}

TEST(DB, BasicOperationsSurviveReopen) {
  TempDir dir;
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open({}, dir / "db", &db));
  ASSERT_OK(db->Put({}, "apple", "1"));
  ASSERT_OK(db->Put({}, "banana", "2"));
  ASSERT_OK(db->Put({}, "", "empty key"));
  ASSERT_OK(db->Delete({}, "apple"));
  db.reset();
  ASSERT_OK(DB::Open({}, dir / "db", &db));
  std::string v;
  EXPECT_TRUE(db->Get({}, "apple", &v).IsNotFound());
  ASSERT_OK(db->Get({}, "banana", &v));
  EXPECT_EQ(v, "2");
  ASSERT_OK(db->Get({}, "", &v));
  EXPECT_EQ(v, "empty key");
}

TEST(DB, SecondOpenIsRefused) {
  TempDir dir;
  std::unique_ptr<DB> a, b;
  ASSERT_OK(DB::Open({}, dir / "db", &a));
  EXPECT_TRUE(DB::Open({}, dir / "db", &b).IsIOError());
}

TEST(DB, SnapshotSurvivesFlushAndCompaction) {
  TempDir dir;
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(SmallOptions(), dir / "db", &db));
  for (int i = 0; i < 1000; i++) ASSERT_OK(db->Put({}, Key(i), "old"));
  auto snapshot = db->GetSnapshot();
  for (int round = 0; round < 8; round++) {
    for (int i = 0; i < 1000; i++) {
      if (i % 2) {
        ASSERT_OK(db->Put({}, Key(i), "new"));
      } else {
        ASSERT_OK(db->Delete({}, Key(i)));
      }
    }
    ASSERT_OK(db->Flush());
  }
  ASSERT_OK(db->WaitForCompactions());
  ReadOptions at;
  at.snapshot = snapshot.get();
  std::string v;
  for (int i = 0; i < 1000; i++) {
    ASSERT_OK(db->Get(at, Key(i), &v));
    ASSERT_EQ(v, "old");
  }
  auto it = db->NewIterator({});
  int live = 0;
  for (it->SeekToFirst(); it->Valid(); it->Next()) live++;
  EXPECT_EQ(live, 500);
  it.reset();
  snapshot.reset();
}

// Runs a random workload against both the engine and a std::map, across flushes, compactions
// and reopens, and expects them to agree.
class ModelTest : public ::testing::TestWithParam<int> {};

TEST_P(ModelTest, MatchesStdMap) {
  TempDir dir;
  std::mt19937_64 rng(GetParam());
  std::map<std::string, std::string> model;
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(SmallOptions(), dir / "db", &db));

  auto verify = [&] {
    auto it = db->NewIterator({});
    auto expected = model.begin();
    for (it->SeekToFirst(); it->Valid(); it->Next(), ++expected) {
      ASSERT_NE(expected, model.end());
      ASSERT_EQ(it->key(), expected->first);
      ASSERT_EQ(it->value(), expected->second);
    }
    ASSERT_OK(it->status());
    ASSERT_EQ(expected, model.end());
  };

  for (int step = 0; step < 60000; step++) {
    const std::string key = Key(rng() % 5000);
    const int action = static_cast<int>(rng() % 100);
    if (action < 60) {
      std::string value(rng() % 200, static_cast<char>('a' + rng() % 26));
      ASSERT_OK(db->Put({}, key, value));
      model[key] = value;
    } else if (action < 80) {
      ASSERT_OK(db->Delete({}, key));
      model.erase(key);
    } else if (action < 95) {
      std::string v;
      Status s = db->Get({}, key, &v);
      auto it = model.find(key);
      if (it == model.end()) {
        ASSERT_TRUE(s.IsNotFound()) << s.ToString();
      } else {
        ASSERT_OK(s);
        ASSERT_EQ(v, it->second);
      }
    } else {
      auto it = db->NewIterator({});
      it->Seek(key);
      auto expected = model.lower_bound(key);
      for (int i = 0; i < 5 && expected != model.end(); i++, ++expected, it->Next()) {
        ASSERT_TRUE(it->Valid());
        ASSERT_EQ(it->key(), expected->first);
      }
    }
    if (step % 15000 == 14999) {
      verify();
      db.reset();
      ASSERT_OK(DB::Open(SmallOptions(), dir / "db", &db));
      verify();
    }
  }
  ASSERT_OK(db->Flush());
  ASSERT_OK(db->WaitForCompactions());
  verify();
  const DBStats stats = db->GetStats();
  EXPECT_GT(stats.levels[2].files, 0);
}

INSTANTIATE_TEST_SUITE_P(Seeds, ModelTest, ::testing::Range(1, 5));

TEST(DB, ReadersSeeConsistentStateDuringWrites) {
  TempDir dir;
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open(SmallOptions(), dir / "db", &db));
  // Each batch sets the same value on two keys, so a reader must never see them differ.
  std::atomic<bool> stop{false};
  std::atomic<int> torn{0};
  std::vector<std::thread> readers;
  for (int t = 0; t < 2; t++) {
    readers.emplace_back([&] {
      while (!stop) {
        auto snapshot = db->GetSnapshot();
        ReadOptions at;
        at.snapshot = snapshot.get();
        std::string a, b;
        Status sa = db->Get(at, "pair/a", &a);
        Status sb = db->Get(at, "pair/z", &b);
        if (sa.code() != sb.code() || a != b) torn++;
      }
    });
  }
  std::vector<std::thread> writers;
  for (int t = 0; t < 4; t++) {
    writers.emplace_back([&, t] {
      for (int i = 0; i < 4000; i++) {
        WriteBatch batch;
        const std::string value = std::to_string(t) + ":" + std::to_string(i);
        batch.Put("pair/a", value);
        batch.Put(Key(t * 100000 + i), std::string(100, 'x'));
        batch.Put("pair/z", value);
        WriteOptions sync;
        sync.sync = i % 500 == 0;
        ASSERT_TRUE(db->Write(sync, &batch).ok());
      }
    });
  }
  for (auto& t : writers) t.join();
  stop = true;
  for (auto& t : readers) t.join();
  EXPECT_EQ(torn, 0);
  auto it = db->NewIterator({});
  int count = 0;
  for (it->SeekToFirst(); it->Valid(); it->Next()) count++;
  EXPECT_EQ(count, 4 * 4000 + 2);
}

TEST(DB, DetectsCorruptedBlock) {
  TempDir dir;
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open({}, dir / "db", &db));
  for (int i = 0; i < 1000; i++) ASSERT_OK(db->Put({}, Key(i), "value"));
  ASSERT_OK(db->Flush());
  db.reset();
  for (const auto& entry : std::filesystem::directory_iterator(dir / "db")) {
    if (entry.path().extension() != ".sst") continue;
    FILE* f = std::fopen(entry.path().c_str(), "r+b");
    std::fseek(f, 100, SEEK_SET);
    std::fputc(0x5a, f);
    std::fclose(f);
  }
  ASSERT_OK(DB::Open({}, dir / "db", &db));
  std::string v;
  EXPECT_TRUE(db->Get({}, Key(0), &v).IsCorruption());
}

TEST(DB, RefusesToTreatDamagedDirectoryAsEmpty) {
  TempDir dir;
  std::unique_ptr<DB> db;
  ASSERT_OK(DB::Open({}, dir / "db", &db));
  ASSERT_OK(db->Put({}, "k", "v"));
  ASSERT_OK(db->Flush());
  db.reset();
  std::filesystem::remove(dir / "db/CURRENT");
  EXPECT_TRUE(DB::Open({}, dir / "db", &db).IsCorruption());
}

}  // namespace
}  // namespace strata
