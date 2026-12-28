// Power-failure tests. Each iteration runs a workload, cuts the power at an arbitrary I/O
// operation, throws away a random part of whatever was not synced, reopens the database and
// checks three promises:
//
//   durability  every write acknowledged with sync = true is still there
//   ordering    what survives is a prefix of the write history, with no holes
//   atomicity   batches are present in full or not at all

#include <cstdlib>
#include <random>

#include "crash_env.h"
#include "storage/db.h"
#include "test_util.h"

namespace strata {
namespace {

Options TinyOptions(Env* env) {
  Options o;
  o.env = env;
  o.memtable_size = 8 << 10;
  o.target_file_size = 4 << 10;
  o.level1_size = 16 << 10;
  o.level_size_multiplier = 4;
  o.block_size = 512;
  o.block_cache_size = 64 << 10;
  return o;
}

int Iterations(int fallback) {
  const char* env = std::getenv("STRATA_CRASH_ITERATIONS");
  return env != nullptr ? std::atoi(env) : fallback;
}

// Write number n (from 1) sets counter := n and slot[n % kSlots] := n in one batch, and every
// seventh write deletes a slot instead. State n is therefore fully determined by n.
constexpr int kSlots = 40;

struct Expected {
  std::string slots[kSlots];
};

void ApplyWrite(int n, WriteBatch* batch, Expected* state) {
  const int slot = (n * 17) % kSlots;
  const std::string value = std::to_string(n) + std::string(n % 90, '.');
  batch->Put("counter", std::to_string(n));
  if (n % 7 == 0) {
    batch->Delete(Key(slot));
    state->slots[slot].clear();
  } else {
    batch->Put(Key(slot), value);
    state->slots[slot] = value;
  }
}

struct Outcome {
  int recovered = 0;
  bool consistent = true;
  std::string detail;
};

Outcome Inspect(DB* db) {
  Outcome out;
  std::string v;
  Status s = db->Get({}, "counter", &v);
  if (s.ok()) {
    out.recovered = std::stoi(v);
  } else if (!s.IsNotFound()) {
    return {0, false, s.ToString()};
  }
  Expected expected;
  WriteBatch scratch;
  for (int n = 1; n <= out.recovered; n++) ApplyWrite(n, &scratch, &expected);
  for (int slot = 0; slot < kSlots; slot++) {
    s = db->Get({}, Key(slot), &v);
    if (!s.ok() && !s.IsNotFound()) return {out.recovered, false, s.ToString()};
    const std::string actual = s.ok() ? v : "";
    if (actual != expected.slots[slot]) {
      out.consistent = false;
      out.detail = "slot " + std::to_string(slot) + " holds '" + actual + "', expected '" +
                   expected.slots[slot] + "' at write " + std::to_string(out.recovered);
    }
  }
  return out;
}

struct RunResult {
  int crashes = 0;
  int lost_acknowledged = 0;
  int inconsistent = 0;
  int failed_opens = 0;
  uint64_t acknowledged = 0;
  std::string detail;
};

// One database living through a series of power failures.
RunResult RunLives(uint64_t seed, int lives, bool ignore_syncs) {
  std::mt19937_64 rng(seed);
  CrashEnv env(seed * 31 + 7);
  RunResult result;
  int last_write = 0;  // newest write known to be in the recovered state
  for (int life = 0; life < lives; life++) {
    env.IgnoreSyncs(ignore_syncs);
    // Small budgets hit recovery itself; large ones get deep into compaction.
    env.CrashAfter(static_cast<int64_t>(1 + rng() % (life % 3 == 0 ? 12 : 900)));
    int synced = last_write;
    std::unique_ptr<DB> db;
    Status s = DB::Open(TinyOptions(&env), "/db", &db);
    if (s.ok()) {
      Expected unused;
      for (int n = last_write + 1; n < last_write + 2000; n++) {
        WriteBatch batch;
        ApplyWrite(n, &batch, &unused);
        WriteOptions write;
        write.sync = rng() % 4 == 0;
        if (!db->Write(write, &batch).ok()) break;
        if (write.sync) {
          result.acknowledged += n - synced;
          synced = n;
        }
      }
    }
    env.Crash();
    db.reset();
    env.Reboot();
    result.crashes++;

    s = DB::Open(TinyOptions(&env), "/db", &db);
    if (!s.ok()) {
      result.failed_opens++;
      result.detail = s.ToString();
      return result;
    }
    const Outcome outcome = Inspect(db.get());
    if (outcome.recovered < synced) result.lost_acknowledged++;
    if (!outcome.consistent) {
      result.inconsistent++;
      result.detail = outcome.detail;
    }
    if (outcome.recovered < synced || !outcome.consistent) return result;
    last_write = outcome.recovered;
    db.reset();
  }
  return result;
}

TEST(PowerFailure, NeverLosesAcknowledgedWrites) {
  const int databases = Iterations(100);
  constexpr int kLives = 10;
  int crashes = 0;
  uint64_t acknowledged = 0;
  for (int seed = 1; seed <= databases; seed++) {
    const RunResult r = RunLives(seed, kLives, false);
    crashes += r.crashes;
    acknowledged += r.acknowledged;
    ASSERT_EQ(r.failed_opens, 0) << "seed " << seed << ": " << r.detail;
    ASSERT_EQ(r.lost_acknowledged, 0) << "seed " << seed << ": " << r.detail;
    ASSERT_EQ(r.inconsistent, 0) << "seed " << seed << ": " << r.detail;
  }
  std::printf("%d power failures, %llu acknowledged writes, 0 lost\n", crashes,
              static_cast<unsigned long long>(acknowledged));
}

// Crashes at every single I/O operation of a fixed workload, instead of sampling.
TEST(PowerFailure, EveryCrashPoint) {
  int points = 0;
  for (int64_t at = 1;; at++) {
    CrashEnv env(at);
    env.CrashAfter(at);
    int synced = 0;
    std::unique_ptr<DB> db;
    if (DB::Open(TinyOptions(&env), "/db", &db).ok()) {
      Expected unused;
      for (int n = 1; n <= 150; n++) {
        WriteBatch batch;
        ApplyWrite(n, &batch, &unused);
        WriteOptions write;
        write.sync = n % 3 == 0;
        if (!db->Write(write, &batch).ok()) break;
        if (write.sync) synced = n;
      }
      if (!env.crashed()) (void)db->Flush();
    }
    const bool reached_end = !env.crashed();
    env.Crash();
    db.reset();
    env.Reboot();
    ASSERT_OK(DB::Open(TinyOptions(&env), "/db", &db));
    const Outcome outcome = Inspect(db.get());
    ASSERT_TRUE(outcome.consistent) << "crash point " << at << ": " << outcome.detail;
    ASSERT_GE(outcome.recovered, synced) << "crash point " << at;
    points++;
    if (reached_end) break;
  }
  std::printf("%d crash points\n", points);
  EXPECT_GT(points, 200);
}

// The harness is only worth something if it can fail. With fsync turned into a no-op it must
// notice the damage.
TEST(PowerFailure, HarnessCatchesMissingFsync) {
  int damaged = 0;
  for (int seed = 1; seed <= 20; seed++) {
    const RunResult r = RunLives(seed, 5, true);
    damaged += r.lost_acknowledged + r.inconsistent + r.failed_opens > 0;
  }
  EXPECT_GE(damaged, 18);
}

}  // namespace
}  // namespace strata
