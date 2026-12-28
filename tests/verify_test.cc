#include <gtest/gtest.h>

#include <random>

#include "verify/linearizability.h"

namespace strata::verify {
namespace {

using Kind = Operation::Kind;

Operation Read(int64_t value, int64_t start, int64_t end) {
  Operation op;
  op.value = value;
  op.start = start;
  op.end = end;
  return op;
}

Operation Write(int64_t value, int64_t start, int64_t end, bool unknown = false) {
  Operation op = Read(value, start, end);
  op.kind = Kind::kWrite;
  op.unknown = unknown;
  return op;
}

Operation Cas(int64_t expected, int64_t value, bool ok, int64_t start, int64_t end) {
  Operation op = Write(value, start, end);
  op.kind = Kind::kCompareAndSet;
  op.expected = expected;
  op.succeeded = ok;
  return op;
}

TEST(Linearizability, AcceptsOverlappingReadsOfEitherValue) {
  EXPECT_TRUE(IsLinearizable({Write(1, 0, 10), Read(0, 1, 4), Read(1, 5, 8)}));
  EXPECT_TRUE(IsLinearizable({Write(1, 0, 1), Write(2, 2, 9), Read(2, 3, 4), Read(2, 5, 6)}));
}

TEST(Linearizability, RejectsStaleRead) {
  EXPECT_FALSE(IsLinearizable({Write(1, 0, 1), Read(0, 2, 3)}));
  EXPECT_FALSE(IsLinearizable({Write(1, 0, 1), Write(2, 2, 3), Read(1, 4, 5)}));
}

TEST(Linearizability, RejectsReadsThatGoBackInTime) {
  EXPECT_FALSE(IsLinearizable({Write(1, 0, 10), Read(1, 1, 2), Read(0, 3, 4)}));
}

TEST(Linearizability, UnknownWritesMayHappenLateOrNever) {
  EXPECT_TRUE(IsLinearizable({Write(1, 0, 1, true), Read(0, 5, 6), Read(1, 7, 8)}));
  EXPECT_TRUE(IsLinearizable({Write(1, 0, 1, true), Read(0, 5, 6)}));
  EXPECT_FALSE(IsLinearizable({Write(1, 5, 6, true), Read(1, 1, 2)}));
}

TEST(Linearizability, CompareAndSet) {
  EXPECT_TRUE(IsLinearizable({Cas(0, 1, true, 0, 1), Cas(0, 2, false, 2, 3), Read(1, 4, 5)}));
  EXPECT_FALSE(IsLinearizable({Cas(0, 1, true, 0, 1), Cas(0, 2, true, 2, 3)}));
}

// Generates histories from a real register, which must pass, then corrupts one read.
TEST(Linearizability, RandomHistories) {
  std::mt19937_64 rng(3);
  for (int round = 0; round < 200; round++) {
    std::vector<Operation> history;
    int64_t state = 0, fresh = 0;
    // Each call takes effect at time 10 * i and is stretched around that instant.
    for (int i = 1; i <= 60; i++) {
      const int64_t at = 10 * i;
      const auto start = at - static_cast<int64_t>(rng() % 40);
      const auto end = at + static_cast<int64_t>(rng() % 40);
      if (rng() % 2) {
        state = ++fresh;
        history.push_back(Write(state, start, end));
      } else {
        history.push_back(Read(state, start, end));
      }
    }
    ASSERT_TRUE(IsLinearizable(history));
    for (Operation& op : history) {
      if (op.kind != Kind::kRead) continue;
      op.value = fresh + 1;  // never written
      break;
    }
    ASSERT_FALSE(IsLinearizable(history));
  }
}

}  // namespace
}  // namespace strata::verify
