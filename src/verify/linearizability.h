#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace strata::verify {

// One completed client call on a single key. Values are small integers; 0 means "no value".
struct Operation {
  enum class Kind { kRead, kWrite, kCompareAndSet };
  Kind kind = Kind::kRead;
  int64_t value = 0;     // written, or returned by the read
  int64_t expected = 0;  // compare-and-set only
  bool succeeded = true;  // compare-and-set only
  bool unknown = false;   // timed out: it may have taken effect at any later moment, or never
  int64_t start = 0;
  int64_t end = 0;
  int client = 0;
};

// Decides whether the calls could have happened one at a time, each at some instant between its
// start and its end, on a register that starts out empty. This is the search by Wing and Gong
// with Lowe's memoisation of visited states.
bool IsLinearizable(const std::vector<Operation>& history);

}  // namespace strata::verify
