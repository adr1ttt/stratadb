#include "verify/linearizability.h"

#include <algorithm>
#include <limits>
#include <unordered_set>

namespace strata::verify {
namespace {

// Whether op may take effect in `state`; if so, `next` is the state afterwards.
bool Apply(const Operation& op, int64_t state, int64_t* next) {
  *next = state;
  switch (op.kind) {
    case Operation::Kind::kRead:
      return op.value == state;
    case Operation::Kind::kWrite:
      *next = op.value;
      return true;
    case Operation::Kind::kCompareAndSet: {
      const bool matches = state == op.expected;
      if (matches) *next = op.value;
      return op.unknown || matches == op.succeeded;
    }
  }
  return false;
}

}  // namespace

bool IsLinearizable(const std::vector<Operation>& history) {
  struct Event {
    int64_t time;
    bool is_end;
    int op;
  };
  const int n = static_cast<int>(history.size());
  std::vector<Event> events;
  for (int i = 0; i < n; i++) {
    const Operation& op = history[i];
    events.push_back({op.start, false, i});
    events.push_back({op.unknown ? std::numeric_limits<int64_t>::max() : op.end, true, i});
  }
  // At equal timestamps starts go first, which only ever widens the overlap.
  std::sort(events.begin(), events.end(), [](const Event& a, const Event& b) {
    return a.time != b.time ? a.time < b.time : a.is_end < b.is_end;
  });

  // Doubly linked list over the events still to be explained; position 0 is the head.
  const int m = static_cast<int>(events.size());
  std::vector<int> next(m + 2), prev(m + 2), end_of(n), start_of(n);
  for (int i = 0; i <= m; i++) {
    next[i] = i + 1;
    prev[i + 1] = i;
  }
  for (int i = 0; i < m; i++) (events[i].is_end ? end_of : start_of)[events[i].op] = i + 1;
  auto unlink = [&](int i) {
    next[prev[i]] = next[i];
    prev[next[i]] = prev[i];
  };
  auto relink = [&](int i) {
    next[prev[i]] = i;
    prev[next[i]] = i;
  };

  std::string done((n + 7) / 8, '\0');
  auto flip = [&](int op) { done[op / 8] = static_cast<char>(done[op / 8] ^ (1 << (op % 8))); };
  auto fingerprint = [&](int64_t state) {
    std::string key = done;
    key.append(reinterpret_cast<const char*>(&state), sizeof(state));
    return key;
  };

  std::unordered_set<std::string> visited;
  struct Choice {
    int op;
    int64_t state_before;
  };
  std::vector<Choice> stack;
  int64_t state = 0;
  int remaining = 0;
  for (const Operation& op : history) remaining += !op.unknown;

  int at = next[0];
  while (remaining > 0) {
    const Event& event = events[at - 1];
    if (!event.is_end) {
      int64_t after;
      const Operation& op = history[event.op];
      if (Apply(op, state, &after)) {
        flip(event.op);
        if (visited.insert(fingerprint(after)).second) {
          stack.push_back({event.op, state});
          state = after;
          remaining -= !op.unknown;
          unlink(start_of[event.op]);
          unlink(end_of[event.op]);
          at = next[0];
          continue;
        }
        flip(event.op);
      }
      at = next[at];
      continue;
    }
    // This call returned before any unexplained one could have taken effect: undo a choice.
    if (stack.empty()) return false;
    const Choice last = stack.back();
    stack.pop_back();
    state = last.state_before;
    flip(last.op);
    remaining += !history[last.op].unknown;
    relink(end_of[last.op]);
    relink(start_of[last.op]);
    at = next[start_of[last.op]];
  }
  return true;
}

}  // namespace strata::verify
