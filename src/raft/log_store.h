#pragma once

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "raft/raft.h"
#include "storage/env.h"

namespace strata::raft {

// The durable half of the Raft log: term, vote and entries, in one append-only file that is
// rewritten when the log is compacted.
class LogStore {
 public:
  // Loads whatever survived the last run. The file is rewritten on open, which also gets rid of
  // a torn tail.
  static Status Open(Env* env, const std::string& dir, std::unique_ptr<LogStore>* out,
                     HardState* hard_state, Log* log);

  // Returns once everything is on stable storage. An entry replaces any stored entry with the
  // same or a higher index.
  Status Save(const std::optional<HardState>& hard_state, const std::vector<Entry>& entries);

  // Atomically replaces the file with exactly this state.
  Status Rewrite(const HardState& hard_state, const Log& log);

  uint64_t syncs() const { return syncs_; }

 private:
  LogStore(Env* env, std::string dir) : env_(env), dir_(std::move(dir)) {}

  Env* env_;
  std::string dir_;
  std::unique_ptr<WritableFile> file_;
  std::string buffer_;
  uint64_t syncs_ = 0;
};

}  // namespace strata::raft
