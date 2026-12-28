#include "raft/log_store.h"

#include "common/coding.h"
#include "storage/log.h"

namespace strata::raft {
namespace {

constexpr char kFileName[] = "raft.log";

enum RecordType : char { kBase = 1, kState = 2, kEntry = 3 };

void AddBase(std::string* dst, uint64_t index, uint64_t term) {
  std::string rec(1, kBase);
  PutVarint(&rec, index);
  PutVarint(&rec, term);
  AppendLogRecord(dst, rec);
}

void AddState(std::string* dst, const HardState& s) {
  std::string rec(1, kState);
  PutVarint(&rec, s.term);
  PutVarint(&rec, s.vote);
  AppendLogRecord(dst, rec);
}

void AddEntry(std::string* dst, const Entry& e) {
  std::string rec(1, kEntry);
  EncodeEntry(&rec, e);
  AppendLogRecord(dst, rec);
}

Status Load(std::string contents, HardState* hard_state, Log* log) {
  const Status bad = Status::Corruption("malformed raft log");
  LogReader reader(std::move(contents));
  std::string_view rec;
  while (reader.Next(&rec)) {
    if (rec.empty()) return bad;
    const char type = rec[0];
    rec.remove_prefix(1);
    if (type == kEntry) {
      Entry e;
      if (!DecodeEntry(&rec, &e)) return bad;
      if (e.index <= log->base_index() || e.index > log->last_index() + 1) return bad;
      log->TruncateFrom(e.index);
      log->Append(std::move(e));
      continue;
    }
    uint64_t a, b;
    if (!GetVarint(&rec, &a) || !GetVarint(&rec, &b)) return bad;
    if (type == kBase) {
      log->Reset(a, b);
    } else if (type == kState) {
      *hard_state = {a, static_cast<NodeId>(b)};
    } else {
      return bad;
    }
  }
  return Status::OK();
}

}  // namespace

Status LogStore::Open(Env* env, const std::string& dir, std::unique_ptr<LogStore>* out,
                      HardState* hard_state, Log* log) {
  *hard_state = {};
  log->Reset(0, 0);
  std::string contents;
  Status s = env->ReadFile(dir + "/" + kFileName, &contents);
  if (s.ok()) {
    STRATA_RETURN_IF_ERROR(Load(std::move(contents), hard_state, log));
  } else if (!s.IsNotFound()) {
    return s;
  }
  std::unique_ptr<LogStore> store(new LogStore(env, dir));
  STRATA_RETURN_IF_ERROR(store->Rewrite(*hard_state, *log));
  *out = std::move(store);
  return Status::OK();
}

Status LogStore::Save(const std::optional<HardState>& hard_state,
                      const std::vector<Entry>& entries) {
  buffer_.clear();
  if (hard_state) AddState(&buffer_, *hard_state);
  for (const Entry& e : entries) AddEntry(&buffer_, e);
  STRATA_RETURN_IF_ERROR(file_->Append(buffer_));
  syncs_++;
  return file_->Sync();
}

Status LogStore::Rewrite(const HardState& hard_state, const Log& log) {
  const std::string path = dir_ + "/" + kFileName;
  std::unique_ptr<WritableFile> next;
  STRATA_RETURN_IF_ERROR(env_->NewWritableFile(path + ".tmp", &next));
  buffer_.clear();
  AddBase(&buffer_, log.base_index(), log.base_term());
  AddState(&buffer_, hard_state);
  for (uint64_t i = log.base_index() + 1; i <= log.last_index(); i++) AddEntry(&buffer_, log.At(i));
  STRATA_RETURN_IF_ERROR(next->Append(buffer_));
  STRATA_RETURN_IF_ERROR(next->Sync());
  STRATA_RETURN_IF_ERROR(env_->Rename(path + ".tmp", path));
  STRATA_RETURN_IF_ERROR(env_->SyncDir(dir_));
  file_ = std::move(next);
  syncs_++;
  return Status::OK();
}

}  // namespace strata::raft
