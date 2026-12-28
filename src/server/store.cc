#include "server/store.h"

#include <algorithm>
#include <charconv>

#include "common/coding.h"
#include "common/crc32c.h"

namespace strata::server {
namespace {

// Key spaces inside the database.
constexpr char kData = 'd';
constexpr char kMeta = 'm';
constexpr char kSession = 's';
constexpr std::string_view kAppliedKey = "mapplied";
constexpr std::string_view kActiveFile = "ACTIVE";

constexpr size_t kMaxSessions = 10000;

std::string DataKey(std::string_view key) {
  std::string out(1, kData);
  out.append(key);
  return out;
}

std::string SessionKey(uint64_t client) {
  std::string out(1, kSession);
  PutFixed64(&out, client);
  return out;
}

std::string EncodePosition(uint64_t index, uint64_t term) {
  std::string out;
  PutFixed64(&out, index);
  PutFixed64(&out, term);
  return out;
}

void RemoveTree(Env* env, const std::string& dir) {
  std::vector<std::string> names;
  if (!env->List(dir, &names).ok()) return;
  for (const auto& name : names) (void)env->Remove(dir + "/" + name);
  (void)env->Remove(dir);
}

}  // namespace

Store::Generation::~Generation() {
  db.reset();
  if (retired) RemoveTree(env, path);
}

std::string Command::Encode() const {
  std::string out(1, static_cast<char>(op));
  PutVarint(&out, client);
  PutVarint(&out, sequence);
  PutLengthPrefixed(&out, key);
  if (op != Op::kDelete) PutLengthPrefixed(&out, value);
  if (op == Op::kCompareAndSet) {
    out.push_back(expected ? 1 : 0);
    if (expected) PutLengthPrefixed(&out, *expected);
  }
  return out;
}

Status Command::Decode(std::string_view in, Command* out) {
  const Status bad = Status::Corruption("malformed command");
  if (in.empty()) return bad;
  const auto op = static_cast<uint8_t>(in[0]);
  if (op < static_cast<uint8_t>(Op::kPut) || op > static_cast<uint8_t>(Op::kCompareAndSet)) {
    return bad;
  }
  out->op = static_cast<Op>(op);
  in.remove_prefix(1);
  std::string_view key, value, expected;
  if (!GetVarint(&in, &out->client) || !GetVarint(&in, &out->sequence) ||
      !GetLengthPrefixed(&in, &key)) {
    return bad;
  }
  if (out->op != Op::kDelete && !GetLengthPrefixed(&in, &value)) return bad;
  out->expected.reset();
  if (out->op == Op::kCompareAndSet) {
    if (in.empty()) return bad;
    const bool present = in[0] != 0;
    in.remove_prefix(1);
    if (present) {
      if (!GetLengthPrefixed(&in, &expected)) return bad;
      out->expected = std::string(expected);
    }
  }
  out->key = key;
  out->value = value;
  return Status::OK();
}

// The directory holds one database per generation, named kv-N, and a file naming the active one.
// Installing a snapshot means building kv-(N+1) and then replacing that file atomically.
Status Store::Open(const Options& options, const std::string& dir, std::unique_ptr<Store>* out) {
  std::unique_ptr<Store> store(new Store(options, dir));
  Env* env = options.env != nullptr ? options.env : Env::Default();
  store->options_.env = env;

  std::string active;
  Status s = env->ReadFile(dir + "/" + std::string(kActiveFile), &active);
  if (s.IsNotFound()) {
    active = "kv-0";
    STRATA_RETURN_IF_ERROR(WriteFileAtomic(env, dir, std::string(kActiveFile), active));
  } else if (!s.ok()) {
    return s;
  }
  std::vector<std::string> names;
  STRATA_RETURN_IF_ERROR(env->List(dir, &names));
  for (const auto& name : names) {
    if (!name.starts_with("kv-")) continue;
    uint64_t generation = 0;
    std::from_chars(name.data() + 3, name.data() + name.size(), generation);
    store->next_generation_ = std::max(store->next_generation_, generation + 1);
    if (name != active) RemoveTree(env, dir + "/" + name);
  }
  auto generation = std::make_shared<Generation>();
  generation->env = env;
  generation->path = dir + "/" + active;
  STRATA_RETURN_IF_ERROR(DB::Open(store->options_, generation->path, &generation->db));
  STRATA_RETURN_IF_ERROR(store->LoadState(generation->db.get()));
  store->current_ = std::move(generation);
  *out = std::move(store);
  return Status::OK();
}

Status Store::LoadState(DB* db) {
  std::string position;
  Status s = db->Get({}, kAppliedKey, &position);
  uint64_t index = 0, term = 0;
  if (s.ok()) {
    if (position.size() != 16) return Status::Corruption("bad applied position");
    index = DecodeFixed64(position.data());
    term = DecodeFixed64(position.data() + 8);
  } else if (!s.IsNotFound()) {
    return s;
  }
  sessions_.clear();
  auto it = db->NewIterator({});
  for (it->Seek(std::string(1, kSession)); it->Valid() && it->key()[0] == kSession; it->Next()) {
    if (it->key().size() != 9 || it->value().size() != 17) {
      return Status::Corruption("bad session record");
    }
    const char* v = it->value().data();
    sessions_[DecodeFixed64(it->key().data() + 1)] = {DecodeFixed64(v), v[16] != 0,
                                                      DecodeFixed64(v + 8)};
  }
  STRATA_RETURN_IF_ERROR(it->status());
  std::lock_guard lock(mu_);
  applied_index_ = index;
  applied_term_ = term;
  return Status::OK();
}

std::shared_ptr<DB> Store::Database() const {
  std::lock_guard lock(mu_);
  return {current_, current_->db.get()};
}

uint64_t Store::applied_index() const {
  std::lock_guard lock(mu_);
  return applied_index_;
}

uint64_t Store::applied_term() const {
  std::lock_guard lock(mu_);
  return applied_term_;
}

// Replicas must evict the same session at the same point in the log, so the choice depends only
// on replicated state.
void Store::EvictOldestSession(WriteBatch* batch) {
  auto oldest = std::min_element(sessions_.begin(), sessions_.end(), [](const auto& a, const auto& b) {
    return a.second.last_index < b.second.last_index;
  });
  batch->Delete(SessionKey(oldest->first));
  sessions_.erase(oldest);
}

Status Store::Apply(const std::vector<raft::Entry>& entries, std::vector<bool>* applied) {
  applied->clear();
  if (entries.empty()) return Status::OK();
  const std::shared_ptr<DB> db = Database();
  WriteBatch batch;
  // Values written earlier in this batch, which compare-and-set has to see.
  std::unordered_map<std::string, std::optional<std::string>> pending;

  for (const raft::Entry& entry : entries) {
    if (entry.data.empty()) {
      applied->push_back(true);
      continue;
    }
    Command cmd;
    STRATA_RETURN_IF_ERROR(Command::Decode(entry.data, &cmd));
    if (cmd.client != 0) {
      auto it = sessions_.find(cmd.client);
      if (it != sessions_.end() && cmd.sequence <= it->second.sequence) {
        applied->push_back(it->second.applied);
        continue;
      }
    }

    bool ok = true;
    const std::string key = DataKey(cmd.key);
    if (cmd.op == Op::kCompareAndSet) {
      std::optional<std::string> current;
      if (auto it = pending.find(key); it != pending.end()) {
        current = it->second;
      } else {
        std::string value;
        Status s = db->Get({}, key, &value);
        if (s.ok()) {
          current = std::move(value);
        } else if (!s.IsNotFound()) {
          return s;
        }
      }
      ok = current == cmd.expected;
    }
    if (ok && cmd.op == Op::kDelete) {
      batch.Delete(key);
      pending[key] = std::nullopt;
    } else if (ok) {
      batch.Put(key, cmd.value);
      pending[key] = std::move(cmd.value);
    }
    applied->push_back(ok);

    if (cmd.client != 0) {
      if (!sessions_.contains(cmd.client) && sessions_.size() >= kMaxSessions) {
        EvictOldestSession(&batch);
      }
      sessions_[cmd.client] = {cmd.sequence, ok, entry.index};
      std::string record = EncodePosition(cmd.sequence, entry.index);
      record.push_back(ok ? 1 : 0);
      batch.Put(SessionKey(cmd.client), record);
    }
  }

  const raft::Entry& last = entries.back();
  batch.Put(kAppliedKey, EncodePosition(last.index, last.term));
  STRATA_RETURN_IF_ERROR(db->Write({}, &batch));
  std::lock_guard lock(mu_);
  applied_index_ = last.index;
  applied_term_ = last.term;
  return Status::OK();
}

Status Store::Get(std::string_view key, std::string* value) const {
  return Database()->Get({}, DataKey(key), value);
}

Status Store::Scan(std::string_view start, std::string_view prefix, size_t limit,
                   std::vector<KeyValue>* out) const {
  out->clear();
  const std::shared_ptr<DB> db = Database();
  auto it = db->NewIterator({});
  for (it->Seek(DataKey(std::max(start, prefix))); it->Valid() && out->size() < limit;
       it->Next()) {
    std::string_view key = it->key();
    if (key.empty() || key[0] != kData) break;
    key.remove_prefix(1);
    if (!key.starts_with(prefix)) break;
    out->push_back({std::string(key), std::string(it->value())});
  }
  return it->status();
}

Status Store::Sync(uint64_t* durable_index) {
  std::shared_ptr<Generation> generation;
  uint64_t index;
  {
    std::lock_guard lock(mu_);
    generation = current_;
    index = applied_index_;
  }
  STRATA_RETURN_IF_ERROR(generation->db->SyncWal());
  *durable_index = index;
  return Status::OK();
}

Status Store::Digest(uint64_t* index, uint32_t* crc, uint64_t* keys) const {
  const std::shared_ptr<DB> db = Database();
  auto it = db->NewIterator({});
  *index = 0;
  *crc = 0;
  *keys = 0;
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    if (it->key() == kAppliedKey) {
      *index = DecodeFixed64(it->value().data());
      continue;
    }
    char sizes[8];
    EncodeFixed32(sizes, static_cast<uint32_t>(it->key().size()));
    EncodeFixed32(sizes + 4, static_cast<uint32_t>(it->value().size()));
    *crc = crc32c::Extend(*crc, sizes, 8);
    *crc = crc32c::Extend(*crc, it->key().data(), it->key().size());
    *crc = crc32c::Extend(*crc, it->value().data(), it->value().size());
    *keys += it->key()[0] == kData;
  }
  return it->status();
}

Status Store::NewReader(std::unique_ptr<Reader>* out) const {
  std::unique_ptr<Reader> reader(new Reader);
  reader->db_ = Database();
  auto snapshot = reader->db_->GetSnapshot();
  ReadOptions at;
  at.snapshot = snapshot.get();
  // The iterator pins its own view of the files, so the snapshot is only needed to read the
  // position and the data at the same instant.
  std::string position;
  STRATA_RETURN_IF_ERROR(reader->db_->Get(at, kAppliedKey, &position));
  if (position.size() != 16) return Status::Corruption("bad applied position");
  reader->index_ = DecodeFixed64(position.data());
  reader->term_ = DecodeFixed64(position.data() + 8);
  reader->it_ = reader->db_->NewIterator(at);
  reader->it_->SeekToFirst();
  *out = std::move(reader);
  return Status::OK();
}

Status Store::Reader::Next(size_t max_bytes, std::string* chunk) {
  chunk->clear();
  for (; it_->Valid() && chunk->size() < max_bytes; it_->Next()) {
    PutLengthPrefixed(chunk, it_->key());
    PutLengthPrefixed(chunk, it_->value());
  }
  return it_->status();
}

Status Store::NewWriter(std::unique_ptr<Writer>* out) {
  std::unique_ptr<Writer> writer(new Writer);
  writer->generation_ = std::make_shared<Generation>();
  {
    std::lock_guard lock(mu_);
    writer->name_ = "kv-" + std::to_string(next_generation_++);
  }
  Generation& g = *writer->generation_;
  g.env = options_.env;
  g.path = dir_ + "/" + writer->name_;
  g.retired = true;  // until installed, dropping the writer cleans up
  STRATA_RETURN_IF_ERROR(DB::Open(options_, g.path, &g.db));
  *out = std::move(writer);
  return Status::OK();
}

Status Store::Writer::Add(std::string_view chunk) {
  WriteBatch batch;
  while (!chunk.empty()) {
    std::string_view key, value;
    if (!GetLengthPrefixed(&chunk, &key) || !GetLengthPrefixed(&chunk, &value)) {
      return Status::Corruption("malformed snapshot chunk");
    }
    batch.Put(key, value);
  }
  return generation_->db->Write({}, &batch);
}

Status Store::Install(std::unique_ptr<Writer> writer) {
  std::shared_ptr<Generation> next = std::move(writer->generation_);
  STRATA_RETURN_IF_ERROR(next->db->SyncWal());
  STRATA_RETURN_IF_ERROR(
      WriteFileAtomic(options_.env, dir_, std::string(kActiveFile), writer->name_));
  next->retired = false;
  STRATA_RETURN_IF_ERROR(LoadState(next->db.get()));
  {
    std::lock_guard lock(mu_);
    current_.swap(next);
  }
  next->retired = true;
  return Status::OK();
}

}  // namespace strata::server
