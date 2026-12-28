#include "storage/db.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <charconv>

#include "storage/log.h"

namespace strata {
namespace {

constexpr size_t kMaxGroupBytes = 1 << 20;
constexpr auto kRelaxed = std::memory_order_relaxed;

uint64_t NowMicros() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::microseconds>(
                                   std::chrono::steady_clock::now().time_since_epoch())
                                   .count());
}

std::string ParentDir(const std::string& dir) {
  const size_t slash = dir.find_last_of('/');
  if (slash == std::string::npos) return ".";
  return slash == 0 ? "/" : dir.substr(0, slash);
}

bool ParseNumber(std::string_view s, uint64_t* out) {
  auto [end, err] = std::from_chars(s.data(), s.data() + s.size(), *out);
  return err == std::errc() && end == s.data() + s.size();
}

enum class FileKind { kTable, kWal, kManifest, kTemp, kOther };

FileKind Classify(std::string_view name, uint64_t* number) {
  *number = 0;
  if (name.ends_with(".tmp")) return FileKind::kTemp;
  if (name.starts_with("MANIFEST-") && ParseNumber(name.substr(9), number)) {
    return FileKind::kManifest;
  }
  if (name.size() > 4 && ParseNumber(name.substr(0, name.size() - 4), number)) {
    if (name.ends_with(".sst")) return FileKind::kTable;
    if (name.ends_with(".wal")) return FileKind::kWal;
  }
  return FileKind::kOther;
}

// Collapses the internal key stream into the user's view: one entry per live key.
class UserIterator final : public Iterator {
 public:
  UserIterator(std::unique_ptr<Iterator> inner, SequenceNumber seq, std::shared_ptr<const void> pin)
      : pin_(std::move(pin)), inner_(std::move(inner)), sequence_(seq) {}

  bool Valid() const override { return valid_; }
  void SeekToFirst() override {
    inner_->SeekToFirst();
    FindNextLive(false);
  }
  void Seek(std::string_view target) override {
    inner_->Seek(LookupKey(target, sequence_).internal_key());
    FindNextLive(false);
  }
  void Next() override { FindNextLive(true); }
  std::string_view key() const override { return key_; }
  std::string_view value() const override { return inner_->value(); }
  Status status() const override { return inner_->status(); }

 private:
  // When skip is set, versions of key_ are passed over: a newer one was already returned or
  // was a tombstone.
  void FindNextLive(bool skip) {
    valid_ = false;
    for (; inner_->Valid(); inner_->Next()) {
      const std::string_view ikey = inner_->key();
      const uint64_t tag = Tag(ikey);
      if (TagSequence(tag) > sequence_) continue;
      if (skip && UserKey(ikey) == key_) continue;
      key_.assign(UserKey(ikey));
      if (TagType(tag) == ValueType::kDelete) {
        skip = true;
        continue;
      }
      valid_ = true;
      return;
    }
  }

  std::shared_ptr<const void> pin_;
  std::unique_ptr<Iterator> inner_;
  const SequenceNumber sequence_;
  std::string key_;
  bool valid_ = false;
};

}  // namespace

struct DB::Writer {
  WriteBatch* batch = nullptr;  // null for a pure sync or rotate request
  bool sync = false;
  bool rotate = false;
  bool done = false;
  Status status;
  std::condition_variable cv;
};

DB::DB(const Options& options, std::string dir)
    : options_(options),
      env_(options.env != nullptr ? options.env : Env::Default()),
      dir_(std::move(dir)),
      cache_(options.block_cache_size),
      mem_(NewMemTable()),
      version_(std::make_shared<Version>()) {}

// The size limit is checked against whole arena blocks, so they have to be small next to it.
std::shared_ptr<MemTable> DB::NewMemTable() const {
  return std::make_shared<MemTable>(
      std::clamp<size_t>(options_.memtable_size / 32, 1 << 10, 256 << 10));
}

DB::~DB() {
  {
    std::lock_guard lock(mu_);
    shutdown_ = true;
    stopping_ = true;
    work_cv_.notify_all();
    state_cv_.notify_all();
  }
  if (flush_thread_.joinable()) flush_thread_.join();
  if (compaction_thread_.joinable()) compaction_thread_.join();
  if (wal_.file != nullptr && background_error_.ok()) {
    for (auto& w : unsynced_wals_) (void)w.file->Sync();
    (void)wal_.file->Sync();
  }
}

Status DB::Open(const Options& options, const std::string& dir, std::unique_ptr<DB>* out) {
  std::unique_ptr<DB> db(new DB(options, dir));
  STRATA_RETURN_IF_ERROR(db->Recover());
  db->flush_thread_ = std::thread(&DB::FlushLoop, db.get());
  db->compaction_thread_ = std::thread(&DB::CompactionLoop, db.get());
  *out = std::move(db);
  return Status::OK();
}

// ---------------------------------------------------------------------------------------------
// Recovery

Status DB::Recover() {
  const uint64_t start = NowMicros();
  if (!env_->FileExists(dir_)) {
    STRATA_RETURN_IF_ERROR(env_->CreateDir(dir_));
    STRATA_RETURN_IF_ERROR(env_->SyncDir(ParentDir(dir_)));
  }
  STRATA_RETURN_IF_ERROR(env_->Lock(dir_ + "/LOCK", &lock_file_));

  uint64_t log_number = 0;
  std::set<uint64_t> numbers;
  STRATA_RETURN_IF_ERROR(LoadManifest(&log_number, &numbers));
  // Files written just before a crash may not be in the manifest; never reuse their numbers.
  if (!numbers.empty()) next_file_ = std::max(next_file_.load(), *numbers.rbegin() + 1);

  VersionEdit edit;
  STRATA_RETURN_IF_ERROR(ReplayWals(log_number, &edit));
  if (!edit.added.empty()) STRATA_RETURN_IF_ERROR(env_->SyncDir(dir_));
  version_ = std::make_shared<Version>(ApplyEdit(version_->levels(), edit));

  std::unique_ptr<WritableFile> file;
  const uint64_t wal_number = NewFileNumber();
  STRATA_RETURN_IF_ERROR(env_->NewWritableFile(WalFileName(dir_, wal_number), &file));
  STRATA_RETURN_IF_ERROR(env_->SyncDir(dir_));
  wal_ = {wal_number, std::move(file)};
  live_wals_ = {wal_number};

  VersionEdit snapshot;
  snapshot.log_number = wal_number;
  snapshot.flushed_sequence = visible_sequence_.load();
  for (int level = 0; level < kNumLevels; level++) {
    for (const auto& f : version_->files(level)) snapshot.added.emplace_back(level, f);
  }
  STRATA_RETURN_IF_ERROR(StartNewManifest(snapshot));
  RemoveOrphans();
  InstallView();
  recovery_micros_ = NowMicros() - start;
  return Status::OK();
}

Status DB::LoadManifest(uint64_t* log_number, std::set<uint64_t>* numbers_seen) {
  std::vector<std::string> names;
  STRATA_RETURN_IF_ERROR(env_->List(dir_, &names));
  bool has_tables = false;
  for (const auto& name : names) {
    uint64_t number;
    const FileKind kind = Classify(name, &number);
    has_tables |= kind == FileKind::kTable;
    if (number != 0) numbers_seen->insert(number);
  }

  std::string current;
  Status s = env_->ReadFile(dir_ + "/CURRENT", &current);
  if (s.IsNotFound()) {
    // Tables without a CURRENT file mean something outside the engine removed it. Treating the
    // directory as empty would delete the user's data as orphans.
    if (has_tables) return Status::Corruption("CURRENT is missing but table files exist");
    return Status::OK();
  }
  STRATA_RETURN_IF_ERROR(s);

  std::string contents;
  STRATA_RETURN_IF_ERROR(env_->ReadFile(dir_ + "/" + current, &contents));
  LogReader reader(std::move(contents));
  Version::Levels levels;
  std::string_view record;
  int records = 0;
  while (reader.Next(&record)) {
    VersionEdit edit;
    STRATA_RETURN_IF_ERROR(VersionEdit::Decode(record, &edit));
    levels = ApplyEdit(levels, edit);
    if (edit.log_number) *log_number = *edit.log_number;
    if (edit.next_file) next_file_ = *edit.next_file;
    if (edit.flushed_sequence) visible_sequence_ = *edit.flushed_sequence;
    records++;
  }
  if (records == 0) return Status::Corruption("manifest holds no valid records");
  for (auto& level : levels) {
    for (auto& f : level) STRATA_RETURN_IF_ERROR(OpenTable(f.get()));
  }
  version_ = std::make_shared<Version>(std::move(levels));
  return Status::OK();
}

Status DB::ReplayWals(uint64_t log_number, VersionEdit* edit) {
  std::vector<std::string> names;
  STRATA_RETURN_IF_ERROR(env_->List(dir_, &names));
  std::vector<uint64_t> wals;
  for (const auto& name : names) {
    uint64_t number;
    if (Classify(name, &number) == FileKind::kWal && number >= log_number) wals.push_back(number);
  }
  std::sort(wals.begin(), wals.end());

  auto mem = NewMemTable();
  auto flush = [&]() -> Status {
    if (mem->empty()) return Status::OK();
    auto it = MemTable::NewIterator(mem);
    TableFileRef file;
    STRATA_RETURN_IF_ERROR(BuildTable(it.get(), &file));
    edit->added.emplace_back(0, std::move(file));
    mem = NewMemTable();
    return Status::OK();
  };

  // The recovered state must be a prefix of the write history. Sequence numbers are contiguous,
  // so a gap means an earlier log lost its tail and everything after it has to be dropped too.
  SequenceNumber last = visible_sequence_;
  bool gap = false;
  for (size_t i = 0; i < wals.size() && !gap; i++) {
    std::string contents;
    STRATA_RETURN_IF_ERROR(env_->ReadFile(WalFileName(dir_, wals[i]), &contents));
    LogReader reader(std::move(contents));
    std::string_view record;
    while (reader.Next(&record)) {
      WriteBatch batch;
      STRATA_RETURN_IF_ERROR(WriteBatch::FromRep(record, &batch));
      if (batch.sequence() != last + 1) {
        gap = true;
        break;
      }
      STRATA_RETURN_IF_ERROR(batch.InsertInto(mem.get()));
      last += batch.count();
      recovered_records_ += batch.count();
      if (mem->MemoryUsage() >= options_.memtable_size) STRATA_RETURN_IF_ERROR(flush());
    }
  }
  STRATA_RETURN_IF_ERROR(flush());
  visible_sequence_ = last;
  return Status::OK();
}

Status DB::StartNewManifest(const VersionEdit& snapshot) {
  manifest_number_ = NewFileNumber();
  const std::string name = ManifestFileName(manifest_number_);
  STRATA_RETURN_IF_ERROR(env_->NewWritableFile(dir_ + "/" + name, &manifest_));
  VersionEdit edit = snapshot;
  edit.next_file = next_file_.load();
  std::string record;
  AppendLogRecord(&record, edit.Encode());
  STRATA_RETURN_IF_ERROR(manifest_->Append(record));
  STRATA_RETURN_IF_ERROR(manifest_->Sync());
  STRATA_RETURN_IF_ERROR(env_->SyncDir(dir_));
  return WriteFileAtomic(env_, dir_, "CURRENT", name);
}

void DB::RemoveOrphans() {
  std::set<uint64_t> live;
  for (const auto& level : version_->levels()) {
    for (const auto& f : level) live.insert(f->number);
  }
  std::vector<std::string> names;
  if (!env_->List(dir_, &names).ok()) return;
  for (const auto& name : names) {
    uint64_t number;
    bool keep = true;
    switch (Classify(name, &number)) {
      case FileKind::kTable: keep = live.contains(number); break;
      case FileKind::kWal: keep = number == wal_.number; break;
      case FileKind::kManifest: keep = number == manifest_number_; break;
      case FileKind::kTemp: keep = false; break;
      case FileKind::kOther: break;
    }
    if (!keep) (void)env_->Remove(dir_ + "/" + name);
  }
}

// ---------------------------------------------------------------------------------------------
// Writes

Status DB::Put(const WriteOptions& options, std::string_view key, std::string_view value) {
  WriteBatch batch;
  batch.Put(key, value);
  return Write(options, &batch);
}

Status DB::Delete(const WriteOptions& options, std::string_view key) {
  WriteBatch batch;
  batch.Delete(key);
  return Write(options, &batch);
}

Status DB::Write(const WriteOptions& options, WriteBatch* batch) {
  if (batch->empty()) return options.sync ? SyncWal() : Status::OK();
  Writer w;
  w.batch = batch;
  w.sync = options.sync;
  return Enqueue(&w);
}

Status DB::SyncWal() {
  Writer w;
  w.sync = true;
  return Enqueue(&w);
}

// Writers queue up; the one at the front commits a group on behalf of everyone behind it, so
// concurrent sync writes share a single fdatasync.
Status DB::Enqueue(Writer* w) {
  std::unique_lock lock(mu_);
  writers_.push_back(w);
  w->cv.wait(lock, [&] { return w->done || w == writers_.front(); });
  if (w->done) return w->status;

  Status s = MakeRoom(lock, w->rotate);
  Writer* last = w;
  if (s.ok() && !w->rotate) {
    const WriteBatch* group = w->batch;
    size_t bytes = w->batch != nullptr ? w->batch->size_bytes() : 0;
    for (size_t i = 1; i < writers_.size(); i++) {
      Writer* next = writers_[i];
      if (next->rotate || (next->sync && !w->sync)) break;
      if (next->batch != nullptr) {
        bytes += next->batch->size_bytes();
        if (bytes > kMaxGroupBytes) break;
        if (group != &group_) {
          group_.Clear();
          if (group != nullptr) group_.Append(*group);
          group = &group_;
        }
        group_.Append(*next->batch);
      }
      last = next;
    }

    const SequenceNumber first = visible_sequence_.load(kRelaxed) + 1;
    const uint32_t count = group != nullptr ? group->count() : 0;
    if (group != nullptr) const_cast<WriteBatch*>(group)->set_sequence(first);
    std::vector<WalFile> older;
    if (w->sync) older = unsynced_wals_;

    lock.unlock();
    s = CommitGroup(group != nullptr ? group->rep() : std::string_view(), w->sync, older);
    if (s.ok() && group != nullptr) {
      s = group->InsertInto(mem_.get());
      counters_.user_bytes.fetch_add(group->size_bytes(), kRelaxed);
    }
    lock.lock();

    if (s.ok()) {
      visible_sequence_.store(first + count - 1, std::memory_order_release);
      for (const WalFile& synced : older) {
        std::erase_if(unsynced_wals_, [&](const WalFile& f) { return f.number == synced.number; });
      }
    } else {
      // After a failed write or fsync the state of the log on disk is unknown. Accepting more
      // writes could acknowledge data that recovery will never see, so the DB goes read-only.
      SetBackgroundError(s);
    }
  }

  while (true) {
    Writer* ready = writers_.front();
    writers_.pop_front();
    if (ready != w) {
      ready->status = s;
      ready->done = true;
      ready->cv.notify_one();
    }
    if (ready == last) break;
  }
  if (!writers_.empty()) writers_.front()->cv.notify_one();
  return s;
}

// Runs without mu_: being at the front of the queue already gives exclusive use of the WAL.
Status DB::CommitGroup(std::string_view record, bool sync, const std::vector<WalFile>& older) {
  if (!record.empty()) {
    wal_buffer_.clear();
    AppendLogRecord(&wal_buffer_, record);
    STRATA_RETURN_IF_ERROR(wal_.file->Append(wal_buffer_));
    STRATA_RETURN_IF_ERROR(wal_.file->Flush());
    counters_.wal_bytes.fetch_add(wal_buffer_.size(), kRelaxed);
  }
  if (sync) {
    for (const WalFile& f : older) STRATA_RETURN_IF_ERROR(f.file->Sync());
    STRATA_RETURN_IF_ERROR(wal_.file->Sync());
    counters_.wal_syncs.fetch_add(1, kRelaxed);
  }
  return Status::OK();
}

Status DB::MakeRoom(std::unique_lock<std::mutex>& lock, bool force_rotate) {
  bool may_delay = !force_rotate;
  while (true) {
    if (!background_error_.ok()) return background_error_;
    if (shutdown_) return Status::Unavailable("database is closing");
    const auto l0_files = static_cast<int>(version_->files(0).size());
    if (may_delay && l0_files >= options_.l0_slowdown_trigger) {
      // Spread the pain: one short pause per write group instead of a long stop later.
      may_delay = false;
      lock.unlock();
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      counters_.stall_micros.fetch_add(1000, kRelaxed);
      lock.lock();
    } else if (mem_->empty() ||
               (!force_rotate && mem_->MemoryUsage() < options_.memtable_size)) {
      return Status::OK();
    } else if (static_cast<int>(imms_.size()) >= options_.max_immutable_memtables ||
               l0_files >= options_.l0_stop_trigger) {
      const uint64_t start = NowMicros();
      state_cv_.wait(lock);
      counters_.stall_micros.fetch_add(NowMicros() - start, kRelaxed);
    } else {
      STRATA_RETURN_IF_ERROR(RotateMemtable());
      force_rotate = false;
      return Status::OK();
    }
  }
}

Status DB::RotateMemtable() {
  const uint64_t number = NewFileNumber();
  std::unique_ptr<WritableFile> file;
  Status s = env_->NewWritableFile(WalFileName(dir_, number), &file);
  // The directory entry must be durable before any write in the new log is acknowledged.
  if (s.ok()) s = env_->SyncDir(dir_);
  if (!s.ok()) {
    SetBackgroundError(s);
    return s;
  }
  unsynced_wals_.push_back(std::move(wal_));
  wal_ = {number, std::move(file)};
  live_wals_.insert(number);
  imms_.push_back({std::move(mem_), number});
  mem_ = NewMemTable();
  InstallView();
  work_cv_.notify_all();
  return Status::OK();
}

Status DB::Flush() {
  Writer w;
  w.rotate = true;
  STRATA_RETURN_IF_ERROR(Enqueue(&w));
  std::unique_lock lock(mu_);
  state_cv_.wait(lock, [&] { return imms_.empty() || !background_error_.ok() || shutdown_; });
  return background_error_;
}

Status DB::WaitForCompactions() {
  std::unique_lock lock(mu_);
  state_cv_.wait(lock, [&] {
    return !background_error_.ok() || shutdown_ ||
           (imms_.empty() && compaction_idle_ && !PickCompaction(*version_, options_));
  });
  return background_error_;
}

// ---------------------------------------------------------------------------------------------
// Reads

std::shared_ptr<const DB::ReadView> DB::CurrentView() const {
  std::lock_guard lock(view_mu_);
  return view_;
}

void DB::InstallView() {
  auto view = std::make_shared<ReadView>();
  view->mem = mem_;
  for (auto it = imms_.rbegin(); it != imms_.rend(); ++it) view->imms.push_back(it->mem);
  view->version = version_;
  std::shared_ptr<const ReadView> old = std::move(view);
  {
    std::lock_guard lock(view_mu_);
    view_.swap(old);
  }
}

Status DB::Get(const ReadOptions& options, std::string_view key, std::string* value) {
  // Order matters: loading the sequence before the view could miss a version that a compaction
  // dropped in between.
  const auto view = CurrentView();
  const SequenceNumber seq = options.snapshot != nullptr
                                 ? options.snapshot->sequence()
                                 : visible_sequence_.load(std::memory_order_acquire);
  const LookupKey lookup(key, seq);
  LookupResult result = view->mem->Get(lookup, value);
  for (size_t i = 0; result == LookupResult::kMissing && i < view->imms.size(); i++) {
    result = view->imms[i]->Get(lookup, value);
  }
  if (result == LookupResult::kMissing) {
    int probed = 0, filtered = 0;
    Status s = view->version->Get(lookup, &result, value, &probed, &filtered);
    counters_.tables_probed.fetch_add(probed, kRelaxed);
    counters_.tables_filtered.fetch_add(filtered, kRelaxed);
    STRATA_RETURN_IF_ERROR(s);
  }
  return result == LookupResult::kFound ? Status::OK() : Status::NotFound();
}

std::unique_ptr<Iterator> DB::NewIterator(const ReadOptions& options) {
  auto view = CurrentView();
  const SequenceNumber seq = options.snapshot != nullptr
                                 ? options.snapshot->sequence()
                                 : visible_sequence_.load(std::memory_order_acquire);
  std::vector<std::unique_ptr<Iterator>> children;
  children.push_back(MemTable::NewIterator(view->mem));
  for (const auto& imm : view->imms) children.push_back(MemTable::NewIterator(imm));
  view->version->AddIterators(&children);
  return std::make_unique<UserIterator>(NewMergingIterator(std::move(children)), seq,
                                        std::move(view));
}

std::shared_ptr<const Snapshot> DB::GetSnapshot() {
  std::lock_guard lock(mu_);
  const SequenceNumber seq = visible_sequence_.load(std::memory_order_acquire);
  snapshots_.insert(seq);
  return {new Snapshot(seq), [this](const Snapshot* s) {
            std::lock_guard inner(mu_);
            snapshots_.erase(snapshots_.find(s->sequence()));
            delete s;
          }};
}

DBStats DB::GetStats() const {
  DBStats out;
  {
    std::lock_guard lock(mu_);
    for (int l = 0; l < kNumLevels; l++) {
      out.levels[l] = {static_cast<int>(version_->files(l).size()), version_->LevelBytes(l)};
    }
    out.memtable_bytes = mem_->MemoryUsage();
    out.immutable_memtables = imms_.size();
  }
  out.user_bytes = counters_.user_bytes;
  out.wal_bytes = counters_.wal_bytes;
  out.flush_bytes = counters_.flush_bytes;
  out.compaction_read_bytes = counters_.compaction_read_bytes;
  out.compaction_write_bytes = counters_.compaction_write_bytes;
  out.flushes = counters_.flushes;
  out.compactions = counters_.compactions;
  out.wal_syncs = counters_.wal_syncs;
  out.stall_micros = counters_.stall_micros;
  out.tables_probed = counters_.tables_probed;
  out.tables_filtered = counters_.tables_filtered;
  out.cache_hits = cache_.hits();
  out.cache_misses = cache_.misses();
  out.cache_bytes = cache_.usage();
  out.recovered_records = recovered_records_;
  out.recovery_micros = recovery_micros_;
  out.last_sequence = visible_sequence_;
  return out;
}

// ---------------------------------------------------------------------------------------------
// Background work

void DB::SetBackgroundError(const Status& s) {
  if (background_error_.ok()) background_error_ = s;
  work_cv_.notify_all();
  state_cv_.notify_all();
}

Status DB::OpenTable(TableFile* file) {
  file->env = env_;
  file->path = TableFileName(dir_, file->number);
  return Table::Open(env_, file->path, file->number, file->size, &cache_, &file->table);
}

Status DB::FinishTable(TableFileRef file, WritableFile* writable, TableBuilder* builder) {
  STRATA_RETURN_IF_ERROR(builder->Finish());
  STRATA_RETURN_IF_ERROR(writable->Sync());
  STRATA_RETURN_IF_ERROR(writable->Close());
  file->size = builder->file_size();
  file->entries = builder->entries();
  return OpenTable(file.get());
}

Status DB::BuildTable(Iterator* iter, TableFileRef* out) {
  auto file = std::make_shared<TableFile>();
  file->number = NewFileNumber();
  std::unique_ptr<WritableFile> writable;
  STRATA_RETURN_IF_ERROR(env_->NewWritableFile(TableFileName(dir_, file->number), &writable));
  TableBuilder builder(writable.get(), options_.block_size, options_.bloom_bits_per_key);
  for (iter->SeekToFirst(); iter->Valid(); iter->Next()) {
    if (file->smallest.empty()) file->smallest = iter->key();
    file->largest = iter->key();
    STRATA_RETURN_IF_ERROR(builder.Add(iter->key(), iter->value()));
  }
  STRATA_RETURN_IF_ERROR(iter->status());
  STRATA_RETURN_IF_ERROR(FinishTable(file, writable.get(), &builder));
  *out = std::move(file);
  return Status::OK();
}

Status DB::LogAndApply(VersionEdit* edit, const std::function<void()>& on_install) {
  std::lock_guard manifest_lock(manifest_mu_);
  edit->next_file = next_file_.load();
  std::shared_ptr<const Version> base;
  {
    std::lock_guard lock(mu_);
    base = version_;
  }
  auto next = std::make_shared<const Version>(ApplyEdit(base->levels(), *edit));
  std::string record;
  AppendLogRecord(&record, edit->Encode());
  if (!edit->added.empty()) STRATA_RETURN_IF_ERROR(env_->SyncDir(dir_));
  STRATA_RETURN_IF_ERROR(manifest_->Append(record));
  STRATA_RETURN_IF_ERROR(manifest_->Sync());

  std::lock_guard lock(mu_);
  version_ = std::move(next);
  on_install();
  InstallView();
  work_cv_.notify_all();
  state_cv_.notify_all();
  return Status::OK();
}

void DB::FlushLoop() {
  std::unique_lock lock(mu_);
  while (true) {
    work_cv_.wait(lock, [&] { return shutdown_ || !background_error_.ok() || !imms_.empty(); });
    if (shutdown_ || !background_error_.ok()) return;
    const Immutable imm = imms_.front();
    lock.unlock();

    VersionEdit edit;
    TableFileRef file;
    auto it = MemTable::NewIterator(imm.mem);
    Status s = BuildTable(it.get(), &file);
    std::vector<uint64_t> dead_wals;
    if (s.ok()) {
      counters_.flush_bytes.fetch_add(file->size, kRelaxed);
      counters_.flushes.fetch_add(1, kRelaxed);
      edit.added.emplace_back(0, file);
      edit.log_number = imm.next_wal;
      edit.flushed_sequence = imm.mem->last_sequence();
      s = LogAndApply(&edit, [&] {
        imms_.pop_front();
        std::erase_if(unsynced_wals_,
                      [&](const WalFile& f) { return f.number < imm.next_wal; });
        while (*live_wals_.begin() < imm.next_wal) {
          dead_wals.push_back(*live_wals_.begin());
          live_wals_.erase(live_wals_.begin());
        }
      });
    }
    for (uint64_t number : dead_wals) (void)env_->Remove(WalFileName(dir_, number));

    lock.lock();
    if (!s.ok()) SetBackgroundError(s);
  }
}

void DB::CompactionLoop() {
  std::unique_lock lock(mu_);
  while (!shutdown_ && background_error_.ok()) {
    auto compaction = PickCompaction(*version_, options_);
    if (!compaction) {
      compaction_idle_ = true;
      state_cv_.notify_all();
      work_cv_.wait(lock);
      continue;
    }
    compaction_idle_ = false;
    const SequenceNumber oldest =
        snapshots_.empty() ? visible_sequence_.load() : *snapshots_.begin();
    lock.unlock();
    Status s = RunCompaction(*compaction, oldest);
    compaction.reset();
    lock.lock();
    if (!s.ok() && !shutdown_) SetBackgroundError(s);
  }
  compaction_idle_ = true;
}

Status DB::RunCompaction(const Compaction& c, SequenceNumber oldest_snapshot) {
  VersionEdit edit;
  for (int side = 0; side < 2; side++) {
    for (const auto& f : c.inputs[side]) edit.deleted.emplace_back(c.level + side, f->number);
  }
  if (c.IsTrivialMove()) {
    for (const auto& f : c.inputs[0]) edit.added.emplace_back(c.output_level, f);
    return LogAndApply(&edit, [] {});
  }

  std::shared_ptr<const Version> version;
  {
    std::lock_guard lock(mu_);
    version = version_;
  }
  std::vector<std::unique_ptr<Iterator>> children;
  for (const auto& side : c.inputs) {
    for (const auto& f : side) children.push_back(Table::NewIterator(f->table, true));
  }
  auto it = NewMergingIterator(std::move(children));

  std::vector<TableFileRef> outputs;
  std::unique_ptr<WritableFile> writable;
  std::unique_ptr<TableBuilder> builder;
  uint64_t written = 0;

  auto finish_output = [&]() -> Status {
    if (builder == nullptr) return Status::OK();
    STRATA_RETURN_IF_ERROR(FinishTable(outputs.back(), writable.get(), builder.get()));
    written += outputs.back()->size;
    builder.reset();
    writable.reset();
    return Status::OK();
  };

  auto merge = [&]() -> Status {
    std::string current_key;
    bool has_key = false;
    // Sequence of the next newer version of current_key, or "infinity" for the newest.
    SequenceNumber newer = kMaxSequence;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      const std::string_view ikey = it->key();
      const std::string_view user_key = UserKey(ikey);
      const uint64_t tag = Tag(ikey);
      const bool new_key = !has_key || user_key != current_key;
      if (new_key) {
        current_key.assign(user_key);
        has_key = true;
        newer = kMaxSequence;
        if (stopping_.load(kRelaxed)) return Status::Unavailable("database is closing");
      }
      // A version is garbage once every snapshot can see a newer one. A tombstone is garbage once
      // every snapshot can see it and nothing older is left underneath for it to hide.
      const bool shadowed = newer <= oldest_snapshot;
      const bool dead_tombstone = TagType(tag) == ValueType::kDelete &&
                                  TagSequence(tag) <= oldest_snapshot &&
                                  version->IsBottommostFor(c.output_level, user_key);
      newer = TagSequence(tag);
      if (shadowed || dead_tombstone) continue;

      // Only cut between user keys, so that files in a level never share one.
      if (builder != nullptr && new_key && builder->EstimatedSize() >= options_.target_file_size) {
        STRATA_RETURN_IF_ERROR(finish_output());
      }
      if (builder == nullptr) {
        auto file = std::make_shared<TableFile>();
        file->number = NewFileNumber();
        file->smallest = ikey;
        file->env = env_;
        file->path = TableFileName(dir_, file->number);
        outputs.push_back(file);
        STRATA_RETURN_IF_ERROR(env_->NewWritableFile(file->path, &writable));
        builder = std::make_unique<TableBuilder>(writable.get(), options_.block_size,
                                                 options_.bloom_bits_per_key);
      }
      outputs.back()->largest.assign(ikey);
      STRATA_RETURN_IF_ERROR(builder->Add(ikey, it->value()));
    }
    STRATA_RETURN_IF_ERROR(it->status());
    return finish_output();
  };

  Status s = merge();
  if (!s.ok()) {
    for (const auto& f : outputs) f->obsolete = true;
    return s;
  }
  counters_.compactions.fetch_add(1, kRelaxed);
  counters_.compaction_read_bytes.fetch_add(c.InputBytes(), kRelaxed);
  counters_.compaction_write_bytes.fetch_add(written, kRelaxed);
  for (const auto& f : outputs) edit.added.emplace_back(c.output_level, f);
  return LogAndApply(&edit, [&] {
    for (const auto& side : c.inputs) {
      for (const auto& f : side) f->obsolete = true;
    }
  });
}

}  // namespace strata
