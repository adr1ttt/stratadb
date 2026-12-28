#include "storage/version.h"

#include <algorithm>
#include <cstdio>
#include <limits>

#include "common/coding.h"

namespace strata {
namespace {

std::string NumberedName(uint64_t number, const char* suffix) {
  char buf[40];
  std::snprintf(buf, sizeof(buf), "%06llu.%s", static_cast<unsigned long long>(number), suffix);
  return buf;
}

// First file whose largest user key is >= user_key.
size_t FindFile(const std::vector<TableFileRef>& files, std::string_view user_key) {
  auto it = std::lower_bound(
      files.begin(), files.end(), user_key,
      [](const TableFileRef& f, std::string_view k) { return UserKey(f->largest) < k; });
  return static_cast<size_t>(it - files.begin());
}

// Walks the files of one sorted level, opening each table's iterator only when reached.
class LevelIterator final : public Iterator {
 public:
  explicit LevelIterator(std::vector<TableFileRef> files) : files_(std::move(files)) {}

  bool Valid() const override { return iter_ != nullptr && iter_->Valid(); }

  void SeekToFirst() override {
    Open(0);
    if (iter_ != nullptr) iter_->SeekToFirst();
    SkipExhausted();
  }

  void Seek(std::string_view target) override {
    Open(FindFile(files_, UserKey(target)));
    if (iter_ != nullptr) iter_->Seek(target);
    SkipExhausted();
  }

  void Next() override {
    iter_->Next();
    SkipExhausted();
  }

  std::string_view key() const override { return iter_->key(); }
  std::string_view value() const override { return iter_->value(); }
  Status status() const override { return iter_ ? iter_->status() : Status::OK(); }

 private:
  void Open(size_t index) {
    index_ = index;
    iter_ = index < files_.size() ? Table::NewIterator(files_[index]->table) : nullptr;
  }

  void SkipExhausted() {
    while (iter_ != nullptr && !iter_->Valid() && iter_->status().ok()) {
      Open(index_ + 1);
      if (iter_ != nullptr) iter_->SeekToFirst();
    }
  }

  std::vector<TableFileRef> files_;
  size_t index_ = 0;
  std::unique_ptr<Iterator> iter_;
};

// Pins a TableFile for as long as an iterator over its table is alive.
class PinnedIterator final : public Iterator {
 public:
  explicit PinnedIterator(TableFileRef file)
      : file_(std::move(file)), iter_(Table::NewIterator(file_->table)) {}
  bool Valid() const override { return iter_->Valid(); }
  void SeekToFirst() override { iter_->SeekToFirst(); }
  void Seek(std::string_view t) override { iter_->Seek(t); }
  void Next() override { iter_->Next(); }
  std::string_view key() const override { return iter_->key(); }
  std::string_view value() const override { return iter_->value(); }
  Status status() const override { return iter_->status(); }

 private:
  TableFileRef file_;
  std::unique_ptr<Iterator> iter_;
};

uint64_t TotalSize(const std::vector<TableFileRef>& files) {
  uint64_t total = 0;
  for (const auto& f : files) total += f->size;
  return total;
}

double MaxBytesForLevel(const Options& options, int level) {
  double bytes = static_cast<double>(options.level1_size);
  for (int i = 1; i < level; i++) bytes *= options.level_size_multiplier;
  return bytes;
}

}  // namespace

std::string TableFileName(const std::string& dir, uint64_t number) {
  return dir + "/" + NumberedName(number, "sst");
}
std::string WalFileName(const std::string& dir, uint64_t number) {
  return dir + "/" + NumberedName(number, "wal");
}
std::string ManifestFileName(uint64_t number) {
  char buf[40];
  std::snprintf(buf, sizeof(buf), "MANIFEST-%06llu", static_cast<unsigned long long>(number));
  return buf;
}

Status Version::Get(const LookupKey& key, LookupResult* result, std::string* value,
                    int* tables_probed, int* tables_filtered) const {
  *result = LookupResult::kMissing;
  const std::string_view user_key = key.user_key();
  auto probe = [&](const TableFile& f) {
    TableReadStats stats;
    Status s = f.table->Get(key, result, value, &stats);
    (*tables_probed)++;
    if (stats.filtered) (*tables_filtered)++;
    return s;
  };
  for (const auto& f : levels_[0]) {
    if (user_key < UserKey(f->smallest) || user_key > UserKey(f->largest)) continue;
    STRATA_RETURN_IF_ERROR(probe(*f));
    if (*result != LookupResult::kMissing) return Status::OK();
  }
  for (int level = 1; level < kNumLevels; level++) {
    const auto& files = levels_[level];
    if (files.empty()) continue;
    const size_t i = FindFile(files, user_key);
    if (i == files.size() || user_key < UserKey(files[i]->smallest)) continue;
    STRATA_RETURN_IF_ERROR(probe(*files[i]));
    if (*result != LookupResult::kMissing) return Status::OK();
  }
  return Status::OK();
}

void Version::AddIterators(std::vector<std::unique_ptr<Iterator>>* out) const {
  for (const auto& f : levels_[0]) out->push_back(std::make_unique<PinnedIterator>(f));
  for (int level = 1; level < kNumLevels; level++) {
    if (!levels_[level].empty()) out->push_back(std::make_unique<LevelIterator>(levels_[level]));
  }
}

uint64_t Version::LevelBytes(int level) const { return TotalSize(levels_[level]); }

std::vector<TableFileRef> Version::Overlapping(int level, std::string_view smallest,
                                               std::string_view largest) const {
  std::vector<TableFileRef> out;
  const auto& files = levels_[level];
  for (size_t i = level == 0 ? 0 : FindFile(files, smallest); i < files.size(); i++) {
    if (UserKey(files[i]->smallest) > largest) {
      if (level > 0) break;
      continue;
    }
    if (UserKey(files[i]->largest) >= smallest) out.push_back(files[i]);
  }
  return out;
}

bool Version::IsBottommostFor(int level, std::string_view user_key) const {
  for (int l = level + 1; l < kNumLevels; l++) {
    const auto& files = levels_[l];
    const size_t i = FindFile(files, user_key);
    if (i < files.size() && UserKey(files[i]->smallest) <= user_key) return false;
  }
  return true;
}

namespace {
enum EditTag : uint64_t { kLogNumber = 1, kNextFile = 2, kFlushedSequence = 3, kAdd = 4, kDrop = 5 };
}

std::string VersionEdit::Encode() const {
  std::string out;
  auto field = [&out](EditTag tag, uint64_t v) {
    PutVarint(&out, tag);
    PutVarint(&out, v);
  };
  if (log_number) field(kLogNumber, *log_number);
  if (next_file) field(kNextFile, *next_file);
  if (flushed_sequence) field(kFlushedSequence, *flushed_sequence);
  for (const auto& [level, number] : deleted) {
    field(kDrop, static_cast<uint64_t>(level));
    PutVarint(&out, number);
  }
  for (const auto& [level, f] : added) {
    field(kAdd, static_cast<uint64_t>(level));
    PutVarint(&out, f->number);
    PutVarint(&out, f->size);
    PutVarint(&out, f->entries);
    PutLengthPrefixed(&out, f->smallest);
    PutLengthPrefixed(&out, f->largest);
  }
  return out;
}

Status VersionEdit::Decode(std::string_view in, VersionEdit* out) {
  const Status bad = Status::Corruption("malformed manifest record");
  while (!in.empty()) {
    uint64_t tag, v;
    if (!GetVarint(&in, &tag) || !GetVarint(&in, &v)) return bad;
    switch (tag) {
      case kLogNumber:
        out->log_number = v;
        break;
      case kNextFile:
        out->next_file = v;
        break;
      case kFlushedSequence:
        out->flushed_sequence = v;
        break;
      case kDrop: {
        uint64_t number;
        if (v >= kNumLevels || !GetVarint(&in, &number)) return bad;
        out->deleted.emplace_back(static_cast<int>(v), number);
        break;
      }
      case kAdd: {
        auto f = std::make_shared<TableFile>();
        std::string_view smallest, largest;
        if (v >= kNumLevels || !GetVarint(&in, &f->number) || !GetVarint(&in, &f->size) ||
            !GetVarint(&in, &f->entries) || !GetLengthPrefixed(&in, &smallest) ||
            !GetLengthPrefixed(&in, &largest) || smallest.size() < 8 || largest.size() < 8) {
          return bad;
        }
        f->smallest = smallest;
        f->largest = largest;
        out->added.emplace_back(static_cast<int>(v), std::move(f));
        break;
      }
      default:
        return bad;
    }
  }
  return Status::OK();
}

Version::Levels ApplyEdit(const Version::Levels& base, const VersionEdit& edit) {
  Version::Levels levels = base;
  for (const auto& [level, number] : edit.deleted) {
    std::erase_if(levels[level], [n = number](const TableFileRef& f) { return f->number == n; });
  }
  bool touched[kNumLevels] = {};
  for (const auto& [level, f] : edit.added) {
    levels[level].push_back(f);
    touched[level] = true;
  }
  for (int level = 0; level < kNumLevels; level++) {
    if (!touched[level]) continue;
    std::sort(levels[level].begin(), levels[level].end(),
              [level](const TableFileRef& a, const TableFileRef& b) {
                return level == 0 ? a->number > b->number
                                  : CompareInternal(a->smallest, b->smallest) < 0;
              });
  }
  return levels;
}

uint64_t Compaction::InputBytes() const { return TotalSize(inputs[0]) + TotalSize(inputs[1]); }

bool Compaction::IsTrivialMove() const {
  if (!inputs[1].empty()) return false;
  std::vector<TableFileRef> files = inputs[0];
  std::sort(files.begin(), files.end(), [](const TableFileRef& a, const TableFileRef& b) {
    return CompareInternal(a->smallest, b->smallest) < 0;
  });
  for (size_t i = 1; i < files.size(); i++) {
    if (UserKey(files[i]->smallest) <= UserKey(files[i - 1]->largest)) return false;
  }
  return true;
}

double CompactionScore(const Version& v, const Options& options, int level) {
  if (level == 0) {
    return static_cast<double>(v.files(0).size()) / options.l0_compaction_trigger;
  }
  return static_cast<double>(v.LevelBytes(level)) / MaxBytesForLevel(options, level);
}

std::optional<Compaction> PickCompaction(const Version& v, const Options& options) {
  int level = -1;
  double best = 1.0;
  for (int l = 0; l < kNumLevels - 1; l++) {
    const double score = CompactionScore(v, options, l);
    if (score >= best && (level < 0 || score > best)) {
      best = score;
      level = l;
    }
  }
  if (level < 0) return std::nullopt;

  Compaction c;
  c.level = level;
  c.output_level = level + 1;
  if (level == 0) {
    c.inputs[0] = v.files(0);
  } else {
    // Move the file that drags in the least data from the next level, relative to its own size.
    double cheapest = std::numeric_limits<double>::max();
    for (const auto& f : v.files(level)) {
      const uint64_t overlap =
          TotalSize(v.Overlapping(level + 1, UserKey(f->smallest), UserKey(f->largest)));
      const double ratio = static_cast<double>(overlap) / static_cast<double>(f->size);
      if (ratio < cheapest) {
        cheapest = ratio;
        c.inputs[0] = {f};
      }
    }
  }
  std::string_view smallest = UserKey(c.inputs[0][0]->smallest);
  std::string_view largest = UserKey(c.inputs[0][0]->largest);
  for (const auto& f : c.inputs[0]) {
    smallest = std::min(smallest, UserKey(f->smallest));
    largest = std::max(largest, UserKey(f->largest));
  }
  c.inputs[1] = v.Overlapping(c.output_level, smallest, largest);
  return c;
}

}  // namespace strata
