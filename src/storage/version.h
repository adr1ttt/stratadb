#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "storage/iterator.h"
#include "storage/keys.h"
#include "storage/options.h"
#include "storage/table.h"

namespace strata {

inline constexpr int kNumLevels = 7;

std::string TableFileName(const std::string& dir, uint64_t number);
std::string WalFileName(const std::string& dir, uint64_t number);
std::string ManifestFileName(uint64_t number);

// One table on disk. Versions share these; when a compaction makes a file obsolete it is
// unlinked as soon as the last version (and so the last reader) that mentions it goes away.
struct TableFile {
  uint64_t number = 0;
  uint64_t size = 0;
  uint64_t entries = 0;
  std::string smallest;  // internal keys
  std::string largest;
  std::shared_ptr<const Table> table;

  Env* env = nullptr;
  std::string path;
  std::atomic<bool> obsolete{false};

  ~TableFile() {
    table.reset();
    if (obsolete.load() && env != nullptr) (void)env->Remove(path);
  }
};

using TableFileRef = std::shared_ptr<TableFile>;

// The immutable set of live tables at one point in time. Level 0 files may overlap and are kept
// newest first; in deeper levels files are sorted and cover disjoint user key ranges.
class Version {
 public:
  using Levels = std::array<std::vector<TableFileRef>, kNumLevels>;

  Version() = default;
  explicit Version(Levels levels) : levels_(std::move(levels)) {}

  Status Get(const LookupKey& key, LookupResult* result, std::string* value, int* tables_probed,
             int* tables_filtered) const;
  void AddIterators(std::vector<std::unique_ptr<Iterator>>* out) const;

  const std::vector<TableFileRef>& files(int level) const { return levels_[level]; }
  const Levels& levels() const { return levels_; }
  uint64_t LevelBytes(int level) const;

  // Files whose user key range intersects [smallest, largest].
  std::vector<TableFileRef> Overlapping(int level, std::string_view smallest,
                                        std::string_view largest) const;
  // True when no level below `level` can hold user_key.
  bool IsBottommostFor(int level, std::string_view user_key) const;

 private:
  Levels levels_;
};

// A change to the set of live tables, as recorded in the manifest.
struct VersionEdit {
  std::optional<uint64_t> log_number;  // WALs older than this are fully flushed
  std::optional<uint64_t> next_file;
  std::optional<SequenceNumber> flushed_sequence;  // newest sequence contained in the tables

  std::vector<std::pair<int, TableFileRef>> added;
  std::vector<std::pair<int, uint64_t>> deleted;

  std::string Encode() const;
  // Files in a decoded edit carry metadata only; tables are opened afterwards.
  static Status Decode(std::string_view in, VersionEdit* out);
};

Version::Levels ApplyEdit(const Version::Levels& base, const VersionEdit& edit);

struct Compaction {
  int level = 0;
  int output_level = 0;
  std::vector<TableFileRef> inputs[2];

  uint64_t InputBytes() const;
  // Disjoint files with nothing to merge against can be re-parented without rewriting them.
  bool IsTrivialMove() const;
};

double CompactionScore(const Version& v, const Options& options, int level);
std::optional<Compaction> PickCompaction(const Version& v, const Options& options);

}  // namespace strata
