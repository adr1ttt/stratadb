#pragma once

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "storage/cache.h"
#include "storage/iterator.h"
#include "storage/memtable.h"
#include "storage/options.h"
#include "storage/version.h"
#include "storage/write_batch.h"

namespace strata {

// A fixed point in the write history. Reads through it ignore every later write.
class Snapshot {
 public:
  SequenceNumber sequence() const { return sequence_; }

 private:
  friend class DB;
  explicit Snapshot(SequenceNumber s) : sequence_(s) {}
  SequenceNumber sequence_;
};

struct LevelStats {
  int files = 0;
  uint64_t bytes = 0;
};

struct DBStats {
  std::array<LevelStats, kNumLevels> levels;
  uint64_t memtable_bytes = 0;
  uint64_t immutable_memtables = 0;
  uint64_t user_bytes = 0;     // keys and values handed to Write
  uint64_t wal_bytes = 0;
  uint64_t flush_bytes = 0;
  uint64_t compaction_read_bytes = 0;
  uint64_t compaction_write_bytes = 0;
  uint64_t flushes = 0;
  uint64_t compactions = 0;
  uint64_t wal_syncs = 0;
  uint64_t stall_micros = 0;
  uint64_t tables_probed = 0;
  uint64_t tables_filtered = 0;  // probes answered by the Bloom filter alone
  uint64_t cache_hits = 0;
  uint64_t cache_misses = 0;
  uint64_t cache_bytes = 0;
  uint64_t recovered_records = 0;
  uint64_t recovery_micros = 0;
  SequenceNumber last_sequence = 0;
};

// An ordered key-value store. Safe for concurrent use by any number of threads.
class DB {
 public:
  static Status Open(const Options& options, const std::string& dir, std::unique_ptr<DB>* out);
  ~DB();
  DB(const DB&) = delete;
  DB& operator=(const DB&) = delete;

  Status Put(const WriteOptions& options, std::string_view key, std::string_view value);
  Status Delete(const WriteOptions& options, std::string_view key);
  Status Write(const WriteOptions& options, WriteBatch* batch);
  Status Get(const ReadOptions& options, std::string_view key, std::string* value);

  // Iterates user keys in order, as of the moment of the call (or the given snapshot).
  std::unique_ptr<Iterator> NewIterator(const ReadOptions& options);

  // The snapshot is released when the last reference goes away, which must be before the DB is.
  std::shared_ptr<const Snapshot> GetSnapshot();

  Status SyncWal();           // makes every completed write durable
  Status Flush();             // writes the memtable out as a table and waits for it
  Status WaitForCompactions();
  DBStats GetStats() const;

 private:
  struct Writer;

  // Everything a read needs, captured in one reference so that flushes and compactions can swap
  // the current state without blocking readers.
  struct ReadView {
    std::shared_ptr<const MemTable> mem;
    std::vector<std::shared_ptr<const MemTable>> imms;  // newest first
    std::shared_ptr<const Version> version;
  };

  struct Immutable {
    std::shared_ptr<MemTable> mem;
    uint64_t next_wal;  // first WAL that holds none of this memtable's writes
  };

  struct WalFile {
    uint64_t number;
    std::shared_ptr<WritableFile> file;
  };

  DB(const Options& options, std::string dir);

  std::shared_ptr<MemTable> NewMemTable() const;

  Status Recover();
  Status LoadManifest(uint64_t* log_number, std::set<uint64_t>* numbers_seen);
  Status ReplayWals(uint64_t log_number, VersionEdit* edit);
  Status StartNewManifest(const VersionEdit& snapshot);
  void RemoveOrphans();

  Status Enqueue(Writer* w);
  Status MakeRoom(std::unique_lock<std::mutex>& lock, bool force_rotate);
  Status RotateMemtable();
  Status CommitGroup(std::string_view record, bool sync, const std::vector<WalFile>& older);

  std::shared_ptr<const ReadView> CurrentView() const;
  void InstallView();

  void FlushLoop();
  void CompactionLoop();
  Status BuildTable(Iterator* iter, TableFileRef* out);
  Status FinishTable(TableFileRef file, WritableFile* writable, TableBuilder* builder);
  Status OpenTable(TableFile* file);
  Status RunCompaction(const Compaction& c, SequenceNumber oldest_snapshot);
  Status LogAndApply(VersionEdit* edit, const std::function<void()>& on_install);
  void SetBackgroundError(const Status& s);

  uint64_t NewFileNumber() { return next_file_.fetch_add(1); }

  Options options_;
  Env* env_;
  const std::string dir_;
  std::unique_ptr<FileLock> lock_file_;
  BlockCache cache_;

  mutable std::mutex mu_;
  std::condition_variable work_cv_;   // background threads wait here
  std::condition_variable state_cv_;  // writers and waiters wait here
  std::deque<Writer*> writers_;
  WriteBatch group_;
  std::string wal_buffer_;
  std::shared_ptr<MemTable> mem_;
  std::deque<Immutable> imms_;  // oldest first
  WalFile wal_;
  // Rotated WALs whose tail may still be in the page cache. A sync write must sync these first,
  // otherwise a power failure could keep it while losing writes that came before it.
  std::vector<WalFile> unsynced_wals_;
  std::set<uint64_t> live_wals_;
  std::shared_ptr<const Version> version_;
  std::multiset<SequenceNumber> snapshots_;
  Status background_error_;
  bool shutdown_ = false;
  bool compaction_idle_ = true;

  mutable std::mutex view_mu_;
  std::shared_ptr<const ReadView> view_;

  std::mutex manifest_mu_;  // serialises version changes; taken before mu_
  std::unique_ptr<WritableFile> manifest_;
  uint64_t manifest_number_ = 0;

  std::atomic<uint64_t> next_file_{1};
  std::atomic<SequenceNumber> visible_sequence_{0};
  std::atomic<bool> stopping_{false};

  struct Counters {
    std::atomic<uint64_t> user_bytes{0}, wal_bytes{0}, flush_bytes{0}, compaction_read_bytes{0},
        compaction_write_bytes{0}, flushes{0}, compactions{0}, wal_syncs{0}, stall_micros{0},
        tables_probed{0}, tables_filtered{0};
  };
  mutable Counters counters_;
  uint64_t recovered_records_ = 0;
  uint64_t recovery_micros_ = 0;

  std::thread flush_thread_;
  std::thread compaction_thread_;
};

}  // namespace strata
