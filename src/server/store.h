#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "raft/types.h"
#include "storage/db.h"

namespace strata::server {

enum class Op : uint8_t { kPut = 1, kDelete = 2, kCompareAndSet = 3 };

// What clients ask for, and what the Raft log carries.
struct Command {
  Op op = Op::kPut;
  std::string key;
  std::string value;
  // kCompareAndSet: the value the key must have now, or nullopt if it must not exist.
  std::optional<std::string> expected;

  // A client numbers its writes 1, 2, 3... and may resend the latest one until it hears back;
  // the store applies it once. Client 0 opts out.
  uint64_t client = 0;
  uint64_t sequence = 0;

  std::string Encode() const;
  static Status Decode(std::string_view in, Command* out);
};

struct KeyValue {
  std::string key;
  std::string value;
};

// The replicated state machine: turns committed log entries into database contents.
//
// The position of the last applied entry is written in the same batch as its effects, so the
// database always knows exactly which prefix of the log it reflects. Its own WAL is not synced
// per batch: after a power failure the missing suffix is replayed from the Raft log.
class Store {
  struct Generation;

 public:
  static Status Open(const Options& options, const std::string& dir, std::unique_ptr<Store>* out);

  // Applies entries in order and reports, for each, whether it took effect. Only a failed
  // compare-and-set does not. Must be called from one thread.
  Status Apply(const std::vector<raft::Entry>& entries, std::vector<bool>* applied);

  Status Get(std::string_view key, std::string* value) const;
  Status Scan(std::string_view start, std::string_view prefix, size_t limit,
              std::vector<KeyValue>* out) const;

  uint64_t applied_index() const;
  uint64_t applied_term() const;

  // Makes everything applied so far durable, so the log behind it can be dropped. Returns the
  // index that is now safe.
  Status Sync(uint64_t* durable_index);

  // Checksum over the user-visible data. Replicas at the same index must agree on it.
  Status Digest(uint64_t* index, uint32_t* crc, uint64_t* keys) const;

  DBStats GetStats() const { return Database()->GetStats(); }

  // A consistent copy of the whole database, read through an iterator.
  class Reader {
   public:
    uint64_t index() const { return index_; }
    uint64_t term() const { return term_; }
    // Fills chunk with encoded pairs up to about max_bytes; empty means the end.
    Status Next(size_t max_bytes, std::string* chunk);

   private:
    friend class Store;
    std::shared_ptr<DB> db_;
    std::unique_ptr<Iterator> it_;
    uint64_t index_ = 0;
    uint64_t term_ = 0;
  };
  Status NewReader(std::unique_ptr<Reader>* out) const;

  // Builds a replacement database next to the live one.
  class Writer {
   public:
    Status Add(std::string_view chunk);

   private:
    friend class Store;
    std::string name_;
    std::shared_ptr<Generation> generation_;
  };
  Status NewWriter(std::unique_ptr<Writer>* out);

  // Atomically switches to the database the writer built. Readers of the old one finish first.
  Status Install(std::unique_ptr<Writer> writer);

 private:
  struct Session {
    uint64_t sequence = 0;
    bool applied = false;
    uint64_t last_index = 0;
  };

  // One database directory. When a snapshot replaces it, it is deleted as soon as the last
  // reader is done with it.
  struct Generation {
    Env* env = nullptr;
    std::string path;
    std::unique_ptr<DB> db;
    std::atomic<bool> retired{false};
    ~Generation();
  };

  Store(const Options& options, std::string dir) : options_(options), dir_(std::move(dir)) {}

  std::shared_ptr<DB> Database() const;
  Status LoadState(DB* db);
  void EvictOldestSession(WriteBatch* batch);

  Options options_;
  std::string dir_;
  uint64_t next_generation_ = 1;

  mutable std::mutex mu_;
  std::shared_ptr<Generation> current_;
  uint64_t applied_index_ = 0;
  uint64_t applied_term_ = 0;

  std::unordered_map<uint64_t, Session> sessions_;  // used by the applying thread only
};

}  // namespace strata::server
