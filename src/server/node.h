#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <variant>
#include <vector>

#include "raft/log_store.h"
#include "raft/raft.h"
#include "server/store.h"
#include "server/transport.h"

namespace strata::server {

struct NodeOptions {
  raft::NodeId id = 1;
  std::string data_dir;
  std::string bind_host = "127.0.0.1";
  std::map<raft::NodeId, PeerAddress> peers;  // including this node

  int tick_ms = 25;
  int heartbeat_ticks = 2;
  int election_ticks = 12;
  // Entries kept after compaction so that a node returning from a short outage can catch up
  // from the log instead of taking a full snapshot.
  uint64_t log_retention = 20000;
  int request_timeout_ms = 3000;

  Options storage;
};

struct PeerStatus {
  raft::NodeId id = 0;
  uint64_t match = 0;
  std::string state;
  bool active = false;
};

struct NodeStatus {
  raft::NodeId id = 0;
  std::string role;
  raft::NodeId leader = 0;
  uint64_t term = 0;
  uint64_t commit = 0;
  uint64_t applied = 0;
  uint64_t log_first = 0;
  uint64_t log_last = 0;
  uint64_t log_syncs = 0;
  uint64_t snapshots_sent = 0;
  uint64_t snapshots_installed = 0;
  uint64_t network_bytes_sent = 0;
  bool isolated = false;
  std::vector<PeerStatus> peers;  // filled in on the leader
};

// One replica: a Raft instance, its log on disk, the state machine and the network, tied
// together by two threads. The Raft thread never waits for the database, so a slow compaction
// cannot delay heartbeats and trigger an election.
class Node {
 public:
  static Status Start(const NodeOptions& options, std::unique_ptr<Node>* out);
  ~Node();

  // Blocks until the command is committed and applied. Unavailable means this node could not
  // confirm the outcome: the write may or may not happen, and resending it with the same client
  // and sequence is safe.
  Status Write(const Command& command, bool* applied);

  // Linearizable reads: they reflect every write that completed before the call.
  Status Get(std::string_view key, std::string* value);
  Status Scan(std::string_view start, std::string_view prefix, size_t limit,
              std::vector<KeyValue>* out);

  NodeStatus GetStatus() const;
  Store& store() { return *store_; }
  void SetIsolated(bool isolated) { transport_->SetIsolated(isolated); }

 private:
  // A client thread waiting for the outcome of its request.
  struct Waiter {
    std::mutex mu;
    std::condition_variable cv;
    bool done = false;
    Status status;
    bool applied = false;

    void Finish(Status s, bool was_applied = false);
    bool Wait(int timeout_ms);
  };
  using WaiterRef = std::shared_ptr<Waiter>;

  struct Proposal {
    std::string data;
    WaiterRef waiter;
  };
  struct SnapshotArrival {
    IncomingSnapshot snapshot;
    WaiterRef waiter;
  };
  struct SnapshotSent {
    raft::NodeId to;
    bool ok;
  };
  struct Inbox {
    std::vector<raft::Message> messages;
    std::vector<Proposal> proposals;
    std::vector<WaiterRef> reads;
    std::vector<SnapshotArrival> arrivals;
    std::vector<SnapshotSent> sent;
    bool empty() const {
      return messages.empty() && proposals.empty() && reads.empty() && arrivals.empty() &&
             sent.empty();
    }
  };

  // Work for the apply thread, in log order.
  struct ApplyEntries {
    std::vector<raft::Entry> entries;
    std::vector<WaiterRef> waiters;  // parallel to entries, null when nobody waits here
  };
  struct ServeReads {
    std::vector<WaiterRef> waiters;
  };
  struct InstallSnapshot {
    std::unique_ptr<Store::Writer> writer;
    WaiterRef waiter;
  };
  using ApplyTask = std::variant<ApplyEntries, ServeReads, InstallSnapshot>;

  explicit Node(const NodeOptions& options) : options_(options) {}
  Status Init();

  template <typename F>
  void Post(F&& fill);
  Status ReadBarrier();
  static void Reject(Inbox& inbox);

  void RaftLoop();
  void HandleInbox(Inbox& inbox);
  void HandleArrival(SnapshotArrival& arrival);
  void ProcessReady();
  void CompactLog();
  void FailPending(const char* reason);
  void PublishStatus();
  void ApplyLoop();
  void PushApply(ApplyTask task);
  [[noreturn]] void Die(const char* what, const Status& s);

  NodeOptions options_;
  std::unique_ptr<Store> store_;
  std::unique_ptr<raft::LogStore> log_store_;
  std::unique_ptr<Transport> transport_;

  // Owned by the Raft thread.
  std::unique_ptr<raft::Raft> raft_;
  raft::HardState hard_state_;
  std::map<uint64_t, WaiterRef> pending_writes_;  // by log index, all from pending_term_
  uint64_t pending_term_ = 0;
  std::map<uint64_t, std::vector<WaiterRef>> pending_reads_;  // by read context
  uint64_t next_read_context_ = 1;

  std::mutex inbox_mu_;
  std::condition_variable inbox_cv_;
  Inbox inbox_;
  bool stopping_ = false;

  std::mutex apply_mu_;
  std::condition_variable apply_cv_;
  std::deque<ApplyTask> apply_queue_;
  bool apply_stopping_ = false;
  std::atomic<uint64_t> durable_applied_{0};

  mutable std::mutex status_mu_;
  NodeStatus status_;

  std::thread raft_thread_;
  std::thread apply_thread_;
};

}  // namespace strata::server
