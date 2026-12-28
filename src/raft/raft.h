#pragma once

#include <cstdint>
#include <deque>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "raft/types.h"

namespace strata::raft {

// The in-memory log. Entries up to and including base_index have been compacted away; their
// effects live in the state machine.
class Log {
 public:
  Log(uint64_t base_index, uint64_t base_term, std::vector<Entry> entries);

  uint64_t base_index() const { return base_index_; }
  uint64_t base_term() const { return base_term_; }
  uint64_t last_index() const { return base_index_ + entries_.size(); }
  uint64_t last_term() const { return entries_.empty() ? base_term_ : entries_.back().term; }

  // Reconciles a log read from disk with the state machine read from disk. If the machine lost
  // power between installing a snapshot and resetting its log, the log is either too short or
  // holds entries the snapshot overruled; it is then replaced by an empty one.
  void AlignWith(uint64_t applied_index, uint64_t applied_term);

  // nullopt when the index is compacted or not yet written.
  std::optional<uint64_t> TermAt(uint64_t index) const;
  const Entry& At(uint64_t index) const { return entries_[index - base_index_ - 1]; }

  void Append(Entry e) { entries_.push_back(std::move(e)); }
  void TruncateFrom(uint64_t index);
  void CompactTo(uint64_t index);
  void Reset(uint64_t base_index, uint64_t base_term);

  // Entries [from, last_index], stopping once max_bytes is exceeded but always at least one.
  std::vector<Entry> Slice(uint64_t from, uint64_t max_bytes) const;

  // Largest index <= `index` whose term is <= `term`.
  uint64_t FindConflict(uint64_t index, uint64_t term) const;

 private:
  uint64_t base_index_;
  uint64_t base_term_;
  std::deque<Entry> entries_;
};

enum class Role { kFollower, kPreCandidate, kCandidate, kLeader };
const char* RoleName(Role role);

struct Config {
  NodeId id = kNoNode;
  std::vector<NodeId> peers;  // every voter, including this node
  int election_ticks = 10;    // actual timeouts are drawn from [n, 2n)
  int heartbeat_ticks = 2;
  uint64_t max_append_bytes = 1 << 20;
  int max_inflight_appends = 64;
  uint64_t seed = 0;
};

// What the caller has to do after feeding the state machine, in this order:
//
//   1. send `early_messages`
//   2. write `hard_state` and `entries` to stable storage
//   3. send `messages`
//   4. apply `committed`, answer `reads`, stream snapshots to `snapshot_targets`
//   5. call Advance
//
// Nothing else may be called between TakeReady and Advance.
//
// Early messages are appends from a leader. They may race the leader's own disk write because
// the leader does not count itself towards a majority until Advance.
struct Ready {
  std::vector<Message> early_messages;
  std::optional<HardState> hard_state;
  std::vector<Entry> entries;  // replaces any stored entries with the same or higher index
  std::vector<Message> messages;
  std::vector<Entry> committed;
  struct Read {
    uint64_t context;
    uint64_t index;  // serve once this much has been applied
  };
  std::vector<Read> reads;
  std::vector<uint64_t> failed_reads;
  std::vector<NodeId> snapshot_targets;
};

struct Progress {
  enum class State { kProbe, kReplicate, kSnapshot };
  State state = State::kProbe;
  uint64_t match = 0;
  uint64_t next = 1;
  bool probe_sent = false;
  bool active = false;
  std::deque<uint64_t> inflight;  // last index of each unacknowledged append
  uint64_t acked_round = 0;
};

// The Raft consensus algorithm as a deterministic state machine: no threads, clocks, sockets or
// files. Time arrives as Tick(), the network as Step(), and all output leaves through Ready.
// That is what lets the tests run whole clusters through thousands of failures from one seed.
class Raft {
 public:
  Raft(const Config& config, const HardState& hard_state, Log log, uint64_t applied);

  void Tick();
  void Step(Message m);

  // Appends a command to the log. Returns its index, or nullopt if this node is not leading.
  std::optional<uint64_t> Propose(std::string data);

  // Requests a linearizable read. The context comes back in Ready::reads once a majority has
  // confirmed that this node was still the leader after the call, or in failed_reads.
  void ReadIndex(uint64_t context);

  bool HasReady() const;
  Ready TakeReady();
  void Advance(const Ready& ready);

  // Drops log entries that are safely contained in the state machine on disk.
  void CompactLog(uint64_t index) { log_.CompactTo(std::min(index, delivered_)); }

  // Follower side: the state machine was replaced by a snapshot taken at this position.
  void Restore(uint64_t index, uint64_t term, NodeId leader);
  // Leader side: the transfer to `to` ended.
  void ReportSnapshot(NodeId to, bool ok);

  NodeId id() const { return config_.id; }
  Role role() const { return role_; }
  uint64_t term() const { return hard_state_.term; }
  NodeId leader() const { return leader_; }
  uint64_t commit() const { return commit_; }
  const Log& log() const { return log_; }
  const std::map<NodeId, Progress>& progress() const { return progress_; }

 private:
  void ResetTo(uint64_t term);
  void BecomeFollower(uint64_t term, NodeId leader);
  void Campaign(bool pre_vote);
  void BecomeLeader();
  size_t Quorum() const { return config_.peers.size() / 2 + 1; }

  void HandleVoteRequest(const Message& m);
  void HandleVoteReply(const Message& m);
  void HandleAppend(Message& m);
  void HandleAppendReply(const Message& m);
  void HandleHeartbeat(const Message& m);
  void HandleHeartbeatReply(const Message& m);

  void Send(Message m);
  void SendAppend(NodeId to, bool allow_empty);
  void BroadcastAppend();
  void BroadcastHeartbeat();
  bool MaybeCommit();
  bool CommittedInTerm() const { return log_.TermAt(commit_) == hard_state_.term; }
  void ReleaseReads();
  void FailReads();

  Config config_;
  HardState hard_state_;
  HardState saved_hard_state_;
  Log log_;
  uint64_t stable_;     // last index known to be on this node's disk
  uint64_t delivered_;  // last index handed out through Ready::committed
  uint64_t commit_;

  Role role_ = Role::kFollower;
  NodeId leader_ = kNoNode;
  std::map<NodeId, Progress> progress_;
  std::map<NodeId, bool> votes_;

  int election_elapsed_ = 0;
  int heartbeat_elapsed_ = 0;
  int election_timeout_ = 0;
  std::mt19937_64 rng_;

  struct PendingRead {
    uint64_t context;
    uint64_t index;
    uint64_t round;
  };
  std::deque<PendingRead> pending_reads_;
  uint64_t round_ = 0;

  std::vector<Message> early_messages_;
  std::vector<Message> messages_;
  std::vector<Ready::Read> reads_;
  std::vector<uint64_t> failed_reads_;
  std::vector<NodeId> snapshot_targets_;
};

}  // namespace strata::raft
