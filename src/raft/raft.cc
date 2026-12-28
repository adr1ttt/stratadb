#include "raft/raft.h"

#include <algorithm>
#include <cassert>

namespace strata::raft {

// ---------------------------------------------------------------------------------------------
// Log

Log::Log(uint64_t base_index, uint64_t base_term, std::vector<Entry> entries)
    : base_index_(base_index),
      base_term_(base_term),
      entries_(std::make_move_iterator(entries.begin()), std::make_move_iterator(entries.end())) {}

void Log::AlignWith(uint64_t applied_index, uint64_t applied_term) {
  if (TermAt(applied_index) != applied_term) Reset(applied_index, applied_term);
}

std::optional<uint64_t> Log::TermAt(uint64_t index) const {
  if (index == base_index_) return base_term_;
  if (index < base_index_ || index > last_index()) return std::nullopt;
  return At(index).term;
}

void Log::TruncateFrom(uint64_t index) {
  assert(index > base_index_);
  if (index <= last_index()) entries_.resize(index - base_index_ - 1);
}

void Log::CompactTo(uint64_t index) {
  if (index <= base_index_) return;
  assert(index <= last_index());
  base_term_ = At(index).term;
  entries_.erase(entries_.begin(),
                 entries_.begin() + static_cast<std::ptrdiff_t>(index - base_index_));
  base_index_ = index;
}

void Log::Reset(uint64_t base_index, uint64_t base_term) {
  entries_.clear();
  base_index_ = base_index;
  base_term_ = base_term;
}

std::vector<Entry> Log::Slice(uint64_t from, uint64_t max_bytes) const {
  std::vector<Entry> out;
  uint64_t bytes = 0;
  for (uint64_t i = from; i <= last_index(); i++) {
    const Entry& e = At(i);
    bytes += e.data.size() + 16;
    if (!out.empty() && bytes > max_bytes) break;
    out.push_back(e);
  }
  return out;
}

uint64_t Log::FindConflict(uint64_t index, uint64_t term) const {
  index = std::min(index, last_index());
  while (index > base_index_ && At(index).term > term) index--;
  return index;
}

const char* RoleName(Role role) {
  switch (role) {
    case Role::kFollower: return "follower";
    case Role::kPreCandidate: return "pre-candidate";
    case Role::kCandidate: return "candidate";
    case Role::kLeader: return "leader";
  }
  return "unknown";
}

// ---------------------------------------------------------------------------------------------
// Roles and elections

Raft::Raft(const Config& config, const HardState& hard_state, Log log, uint64_t applied)
    : config_(config),
      hard_state_(hard_state),
      saved_hard_state_(hard_state),
      log_(std::move(log)),
      stable_(log_.last_index()),
      delivered_(applied),
      commit_(applied),
      rng_(config.seed ^ (uint64_t{config.id} << 32)) {
  assert(applied >= log_.base_index() && applied <= log_.last_index());
  ResetTo(hard_state_.term);
}

void Raft::ResetTo(uint64_t term) {
  if (hard_state_.term != term) hard_state_ = {term, kNoNode};
  leader_ = kNoNode;
  votes_.clear();
  election_elapsed_ = 0;
  heartbeat_elapsed_ = 0;
  election_timeout_ =
      config_.election_ticks + static_cast<int>(rng_() % static_cast<uint64_t>(config_.election_ticks));
  FailReads();
  progress_.clear();
  for (NodeId peer : config_.peers) {
    Progress p;
    p.next = log_.last_index() + 1;
    if (peer == config_.id) p.match = stable_;
    progress_[peer] = std::move(p);
  }
}

void Raft::BecomeFollower(uint64_t term, NodeId leader) {
  ResetTo(term);
  role_ = Role::kFollower;
  leader_ = leader;
}

// A pre-vote asks "would you vote for me?" without touching anyone's term. A node that was cut
// off keeps failing it, so it cannot depose a healthy leader when it comes back.
void Raft::Campaign(bool pre_vote) {
  if (pre_vote) {
    ResetTo(hard_state_.term);
    role_ = Role::kPreCandidate;
  } else {
    ResetTo(hard_state_.term + 1);
    role_ = Role::kCandidate;
    hard_state_.vote = config_.id;
  }
  votes_[config_.id] = true;
  if (votes_.size() >= Quorum()) {
    if (pre_vote) {
      Campaign(false);
    } else {
      BecomeLeader();
    }
    return;
  }
  for (NodeId peer : config_.peers) {
    if (peer == config_.id) continue;
    Message m;
    m.type = pre_vote ? MessageType::kPreVote : MessageType::kVote;
    m.to = peer;
    m.term = pre_vote ? hard_state_.term + 1 : hard_state_.term;
    m.index = log_.last_index();
    m.log_term = log_.last_term();
    Send(std::move(m));
  }
}

void Raft::BecomeLeader() {
  ResetTo(hard_state_.term);
  role_ = Role::kLeader;
  leader_ = config_.id;
  for (auto& [peer, p] : progress_) p.active = true;
  // Entries from earlier terms only become committed through one from this term, so append an
  // empty entry right away instead of waiting for a client.
  log_.Append({log_.last_index() + 1, hard_state_.term, ""});
  BroadcastAppend();
}

void Raft::Tick() {
  election_elapsed_++;
  if (role_ != Role::kLeader) {
    if (election_elapsed_ >= election_timeout_) Campaign(true);
    return;
  }
  if (election_elapsed_ >= config_.election_ticks) {
    // Step down when a majority has gone silent: another leader may exist on the other side.
    election_elapsed_ = 0;
    size_t active = 0;
    for (auto& [peer, p] : progress_) {
      active += peer == config_.id || p.active;
      p.active = false;
    }
    if (active < Quorum()) {
      BecomeFollower(hard_state_.term, kNoNode);
      return;
    }
  }
  if (++heartbeat_elapsed_ >= config_.heartbeat_ticks) {
    heartbeat_elapsed_ = 0;
    BroadcastHeartbeat();
  }
}

void Raft::Send(Message m) {
  m.from = config_.id;
  if (m.term == 0) m.term = hard_state_.term;
  (m.type == MessageType::kAppend ? early_messages_ : messages_).push_back(std::move(m));
}

void Raft::Step(Message m) {
  if (m.to != config_.id || !progress_.contains(m.from)) return;
  const bool from_leader = m.type == MessageType::kAppend || m.type == MessageType::kHeartbeat;

  if (m.term > hard_state_.term) {
    const bool vote_request = m.type == MessageType::kPreVote || m.type == MessageType::kVote;
    if (vote_request && leader_ != kNoNode && election_elapsed_ < config_.election_ticks) {
      return;  // we can still hear a leader, so this election is not needed
    }
    const bool hypothetical =
        m.type == MessageType::kPreVote || (m.type == MessageType::kPreVoteReply && !m.reject);
    if (!hypothetical) BecomeFollower(m.term, from_leader ? m.from : kNoNode);
  } else if (m.term < hard_state_.term) {
    // Tell stale leaders and candidates about the newer term, or they would never catch up.
    if (from_leader) {
      Message reply;
      reply.type = MessageType::kAppendReply;
      reply.to = m.from;
      Send(std::move(reply));
    } else if (m.type == MessageType::kPreVote) {
      Message reply;
      reply.type = MessageType::kPreVoteReply;
      reply.to = m.from;
      reply.reject = true;
      Send(std::move(reply));
    }
    return;
  }

  switch (m.type) {
    case MessageType::kPreVote:
    case MessageType::kVote:
      HandleVoteRequest(m);
      return;
    case MessageType::kPreVoteReply:
    case MessageType::kVoteReply:
      HandleVoteReply(m);
      return;
    case MessageType::kAppend:
    case MessageType::kHeartbeat:
      if (role_ == Role::kLeader) return;  // two leaders in one term cannot happen
      if (role_ != Role::kFollower || leader_ != m.from) {
        BecomeFollower(m.term, m.from);
      }
      election_elapsed_ = 0;
      if (m.type == MessageType::kAppend) {
        HandleAppend(m);
      } else {
        HandleHeartbeat(m);
      }
      return;
    case MessageType::kAppendReply:
      if (role_ == Role::kLeader) HandleAppendReply(m);
      return;
    case MessageType::kHeartbeatReply:
      if (role_ == Role::kLeader) HandleHeartbeatReply(m);
      return;
  }
}

void Raft::HandleVoteRequest(const Message& m) {
  const bool pre_vote = m.type == MessageType::kPreVote;
  const bool can_vote = hard_state_.vote == m.from ||
                        (hard_state_.vote == kNoNode && leader_ == kNoNode) ||
                        (pre_vote && m.term > hard_state_.term);
  const bool up_to_date =
      m.log_term > log_.last_term() ||
      (m.log_term == log_.last_term() && m.index >= log_.last_index());
  Message reply;
  reply.type = pre_vote ? MessageType::kPreVoteReply : MessageType::kVoteReply;
  reply.to = m.from;
  if (can_vote && up_to_date) {
    reply.term = m.term;
    if (!pre_vote) {
      election_elapsed_ = 0;
      hard_state_.vote = m.from;
    }
  } else {
    reply.reject = true;
  }
  Send(std::move(reply));
}

void Raft::HandleVoteReply(const Message& m) {
  const bool pre_vote = m.type == MessageType::kPreVoteReply;
  if (role_ != (pre_vote ? Role::kPreCandidate : Role::kCandidate)) return;
  if (pre_vote && !m.reject && m.term != hard_state_.term + 1) return;  // from an older campaign
  votes_.emplace(m.from, !m.reject);
  size_t granted = 0;
  for (const auto& [peer, vote] : votes_) granted += vote;
  if (granted >= Quorum()) {
    if (pre_vote) {
      Campaign(false);
    } else {
      BecomeLeader();
    }
  } else if (votes_.size() - granted >= Quorum()) {
    BecomeFollower(hard_state_.term, kNoNode);
  }
}

// ---------------------------------------------------------------------------------------------
// Replication

std::optional<uint64_t> Raft::Propose(std::string data) {
  if (role_ != Role::kLeader) return std::nullopt;
  const uint64_t index = log_.last_index() + 1;
  log_.Append({index, hard_state_.term, std::move(data)});
  return index;
}

void Raft::BroadcastAppend() {
  for (NodeId peer : config_.peers) {
    if (peer != config_.id) SendAppend(peer, true);
  }
}

void Raft::SendAppend(NodeId to, bool allow_empty) {
  Progress& p = progress_[to];
  while (true) {
    if (p.state == Progress::State::kSnapshot) return;
    if (p.state == Progress::State::kProbe && p.probe_sent) return;
    if (p.state == Progress::State::kReplicate &&
        static_cast<int>(p.inflight.size()) >= config_.max_inflight_appends) {
      return;
    }
    const auto prev_term = log_.TermAt(p.next - 1);
    if (!prev_term) {
      // The entries this follower needs were compacted; it has to take a full copy.
      p.state = Progress::State::kSnapshot;
      snapshot_targets_.push_back(to);
      return;
    }
    if (p.next > log_.last_index() && !allow_empty) return;

    Message m;
    m.type = MessageType::kAppend;
    m.to = to;
    m.index = p.next - 1;
    m.log_term = *prev_term;
    m.commit = commit_;
    m.entries = log_.Slice(p.next, config_.max_append_bytes);
    if (p.state == Progress::State::kProbe) {
      p.probe_sent = true;
    } else if (!m.entries.empty()) {
      p.next = m.entries.back().index + 1;
      p.inflight.push_back(m.entries.back().index);
    }
    Send(std::move(m));
    allow_empty = false;
  }
}

void Raft::HandleAppend(Message& m) {
  Message reply;
  reply.type = MessageType::kAppendReply;
  reply.to = m.from;

  if (m.index < commit_) {
    // Everything up to commit_ is known to match; skip that part instead of rejecting.
    reply.index = commit_;
    const uint64_t last = m.index + m.entries.size();
    if (last <= commit_) {
      Send(std::move(reply));
      return;
    }
    m.entries.erase(m.entries.begin(),
                    m.entries.begin() + static_cast<std::ptrdiff_t>(commit_ - m.index));
    m.index = commit_;
    m.log_term = *log_.TermAt(commit_);
  }

  if (log_.TermAt(m.index) != m.log_term) {
    reply.reject = true;
    reply.index = m.index;
    reply.hint_index = log_.FindConflict(m.index, m.log_term);
    reply.hint_term = log_.TermAt(reply.hint_index).value_or(0);
    Send(std::move(reply));
    return;
  }

  const uint64_t last = m.index + m.entries.size();
  for (Entry& e : m.entries) {
    const auto existing = log_.TermAt(e.index);
    if (existing == e.term) continue;
    if (existing) {
      assert(e.index > commit_);
      log_.TruncateFrom(e.index);
      stable_ = std::min(stable_, e.index - 1);
    }
    log_.Append(std::move(e));
  }
  commit_ = std::max(commit_, std::min(m.commit, last));
  reply.index = last;
  Send(std::move(reply));
}

void Raft::HandleAppendReply(const Message& m) {
  Progress& p = progress_[m.from];
  p.active = true;

  if (m.reject) {
    if (p.state == Progress::State::kSnapshot) return;
    if (p.state == Progress::State::kReplicate) {
      if (m.index <= p.match) return;  // stale
      p.next = p.match + 1;
    } else {
      if (p.next - 1 != m.index) return;  // stale
      const uint64_t agree = log_.FindConflict(m.hint_index, m.hint_term);
      p.next = std::max(std::min(m.index, agree + 1), p.match + 1);
    }
    p.state = Progress::State::kProbe;
    p.inflight.clear();
    p.probe_sent = false;
    SendAppend(m.from, true);
    return;
  }

  if (m.index > log_.last_index()) return;
  const bool progressed = m.index > p.match;
  if (progressed) p.match = m.index;
  p.next = std::max(p.next, m.index + 1);
  if (p.state == Progress::State::kProbe ||
      (p.state == Progress::State::kSnapshot && p.match >= log_.base_index())) {
    p.state = Progress::State::kReplicate;
    p.next = p.match + 1;
    p.probe_sent = false;
    p.inflight.clear();
  }
  while (!p.inflight.empty() && p.inflight.front() <= m.index) p.inflight.pop_front();
  if (progressed && MaybeCommit()) {
    BroadcastAppend();  // passes the new commit index on without waiting for a heartbeat
  } else {
    SendAppend(m.from, false);
  }
}

bool Raft::MaybeCommit() {
  std::vector<uint64_t> matches;
  for (const auto& [peer, p] : progress_) matches.push_back(p.match);
  std::sort(matches.rbegin(), matches.rend());
  const uint64_t index = matches[Quorum() - 1];
  // Counting replicas is only safe for entries of the current term (Raft paper, section 5.4.2).
  if (index <= commit_ || log_.TermAt(index) != hard_state_.term) return false;
  commit_ = index;
  return true;
}

void Raft::BroadcastHeartbeat() {
  round_++;
  for (NodeId peer : config_.peers) {
    if (peer == config_.id) continue;
    Message m;
    m.type = MessageType::kHeartbeat;
    m.to = peer;
    m.commit = std::min(commit_, progress_[peer].match);
    m.round = round_;
    Send(std::move(m));
  }
}

void Raft::HandleHeartbeat(const Message& m) {
  commit_ = std::max(commit_, std::min(m.commit, log_.last_index()));
  Message reply;
  reply.type = MessageType::kHeartbeatReply;
  reply.to = m.from;
  reply.round = m.round;
  Send(std::move(reply));
}

void Raft::HandleHeartbeatReply(const Message& m) {
  Progress& p = progress_[m.from];
  p.active = true;
  p.probe_sent = false;
  // An append may have been lost. Sending the next one, even empty, makes the follower report
  // the gap.
  if (p.match < log_.last_index()) {
    if (static_cast<int>(p.inflight.size()) >= config_.max_inflight_appends) p.inflight.pop_front();
    SendAppend(m.from, true);
  }
  p.acked_round = std::max(p.acked_round, m.round);
  ReleaseReads();
}

void Raft::ReportSnapshot(NodeId to, bool ok) {
  auto it = progress_.find(to);
  if (role_ != Role::kLeader || it == progress_.end()) return;
  Progress& p = it->second;
  if (p.state != Progress::State::kSnapshot) return;
  // On success the follower's own acknowledgement usually gets here first. Either way, probing
  // finds out where it stands.
  p.state = Progress::State::kProbe;
  p.next = p.match + 1;
  p.probe_sent = !ok;  // after a failure, wait for the next heartbeat before trying again
}

void Raft::Restore(uint64_t index, uint64_t term, NodeId leader) {
  if (index <= commit_) return;
  if (log_.TermAt(index) == term) {
    // Our log already agrees with the snapshot. The entries after it may have been acknowledged
    // and counted towards a commit, so they have to stay.
    log_.CompactTo(index);
    stable_ = std::max(stable_, index);
  } else {
    log_.Reset(index, term);
    stable_ = index;
  }
  delivered_ = commit_ = index;
  Message reply;
  reply.type = MessageType::kAppendReply;
  reply.to = leader;
  reply.index = index;
  Send(std::move(reply));
}

// ---------------------------------------------------------------------------------------------
// Linearizable reads

void Raft::ReadIndex(uint64_t context) {
  // Until an entry of its own term commits, a new leader does not know the true commit index.
  if (role_ != Role::kLeader || !CommittedInTerm()) {
    failed_reads_.push_back(context);
    return;
  }
  BroadcastHeartbeat();
  heartbeat_elapsed_ = 0;
  pending_reads_.push_back({context, commit_, round_});
  ReleaseReads();
}

void Raft::ReleaseReads() {
  std::vector<uint64_t> acked;
  for (const auto& [peer, p] : progress_) {
    acked.push_back(peer == config_.id ? round_ : p.acked_round);
  }
  std::sort(acked.rbegin(), acked.rend());
  const uint64_t confirmed = acked[Quorum() - 1];
  while (!pending_reads_.empty() && pending_reads_.front().round <= confirmed) {
    reads_.push_back({pending_reads_.front().context, pending_reads_.front().index});
    pending_reads_.pop_front();
  }
}

void Raft::FailReads() {
  for (const PendingRead& r : pending_reads_) failed_reads_.push_back(r.context);
  pending_reads_.clear();
}

// ---------------------------------------------------------------------------------------------
// Output

bool Raft::HasReady() const {
  return !early_messages_.empty() || !messages_.empty() || !reads_.empty() ||
         !failed_reads_.empty() || !snapshot_targets_.empty() ||
         hard_state_ != saved_hard_state_ || stable_ < log_.last_index() || delivered_ < commit_;
}

Ready Raft::TakeReady() {
  if (role_ == Role::kLeader && stable_ < log_.last_index()) {
    for (NodeId peer : config_.peers) {
      if (peer != config_.id) SendAppend(peer, false);
    }
  }
  Ready r;
  if (hard_state_ != saved_hard_state_) {
    r.hard_state = hard_state_;
    // The new term is not on disk yet, so nothing may leave before it is.
    r.messages = std::move(early_messages_);
    r.messages.insert(r.messages.end(), std::make_move_iterator(messages_.begin()),
                      std::make_move_iterator(messages_.end()));
  } else {
    r.early_messages = std::move(early_messages_);
    r.messages = std::move(messages_);
  }
  early_messages_.clear();
  messages_.clear();
  if (stable_ < log_.last_index()) r.entries = log_.Slice(stable_ + 1, UINT64_MAX);
  // Some of these may also be in r.entries; the caller stores entries before applying any.
  for (uint64_t i = delivered_ + 1; i <= commit_; i++) r.committed.push_back(log_.At(i));
  r.reads = std::move(reads_);
  r.failed_reads = std::move(failed_reads_);
  r.snapshot_targets = std::move(snapshot_targets_);
  reads_.clear();
  failed_reads_.clear();
  snapshot_targets_.clear();
  return r;
}

void Raft::Advance(const Ready& ready) {
  if (ready.hard_state) saved_hard_state_ = *ready.hard_state;
  if (!ready.committed.empty()) delivered_ = ready.committed.back().index;
  if (!ready.entries.empty()) {
    stable_ = ready.entries.back().index;
    if (role_ == Role::kLeader) {
      progress_[config_.id].match = stable_;
      if (MaybeCommit()) BroadcastAppend();
    }
  }
}

}  // namespace strata::raft
