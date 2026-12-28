#include "server/node.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <random>

namespace strata::server {
namespace {

using Clock = std::chrono::steady_clock;

constexpr uint64_t kSyncEveryEntries = 4096;

Status NotLeader() { return Status::Unavailable("not the leader"); }

}  // namespace

void Node::Waiter::Finish(Status s, bool was_applied) {
  std::lock_guard lock(mu);
  if (done) return;
  done = true;
  status = std::move(s);
  applied = was_applied;
  cv.notify_one();
}

bool Node::Waiter::Wait(int timeout_ms) {
  std::unique_lock lock(mu);
  return cv.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&] { return done; });
}

// A node that can no longer trust its disk must not keep voting or acknowledging.
void Node::Die(const char* what, const Status& s) {
  std::fprintf(stderr, "node %u: %s failed: %s\n", options_.id, what, s.ToString().c_str());
  std::fflush(stderr);
  std::_Exit(1);
}

Status Node::Start(const NodeOptions& options, std::unique_ptr<Node>* out) {
  std::unique_ptr<Node> node(new Node(options));
  STRATA_RETURN_IF_ERROR(node->Init());
  *out = std::move(node);
  return Status::OK();
}

Status Node::Init() {
  if (!options_.peers.contains(options_.id)) {
    return Status::InvalidArgument("the peer list must include this node");
  }
  Env* env = options_.storage.env != nullptr ? options_.storage.env : Env::Default();
  STRATA_RETURN_IF_ERROR(env->CreateDir(options_.data_dir));
  STRATA_RETURN_IF_ERROR(Store::Open(options_.storage, options_.data_dir, &store_));

  raft::Log log(0, 0, {});
  STRATA_RETURN_IF_ERROR(
      raft::LogStore::Open(env, options_.data_dir, &log_store_, &hard_state_, &log));
  const uint64_t applied = store_->applied_index();
  if (applied < log.base_index()) {
    return Status::Corruption("the database is older than the start of the raft log");
  }
  const uint64_t base = log.base_index();
  log.AlignWith(applied, store_->applied_term());
  if (log.base_index() != base) STRATA_RETURN_IF_ERROR(log_store_->Rewrite(hard_state_, log));

  raft::Config config;
  config.id = options_.id;
  for (const auto& [id, address] : options_.peers) config.peers.push_back(id);
  config.election_ticks = options_.election_ticks;
  config.heartbeat_ticks = options_.heartbeat_ticks;
  config.seed = std::random_device{}();
  raft_ = std::make_unique<raft::Raft>(config, hard_state_, std::move(log), applied);
  PublishStatus();

  transport_ = std::make_unique<Transport>(options_.id, options_.peers);
  Transport::Handlers handlers;
  handlers.on_message = [this](raft::Message m) {
    Post([&](Inbox& in) { in.messages.push_back(std::move(m)); });
  };
  handlers.new_snapshot_writer = [this](std::unique_ptr<Store::Writer>* w) {
    return store_->NewWriter(w);
  };
  handlers.on_snapshot = [this](IncomingSnapshot s) {
    auto waiter = std::make_shared<Waiter>();
    Post([&](Inbox& in) { in.arrivals.push_back({std::move(s), waiter}); });
    return waiter->Wait(30000) && waiter->status.ok();
  };
  handlers.on_snapshot_sent = [this](raft::NodeId to, bool ok) {
    Post([&](Inbox& in) { in.sent.push_back({to, ok}); });
  };
  STRATA_RETURN_IF_ERROR(transport_->Start(options_.bind_host, std::move(handlers)));
  apply_thread_ = std::thread(&Node::ApplyLoop, this);
  raft_thread_ = std::thread(&Node::RaftLoop, this);
  return Status::OK();
}

Node::~Node() {
  {
    std::lock_guard lock(inbox_mu_);
    stopping_ = true;
    inbox_cv_.notify_all();
  }
  if (raft_thread_.joinable()) raft_thread_.join();
  {
    std::lock_guard lock(apply_mu_);
    apply_stopping_ = true;
    apply_cv_.notify_all();
  }
  if (apply_thread_.joinable()) apply_thread_.join();
  if (transport_) transport_->Stop();
}

// ---------------------------------------------------------------------------------------------
// Client side

template <typename F>
void Node::Post(F&& fill) {
  std::unique_lock lock(inbox_mu_);
  if (stopping_) {
    lock.unlock();
    Inbox late;
    fill(late);
    Reject(late);
    return;
  }
  fill(inbox_);
  inbox_cv_.notify_one();
}

void Node::Reject(Inbox& inbox) {
  const Status s = Status::Unavailable("node is shutting down");
  for (auto& p : inbox.proposals) p.waiter->Finish(s);
  for (auto& w : inbox.reads) w->Finish(s);
  for (auto& a : inbox.arrivals) a.waiter->Finish(s);
}

Status Node::Write(const Command& command, bool* applied) {
  auto waiter = std::make_shared<Waiter>();
  std::string data = command.Encode();
  Post([&](Inbox& in) { in.proposals.push_back({std::move(data), waiter}); });
  if (!waiter->Wait(options_.request_timeout_ms)) {
    return Status::Unavailable("timed out waiting for a majority");
  }
  *applied = waiter->applied;
  return waiter->status;
}

Status Node::ReadBarrier() {
  auto waiter = std::make_shared<Waiter>();
  Post([&](Inbox& in) { in.reads.push_back(waiter); });
  if (!waiter->Wait(options_.request_timeout_ms)) {
    return Status::Unavailable("timed out waiting for a majority");
  }
  return waiter->status;
}

Status Node::Get(std::string_view key, std::string* value) {
  STRATA_RETURN_IF_ERROR(ReadBarrier());
  return store_->Get(key, value);
}

Status Node::Scan(std::string_view start, std::string_view prefix, size_t limit,
                  std::vector<KeyValue>* out) {
  STRATA_RETURN_IF_ERROR(ReadBarrier());
  return store_->Scan(start, prefix, limit, out);
}

NodeStatus Node::GetStatus() const {
  NodeStatus s;
  {
    std::lock_guard lock(status_mu_);
    s = status_;
  }
  s.applied = store_->applied_index();
  s.network_bytes_sent = transport_->bytes_sent();
  s.isolated = transport_->isolated();
  return s;
}

// ---------------------------------------------------------------------------------------------
// Raft thread

void Node::RaftLoop() {
  const auto tick = std::chrono::milliseconds(options_.tick_ms);
  auto next_tick = Clock::now() + tick;
  while (true) {
    Inbox inbox;
    {
      std::unique_lock lock(inbox_mu_);
      inbox_cv_.wait_until(lock, next_tick, [&] { return stopping_ || !inbox_.empty(); });
      if (stopping_) break;
      std::swap(inbox, inbox_);
    }
    HandleInbox(inbox);
    const auto now = Clock::now();
    if (now >= next_tick) {
      raft_->Tick();
      // If this thread was starved, do not replay the missed ticks: a burst of them would look
      // like silence from the leader.
      next_tick = std::max(next_tick + tick, now);
    }
    ProcessReady();
    CompactLog();
    PublishStatus();
  }
  FailPending("node is shutting down");
  for (auto& [context, waiters] : pending_reads_) {
    for (auto& w : waiters) w->Finish(Status::Unavailable("node is shutting down"));
  }
  Reject(inbox_);
}

void Node::HandleInbox(Inbox& inbox) {
  for (raft::Message& m : inbox.messages) raft_->Step(std::move(m));
  for (SnapshotArrival& arrival : inbox.arrivals) HandleArrival(arrival);
  for (const SnapshotSent& s : inbox.sent) raft_->ReportSnapshot(s.to, s.ok);

  if (raft_->term() != pending_term_ || raft_->role() != raft::Role::kLeader) {
    FailPending("lost leadership");
    pending_term_ = raft_->term();
  }
  for (Proposal& p : inbox.proposals) {
    const auto index = raft_->Propose(std::move(p.data));
    if (index) {
      pending_writes_[*index] = std::move(p.waiter);
    } else {
      p.waiter->Finish(NotLeader());
    }
  }
  // One heartbeat round confirms leadership for every read that arrived together.
  if (!inbox.reads.empty()) {
    if (raft_->role() != raft::Role::kLeader) {
      for (auto& w : inbox.reads) w->Finish(NotLeader());
    } else {
      const uint64_t context = next_read_context_++;
      pending_reads_[context] = std::move(inbox.reads);
      raft_->ReadIndex(context);
    }
  }
}

void Node::HandleArrival(SnapshotArrival& arrival) {
  IncomingSnapshot& s = arrival.snapshot;
  if (s.index <= raft_->commit()) {
    arrival.waiter->Finish(Status::OK());  // caught up by other means
    return;
  }
  // Anything Raft still wants stored refers to the old log, so finish that first.
  ProcessReady();
  auto installed = std::make_shared<Waiter>();
  PushApply(InstallSnapshot{std::move(s.writer), installed});
  while (!installed->Wait(1000)) {
  }
  if (!installed->status.ok()) Die("installing a snapshot", installed->status);
  // The database now covers the snapshot. If the power fails before the log is rewritten, the
  // next start notices the mismatch and resets the log (Log::AlignWith).
  raft_->Restore(s.index, s.term, s.from);
  if (Status st = log_store_->Rewrite(hard_state_, raft_->log()); !st.ok()) {
    Die("rewriting the raft log", st);
  }
  {
    std::lock_guard lock(status_mu_);
    status_.snapshots_installed++;
  }
  arrival.waiter->Finish(Status::OK());
}

void Node::ProcessReady() {
  while (raft_->HasReady()) {
    raft::Ready ready = raft_->TakeReady();
    transport_->Send(std::move(ready.early_messages));
    if (ready.hard_state || !ready.entries.empty()) {
      if (ready.hard_state) hard_state_ = *ready.hard_state;
      if (Status s = log_store_->Save(ready.hard_state, ready.entries); !s.ok()) {
        Die("writing the raft log", s);
      }
    }
    transport_->Send(std::move(ready.messages));

    if (!ready.committed.empty()) {
      ApplyEntries task;
      task.waiters.reserve(ready.committed.size());
      for (const raft::Entry& e : ready.committed) {
        WaiterRef waiter;
        // A waiter belongs to one term; an entry from another leader at its index is not its.
        if (auto it = pending_writes_.find(e.index);
            it != pending_writes_.end() && e.term == pending_term_) {
          waiter = std::move(it->second);
          pending_writes_.erase(it);
        }
        task.waiters.push_back(std::move(waiter));
      }
      task.entries = ready.committed;
      PushApply(std::move(task));
    }
    // Read indexes never exceed the commit index, and the queue is processed in order, so by
    // the time the apply thread reaches this task everything the reads need is in place.
    ServeReads serve;
    for (const auto& read : ready.reads) {
      auto it = pending_reads_.find(read.context);
      if (it == pending_reads_.end()) continue;
      serve.waiters.insert(serve.waiters.end(), it->second.begin(), it->second.end());
      pending_reads_.erase(it);
    }
    if (!serve.waiters.empty()) PushApply(std::move(serve));
    for (uint64_t context : ready.failed_reads) {
      auto it = pending_reads_.find(context);
      if (it == pending_reads_.end()) continue;
      for (auto& w : it->second) w->Finish(Status::Unavailable("leadership is not confirmed"));
      pending_reads_.erase(it);
    }
    for (raft::NodeId to : ready.snapshot_targets) {
      std::unique_ptr<Store::Reader> reader;
      if (store_->NewReader(&reader).ok()) {
        transport_->SendSnapshot(to, std::move(reader));
        std::lock_guard lock(status_mu_);
        status_.snapshots_sent++;
      } else {
        Post([to](Inbox& in) { in.sent.push_back({to, false}); });
      }
    }
    raft_->Advance(ready);
  }
}

// Entries may only be dropped once the database holds their effects on stable storage.
void Node::CompactLog() {
  const raft::Log& log = raft_->log();
  const uint64_t durable = durable_applied_;
  if (durable < log.base_index() + 2 * options_.log_retention) return;
  raft_->CompactLog(durable - options_.log_retention);
  if (Status s = log_store_->Rewrite(hard_state_, log); !s.ok()) Die("compacting the raft log", s);
}

void Node::FailPending(const char* reason) {
  for (auto& [index, waiter] : pending_writes_) waiter->Finish(Status::Unavailable(reason));
  pending_writes_.clear();
}

void Node::PublishStatus() {
  std::lock_guard lock(status_mu_);
  status_.id = raft_->id();
  status_.role = raft::RoleName(raft_->role());
  status_.leader = raft_->leader();
  status_.term = raft_->term();
  status_.commit = raft_->commit();
  status_.log_first = raft_->log().base_index() + 1;
  status_.log_last = raft_->log().last_index();
  status_.log_syncs = log_store_->syncs();
  status_.peers.clear();
  if (raft_->role() != raft::Role::kLeader) return;
  for (const auto& [id, p] : raft_->progress()) {
    if (id == raft_->id()) continue;
    static constexpr const char* kStates[] = {"probe", "replicate", "snapshot"};
    status_.peers.push_back({id, p.match, kStates[static_cast<int>(p.state)], p.active});
  }
}

// ---------------------------------------------------------------------------------------------
// Apply thread

void Node::PushApply(ApplyTask task) {
  std::lock_guard lock(apply_mu_);
  apply_queue_.push_back(std::move(task));
  apply_cv_.notify_one();
}

void Node::ApplyLoop() {
  uint64_t unsynced = 0;
  std::vector<bool> applied;
  while (true) {
    ApplyTask task;
    {
      std::unique_lock lock(apply_mu_);
      apply_cv_.wait(lock, [&] { return apply_stopping_ || !apply_queue_.empty(); });
      if (apply_queue_.empty()) return;
      task = std::move(apply_queue_.front());
      apply_queue_.pop_front();
    }
    if (auto* work = std::get_if<ApplyEntries>(&task)) {
      if (Status s = store_->Apply(work->entries, &applied); !s.ok()) Die("applying entries", s);
      for (size_t i = 0; i < work->waiters.size(); i++) {
        if (work->waiters[i]) work->waiters[i]->Finish(Status::OK(), applied[i]);
      }
      unsynced += work->entries.size();
      if (unsynced >= kSyncEveryEntries) {
        uint64_t durable;
        if (Status s = store_->Sync(&durable); !s.ok()) Die("syncing the database", s);
        durable_applied_ = durable;
        unsynced = 0;
      }
    } else if (auto* reads = std::get_if<ServeReads>(&task)) {
      for (auto& w : reads->waiters) w->Finish(Status::OK());
    } else if (auto* install = std::get_if<InstallSnapshot>(&task)) {
      Status s = store_->Install(std::move(install->writer));
      if (s.ok()) durable_applied_ = store_->applied_index();
      install->waiter->Finish(s);
    }
  }
}

}  // namespace strata::server
