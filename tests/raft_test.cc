// Runs whole clusters inside one thread on a virtual clock. The network drops, delays,
// duplicates and reorders messages and splits into partitions; machines lose power between any
// two steps. Everything follows from the seed, so a failure can be replayed exactly.

#include <algorithm>
#include <cstdlib>
#include <map>
#include <random>
#include <set>

#include "raft/raft.h"
#include "test_util.h"

namespace strata::raft {
namespace {

struct Faults {
  double drop = 0;
  double duplicate = 0;
  int max_delay = 1;
  double crash = 0;      // per node per step
  double partition = 0;  // per step
};

class Cluster {
 public:
  Cluster(int size, uint64_t seed) : rng_(seed), seed_(seed) {
    for (int i = 1; i <= size; i++) ids_.push_back(static_cast<NodeId>(i));
    for (NodeId id : ids_) Boot(id);
  }

  void SetFaults(const Faults& f) { faults_ = f; }

  void Heal() {
    faults_ = {};
    side_.clear();
    for (NodeId id : ids_) {
      if (!nodes_[id].raft) Boot(id);
    }
  }

  void Run(int steps) {
    for (int i = 0; i < steps && error.empty(); i++) StepOnce();
  }

  void StepOnce() {
    now_++;
    if (Chance(faults_.partition)) {
      side_.clear();
      if (Chance(0.6)) {
        for (NodeId id : ids_) side_[id] = static_cast<int>(rng_() % 2);
      }
    }
    for (NodeId id : ids_) {
      Node& n = nodes_[id];
      if (!n.raft) {
        if (now_ >= n.restart_at) Boot(id);
      } else if (Chance(faults_.crash)) {
        Kill(id);
      }
    }
    // Deliver everything due now, in random order.
    std::vector<Message> due;
    for (auto it = wire_.begin(); it != wire_.end() && it->first <= now_;) {
      due.push_back(std::move(it->second));
      it = wire_.erase(it);
    }
    std::shuffle(due.begin(), due.end(), rng_);
    for (Message& m : due) {
      Node& to = nodes_[m.to];
      if (!to.raft || !Connected(m.from, m.to)) continue;
      Message decoded;
      if (!DecodeMessage(EncodeMessage(m), &decoded).ok()) return Fail("codec round trip");
      to.raft->Step(std::move(decoded));
      if (rng_() % 2 == 0) Process(m.to);
    }
    DeliverSnapshots();
    for (NodeId id : ids_) {
      if (!nodes_[id].raft) continue;
      nodes_[id].raft->Tick();
      Process(id);
    }
  }

  // Proposes on whichever node believes it is leading (there may be two).
  bool Propose() {
    for (NodeId id : ids_) {
      Node& n = nodes_[id];
      if (!n.raft || n.raft->role() != Role::kLeader || Chance(0.3)) continue;
      if (n.raft->Propose("cmd" + std::to_string(++proposals_))) return true;
    }
    return false;
  }

  void Read() {
    for (NodeId id : ids_) {
      Node& n = nodes_[id];
      if (!n.raft || n.raft->role() != Role::kLeader) continue;
      const uint64_t context = ++reads_issued_;
      read_floor_[context] = chosen_.empty() ? 0 : chosen_.rbegin()->first;
      n.raft->ReadIndex(context);
    }
  }

  Raft* Leader() {
    Raft* best = nullptr;
    for (NodeId id : ids_) {
      Raft* r = nodes_[id].raft.get();
      if (r && r->role() == Role::kLeader && (!best || r->term() > best->term())) best = r;
    }
    return best;
  }

  Raft* Get(NodeId id) { return nodes_[id].raft.get(); }
  void Isolate(NodeId id) {
    side_.clear();
    side_[id] = 1;
  }
  void Kill(NodeId id) {
    Node& n = nodes_[id];
    n.raft.reset();
    // The state machine loses whatever it had not synced; the log fills the gap on restart.
    n.applied.resize(n.synced_applied);
    n.restart_at = now_ + 5 + static_cast<int>(rng_() % 60);
    crashes++;
  }
  void KeepDown(NodeId id) { nodes_[id].restart_at = INT32_MAX; }

  bool Converged() {
    for (NodeId id : ids_) {
      if (!nodes_[id].raft || nodes_[id].applied != nodes_[ids_[0]].applied) return false;
    }
    return true;
  }

  std::string Describe() {
    std::string out;
    for (NodeId id : ids_) {
      Node& n = nodes_[id];
      out += "node " + std::to_string(id);
      if (n.raft) {
        out += std::string(" ") + RoleName(n.raft->role()) + " term " +
               std::to_string(n.raft->term()) + " commit " + std::to_string(n.raft->commit()) +
               " log " + std::to_string(n.raft->log().base_index()) + ".." +
               std::to_string(n.raft->log().last_index());
        for (const auto& [peer, p] : n.raft->progress()) {
          out += " [" + std::to_string(peer) + ": state " + std::to_string(int(p.state)) +
                 " match " + std::to_string(p.match) + " next " + std::to_string(p.next) + "]";
        }
      }
      out += " applied " + std::to_string(n.applied.size()) + "\n";
    }
    return out;
  }

  size_t chosen() const { return chosen_.size(); }

  std::string error;
  int crashes = 0;
  int elections = 0;
  int snapshots = 0;
  int reads_served = 0;

 private:
  struct Node {
    std::unique_ptr<Raft> raft;
    int restart_at = 0;
    // What is on disk.
    HardState hard_state;
    uint64_t base_index = 0;
    uint64_t base_term = 0;
    std::vector<Entry> log;
    // State machine: the list of entries applied so far.
    std::vector<Entry> applied;
    size_t synced_applied = 0;
    std::vector<Ready::Read> waiting_reads;
  };

  struct SnapshotInFlight {
    NodeId from, to;
    std::vector<Entry> state;
    int arrives;
  };

  bool Chance(double p) { return p > 0 && std::uniform_real_distribution<>(0, 1)(rng_) < p; }
  bool Connected(NodeId a, NodeId b) { return side_[a] == side_[b]; }
  void Fail(const std::string& what) {
    if (error.empty()) {
      error = "seed " + std::to_string(seed_) + ", step " + std::to_string(now_) + ": " + what;
    }
  }

  void Boot(NodeId id) {
    Node& n = nodes_[id];
    Config c;
    c.id = id;
    c.peers = ids_;
    c.seed = rng_();
    c.max_append_bytes = 200;
    c.max_inflight_appends = 4;
    Log log(n.base_index, n.base_term, n.log);
    if (!n.applied.empty()) log.AlignWith(n.applied.size(), n.applied.back().term);
    if (log.base_index() != n.base_index) {
      n.base_index = log.base_index();
      n.base_term = log.base_term();
      n.log.clear();
    }
    n.raft = std::make_unique<Raft>(c, n.hard_state, std::move(log), n.applied.size());
    n.waiting_reads.clear();
  }

  void Transmit(std::vector<Message>& messages) {
    for (Message& m : messages) {
      const int copies = Chance(faults_.duplicate) ? 2 : 1;
      for (int i = 0; i < copies; i++) {
        if (Chance(faults_.drop)) continue;
        wire_.emplace(now_ + 1 + static_cast<int>(rng_() % faults_.max_delay), m);
      }
    }
  }

  void Process(NodeId id) {
    Node& n = nodes_[id];
    while (n.raft && n.raft->HasReady()) {
      if (n.raft->role() == Role::kLeader) {
        auto [it, fresh] = leaders_.emplace(n.raft->term(), id);
        if (fresh) elections++;
        if (it->second != id) return Fail("two leaders in one term");
      }
      Ready r = n.raft->TakeReady();
      Transmit(r.early_messages);
      if (Chance(faults_.crash)) return Kill(id);

      if (r.hard_state) n.hard_state = *r.hard_state;
      if (!r.entries.empty()) {
        const uint64_t first = r.entries.front().index;
        if (first > n.base_index + n.log.size() + 1) return Fail("hole in stored log");
        n.log.resize(first - n.base_index - 1);
        n.log.insert(n.log.end(), r.entries.begin(), r.entries.end());
      }
      if (Chance(faults_.crash)) return Kill(id);

      Transmit(r.messages);
      for (const Entry& e : r.committed) {
        if (e.index != n.applied.size() + 1) return Fail("applied out of order");
        auto [it, fresh] = chosen_.emplace(e.index, e);
        if (!fresh && !(it->second == e)) return Fail("two values chosen for one index");
        n.applied.push_back(e);
      }
      n.waiting_reads.insert(n.waiting_reads.end(), r.reads.begin(), r.reads.end());
      std::erase_if(n.waiting_reads, [&](const Ready::Read& read) {
        if (read.index > n.applied.size()) return false;
        if (n.applied.size() < read_floor_[read.context]) Fail("stale read");
        reads_served++;
        return true;
      });
      for (NodeId target : r.snapshot_targets) {
        snapshots_.push_back({id, target, n.applied, now_ + 3 + static_cast<int>(rng_() % 5)});
        snapshots++;
      }
      n.raft->Advance(r);

      if (rng_() % 8 == 0) n.synced_applied = n.applied.size();
      if (n.synced_applied > n.base_index + 20) {
        const uint64_t to = n.synced_applied - 5;
        n.raft->CompactLog(to);
        n.base_term = n.log[to - n.base_index - 1].term;
        n.log.erase(n.log.begin(), n.log.begin() + static_cast<std::ptrdiff_t>(to - n.base_index));
        n.base_index = to;
      }
    }
  }

  void DeliverSnapshots() {
    std::vector<SnapshotInFlight> later;
    for (SnapshotInFlight& s : snapshots_) {
      if (s.arrives > now_) {
        later.push_back(std::move(s));
        continue;
      }
      Node& to = nodes_[s.to];
      const bool ok = to.raft && Connected(s.from, s.to) && !Chance(faults_.drop);
      if (ok && s.state.size() > to.raft->commit()) {
        to.applied = s.state;
        to.synced_applied = s.state.size();
        const Entry& last = s.state.back();
        if (Chance(faults_.crash * 20)) {
          Kill(s.to);
        } else {
          to.raft->Restore(last.index, last.term, s.from);
          const Log& log = to.raft->log();
          to.base_index = log.base_index();
          to.base_term = log.base_term();
          to.log = log.last_index() > log.base_index()
                       ? log.Slice(log.base_index() + 1, UINT64_MAX)
                       : std::vector<Entry>();
          Process(s.to);
        }
      }
      if (nodes_[s.from].raft) nodes_[s.from].raft->ReportSnapshot(s.to, ok);
    }
    snapshots_ = std::move(later);
  }

  std::mt19937_64 rng_;
  const uint64_t seed_;
  std::vector<NodeId> ids_;
  std::map<NodeId, Node> nodes_;
  std::map<NodeId, int> side_;
  std::multimap<int, Message> wire_;
  std::vector<SnapshotInFlight> snapshots_;
  Faults faults_;
  int now_ = 0;

  std::map<uint64_t, Entry> chosen_;    // what the cluster agreed on, by index
  std::map<uint64_t, NodeId> leaders_;  // by term
  std::map<uint64_t, uint64_t> read_floor_;
  uint64_t proposals_ = 0;
  uint64_t reads_issued_ = 0;
};

TEST(Raft, ElectsOneLeaderAndReplicates) {
  Cluster c(3, 1);
  c.Run(60);
  ASSERT_NE(c.Leader(), nullptr);
  for (int i = 0; i < 100; i++) {
    c.Propose();
    c.StepOnce();
  }
  c.Run(20);
  EXPECT_TRUE(c.error.empty()) << c.error;
  EXPECT_TRUE(c.Converged());
  EXPECT_GE(c.chosen(), 60u);
}

TEST(Raft, SingleNodeCommitsAlone) {
  Cluster c(1, 1);
  c.Run(30);
  ASSERT_TRUE(c.Propose() || c.Propose() || c.Propose());
  c.Read();
  c.Run(2);
  EXPECT_GE(c.chosen(), 2u);
  EXPECT_EQ(c.reads_served, 1);
}

TEST(Raft, MinorityCannotCommit) {
  Cluster c(3, 7);
  c.Run(60);
  const NodeId leader = c.Leader()->id();
  c.Isolate(leader);
  const size_t before = c.chosen();
  c.Get(leader)->Propose("lost");
  c.Run(3);
  EXPECT_EQ(c.chosen(), before);
  c.Run(100);
  ASSERT_NE(c.Leader(), nullptr);
  EXPECT_NE(c.Leader()->id(), leader);
  EXPECT_NE(c.Get(leader)->role(), Role::kLeader) << "a cut off leader must step down";
  EXPECT_TRUE(c.error.empty()) << c.error;
}

TEST(Raft, ReturningNodeDoesNotDisturbTheLeader) {
  Cluster c(3, 11);
  c.Run(60);
  const NodeId leader = c.Leader()->id();
  const uint64_t term = c.Leader()->term();
  const NodeId outsider = leader % 3 + 1;
  c.Isolate(outsider);
  c.Run(500);
  EXPECT_EQ(c.Get(outsider)->term(), term) << "pre-vote must keep the term from inflating";
  c.Heal();
  c.Run(50);
  EXPECT_EQ(c.Leader()->id(), leader);
  EXPECT_EQ(c.Leader()->term(), term);
}

TEST(Raft, LaggingNodeCatchesUpFromSnapshot) {
  Cluster c(3, 5);
  c.Run(60);
  const NodeId down = c.Leader()->id() % 3 + 1;
  c.Kill(down);
  c.KeepDown(down);
  for (int i = 0; i < 400; i++) {
    c.Propose();
    c.StepOnce();
  }
  EXPECT_EQ(c.snapshots, 0);
  c.Heal();
  c.Run(100);
  EXPECT_TRUE(c.error.empty()) << c.error;
  EXPECT_GT(c.snapshots, 0);
  EXPECT_TRUE(c.Converged());
}

Config ThreeNodes() {
  Config c;
  c.id = 1;
  c.peers = {1, 2, 3};
  return c;
}

void Drain(Raft* raft) {
  while (raft->HasReady()) raft->Advance(raft->TakeReady());
}

// The situation from figure 8 of the Raft paper: an entry from an older term sits on a majority,
// yet another candidate could still overwrite it, so it must not be treated as committed.
TEST(Raft, OldTermEntriesAreNotCommittedByCounting) {
  Raft raft(ThreeNodes(), {2, kNoNode}, Log(0, 0, {{1, 1, "old"}}), 0);
  while (raft.role() == Role::kFollower) raft.Tick();
  Drain(&raft);
  Message m;
  m.from = 2;
  m.to = 1;
  m.type = MessageType::kPreVoteReply;
  m.term = 3;
  raft.Step(m);
  Drain(&raft);
  m.type = MessageType::kVoteReply;
  raft.Step(m);
  Drain(&raft);
  ASSERT_EQ(raft.role(), Role::kLeader);

  m.type = MessageType::kAppendReply;
  m.index = 1;
  raft.Step(m);
  EXPECT_EQ(raft.commit(), 0u);
  m.index = 2;  // the leader's own entry carries the old one with it
  raft.Step(m);
  EXPECT_EQ(raft.commit(), 2u);
}

TEST(Raft, SnapshotKeepsAcknowledgedEntriesAfterIt) {
  Raft raft(ThreeNodes(), {1, kNoNode}, Log(0, 0, {{1, 1, "a"}, {2, 1, "b"}, {3, 1, "c"}}), 0);
  raft.Restore(2, 1, 2);
  EXPECT_EQ(raft.commit(), 2u);
  EXPECT_EQ(raft.log().last_index(), 3u);
  raft.Restore(5, 2, 2);
  EXPECT_EQ(raft.log().last_index(), 5u);
  EXPECT_EQ(raft.log().last_term(), 2u);
}

TEST(Raft, LogOverruledBySnapshotIsDiscardedOnRestart) {
  const std::vector<Entry> entries = {{1, 1, "a"}, {2, 1, "b"}, {3, 1, "c"}};
  Log agrees(0, 0, entries);
  agrees.AlignWith(2, 1);
  EXPECT_EQ(agrees.last_index(), 3u);
  Log overruled(0, 0, entries);
  overruled.AlignWith(2, 5);
  EXPECT_EQ(overruled.base_index(), 2u);
  EXPECT_EQ(overruled.last_index(), 2u);
  EXPECT_EQ(overruled.last_term(), 5u);
}

// Splits the seeds into shards so that ctest can run them in parallel.
class Chaos : public ::testing::TestWithParam<int> {};

TEST_P(Chaos, SafetyHoldsAndClusterRecovers) {
  const char* env = std::getenv("STRATA_RAFT_SEEDS");
  const int seeds = env != nullptr ? std::atoi(env) : 100;
  int crashes = 0, elections = 0, snapshots = 0, reads = 0;
  size_t chosen = 0;
  for (int i = 0; i < seeds; i++) {
    const uint64_t seed = static_cast<uint64_t>(GetParam()) * 1000003 + i;
    std::mt19937_64 rng(seed);
    Cluster c(rng() % 3 == 0 ? 5 : 3, seed);
    Faults f;
    f.drop = 0.01 * static_cast<double>(rng() % 25);
    f.duplicate = 0.01 * static_cast<double>(rng() % 10);
    f.max_delay = 1 + static_cast<int>(rng() % 6);
    f.crash = 0.0005 * static_cast<double>(rng() % 6);
    f.partition = 0.002 * static_cast<double>(rng() % 6);
    c.SetFaults(f);
    for (int step = 0; step < 2000 && c.error.empty(); step++) {
      if (rng() % 2) c.Propose();
      if (rng() % 8 == 0) c.Read();
      c.StepOnce();
    }
    c.Heal();
    c.Run(400);
    ASSERT_TRUE(c.error.empty()) << c.error;
    ASSERT_NE(c.Leader(), nullptr) << "seed " << seed;
    const size_t before = c.chosen();
    while (!c.Propose()) {
    }
    c.Run(30);
    ASSERT_GT(c.chosen(), before) << "no progress after healing, seed " << seed;
    ASSERT_TRUE(c.Converged()) << "seed " << seed << "\n" << c.Describe();
    crashes += c.crashes;
    elections += c.elections;
    snapshots += c.snapshots;
    reads += c.reads_served;
    chosen += c.chosen();
  }
  std::printf("%d clusters: %d crashes, %d elections, %d snapshots, %zu commits, %d reads\n", seeds,
              crashes, elections, snapshots, chosen, reads);
}

INSTANTIATE_TEST_SUITE_P(Shards, Chaos, ::testing::Range(1, 5));

}  // namespace
}  // namespace strata::raft
