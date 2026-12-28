#include <algorithm>
#include <random>
#include <thread>

#include "client/client.h"
#include "common/json.h"
#include "crash_env.h"
#include "net/http.h"
#include "raft/log_store.h"
#include "server/api.h"
#include "server/node.h"
#include "server/store.h"
#include "test_util.h"

namespace strata::server {
namespace {

Options TinyStorage(Env* env = nullptr) {
  Options o;
  o.env = env;
  o.memtable_size = 16 << 10;
  o.target_file_size = 8 << 10;
  o.level1_size = 32 << 10;
  o.block_size = 512;
  return o;
}

raft::Entry MakeEntry(uint64_t index, const Command& c, uint64_t term = 1) {
  return {index, term, c.Encode()};
}

Command Put(std::string key, std::string value, uint64_t client = 0, uint64_t sequence = 0) {
  Command c;
  c.key = std::move(key);
  c.value = std::move(value);
  c.client = client;
  c.sequence = sequence;
  return c;
}

TEST(Json, RoundTrip) {
  const std::string text = JsonWriter()
                               .BeginObject()
                               .Key("a\"b")
                               .String("line\n\xff\xc3\xa9")
                               .Key("n")
                               .Int(42)
                               .Key("list")
                               .BeginArray()
                               .Bool(true)
                               .Double(1.5)
                               .EndArray()
                               .EndObject()
                               .str();
  JsonValue v;
  ASSERT_TRUE(ParseJson(text, &v)) << text;
  EXPECT_EQ(v["a\"b"].string, "line\n\xef\xbf\xbd\xc3\xa9");
  EXPECT_EQ(v["n"].AsInt(), 42u);
  EXPECT_EQ(v["list"].array[1].number, 1.5);
  EXPECT_FALSE(ParseJson("{\"a\":}", &v));
  EXPECT_FALSE(ParseJson("[1,2", &v));
  EXPECT_FALSE(ParseJson(std::string(1000, '['), &v));
}

TEST(Http, ServesRequestsOverOneConnection) {
  net::HttpServer server;
  ASSERT_OK(server.Start("127.0.0.1", 0, [](const net::HttpRequest& r, net::HttpResponse* out) {
    out->body = r.method + " " + net::UrlDecode(r.path, false) + " " + r.Query("q") + " " + r.body;
  }));
  net::HttpClient client("127.0.0.1", server.port());
  net::HttpClient::Reply reply;
  for (int i = 0; i < 3; i++) {
    ASSERT_OK(client.Do("PUT", "/" + net::UrlEncode("a b/%") + "?q=x%20y", {}, "body", 1000, &reply));
    EXPECT_EQ(reply.status, 200);
    EXPECT_EQ(reply.body, "PUT /a b/% x y body");
  }
}

TEST(Http, RejectsMalformedRequests) {
  net::HttpServer server;
  ASSERT_OK(server.Start("127.0.0.1", 0, [](const net::HttpRequest&, net::HttpResponse*) {}));
  for (const char* request : {"nonsense\r\n\r\n", "GET / HTTP/1.1\r\nContent-Length: -5\r\n\r\n",
                              "GET / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"}) {
    net::Socket s;
    ASSERT_OK(net::Socket::Connect("127.0.0.1", server.port(), 1000, &s));
    s.SetTimeout(1000);
    ASSERT_TRUE(s.WriteAll(request));
    char buf[12];
    ASSERT_TRUE(s.ReadExactly(buf, 12)) << request;
    EXPECT_EQ(std::string(buf, 12), "HTTP/1.1 400") << request;
  }
}

TEST(Store, AppliesRetriedCommandOnce) {
  TempDir dir;
  std::unique_ptr<Store> store;
  ASSERT_OK(Store::Open(TinyStorage(), dir / "", &store));
  std::vector<bool> applied;
  Command swap = Put("k", "2", 7, 2);
  swap.op = Op::kCompareAndSet;
  swap.expected = "1";
  ASSERT_OK(store->Apply({MakeEntry(1, Put("k", "1", 7, 1)), MakeEntry(2, swap),
                          MakeEntry(3, Put("k", "3", 9, 1)), MakeEntry(4, swap)},
                         &applied));
  EXPECT_EQ(applied, (std::vector<bool>{true, true, true, true}));
  std::string v;
  ASSERT_OK(store->Get("k", &v));
  EXPECT_EQ(v, "3") << "the retry must repeat the answer, not the effect";

  // Sessions are part of the replicated state, so they survive a restart.
  store.reset();
  ASSERT_OK(Store::Open(TinyStorage(), dir / "", &store));
  EXPECT_EQ(store->applied_index(), 4u);
  ASSERT_OK(store->Apply({MakeEntry(5, Put("k", "1", 7, 1))}, &applied));
  ASSERT_OK(store->Get("k", &v));
  EXPECT_EQ(v, "3");
}

TEST(Store, SnapshotCarriesDataSessionsAndPosition) {
  TempDir a, b;
  std::unique_ptr<Store> from, to;
  ASSERT_OK(Store::Open(TinyStorage(), a / "", &from));
  ASSERT_OK(Store::Open(TinyStorage(), b / "", &to));
  std::vector<bool> applied;
  std::vector<raft::Entry> entries;
  for (uint64_t i = 1; i <= 2000; i++) entries.push_back(MakeEntry(i, Put(Key(i), "v", 5, i), 3));
  ASSERT_OK(from->Apply(entries, &applied));
  ASSERT_OK(to->Apply({MakeEntry(1, Put("stale", "x"))}, &applied));

  std::unique_ptr<Store::Reader> reader;
  std::unique_ptr<Store::Writer> writer;
  ASSERT_OK(from->NewReader(&reader));
  ASSERT_OK(to->NewWriter(&writer));
  ASSERT_OK(from->Apply({MakeEntry(2001, Put("later", "x"))}, &applied));
  std::string chunk;
  while (true) {
    ASSERT_OK(reader->Next(1000, &chunk));
    if (chunk.empty()) break;
    ASSERT_OK(writer->Add(chunk));
  }
  ASSERT_OK(to->Install(std::move(writer)));
  to.reset();
  ASSERT_OK(Store::Open(TinyStorage(), b / "", &to));
  EXPECT_EQ(to->applied_index(), 2000u);
  EXPECT_EQ(to->applied_term(), 3u);
  std::string v;
  EXPECT_TRUE(to->Get("stale", &v).IsNotFound());
  EXPECT_TRUE(to->Get("later", &v).IsNotFound());
  ASSERT_OK(to->Get(Key(2000), &v));
  ASSERT_OK(to->Apply({MakeEntry(2001, Put(Key(1), "repeat", 5, 1))}, &applied));
  ASSERT_OK(to->Get(Key(1), &v));
  EXPECT_EQ(v, "v");
}

// A replica syncs its Raft log but lets the database lag behind. Cuts the power anywhere in
// that arrangement, including log compaction, and checks that log plus database always add up
// to every entry the replica had acknowledged.
TEST(Replica, PowerFailureNeverLosesAcknowledgedEntries) {
  uint64_t total = 0;
  for (uint64_t seed = 1; seed <= 300; seed++) {
    std::mt19937_64 rng(seed);
    CrashEnv env(seed);
    uint64_t acknowledged = 0;
    for (int life = 0; life < 6; life++) {
      env.CrashAfter(static_cast<int64_t>(20 + rng() % 600));
      std::unique_ptr<Store> store;
      std::unique_ptr<raft::LogStore> log_store;
      raft::HardState state;
      raft::Log log(0, 0, {});
      auto open = [&]() -> Status {
        STRATA_RETURN_IF_ERROR(env.CreateDir("/n"));
        STRATA_RETURN_IF_ERROR(Store::Open(TinyStorage(&env), "/n", &store));
        STRATA_RETURN_IF_ERROR(raft::LogStore::Open(&env, "/n", &log_store, &state, &log));
        return Status::OK();
      };
      auto run = [&]() -> Status {
        STRATA_RETURN_IF_ERROR(open());
        std::vector<bool> applied;
        std::vector<raft::Entry> missing;
        for (uint64_t i = store->applied_index() + 1; i <= log.last_index(); i++) {
          missing.push_back(log.At(i));
        }
        STRATA_RETURN_IF_ERROR(store->Apply(missing, &applied));
        while (true) {
          std::vector<raft::Entry> batch;
          for (uint64_t n = 1 + rng() % 5; n > 0; n--) {
            const uint64_t index = log.last_index() + 1;
            batch.push_back(MakeEntry(index, Put(Key(index), std::to_string(index), 1, index)));
            log.Append(batch.back());
          }
          STRATA_RETURN_IF_ERROR(log_store->Save(state, batch));
          acknowledged = log.last_index();
          STRATA_RETURN_IF_ERROR(store->Apply(batch, &applied));
          if (rng() % 10 == 0) {
            uint64_t durable;
            STRATA_RETURN_IF_ERROR(store->Sync(&durable));
            log.CompactTo(durable - std::min<uint64_t>(durable, rng() % 5));
            STRATA_RETURN_IF_ERROR(log_store->Rewrite(state, log));
          }
        }
      };
      EXPECT_FALSE(run().ok());
      env.Crash();
      store.reset();
      log_store.reset();
      env.Reboot();

      ASSERT_OK(open());
      const uint64_t applied_index = store->applied_index();
      ASSERT_GE(applied_index, log.base_index()) << "seed " << seed;
      ASSERT_GE(std::max(log.last_index(), applied_index), acknowledged) << "seed " << seed;
      std::string v;
      for (uint64_t i = 1; i <= applied_index; i++) ASSERT_OK(store->Get(Key(i), &v));
      ASSERT_TRUE(store->Get(Key(applied_index + 1), &v).IsNotFound());
      ASSERT_EQ(log.TermAt(applied_index).has_value(), true) << "seed " << seed;
      store.reset();
      log_store.reset();
    }
    total += acknowledged;
  }
  std::printf("%d power failures, %llu acknowledged entries, 0 lost\n", 300 * 6,
              static_cast<unsigned long long>(total));
}

// Three nodes in this process, talking over loopback TCP.
class ClusterTest : public ::testing::Test {
 protected:
  struct Member {
    std::unique_ptr<Node> node;
    std::unique_ptr<Api> api;
    std::unique_ptr<net::HttpServer> http;
  };

  void SetUp() override {
    // Let the kernel choose ports, then reuse the numbers.
    std::vector<std::unique_ptr<net::Listener>> holders;
    auto pick = [&] {
      holders.push_back(std::make_unique<net::Listener>());
      EXPECT_TRUE(holders.back()->Start("127.0.0.1", 0, [](net::Socket&) {}).ok());
      return holders.back()->port();
    };
    for (raft::NodeId id = 1; id <= 3; id++) peers_[id] = {"127.0.0.1", pick(), pick()};
    holders.clear();
    for (raft::NodeId id = 1; id <= 3; id++) StartNode(id);
  }

  void StartNode(raft::NodeId id) {
    NodeOptions o;
    o.id = id;
    o.data_dir = dir_ / ("n" + std::to_string(id));
    o.peers = peers_;
    o.tick_ms = 10;
    o.log_retention = 100;
    o.storage = TinyStorage();
    Member& m = members_[id];
    ASSERT_OK(Node::Start(o, &m.node));
    m.api = std::make_unique<Api>(m.node.get(), true);
    m.http = std::make_unique<net::HttpServer>();
    ASSERT_OK(m.http->Start("127.0.0.1", peers_[id].http_port,
                            [api = m.api.get()](const net::HttpRequest& r, net::HttpResponse* out) {
                              api->Handle(r, out);
                            }));
  }

  void StopNode(raft::NodeId id) {
    Member& m = members_[id];
    m.http.reset();
    m.api.reset();
    m.node.reset();
  }

  raft::NodeId WaitForLeader() {
    for (int i = 0; i < 1000; i++) {
      for (auto& [id, m] : members_) {
        if (m.node && m.node->GetStatus().role == "leader") return id;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ADD_FAILURE() << "no leader";
    return 0;
  }

  bool WaitUntilIdentical() {
    for (int i = 0; i < 500; i++) {
      std::set<std::pair<uint64_t, uint32_t>> digests;
      for (auto& [id, m] : members_) {
        uint64_t index, keys;
        uint32_t crc;
        if (m.node->store().Digest(&index, &crc, &keys).ok()) digests.insert({index, crc});
      }
      if (digests.size() == 1) return true;
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
  }

  std::vector<Endpoint> Endpoints() const {
    std::vector<Endpoint> out;
    for (const auto& [id, p] : peers_) out.push_back({id, p.host, p.http_port});
    return out;
  }

  TempDir dir_;
  std::map<raft::NodeId, PeerAddress> peers_;
  std::map<raft::NodeId, Member> members_;
};

TEST_F(ClusterTest, SurvivesLeaderLossAndCatchesUpFromSnapshot) {
  Client client(Endpoints());
  ASSERT_OK(client.Put("a key/with ?odd&chars", "value"));
  std::string v;
  ASSERT_OK(client.Get("a key/with ?odd&chars", &v));
  EXPECT_EQ(v, "value");
  bool applied;
  ASSERT_OK(client.CompareAndSet("cas", std::nullopt, "1", &applied));
  EXPECT_TRUE(applied);
  ASSERT_OK(client.CompareAndSet("cas", "wrong", "2", &applied));
  EXPECT_FALSE(applied);
  ASSERT_OK(client.CompareAndSet("cas", "1", "2", &applied));
  EXPECT_TRUE(applied);

  const raft::NodeId down = WaitForLeader();
  StopNode(down);
  std::vector<std::thread> writers;
  for (int t = 0; t < 8; t++) {
    writers.emplace_back([&, t] {
      Client c(Endpoints());
      for (int i = 0; i < 1500; i++) {
        Status s = c.Put(Key(static_cast<uint64_t>(t * 10000 + i)), std::to_string(i));
        ASSERT_TRUE(s.ok()) << s.ToString();
      }
    });
  }
  for (auto& t : writers) t.join();
  StartNode(down);
  EXPECT_TRUE(WaitUntilIdentical());
  EXPECT_GT(members_[down].node->GetStatus().snapshots_installed, 0u);
  std::string json;
  ASSERT_OK(client.Scan("key", Key(70000), 2, &json));
  EXPECT_EQ(json, "[{\"key\":\"" + Key(70000) + "\",\"value\":\"0\"},{\"key\":\"" + Key(70001) +
                      "\",\"value\":\"1\"}]");
}

TEST_F(ClusterTest, IsolatedLeaderRefusesToServeReads) {
  Client client(Endpoints());
  ASSERT_OK(client.Put("k", "old"));
  const raft::NodeId old_leader = WaitForLeader();
  members_[old_leader].node->SetIsolated(true);
  ASSERT_OK(client.Put("k", "new"));
  std::string v;
  EXPECT_FALSE(members_[old_leader].node->Get("k", &v).ok());
  members_[old_leader].node->SetIsolated(false);
  ASSERT_OK(client.Get("k", &v));
  EXPECT_EQ(v, "new");
  EXPECT_TRUE(WaitUntilIdentical());
}

}  // namespace
}  // namespace strata::server
