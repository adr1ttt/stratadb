// Runs a real three-node cluster, kills and partitions nodes at random while clients hammer a
// few keys, and then checks that the recorded history is linearizable and that every replica
// ended up with identical data.

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <thread>

#include "client/client.h"
#include "common/flags.h"
#include "common/json.h"
#include "control/cluster.h"
#include "verify/linearizability.h"

namespace {

using namespace strata;
using Clock = std::chrono::steady_clock;
using verify::Operation;

constexpr char kUsage[] =
    "usage: strata-chaos [--seconds N] [--clients N] [--keys N] [--seed N] [--data DIR]\n"
    "                    [--base-port N] [--fault-ms N] [--json FILE]\n";

int64_t NowMicros() {
  return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now().time_since_epoch())
      .count();
}

struct Recorded {
  int key;
  Operation op;
};

void RunClient(int id, const std::vector<Endpoint>& endpoints, int keys, uint64_t seed,
               const std::atomic<bool>& stop, std::vector<Recorded>* out) {
  std::mt19937_64 rng(seed);
  Client client(endpoints, 5000);
  int64_t counter = 0;
  std::map<int, int64_t> seen;  // latest value observed, a plausible guess for compare-and-set
  while (!stop) {
    const int key = static_cast<int>(rng() % static_cast<uint64_t>(keys));
    const std::string name = "chaos/" + std::to_string(key);
    const int64_t fresh = (int64_t{id} + 1) * 1'000'000'000 + ++counter;
    Operation op;
    op.client = id;
    op.start = NowMicros();
    Status s;
    const uint64_t dice = rng() % 10;
    if (dice < 5) {
      std::string value;
      s = client.Get(name, &value);
      op.kind = Operation::Kind::kRead;
      if (s.ok()) op.value = std::stoll(value);
      if (s.IsNotFound()) s = Status::OK();
      if (!s.ok()) continue;  // a failed read says nothing
      seen[key] = op.value;
    } else if (dice < 8) {
      s = client.Put(name, std::to_string(fresh));
      op.kind = Operation::Kind::kWrite;
      op.value = fresh;
    } else if (dice < 9) {
      s = client.Delete(name);
      op.kind = Operation::Kind::kWrite;
      op.value = 0;
    } else {
      op.kind = Operation::Kind::kCompareAndSet;
      op.expected = seen[key];
      op.value = fresh;
      std::optional<std::string> expected;
      if (op.expected != 0) expected = std::to_string(op.expected);
      s = client.CompareAndSet(name, expected, std::to_string(fresh), &op.succeeded);
    }
    op.end = NowMicros();
    op.unknown = !s.ok();
    out->push_back({key, op});
  }
}

bool ReplicasAgree(control::LocalCluster& cluster, std::string* summary) {
  for (int attempt = 0; attempt < 100; attempt++) {
    std::vector<std::string> digests;
    for (const Endpoint& e : cluster.endpoints()) {
      net::HttpClient http(e.host, e.http_port);
      net::HttpClient::Reply reply;
      if (http.Do("GET", "/v1/debug/digest", {}, "", 2000, &reply).ok()) {
        digests.push_back(reply.body);
      }
    }
    if (digests.size() == cluster.endpoints().size() &&
        std::equal(digests.begin() + 1, digests.end(), digests.begin())) {
      *summary = digests[0];
      return true;
    }
    if (!digests.empty()) *summary = digests[0] + " vs " + digests.back();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  return false;
}

}  // namespace

int main(int argc, char** argv) {
  Flags flags(argc, argv, kUsage);
  const int seconds = static_cast<int>(flags.Int("seconds", 30));
  const int clients = static_cast<int>(flags.Int("clients", 8));
  const int keys = static_cast<int>(flags.Int("keys", 5));
  const int fault_ms = static_cast<int>(flags.Int("fault-ms", 700));
  const auto seed = static_cast<uint64_t>(flags.Int("seed", std::random_device{}()));
  const std::string json_path = flags.Str("json", "");
  control::ClusterOptions options;
  options.data_dir = flags.Str(
      "data", (std::filesystem::temp_directory_path() / ("strata-chaos-" + std::to_string(getpid())))
                  .string());
  options.base_port = static_cast<uint16_t>(flags.Int("base-port", 7300));
  // Small limits push log compaction, snapshots, flushes and compactions into a short run.
  options.extra_args = {"--log-retention", "500", "--memtable-mb", "1"};
  flags.Finish();

  std::printf("seed %llu, %d s, %d clients on %d keys\n", static_cast<unsigned long long>(seed),
              seconds, clients, keys);
  control::LocalCluster cluster(options);
  if (Status s = cluster.StartAll(); !s.ok()) {
    std::fprintf(stderr, "%s\n", s.ToString().c_str());
    return 1;
  }
  if (!cluster.WaitForLeader(10000)) {
    std::fprintf(stderr, "no leader elected, see %s\n", options.data_dir.c_str());
    return 1;
  }

  std::atomic<bool> stop{false};
  std::vector<std::vector<Recorded>> logs(static_cast<size_t>(clients));
  std::vector<std::thread> threads;
  for (int i = 0; i < clients; i++) {
    threads.emplace_back(RunClient, i, cluster.endpoints(), keys, seed + 1 + i, std::cref(stop),
                         &logs[static_cast<size_t>(i)]);
  }

  std::mt19937_64 rng(seed);
  int kills = 0, partitions = 0, full_outages = 0;
  const auto end = Clock::now() + std::chrono::seconds(seconds);
  auto pause = [&](int ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(ms / 2 + rng() % static_cast<uint64_t>(ms)));
  };
  while (Clock::now() < end) {
    pause(fault_ms);
    const auto id = static_cast<uint32_t>(1 + rng() % 3);
    const uint64_t dice = rng() % 10;
    if (dice < 6) {
      cluster.Kill(id);
      kills++;
      pause(fault_ms);
      (void)cluster.Start(id);
    } else if (dice < 9) {
      (void)cluster.Isolate(id, true);
      partitions++;
      pause(fault_ms * 2);
      (void)cluster.Isolate(id, false);
    } else {
      for (uint32_t each : cluster.ids()) cluster.Kill(each);
      full_outages++;
      kills += 3;
      (void)cluster.StartAll();
    }
  }
  stop = true;
  for (auto& t : threads) t.join();

  std::map<int, std::vector<Operation>> by_key;
  size_t operations = 0, unknown = 0;
  for (const auto& log : logs) {
    for (const Recorded& r : log) {
      by_key[r.key].push_back(r.op);
      operations++;
      unknown += r.op.unknown;
    }
  }
  bool linearizable = true;
  for (const auto& [key, history] : by_key) {
    if (!verify::IsLinearizable(history)) {
      std::printf("key %d: history of %zu operations is NOT linearizable\n", key, history.size());
      linearizable = false;
    }
  }
  std::string digest;
  const bool agree = ReplicasAgree(cluster, &digest);

  std::printf("%zu operations (%zu with unknown outcome), %d kills, %d partitions, %d full outages\n",
              operations, unknown, kills, partitions, full_outages);
  std::printf("linearizable: %s\nreplicas identical: %s %s\n", linearizable ? "yes" : "NO",
              agree ? "yes" : "NO", digest.c_str());
  if (!json_path.empty()) {
    JsonWriter json;
    json.BeginObject().Key("seed").Int(seed).Key("seconds").Int(static_cast<uint64_t>(seconds));
    json.Key("operations").Int(operations).Key("unknown").Int(unknown);
    json.Key("kills").Int(static_cast<uint64_t>(kills));
    json.Key("partitions").Int(static_cast<uint64_t>(partitions));
    json.Key("full_outages").Int(static_cast<uint64_t>(full_outages));
    json.Key("linearizable").Bool(linearizable).Key("replicas_identical").Bool(agree).EndObject();
    std::ofstream(json_path) << json.str() << "\n";
  }
  if (linearizable && agree) {
    for (uint32_t id : cluster.ids()) cluster.Kill(id);
    std::filesystem::remove_all(options.data_dir);
    return 0;
  }
  std::printf("data kept in %s\n", options.data_dir.c_str());
  return 1;
}
