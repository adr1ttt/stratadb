// Measures a three-node cluster on this machine: replicated write and linearizable read
// throughput at several client counts, and how long writes stall when the leader is killed.

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <random>
#include <thread>

#include "client/client.h"
#include "common/flags.h"
#include "common/json.h"
#include "control/cluster.h"

namespace {

using namespace strata;
using Clock = std::chrono::steady_clock;

constexpr char kUsage[] =
    "usage: strata-cluster-bench [--seconds 10] [--failovers 20] [--base-port 7500]\n"
    "                            [--data DIR] [--json FILE]\n";
constexpr int kKeys = 100000;

struct Result {
  double ops = 0, p50_ms = 0, p99_ms = 0;
};

double Percentile(std::vector<double>& sorted, double p) {
  return sorted.empty() ? 0 : sorted[static_cast<size_t>(p * static_cast<double>(sorted.size() - 1))];
}

std::string RandomKey(std::mt19937_64& rng) {
  char key[17];
  std::snprintf(key, sizeof(key), "%016u", static_cast<unsigned>(rng() % kKeys));
  return key;
}

Result Run(const std::vector<Endpoint>& endpoints, int clients, int seconds,
           const std::function<bool(Client&, std::mt19937_64&)>& call) {
  std::vector<std::vector<double>> latencies(static_cast<size_t>(clients));
  std::vector<std::thread> threads;
  std::atomic<bool> failed{false};
  const auto start = Clock::now();
  const auto end = start + std::chrono::seconds(seconds);
  for (int t = 0; t < clients; t++) {
    threads.emplace_back([&, t] {
      Client client(endpoints);
      std::mt19937_64 rng(static_cast<uint64_t>(t) + 1);
      while (Clock::now() < end) {
        const auto begin = Clock::now();
        if (!call(client, rng)) failed = true;
        latencies[static_cast<size_t>(t)].push_back(
            std::chrono::duration<double, std::milli>(Clock::now() - begin).count());
      }
    });
  }
  for (auto& t : threads) t.join();
  const double elapsed = std::chrono::duration<double>(Clock::now() - start).count();
  if (failed) {
    std::fprintf(stderr, "a request failed\n");
    std::exit(1);
  }
  std::vector<double> all;
  for (auto& l : latencies) all.insert(all.end(), l.begin(), l.end());
  std::sort(all.begin(), all.end());
  return {static_cast<double>(all.size()) / elapsed, Percentile(all, 0.5), Percentile(all, 0.99)};
}

uint32_t FindLeader(control::LocalCluster& cluster) {
  uint32_t leader = 0;
  uint64_t best_term = 0;
  for (const Endpoint& e : cluster.endpoints()) {
    net::HttpClient http(e.host, e.http_port);
    net::HttpClient::Reply reply;
    JsonValue status;
    if (http.Do("GET", "/v1/status", {}, "", 500, &reply).ok() && ParseJson(reply.body, &status) &&
        status["role"].string == "leader" && status["term"].AsInt() > best_term) {
      leader = e.node;
      best_term = status["term"].AsInt();
    }
  }
  return leader;
}

// Kills the leader while one client writes in a tight loop. The outage is the time from the kill
// to the first write that was both sent and acknowledged after it.
double MeasureFailover(control::LocalCluster& cluster) {
  const uint32_t leader = FindLeader(cluster);
  std::atomic<bool> killed{false}, done{false};
  Clock::time_point killed_at, recovered_at;
  std::thread writer([&] {
    Client client(cluster.endpoints());
    while (!done) {
      const bool after = killed;
      if (client.Put("failover", "x").ok() && after) {
        recovered_at = Clock::now();
        done = true;
      }
    }
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(500));
  killed_at = Clock::now();
  cluster.Kill(leader);
  killed = true;
  writer.join();
  (void)cluster.Start(leader);
  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  return std::chrono::duration<double, std::milli>(recovered_at - killed_at).count();
}

}  // namespace

int main(int argc, char** argv) {
  Flags flags(argc, argv, kUsage);
  const int seconds = static_cast<int>(flags.Int("seconds", 10));
  const int failovers = static_cast<int>(flags.Int("failovers", 20));
  const std::string json_path = flags.Str("json", "");
  control::ClusterOptions options;
  options.base_port = static_cast<uint16_t>(flags.Int("base-port", 7500));
  options.data_dir = flags.Str(
      "data", (std::filesystem::temp_directory_path() / ("strata-cluster-" + std::to_string(getpid())))
                  .string());
  flags.Finish();

  control::LocalCluster cluster(options);
  if (Status s = cluster.StartAll(); !s.ok() || !cluster.WaitForLeader(10000)) {
    std::fprintf(stderr, "cluster did not start: %s\n", s.ToString().c_str());
    return 1;
  }
  const std::string value(100, 'v');
  JsonWriter json;
  json.BeginObject().Key("seconds").Int(static_cast<uint64_t>(seconds)).Key("runs").BeginArray();
  std::printf("%-22s %8s %12s %10s %10s\n", "operation", "clients", "op/s", "p50 ms", "p99 ms");
  auto report = [&](const char* name, int clients, const Result& r) {
    std::printf("%-22s %8d %12.0f %10.2f %10.2f\n", name, clients, r.ops, r.p50_ms, r.p99_ms);
    json.BeginObject().Key("operation").String(name).Key("clients").Int(static_cast<uint64_t>(clients));
    json.Key("ops").Double(r.ops).Key("p50_ms").Double(r.p50_ms).Key("p99_ms").Double(r.p99_ms);
    json.EndObject();
  };
  for (int clients : {1, 16, 64}) {
    report("replicated write", clients,
           Run(cluster.endpoints(), clients, seconds, [&](Client& c, std::mt19937_64& rng) {
             return c.Put(RandomKey(rng), value).ok();
           }));
  }
  for (int clients : {1, 16, 64}) {
    report("linearizable read", clients,
           Run(cluster.endpoints(), clients, seconds, [&](Client& c, std::mt19937_64& rng) {
             std::string out;
             const Status s = c.Get(RandomKey(rng), &out);
             return s.ok() || s.IsNotFound();
           }));
  }
  json.EndArray();

  std::vector<double> outages;
  for (int i = 0; i < failovers; i++) outages.push_back(MeasureFailover(cluster));
  std::sort(outages.begin(), outages.end());
  if (!outages.empty()) {
    std::printf("failover over %d leader kills: median %.0f ms, worst %.0f ms\n", failovers,
                Percentile(outages, 0.5), outages.back());
    json.Key("failover").BeginObject().Key("kills").Int(static_cast<uint64_t>(failovers));
    json.Key("median_ms").Double(Percentile(outages, 0.5)).Key("worst_ms").Double(outages.back());
    json.EndObject();
  }
  json.EndObject();
  if (!json_path.empty()) std::ofstream(json_path) << json.str() << "\n";
  for (uint32_t id : cluster.ids()) cluster.Kill(id);
  std::filesystem::remove_all(options.data_dir);
  return 0;
}
