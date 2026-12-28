// StrataDB and RocksDB under the same workloads, with the same configuration.
//
//   storage_bench [--entries N] [--rounds N] [--dir PATH] [--json FILE] [--engine strata|rocks]
//
// Each round runs the whole suite once per engine in a fresh directory, alternating which engine
// goes first. The reported figure is the median round.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "engine.h"

namespace strata::bench {
namespace {

using Clock = std::chrono::steady_clock;

constexpr size_t kValueBytes = 100;

struct Config {
  uint64_t entries = 5'000'000;
  int rounds = 3;
  std::string dir = "/tmp/strata-bench";
  std::string json;
  std::string only;
};

struct Result {
  double ops_per_sec = 0;
  double p50_us = 0;
  double p99_us = 0;
};

void MakeKey(uint64_t n, char* out) {
  std::snprintf(out, 17, "%016llu", static_cast<unsigned long long>(n % 10'000'000'000));
}

// Values are slices of a random buffer, so nothing in the pipeline can exploit repetition.
class Values {
 public:
  Values() : pool_(1 << 20, '\0') {
    std::mt19937_64 rng(301);
    for (char& c : pool_) c = static_cast<char>(' ' + rng() % 95);
  }
  std::string_view Next() {
    pos_ = (pos_ + kValueBytes) % (pool_.size() - kValueBytes);
    return std::string_view(pool_).substr(pos_, kValueBytes);
  }

 private:
  std::string pool_;
  size_t pos_ = 0;
};

using Body = std::function<void(int thread, uint64_t i)>;

// Runs body ops times on each thread. Every 16th call is timed, to keep clock overhead out of
// the throughput figure.
Result Run(int threads, uint64_t ops, const Body& body) {
  std::vector<std::vector<float>> samples(threads);
  std::vector<std::thread> pool;
  const auto start = Clock::now();
  for (int t = 0; t < threads; t++) {
    pool.emplace_back([&, t] {
      samples[t].reserve(ops / 16 + 1);
      for (uint64_t i = 0; i < ops; i++) {
        if (i % 16 != 0) {
          body(t, i);
          continue;
        }
        const auto begin = Clock::now();
        body(t, i);
        samples[t].push_back(std::chrono::duration<float, std::micro>(Clock::now() - begin).count());
      }
    });
  }
  for (auto& t : pool) t.join();
  const double seconds = std::chrono::duration<double>(Clock::now() - start).count();
  std::vector<float> all;
  for (auto& s : samples) all.insert(all.end(), s.begin(), s.end());
  std::sort(all.begin(), all.end());
  return {static_cast<double>(ops * threads) / seconds, all[all.size() / 2],
          all[all.size() * 99 / 100]};
}

using Suite = std::map<std::string, Result>;

const std::vector<std::pair<std::string, std::string>> kWorkloads = {
    {"fillseq", "Sequential insert"},
    {"fillrandom", "Random insert"},
    {"overwrite", "Random overwrite"},
    {"readrandom", "Random read"},
    {"readrandom4", "Random read, 4 threads"},
    {"readmissing", "Read of missing keys"},
    {"scan100", "Seek and read 100 entries"},
    {"readwhilewriting", "Random read, 3 threads, during writes"},
    {"fillsync", "Durable insert, 1 thread"},
    {"fillsync16", "Durable insert, 16 threads"},
};

Suite RunSuite(const Config& config, bool strata, double* write_amp) {
  const std::string dir = config.dir + (strata ? "/strata" : "/rocks");
  auto open = [&](bool fresh) {
    if (fresh) {
      std::filesystem::remove_all(dir);
      std::filesystem::create_directories(config.dir);
    }
    return strata ? OpenStrata(dir) : OpenRocks(dir);
  };
  const uint64_t n = config.entries;
  Suite out;
  Values values;
  auto db = open(true);

  out["fillseq"] = Run(1, n, [&](int, uint64_t i) {
    char key[17];
    MakeKey(i, key);
    db->Put({key, 16}, values.Next(), false);
  });
  db.reset();

  db = open(true);
  std::mt19937_64 rng(1);
  auto random_key = [n](std::mt19937_64& r, char* key) { MakeKey(r() % n, key); };
  auto random_put = [&](int, uint64_t) {
    char key[17];
    random_key(rng, key);
    db->Put({key, 16}, values.Next(), false);
  };
  // Load every key once in random order, so that later reads always hit.
  std::vector<uint32_t> order(n);
  for (uint64_t i = 0; i < n; i++) order[i] = static_cast<uint32_t>(i);
  std::shuffle(order.begin(), order.end(), rng);
  out["fillrandom"] = Run(1, n, [&](int, uint64_t i) {
    char key[17];
    MakeKey(order[i], key);
    db->Put({key, 16}, values.Next(), false);
  });
  out["overwrite"] = Run(1, n, random_put);
  db->Settle();
  *write_amp = static_cast<double>(db->TableBytesWritten()) /
               (2.0 * static_cast<double>(n) * (16 + kValueBytes));

  std::vector<std::mt19937_64> rngs;
  for (int t = 0; t < 16; t++) rngs.emplace_back(100 + t);
  std::atomic<uint64_t> missing{0};
  auto random_get = [&](int t, uint64_t) {
    char key[17];
    thread_local std::string value;
    random_key(rngs[t], key);
    if (!db->Get({key, 16}, &value)) missing++;
  };
  Run(1, n / 10, random_get);  // warm the caches
  out["readrandom"] = Run(1, n / 4, random_get);
  out["readrandom4"] = Run(4, n / 4, random_get);
  if (missing > 0) {
    std::fprintf(stderr, "%llu reads found nothing\n", (unsigned long long)missing.load());
    std::exit(1);
  }
  out["readmissing"] = Run(1, n / 2, [&](int t, uint64_t) {
    char key[18];
    thread_local std::string value;
    random_key(rngs[t], key);
    key[16] = 'x';  // sorts inside the key range but was never written
    if (db->Get({key, 17}, &value)) std::exit(1);
  });
  out["scan100"] = Run(1, n / 100, [&](int t, uint64_t) {
    char key[17];
    random_key(rngs[t], key);
    db->Scan({key, 16}, 100);
  });

  std::atomic<bool> stop{false};
  std::thread writer([&] {
    // A fixed rate, so both engines serve reads under the same write load.
    auto next = Clock::now();
    while (!stop) {
      for (int i = 0; i < 100; i++) random_put(0, 0);
      next += std::chrono::milliseconds(2);
      std::this_thread::sleep_until(next);
    }
  });
  out["readwhilewriting"] = Run(3, n / 4, random_get);
  stop = true;
  writer.join();
  db.reset();

  for (int threads : {1, 16}) {
    db = open(true);
    std::atomic<uint64_t> next{0};
    std::vector<Values> per_thread(threads);
    out[threads == 1 ? "fillsync" : "fillsync16"] =
        Run(threads, threads == 1 ? 20000 : 5000, [&](int t, uint64_t) {
          char key[17];
          MakeKey(next++, key);
          db->Put({key, 16}, per_thread[t].Next(), true);
        });
    db.reset();
  }
  std::filesystem::remove_all(dir);
  return out;
}

template <typename F>
double Median(const std::vector<Suite>& rounds, F field) {
  std::vector<double> v;
  for (const Suite& s : rounds) v.push_back(field(s));
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

double Median(std::vector<double> v) {
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

int Main(int argc, char** argv) {
  Config config;
  for (int i = 1; i + 1 < argc; i += 2) {
    const std::string flag = argv[i], value = argv[i + 1];
    if (flag == "--entries") config.entries = std::stoull(value);
    else if (flag == "--rounds") config.rounds = std::stoi(value);
    else if (flag == "--dir") config.dir = value;
    else if (flag == "--json") config.json = value;
    else if (flag == "--engine") config.only = value;
    else {
      std::fprintf(stderr, "unknown flag %s\n", flag.c_str());
      return 2;
    }
  }

  std::vector<Suite> suites[2];
  std::vector<double> amps[2];
  for (int round = 0; round < config.rounds; round++) {
    for (int turn = 0; turn < 2; turn++) {
      const bool strata = (round + turn) % 2 == 0;
      if (!config.only.empty() && (config.only == "strata") != strata) continue;
      std::fprintf(stderr, "round %d: %s\n", round + 1, strata ? "stratadb" : "rocksdb");
      double amp = 0;
      suites[strata].push_back(RunSuite(config, strata, &amp));
      amps[strata].push_back(amp);
    }
  }

  std::string json = "{\n  \"entries\": " + std::to_string(config.entries) +
                     ",\n  \"rounds\": " + std::to_string(config.rounds) +
                     ",\n  \"workloads\": [\n";
  std::printf("%-40s %14s %14s %7s %18s %18s\n", "workload", "stratadb op/s", "rocksdb op/s",
              "ratio", "strata p50/p99 us", "rocks p50/p99 us");
  for (size_t w = 0; w < kWorkloads.size(); w++) {
    const auto& [id, label] = kWorkloads[w];
    Result r[2];
    for (int e = 0; e < 2; e++) {
      if (suites[e].empty()) continue;
      r[e] = {Median(suites[e], [&](const Suite& s) { return s.at(id).ops_per_sec; }),
              Median(suites[e], [&](const Suite& s) { return s.at(id).p50_us; }),
              Median(suites[e], [&](const Suite& s) { return s.at(id).p99_us; })};
    }
    const double ratio = r[0].ops_per_sec > 0 ? r[1].ops_per_sec / r[0].ops_per_sec : 0;
    std::printf("%-40s %14.0f %14.0f %6.2fx %9.1f/%8.1f %9.1f/%8.1f\n", label.c_str(),
                r[1].ops_per_sec, r[0].ops_per_sec, ratio, r[1].p50_us, r[1].p99_us, r[0].p50_us,
                r[0].p99_us);
    char line[512];
    std::snprintf(line, sizeof(line),
                  "    {\"id\": \"%s\", \"label\": \"%s\", "
                  "\"stratadb\": {\"ops\": %.0f, \"p50_us\": %.2f, \"p99_us\": %.2f}, "
                  "\"rocksdb\": {\"ops\": %.0f, \"p50_us\": %.2f, \"p99_us\": %.2f}}%s\n",
                  id.c_str(), label.c_str(), r[1].ops_per_sec, r[1].p50_us, r[1].p99_us,
                  r[0].ops_per_sec, r[0].p50_us, r[0].p99_us,
                  w + 1 < kWorkloads.size() ? "," : "");
    json += line;
  }
  const double strata_amp = amps[1].empty() ? 0 : Median(amps[1]);
  const double rocks_amp = amps[0].empty() ? 0 : Median(amps[0]);
  std::printf("%-40s %14.2f %14.2f\n", "Write amplification (tables)", strata_amp, rocks_amp);
  char tail[160];
  std::snprintf(tail, sizeof(tail),
                "  ],\n  \"write_amplification\": {\"stratadb\": %.2f, \"rocksdb\": %.2f}\n}\n",
                strata_amp, rocks_amp);
  json += tail;
  if (!config.json.empty()) std::ofstream(config.json) << json;
  return 0;
}

}  // namespace
}  // namespace strata::bench

int main(int argc, char** argv) { return strata::bench::Main(argc, argv); }
