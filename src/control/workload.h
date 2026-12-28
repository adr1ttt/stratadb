#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/client.h"

namespace strata::control {

// Background traffic that checks itself. Every client owns a set of keys, remembers the last
// value the cluster acknowledged for each, and keeps reading them back. A read that returns
// anything older means an acknowledged write was lost.
class Workload {
 public:
  struct Totals {
    uint64_t acknowledged = 0;
    uint64_t verified = 0;
    uint64_t lost = 0;
    uint64_t unknown = 0;
  };
  struct Interval {
    uint64_t writes = 0;
    uint64_t reads = 0;
    double p50_ms = 0;
    double p99_ms = 0;
  };

  // on_stall is called when writes resume after a gap, with its length in milliseconds.
  Workload(std::vector<Endpoint> endpoints, int clients, std::function<void(int64_t)> on_stall);
  ~Workload();

  void SetRate(int operations_per_second) { rate_ = operations_per_second; }
  int rate() const { return rate_; }

  Totals totals() const;
  Interval TakeInterval();  // since the previous call

 private:
  void Run(int client);
  void RecordWrite(int64_t start_us, int64_t end_us);

  const std::vector<Endpoint> endpoints_;
  const int clients_;
  const std::function<void(int64_t)> on_stall_;
  const std::string prefix_;
  std::atomic<int> rate_{0};
  std::atomic<bool> stop_{false};
  std::atomic<uint64_t> acknowledged_{0}, verified_{0}, lost_{0}, unknown_{0};
  std::atomic<uint64_t> interval_reads_{0};
  std::mutex mu_;
  std::vector<float> latencies_ms_;
  int64_t last_ack_us_ = 0;
  std::vector<std::thread> threads_;
};

}  // namespace strata::control
