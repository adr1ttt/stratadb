#include "control/workload.h"

#include <algorithm>
#include <chrono>
#include <random>

namespace strata::control {
namespace {

using Clock = std::chrono::steady_clock;

constexpr int kKeysPerClient = 20000;
constexpr int kPaddingBytes = 180;
constexpr int64_t kStallMs = 150;

int64_t NowMicros() {
  return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now().time_since_epoch())
      .count();
}

}  // namespace

Workload::Workload(std::vector<Endpoint> endpoints, int clients,
                   std::function<void(int64_t)> on_stall)
    : endpoints_(std::move(endpoints)),
      clients_(clients),
      on_stall_(std::move(on_stall)),
      // A fresh prefix per run: this process does not know what earlier runs wrote.
      prefix_("load/" + std::to_string(std::random_device{}() % 100000) + "/") {
  for (int i = 0; i < clients_; i++) threads_.emplace_back(&Workload::Run, this, i);
}

Workload::~Workload() {
  stop_ = true;
  for (auto& t : threads_) t.join();
}

void Workload::Run(int client_index) {
  struct Slot {
    int64_t acknowledged = 0;  // 0 means never written
    int64_t attempted = 0;     // newer than acknowledged if the last write has no known outcome
  };
  std::vector<Slot> slots(kKeysPerClient);
  std::mt19937_64 rng(static_cast<uint64_t>(client_index) + 1);
  Client client(endpoints_, 15000);
  int64_t counter = 0;
  std::string padding(kPaddingBytes, ' ');
  for (char& c : padding) c = static_cast<char>('a' + rng() % 26);

  auto next = Clock::now();
  while (!stop_) {
    const int rate = rate_;
    if (rate <= 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      next = Clock::now();
      std::lock_guard lock(mu_);
      last_ack_us_ = 0;
      continue;
    }
    next += std::chrono::microseconds(1'000'000LL * clients_ / rate);
    // After an outage, carry on at the normal rate instead of catching up in a burst.
    next = std::max(next, Clock::now() - std::chrono::milliseconds(20));
    std::this_thread::sleep_until(next);

    const size_t index = rng() % slots.size();
    Slot& slot = slots[index];
    const std::string key =
        prefix_ + std::to_string(client_index) + "/" + std::to_string(index);
    if (slot.acknowledged != 0 && rng() % 5 == 0) {
      std::string value;
      Status s = client.Get(key, &value);
      if (!s.ok() && !s.IsNotFound()) continue;
      const int64_t found = s.ok() ? std::strtoll(value.c_str(), nullptr, 10) : 0;
      interval_reads_++;
      if (found == slot.acknowledged || found == slot.attempted) {
        verified_++;
      } else {
        lost_++;
      }
      continue;
    }
    slot.attempted = ++counter;
    const int64_t start = NowMicros();
    if (client.Put(key, std::to_string(counter) + " " + padding).ok()) {
      slot.acknowledged = counter;
      acknowledged_++;
      RecordWrite(start, NowMicros());
    } else {
      unknown_++;
    }
  }
}

void Workload::RecordWrite(int64_t start_us, int64_t end_us) {
  int64_t gap_ms = 0;
  {
    std::lock_guard lock(mu_);
    latencies_ms_.push_back(static_cast<float>(end_us - start_us) / 1000.0f);
    // Only a write that was already waiting proves that the cluster was not answering.
    if (last_ack_us_ != 0) {
      gap_ms = std::min(end_us - last_ack_us_, end_us - start_us) / 1000;
    }
    last_ack_us_ = std::max(last_ack_us_, end_us);
  }
  if (gap_ms >= kStallMs) on_stall_(gap_ms);
}

Workload::Totals Workload::totals() const {
  return {acknowledged_, verified_, lost_, unknown_};
}

Workload::Interval Workload::TakeInterval() {
  std::vector<float> samples;
  {
    std::lock_guard lock(mu_);
    samples.swap(latencies_ms_);
  }
  Interval out;
  out.writes = samples.size();
  out.reads = interval_reads_.exchange(0);
  if (!samples.empty()) {
    std::sort(samples.begin(), samples.end());
    out.p50_ms = samples[samples.size() / 2];
    out.p99_ms = samples[samples.size() * 99 / 100];
  }
  return out;
}

}  // namespace strata::control
