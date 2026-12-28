#pragma once

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "control/cluster.h"
#include "control/workload.h"
#include "net/http.h"

namespace strata::control {

// Watches a local cluster, runs the workload and serves the web page that shows both and lets
// the viewer break things.
class Dashboard {
 public:
  Dashboard(LocalCluster* cluster, int clients, int initial_rate);
  ~Dashboard();

  // Ends the open event streams so that the HTTP server can stop.
  void Shutdown();

  void Handle(const net::HttpRequest& request, net::HttpResponse* response);

 private:
  struct Sample {
    int64_t at_ms = 0;
    Workload::Interval load;
    int64_t span_ms = 0;
    std::map<uint32_t, uint64_t> applied;
  };
  struct Event {
    uint64_t id = 0;
    int64_t at_ms = 0;
    std::string kind;
    std::string text;
  };
  struct NodeView {
    bool running = false;
    bool isolated = false;
    std::string status_json;  // empty while the node does not answer
    uint64_t applied = 0;
    uint64_t snapshots_installed = 0;
    bool catching_up = false;
    int64_t returned_at_ms = 0;
    uint64_t returned_with = 0;
    uint64_t snapshots_before = 0;
  };

  void PollLoop();
  void PollOnce(int64_t span_ms);
  void AddEvent(const std::string& kind, const std::string& text);
  void HandleNode(const std::string& rest, net::HttpResponse* response);
  void HandleKeys(const net::HttpRequest& request, net::HttpResponse* response);
  std::string StateJson(uint64_t* last_event, size_t samples);

  LocalCluster* cluster_;
  std::mutex mu_;
  std::condition_variable cv_;
  uint64_t version_ = 0;
  bool stop_ = false;
  std::map<uint32_t, NodeView> nodes_;
  std::deque<Sample> samples_;
  std::deque<Event> events_;
  uint64_t next_event_ = 1;
  uint32_t leader_ = 0;
  uint64_t term_ = 0;

  std::mutex client_mu_;
  Client client_;
  std::unique_ptr<Workload> workload_;
  std::thread poller_;
};

}  // namespace strata::control
