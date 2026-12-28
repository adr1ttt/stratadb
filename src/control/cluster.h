#pragma once

#include <sys/types.h>

#include <map>
#include <mutex>
#include <string>
#include <vector>

#include "client/client.h"
#include "common/status.h"

namespace strata::control {

struct ClusterOptions {
  std::string binary;  // path to stratad; empty looks next to the running program
  std::string data_dir;
  int nodes = 3;
  uint16_t base_port = 7100;  // node i gets base+i for Raft and base+100+i for HTTP
  std::vector<std::string> extra_args;
};

// Runs a cluster as separate processes on this machine, so that killing a node is a real
// SIGKILL and not a simulation.
class LocalCluster {
 public:
  explicit LocalCluster(ClusterOptions options);
  ~LocalCluster();

  Status Start(uint32_t id);
  Status StartAll();
  void Kill(uint32_t id);  // SIGKILL; returns once the process is gone
  bool Running(uint32_t id);
  Status Isolate(uint32_t id, bool on);

  std::vector<uint32_t> ids() const;
  std::vector<Endpoint> endpoints() const;
  Endpoint endpoint(uint32_t id) const;

  // Waits until some node reports itself as leader.
  bool WaitForLeader(int timeout_ms);

 private:
  ClusterOptions options_;
  std::mutex mu_;
  std::map<uint32_t, pid_t> pids_;
};

}  // namespace strata::control
