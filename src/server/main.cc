#include <signal.h>
#include <time.h>
#include <unistd.h>

#include <cstdio>
#include <string>

#include "common/flags.h"
#include "server/api.h"
#include "server/node.h"

namespace {

constexpr char kUsage[] =
    "usage: stratad --id N --data DIR --peers 1=HOST:RAFT_PORT:HTTP_PORT,2=...\n"
    "\n"
    "  --bind ADDR            address to listen on (default 127.0.0.1)\n"
    "  --tick-ms N            length of one Raft tick (default 25)\n"
    "  --election-ticks N     minimum election timeout in ticks (default 12)\n"
    "  --heartbeat-ticks N    heartbeat interval in ticks (default 2)\n"
    "  --log-retention N      log entries kept for lagging followers (default 20000)\n"
    "  --memtable-mb N        memtable size (default 64)\n"
    "  --table-mb N           target size of one table file (default 64)\n"
    "  --level1-mb N          size limit of level 1 (default 256)\n"
    "  --cache-mb N           block cache size (default 64)\n"
    "  --allow-faults         enable the fault injection endpoints\n"
    "  --exit-with-parent     stop when the parent process goes away\n";

bool ParsePeers(const std::string& spec,
                std::map<strata::raft::NodeId, strata::server::PeerAddress>* out) {
  size_t pos = 0;
  while (pos < spec.size()) {
    const size_t comma = std::min(spec.find(',', pos), spec.size());
    const std::string item = spec.substr(pos, comma - pos);
    const size_t eq = item.find('=');
    const size_t http = item.rfind(':');
    const size_t raft = http == std::string::npos || http == 0 ? http : item.rfind(':', http - 1);
    if (eq == std::string::npos || raft == std::string::npos || raft < eq || raft == http) {
      return false;
    }
    strata::server::PeerAddress address;
    address.host = item.substr(eq + 1, raft - eq - 1);
    address.raft_port = static_cast<uint16_t>(std::atoi(item.c_str() + raft + 1));
    address.http_port = static_cast<uint16_t>(std::atoi(item.c_str() + http + 1));
    const int id = std::atoi(item.c_str());
    if (id <= 0 || address.raft_port == 0 || address.http_port == 0) return false;
    (*out)[static_cast<strata::raft::NodeId>(id)] = address;
    pos = comma + 1;
  }
  return !out->empty();
}

}  // namespace

int main(int argc, char** argv) {
  using namespace strata;
  Flags flags(argc, argv, kUsage);
  server::NodeOptions options;
  options.id = static_cast<raft::NodeId>(flags.Int("id", 0));
  options.data_dir = flags.Str("data", "");
  options.bind_host = flags.Str("bind", options.bind_host);
  options.tick_ms = static_cast<int>(flags.Int("tick-ms", options.tick_ms));
  options.election_ticks = static_cast<int>(flags.Int("election-ticks", options.election_ticks));
  options.heartbeat_ticks = static_cast<int>(flags.Int("heartbeat-ticks", options.heartbeat_ticks));
  options.log_retention = static_cast<uint64_t>(
      flags.Int("log-retention", static_cast<int64_t>(options.log_retention)));
  options.storage.memtable_size = static_cast<size_t>(flags.Int("memtable-mb", 64)) << 20;
  options.storage.block_cache_size = static_cast<size_t>(flags.Int("cache-mb", 64)) << 20;
  options.storage.target_file_size = static_cast<uint64_t>(flags.Int("table-mb", 64)) << 20;
  options.storage.level1_size = static_cast<uint64_t>(flags.Int("level1-mb", 256)) << 20;
  const bool allow_faults = flags.Bool("allow-faults");
  const bool exit_with_parent = flags.Bool("exit-with-parent");
  if (!ParsePeers(flags.Str("peers", ""), &options.peers) || options.data_dir.empty() ||
      !options.peers.contains(options.id)) {
    flags.Usage();
  }
  flags.Finish();

  // Block the signals before any thread starts so that only sigwait below receives them.
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &signals, nullptr);

  std::unique_ptr<server::Node> node;
  if (Status s = server::Node::Start(options, &node); !s.ok()) {
    std::fprintf(stderr, "stratad: %s\n", s.ToString().c_str());
    return 1;
  }
  server::Api api(node.get(), allow_faults);
  net::HttpServer http;
  const uint16_t port = options.peers[options.id].http_port;
  if (Status s = http.Start(options.bind_host, port,
                            [&](const net::HttpRequest& request, net::HttpResponse* response) {
                              api.Handle(request, response);
                            });
      !s.ok()) {
    std::fprintf(stderr, "stratad: %s\n", s.ToString().c_str());
    return 1;
  }
  std::fprintf(stderr, "node %u listening on %s:%u\n", options.id, options.bind_host.c_str(), port);
  const pid_t parent = ::getppid();
  const timespec poll{0, 500'000'000};
  while (::sigtimedwait(&signals, nullptr, &poll) < 0) {
    if (exit_with_parent && ::getppid() != parent) break;
  }
  http.Stop();
  return 0;
}
