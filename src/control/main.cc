#include <signal.h>

#include <cstdio>
#include <memory>

#include "common/flags.h"
#include "control/cluster.h"
#include "control/dashboard.h"

namespace {

constexpr char kUsage[] =
    "usage: strata-demo [--port 8080] [--bind 127.0.0.1] [--data ./data/demo]\n"
    "                   [--nodes 3] [--base-port 7100] [--clients 8] [--rate 1000]\n"
    "\n"
    "Starts a cluster of separate processes, runs a self-checking workload against it and\n"
    "serves a dashboard where nodes can be killed and cut off.\n";

}  // namespace

int main(int argc, char** argv) {
  using namespace strata;
  Flags flags(argc, argv, kUsage);
  const auto port = static_cast<uint16_t>(flags.Int("port", 8080));
  const std::string bind = flags.Str("bind", "127.0.0.1");
  const int clients = static_cast<int>(flags.Int("clients", 8));
  const int rate = static_cast<int>(flags.Int("rate", 1000));
  control::ClusterOptions options;
  options.data_dir = flags.Str("data", "./data/demo");
  options.nodes = static_cast<int>(flags.Int("nodes", 3));
  options.base_port = static_cast<uint16_t>(flags.Int("base-port", 7100));
  // Small levels, so that data visibly moves down the tree within a minute.
  options.extra_args = {"--memtable-mb", "4", "--table-mb", "4", "--level1-mb", "12"};
  flags.Finish();

  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGINT);
  sigaddset(&signals, SIGTERM);
  pthread_sigmask(SIG_BLOCK, &signals, nullptr);

  control::LocalCluster cluster(options);
  if (Status s = cluster.StartAll(); !s.ok()) {
    std::fprintf(stderr, "strata-demo: %s\n", s.ToString().c_str());
    return 1;
  }
  // The server goes away first on exit, since its handlers use the dashboard.
  auto dashboard = std::make_unique<control::Dashboard>(&cluster, clients, rate);
  net::HttpServer http;
  if (Status s = http.Start(bind, port,
                            [&](const net::HttpRequest& request, net::HttpResponse* response) {
                              dashboard->Handle(request, response);
                            });
      !s.ok()) {
    std::fprintf(stderr, "strata-demo: %s\n", s.ToString().c_str());
    return 1;
  }
  std::printf("dashboard: http://localhost:%u\n", http.port());
  std::fflush(stdout);
  int signal = 0;
  sigwait(&signals, &signal);
  dashboard->Shutdown();
  http.Stop();
  return 0;
}
