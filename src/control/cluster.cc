#include "control/cluster.h"

#include <fcntl.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <climits>
#include <cstring>
#include <filesystem>
#include <thread>

#include "common/json.h"

extern char** environ;

namespace strata::control {

LocalCluster::LocalCluster(ClusterOptions options) : options_(std::move(options)) {
  if (options_.binary.empty()) {
    options_.binary =
        (std::filesystem::read_symlink("/proc/self/exe").parent_path() / "stratad").string();
  }
  std::filesystem::create_directories(options_.data_dir);
}

LocalCluster::~LocalCluster() {
  for (uint32_t id : ids()) Kill(id);
}

std::vector<uint32_t> LocalCluster::ids() const {
  std::vector<uint32_t> out;
  for (int i = 1; i <= options_.nodes; i++) out.push_back(static_cast<uint32_t>(i));
  return out;
}

Endpoint LocalCluster::endpoint(uint32_t id) const {
  return {id, "127.0.0.1", static_cast<uint16_t>(options_.base_port + 100 + id)};
}

std::vector<Endpoint> LocalCluster::endpoints() const {
  std::vector<Endpoint> out;
  for (uint32_t id : ids()) out.push_back(endpoint(id));
  return out;
}

Status LocalCluster::StartAll() {
  for (uint32_t id : ids()) STRATA_RETURN_IF_ERROR(Start(id));
  return Status::OK();
}

Status LocalCluster::Start(uint32_t id) {
  if (Running(id)) return Status::OK();
  std::string peers;
  for (uint32_t peer : ids()) {
    if (!peers.empty()) peers += ",";
    peers += std::to_string(peer) + "=127.0.0.1:" + std::to_string(options_.base_port + peer) +
             ":" + std::to_string(endpoint(peer).http_port);
  }
  std::vector<std::string> args = {options_.binary, "--id", std::to_string(id), "--data",
                                   options_.data_dir + "/node" + std::to_string(id), "--peers",
                                   peers, "--allow-faults", "--exit-with-parent"};
  args.insert(args.end(), options_.extra_args.begin(), options_.extra_args.end());
  std::vector<char*> argv;
  for (std::string& a : args) argv.push_back(a.data());
  argv.push_back(nullptr);

  const std::string log = options_.data_dir + "/node" + std::to_string(id) + ".log";
  posix_spawn_file_actions_t actions;
  posix_spawn_file_actions_init(&actions);
  posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, log.c_str(),
                                   O_CREAT | O_WRONLY | O_APPEND, 0644);
  pid_t pid;
  const int rc =
      ::posix_spawn(&pid, options_.binary.c_str(), &actions, nullptr, argv.data(), environ);
  posix_spawn_file_actions_destroy(&actions);
  if (rc != 0) return Status::IOError("cannot start " + options_.binary + ": " + std::strerror(rc));
  std::lock_guard lock(mu_);
  pids_[id] = pid;
  return Status::OK();
}

bool LocalCluster::Running(uint32_t id) {
  std::lock_guard lock(mu_);
  auto it = pids_.find(id);
  if (it == pids_.end()) return false;
  if (::waitpid(it->second, nullptr, WNOHANG) == 0) return true;
  pids_.erase(it);
  return false;
}

void LocalCluster::Kill(uint32_t id) {
  std::lock_guard lock(mu_);
  auto it = pids_.find(id);
  if (it == pids_.end()) return;
  ::kill(it->second, SIGKILL);
  ::waitpid(it->second, nullptr, 0);
  pids_.erase(it);
}

Status LocalCluster::Isolate(uint32_t id, bool on) {
  const Endpoint e = endpoint(id);
  net::HttpClient http(e.host, e.http_port);
  net::HttpClient::Reply reply;
  return http.Do("POST", std::string("/v1/debug/isolate?on=") + (on ? "1" : "0"), {}, "", 1000,
                 &reply);
}

bool LocalCluster::WaitForLeader(int timeout_ms) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    for (const Endpoint& e : endpoints()) {
      net::HttpClient http(e.host, e.http_port);
      net::HttpClient::Reply reply;
      JsonValue status;
      if (http.Do("GET", "/v1/status", {}, "", 500, &reply).ok() &&
          ParseJson(reply.body, &status) && status["role"].string == "leader") {
        return true;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  return false;
}

}  // namespace strata::control
