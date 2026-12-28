#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iterator>
#include <iostream>
#include <string>
#include <vector>

#include "client/client.h"
#include "common/json.h"

namespace {

constexpr char kUsage[] =
    "usage: strata COMMAND\n"
    "\n"
    "  get KEY\n"
    "  put KEY VALUE          VALUE of - reads standard input\n"
    "  del KEY\n"
    "  cas KEY OLD NEW        set to NEW only if the value is OLD\n"
    "  scan [PREFIX] [LIMIT]\n"
    "  status\n"
    "\n"
    "STRATA_NODES lists the cluster as host:http_port, separated by commas\n"
    "(default 127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203).\n";

std::vector<strata::Endpoint> Endpoints() {
  const char* env = std::getenv("STRATA_NODES");
  std::string spec = env != nullptr ? env : "127.0.0.1:7201,127.0.0.1:7202,127.0.0.1:7203";
  std::vector<strata::Endpoint> out;
  while (!spec.empty()) {
    const size_t comma = spec.find(',');
    const std::string item = spec.substr(0, comma);
    const size_t colon = item.rfind(':');
    if (colon != std::string::npos) {
      out.push_back({static_cast<uint32_t>(out.size() + 1), item.substr(0, colon),
                     static_cast<uint16_t>(std::atoi(item.c_str() + colon + 1))});
    }
    spec = comma == std::string::npos ? "" : spec.substr(comma + 1);
  }
  return out;
}

int Report(const strata::Status& s) {
  if (s.ok()) return 0;
  std::fprintf(stderr, "%s\n", s.ToString().c_str());
  return 1;
}

}  // namespace

int main(int argc, char** argv) {
  const std::vector<std::string> args(argv + 1, argv + argc);
  const std::string command = args.empty() ? "" : args[0];
  const auto endpoints = Endpoints();
  strata::Client client(endpoints);

  if (command == "get" && args.size() == 2) {
    std::string value;
    const strata::Status s = client.Get(args[1], &value);
    if (s.ok()) {
      std::fwrite(value.data(), 1, value.size(), stdout);
      if (::isatty(STDOUT_FILENO)) std::putchar('\n');
    }
    return Report(s);
  }
  if (command == "put" && args.size() == 3) {
    std::string value = args[2];
    if (value == "-") value.assign(std::istreambuf_iterator<char>(std::cin), {});
    return Report(client.Put(args[1], value));
  }
  if (command == "del" && args.size() == 2) return Report(client.Delete(args[1]));
  if (command == "cas" && args.size() == 4) {
    bool applied = false;
    const strata::Status s = client.CompareAndSet(args[1], args[2], args[3], &applied);
    if (s.ok() && !applied) {
      std::fprintf(stderr, "value did not match\n");
      return 1;
    }
    return Report(s);
  }
  if (command == "scan" && args.size() <= 3) {
    std::string json;
    const size_t limit = args.size() > 2 ? std::strtoull(args[2].c_str(), nullptr, 10) : 100;
    const strata::Status s = client.Scan(args.size() > 1 ? args[1] : "", "", limit, &json);
    if (s.ok()) std::printf("%s\n", json.c_str());
    return Report(s);
  }
  if (command == "status" && args.size() == 1) {
    std::printf("%-22s %-13s %6s %12s %12s %10s\n", "NODE", "ROLE", "TERM", "COMMITTED", "APPLIED",
                "TABLES");
    for (const auto& e : endpoints) {
      const std::string address = e.host + ":" + std::to_string(e.http_port);
      strata::net::HttpClient http(e.host, e.http_port);
      strata::net::HttpClient::Reply reply;
      strata::JsonValue status;
      if (!http.Do("GET", "/v1/status", {}, "", 1000, &reply).ok() ||
          !strata::ParseJson(reply.body, &status)) {
        std::printf("%-22s unreachable\n", address.c_str());
        continue;
      }
      double table_bytes = 0;
      for (const auto& level : status["storage"]["levels"].array) {
        table_bytes += level["bytes"].number;
      }
      std::printf("%-22s %-13s %6.0f %12.0f %12.0f %7.1f MB\n", address.c_str(),
                  status["role"].string.c_str(), status["term"].number, status["commit"].number,
                  status["applied"].number, table_bytes / 1e6);
    }
    return 0;
  }
  std::fprintf(stderr, "%s", kUsage);
  return 2;
}
