#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "net/http.h"

namespace strata {

struct Endpoint {
  uint32_t node = 0;
  std::string host;
  uint16_t http_port = 0;
};

// Talks to a cluster: finds the leader, follows it when it moves, and retries until the deadline.
// Every write carries this client's id and a sequence number, so a retry of a write whose first
// attempt did go through has no second effect. One request at a time; not thread safe.
class Client {
 public:
  explicit Client(const std::vector<Endpoint>& endpoints, int deadline_ms = 10000);

  Status Get(std::string_view key, std::string* value);
  // For writes, Unavailable means the outcome is unknown.
  Status Put(std::string_view key, std::string_view value);
  Status Delete(std::string_view key);
  Status CompareAndSet(std::string_view key, const std::optional<std::string>& expected,
                       std::string_view value, bool* applied);
  Status Scan(std::string_view prefix, std::string_view start, size_t limit, std::string* json);

 private:
  struct Target {
    uint32_t node;
    net::HttpClient http;
  };

  Status Call(const std::string& method, const std::string& target, std::string_view body,
              bool write, net::HttpClient::Reply* reply);

  std::vector<Target> targets_;
  size_t current_ = 0;
  const int deadline_ms_;
  const uint64_t client_id_;
  uint64_t sequence_ = 0;
};

}  // namespace strata
