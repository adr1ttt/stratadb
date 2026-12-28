#include "client/client.h"

#include <algorithm>
#include <chrono>
#include <random>
#include <thread>

namespace strata {
namespace {

using Clock = std::chrono::steady_clock;

uint64_t RandomId() {
  std::random_device rd;
  return ((uint64_t{rd()} << 32) | rd()) | 1;  // zero means "no session"
}

std::string KeyPath(std::string_view key) { return "/v1/kv/" + net::UrlEncode(key); }

}  // namespace

Client::Client(const std::vector<Endpoint>& endpoints, int deadline_ms)
    : deadline_ms_(deadline_ms), client_id_(RandomId()) {
  for (const Endpoint& e : endpoints) {
    targets_.push_back({e.node, net::HttpClient(e.host, e.http_port)});
  }
}

Status Client::Call(const std::string& method, const std::string& target, std::string_view body,
                    bool write, net::HttpClient::Reply* reply) {
  std::vector<std::pair<std::string, std::string>> headers;
  if (write) {
    headers = {{"X-Strata-Client", std::to_string(client_id_)},
               {"X-Strata-Sequence", std::to_string(++sequence_)}};
  }
  const auto deadline = Clock::now() + std::chrono::milliseconds(deadline_ms_);
  Status last = Status::Unavailable("deadline exceeded");
  size_t failures = 0;
  while (true) {
    const auto left =
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - Clock::now()).count();
    if (left <= 0) return Status::Unavailable(last.ToString());
    // A node that accepted the request but lost its majority would keep us waiting, so give up
    // on one attempt well before the overall deadline.
    const int timeout = static_cast<int>(std::min<int64_t>(left, 1000));
    Status s = targets_[current_].http.Do(method, target, headers, body, timeout, reply);
    if (s.ok() && reply->status != 421 && reply->status != 503) return Status::OK();

    last = s.ok() ? Status::Unavailable("no leader") : s;
    size_t next = (current_ + 1) % targets_.size();
    if (s.ok() && reply->status == 421) {
      const std::string leader = reply->headers["x-strata-leader"];
      for (size_t i = 0; i < targets_.size(); i++) {
        if (std::to_string(targets_[i].node) == leader) next = i;
      }
    }
    current_ = next;
    // The first redirect is followed at once; after that, wait for the election to settle.
    if (++failures > 1) std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
}

Status Client::Get(std::string_view key, std::string* value) {
  net::HttpClient::Reply reply;
  STRATA_RETURN_IF_ERROR(Call("GET", KeyPath(key), "", false, &reply));
  if (reply.status == 404) return Status::NotFound();
  if (reply.status != 200) return Status::IOError(reply.body);
  *value = std::move(reply.body);
  return Status::OK();
}

Status Client::Put(std::string_view key, std::string_view value) {
  net::HttpClient::Reply reply;
  STRATA_RETURN_IF_ERROR(Call("PUT", KeyPath(key), value, true, &reply));
  return reply.status == 200 ? Status::OK() : Status::IOError(reply.body);
}

Status Client::Delete(std::string_view key) {
  net::HttpClient::Reply reply;
  STRATA_RETURN_IF_ERROR(Call("DELETE", KeyPath(key), "", true, &reply));
  return reply.status == 200 ? Status::OK() : Status::IOError(reply.body);
}

Status Client::CompareAndSet(std::string_view key, const std::optional<std::string>& expected,
                             std::string_view value, bool* applied) {
  net::HttpClient::Reply reply;
  const std::string query =
      expected ? "?expect=" + net::UrlEncode(*expected) : std::string("?expect_absent");
  STRATA_RETURN_IF_ERROR(Call("PUT", KeyPath(key) + query, value, true, &reply));
  if (reply.status != 200 && reply.status != 409) return Status::IOError(reply.body);
  *applied = reply.status == 200;
  return Status::OK();
}

Status Client::Scan(std::string_view prefix, std::string_view start, size_t limit,
                    std::string* json) {
  net::HttpClient::Reply reply;
  STRATA_RETURN_IF_ERROR(Call("GET",
                              "/v1/scan?prefix=" + net::UrlEncode(prefix) +
                                  "&start=" + net::UrlEncode(start) +
                                  "&limit=" + std::to_string(limit),
                              "", false, &reply));
  if (reply.status != 200) return Status::IOError(reply.body);
  *json = std::move(reply.body);
  return Status::OK();
}

}  // namespace strata
