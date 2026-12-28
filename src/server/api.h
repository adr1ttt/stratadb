#pragma once

#include <chrono>

#include "net/http.h"
#include "server/node.h"

namespace strata::server {

// The HTTP interface of a node.
//
//   GET    /v1/kv/{key}                 200 with the value, or 404
//   PUT    /v1/kv/{key}                 body is the value
//   PUT    /v1/kv/{key}?expect=V        only if the current value is V; 409 otherwise
//   PUT    /v1/kv/{key}?expect_absent   only if the key does not exist; 409 otherwise
//   DELETE /v1/kv/{key}
//   GET    /v1/scan?prefix=&start=&limit=
//   GET    /v1/status, /metrics, /health
//
// Reads and writes must reach the leader. Other nodes answer 421 and name the leader in the
// X-Strata-Leader header. Writes may carry X-Strata-Client and X-Strata-Sequence, which make
// them safe to retry.
class Api {
 public:
  Api(Node* node, bool allow_faults) : node_(node), allow_faults_(allow_faults) {}

  void Handle(const net::HttpRequest& request, net::HttpResponse* response);

 private:
  void HandleKey(const net::HttpRequest& request, net::HttpResponse* response);
  void HandleScan(const net::HttpRequest& request, net::HttpResponse* response);
  void HandleStatus(net::HttpResponse* response);
  void HandleMetrics(net::HttpResponse* response);
  void HandleDigest(net::HttpResponse* response);
  void Fail(const Status& s, net::HttpResponse* response);

  Node* node_;
  const bool allow_faults_;
  const std::chrono::steady_clock::time_point started_ = std::chrono::steady_clock::now();
};

}  // namespace strata::server
