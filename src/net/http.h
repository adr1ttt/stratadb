#pragma once

#include <functional>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "net/socket.h"

namespace strata::net {

std::string UrlDecode(std::string_view s, bool plus_is_space);
std::string UrlEncode(std::string_view s);

struct HttpRequest {
  std::string method;
  std::string path;  // still percent-encoded
  std::map<std::string, std::string> query;
  std::map<std::string, std::string> headers;  // names in lower case
  std::string body;

  std::string Query(const std::string& name, const std::string& fallback = "") const;
  bool HasQuery(const std::string& name) const { return query.contains(name); }
  std::string Header(const std::string& name) const;
};

struct HttpResponse {
  int status = 200;
  std::string content_type = "application/json";
  std::vector<std::pair<std::string, std::string>> headers;
  std::string body;

  // If set, the body is produced by this function for as long as it likes to run. The write
  // callback returns false once the client is gone.
  using Write = std::function<bool(std::string_view)>;
  std::function<void(const Write&)> stream;
};

// A small HTTP/1.1 server: keep-alive, Content-Length bodies, one thread per connection.
class HttpServer {
 public:
  using Handler = std::function<void(const HttpRequest&, HttpResponse*)>;

  Status Start(const std::string& host, uint16_t port, Handler handler);
  void Stop() { listener_.Stop(); }
  uint16_t port() const { return listener_.port(); }

 private:
  void Serve(Socket& socket);

  Handler handler_;
  Listener listener_;
};

// One keep-alive connection to an HTTP server. Reconnects on the next request after a failure.
class HttpClient {
 public:
  HttpClient(std::string host, uint16_t port) : host_(std::move(host)), port_(port) {}

  struct Reply {
    int status = 0;
    std::map<std::string, std::string> headers;
    std::string body;
  };

  Status Do(const std::string& method, const std::string& target,
            const std::vector<std::pair<std::string, std::string>>& headers, std::string_view body,
            int timeout_ms, Reply* reply);

 private:
  Status Exchange(const std::string& request, int timeout_ms, Reply* reply);

  std::string host_;
  uint16_t port_;
  Socket socket_;
  std::string buffer_;
};

}  // namespace strata::net
