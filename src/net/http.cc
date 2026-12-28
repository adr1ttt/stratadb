#include "net/http.h"

#include <algorithm>
#include <charconv>

namespace strata::net {
namespace {

constexpr size_t kMaxHeaderBytes = 32 * 1024;
constexpr size_t kMaxBodyBytes = 16 << 20;

std::string Lower(std::string_view s) {
  std::string out(s);
  for (char& c : out) c = static_cast<char>(c >= 'A' && c <= 'Z' ? c + 32 : c);
  return out;
}

std::string_view Trim(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
  while (!s.empty() && (s.back() == ' ' || s.back() == '\t')) s.remove_suffix(1);
  return s;
}

int HexDigit(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

const char* Reason(int status) {
  switch (status) {
    case 200: return "OK";
    case 204: return "No Content";
    case 400: return "Bad Request";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 409: return "Conflict";
    case 413: return "Content Too Large";
    case 421: return "Misdirected Request";
    case 500: return "Internal Server Error";
    case 503: return "Service Unavailable";
    default: return "Unknown";
  }
}

// Reads until the blank line that ends the headers. On success `buffer` holds what followed it.
bool ReadHead(Socket& socket, std::string* buffer, std::string* head) {
  size_t scanned = 0;
  while (true) {
    const size_t end = buffer->find("\r\n\r\n", scanned > 3 ? scanned - 3 : 0);
    if (end != std::string::npos) {
      head->assign(*buffer, 0, end);
      buffer->erase(0, end + 4);
      return true;
    }
    if (buffer->size() > kMaxHeaderBytes) return false;
    scanned = buffer->size();
    char chunk[8192];
    const ssize_t n = socket.ReadSome(chunk, sizeof(chunk));
    if (n <= 0) return false;
    buffer->append(chunk, static_cast<size_t>(n));
  }
}

bool ReadBody(Socket& socket, std::string* buffer, size_t length, std::string* body) {
  const size_t have = std::min(length, buffer->size());
  body->assign(*buffer, 0, have);
  buffer->erase(0, have);
  body->resize(length);
  return have == length || socket.ReadExactly(body->data() + have, length - have);
}

// Splits off the first line and parses the rest as headers.
std::string ParseHead(std::string_view head, std::map<std::string, std::string>* headers) {
  std::string first;
  bool is_first = true;
  while (!head.empty() || is_first) {
    const size_t eol = head.find("\r\n");
    const std::string_view line = head.substr(0, eol);
    if (is_first) {
      first = line;
      is_first = false;
    } else if (const size_t colon = line.find(':'); colon != std::string_view::npos) {
      (*headers)[Lower(line.substr(0, colon))] = Trim(line.substr(colon + 1));
    }
    if (eol == std::string_view::npos) break;
    head.remove_prefix(eol + 2);
  }
  return first;
}

// False when the header is present but is not a plain number.
bool ContentLength(const std::map<std::string, std::string>& headers, size_t* out) {
  *out = 0;
  auto it = headers.find("content-length");
  if (it == headers.end()) return true;
  const std::string& v = it->second;
  auto [end, err] = std::from_chars(v.data(), v.data() + v.size(), *out);
  return err == std::errc() && end == v.data() + v.size();
}

void ParseQuery(std::string_view in, std::map<std::string, std::string>* out) {
  while (!in.empty()) {
    const size_t amp = in.find('&');
    const std::string_view pair = in.substr(0, amp);
    const size_t eq = pair.find('=');
    if (!pair.empty()) {
      (*out)[UrlDecode(pair.substr(0, eq), true)] =
          eq == std::string_view::npos ? "" : UrlDecode(pair.substr(eq + 1), true);
    }
    if (amp == std::string_view::npos) break;
    in.remove_prefix(amp + 1);
  }
}

}  // namespace

std::string UrlDecode(std::string_view s, bool plus_is_space) {
  std::string out;
  for (size_t i = 0; i < s.size(); i++) {
    if (s[i] == '%' && i + 2 < s.size() && HexDigit(s[i + 1]) >= 0 && HexDigit(s[i + 2]) >= 0) {
      out.push_back(static_cast<char>(HexDigit(s[i + 1]) * 16 + HexDigit(s[i + 2])));
      i += 2;
    } else {
      out.push_back(plus_is_space && s[i] == '+' ? ' ' : s[i]);
    }
  }
  return out;
}

std::string UrlEncode(std::string_view s) {
  static constexpr char kHex[] = "0123456789ABCDEF";
  std::string out;
  for (char ch : s) {
    const auto c = static_cast<unsigned char>(ch);
    if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' ||
        c == '_' || c == '.' || c == '~') {
      out.push_back(ch);
    } else {
      out.push_back('%');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 15]);
    }
  }
  return out;
}

std::string HttpRequest::Query(const std::string& name, const std::string& fallback) const {
  auto it = query.find(name);
  return it == query.end() ? fallback : it->second;
}

std::string HttpRequest::Header(const std::string& name) const {
  auto it = headers.find(name);
  return it == headers.end() ? "" : it->second;
}

Status HttpServer::Start(const std::string& host, uint16_t port, Handler handler) {
  handler_ = std::move(handler);
  return listener_.Start(host, port, [this](Socket& s) { Serve(s); });
}

void HttpServer::Serve(Socket& socket) {
  std::string buffer, head;
  while (ReadHead(socket, &buffer, &head)) {
    HttpRequest request;
    HttpResponse response;
    bool keep_alive = true;
    const std::string line = ParseHead(head, &request.headers);
    const size_t a = line.find(' ');
    const size_t b = line.rfind(' ');
    size_t length = 0;
    if (a == std::string::npos || b == a || !line.substr(b + 1).starts_with("HTTP/1.") ||
        request.headers.contains("transfer-encoding") ||
        !ContentLength(request.headers, &length)) {
      response.status = 400;
      keep_alive = false;
    } else if (length > kMaxBodyBytes) {
      response.status = 413;
      keep_alive = false;
    } else {
      request.method = line.substr(0, a);
      const std::string target = line.substr(a + 1, b - a - 1);
      const size_t q = target.find('?');
      request.path = target.substr(0, q);
      if (q != std::string::npos) ParseQuery(std::string_view(target).substr(q + 1), &request.query);
      if (Lower(request.Header("expect")) == "100-continue" &&
          !socket.WriteAll("HTTP/1.1 100 Continue\r\n\r\n")) {
        return;
      }
      if (!ReadBody(socket, &buffer, length, &request.body)) return;
      keep_alive = Lower(request.Header("connection")) != "close" && line.back() == '1';
      handler_(request, &response);
    }

    std::string out = "HTTP/1.1 " + std::to_string(response.status) + " " +
                      Reason(response.status) + "\r\nContent-Type: " + response.content_type +
                      "\r\n";
    for (const auto& [name, value] : response.headers) out += name + ": " + value + "\r\n";
    if (response.stream) {
      out += "Connection: close\r\n\r\n";
      if (socket.WriteAll(out)) {
        response.stream([&](std::string_view data) { return socket.WriteAll(data); });
      }
      return;
    }
    out += "Content-Length: " + std::to_string(response.body.size()) + "\r\n";
    if (!keep_alive) out += "Connection: close\r\n";
    out += "\r\n";
    if (request.method != "HEAD") out += response.body;
    if (!socket.WriteAll(out) || !keep_alive) return;
  }
}

Status HttpClient::Do(const std::string& method, const std::string& target,
                      const std::vector<std::pair<std::string, std::string>>& headers,
                      std::string_view body, int timeout_ms, Reply* reply) {
  std::string request = method + " " + target + " HTTP/1.1\r\nHost: " + host_ + "\r\n";
  for (const auto& [name, value] : headers) request += name + ": " + value + "\r\n";
  request += "Content-Length: " + std::to_string(body.size()) + "\r\n\r\n";
  request.append(body);
  Status s = Exchange(request, timeout_ms, reply);
  if (!s.ok()) socket_.Close();
  return s;
}

Status HttpClient::Exchange(const std::string& request, int timeout_ms, Reply* reply) {
  if (!socket_.valid()) {
    buffer_.clear();
    STRATA_RETURN_IF_ERROR(Socket::Connect(host_, port_, timeout_ms, &socket_));
  }
  socket_.SetTimeout(timeout_ms);
  if (!socket_.WriteAll(request)) return Status::Unavailable("connection lost while sending");
  std::string head;
  if (!ReadHead(socket_, &buffer_, &head)) return Status::Unavailable("no response");
  reply->headers.clear();
  const std::string line = ParseHead(head, &reply->headers);
  size_t length = 0;
  if (line.size() < 12 || !ContentLength(reply->headers, &length)) {
    return Status::Corruption("malformed HTTP response");
  }
  reply->status = std::atoi(line.c_str() + 9);
  if (!ReadBody(socket_, &buffer_, length, &reply->body)) {
    return Status::Unavailable("connection lost while receiving");
  }
  if (auto it = reply->headers.find("connection");
      it != reply->headers.end() && Lower(it->second) == "close") {
    socket_.Close();
  }
  return Status::OK();
}

}  // namespace strata::net
