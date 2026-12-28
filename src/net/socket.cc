#include "net/socket.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <memory>

namespace strata::net {
namespace {

Status Errno(const std::string& what) { return Status::IOError(what + ": " + std::strerror(errno)); }

void DisableNagle(int fd) {
  int one = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

struct AddrInfoDeleter {
  void operator()(addrinfo* a) const { ::freeaddrinfo(a); }
};
using AddrInfo = std::unique_ptr<addrinfo, AddrInfoDeleter>;

Status Resolve(const std::string& host, uint16_t port, AddrInfo* out) {
  addrinfo hints{};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* raw = nullptr;
  if (int rc = ::getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &raw); rc != 0) {
    return Status::Unavailable("cannot resolve " + host + ": " + ::gai_strerror(rc));
  }
  out->reset(raw);
  return Status::OK();
}

}  // namespace

Socket& Socket::operator=(Socket&& other) noexcept {
  if (this != &other) {
    Close();
    fd_ = other.Release();
  }
  return *this;
}

int Socket::Release() {
  int fd = fd_;
  fd_ = -1;
  return fd;
}

void Socket::Close() {
  if (fd_ >= 0) ::close(fd_);
  fd_ = -1;
}

Status Socket::Connect(const std::string& host, uint16_t port, int timeout_ms, Socket* out) {
  AddrInfo addr;
  STRATA_RETURN_IF_ERROR(Resolve(host, port, &addr));
  Socket s(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
  if (!s.valid()) return Errno("socket");
  if (::connect(s.fd(), addr->ai_addr, addr->ai_addrlen) != 0) {
    if (errno != EINPROGRESS) return Errno("connect");
    pollfd p{s.fd(), POLLOUT, 0};
    if (::poll(&p, 1, timeout_ms) <= 0) return Status::Unavailable("connect timed out");
    int err = 0;
    socklen_t len = sizeof(err);
    ::getsockopt(s.fd(), SOL_SOCKET, SO_ERROR, &err, &len);
    if (err != 0) {
      errno = err;
      return Errno("connect");
    }
  }
  ::fcntl(s.fd(), F_SETFL, ::fcntl(s.fd(), F_GETFL) & ~O_NONBLOCK);
  DisableNagle(s.fd());
  *out = std::move(s);
  return Status::OK();
}

void Socket::SetTimeout(int timeout_ms) {
  timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
  ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  ::setsockopt(fd_, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
}

bool Socket::WriteAll(std::string_view data) {
  while (!data.empty()) {
    ssize_t n = ::send(fd_, data.data(), data.size(), MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    data.remove_prefix(static_cast<size_t>(n));
  }
  return true;
}

ssize_t Socket::ReadSome(char* dst, size_t n) {
  while (true) {
    ssize_t r = ::recv(fd_, dst, n, 0);
    if (r >= 0 || errno != EINTR) return r;
  }
}

bool Socket::ReadExactly(char* dst, size_t n) {
  while (n > 0) {
    ssize_t r = ReadSome(dst, n);
    if (r <= 0) return false;
    dst += r;
    n -= static_cast<size_t>(r);
  }
  return true;
}

Status Listener::Start(const std::string& host, uint16_t port, Handler handler) {
  AddrInfo addr;
  STRATA_RETURN_IF_ERROR(Resolve(host, port, &addr));
  listen_fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (listen_fd_ < 0) return Errno("socket");
  int one = 1;
  ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  if (::bind(listen_fd_, addr->ai_addr, addr->ai_addrlen) != 0 || ::listen(listen_fd_, 512) != 0) {
    Status s = Errno("cannot listen on " + host + ":" + std::to_string(port));
    ::close(listen_fd_);
    listen_fd_ = -1;
    return s;
  }
  sockaddr_in bound{};
  socklen_t len = sizeof(bound);
  ::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&bound), &len);
  port_ = ntohs(bound.sin_port);
  handler_ = std::move(handler);
  accept_thread_ = std::thread(&Listener::AcceptLoop, this);
  return Status::OK();
}

void Listener::Stop() {
  if (listen_fd_ < 0) return;
  stopping_ = true;
  accept_thread_.join();
  ::close(listen_fd_);
  listen_fd_ = -1;
  Reap(true);
}

void Listener::AcceptLoop() {
  while (!stopping_) {
    pollfd p{listen_fd_, POLLIN, 0};
    const int ready = ::poll(&p, 1, 100);
    Reap(false);
    if (ready <= 0) continue;
    const int fd = ::accept4(listen_fd_, nullptr, nullptr, SOCK_CLOEXEC);
    if (fd < 0) continue;
    DisableNagle(fd);
    std::lock_guard lock(mu_);
    Connection& c = connections_.emplace_back();
    c.socket = Socket(fd);
    c.thread = std::thread([this, &c] {
      handler_(c.socket);
      // Tell the peer now; the descriptor itself is closed when the connection is reaped.
      ::shutdown(c.socket.fd(), SHUT_RDWR);
      c.done = true;
    });
  }
}

void Listener::Reap(bool all) {
  std::list<Connection> finished;
  {
    std::lock_guard lock(mu_);
    for (auto it = connections_.begin(); it != connections_.end();) {
      auto next = std::next(it);
      if (all) ::shutdown(it->socket.fd(), SHUT_RDWR);
      if (all || it->done) finished.splice(finished.end(), connections_, it);
      it = next;
    }
  }
  for (Connection& c : finished) c.thread.join();
}

}  // namespace strata::net
