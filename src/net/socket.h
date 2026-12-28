#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>

#include "common/status.h"

namespace strata::net {

// Owns a connected TCP socket.
class Socket {
 public:
  Socket() = default;
  explicit Socket(int fd) : fd_(fd) {}
  Socket(Socket&& other) noexcept : fd_(other.Release()) {}
  Socket& operator=(Socket&& other) noexcept;
  ~Socket() { Close(); }

  static Status Connect(const std::string& host, uint16_t port, int timeout_ms, Socket* out);

  bool valid() const { return fd_ >= 0; }
  int fd() const { return fd_; }
  int Release();
  void Close();
  void SetTimeout(int timeout_ms);  // applies to each read and write; 0 waits forever

  bool WriteAll(std::string_view data);
  bool ReadExactly(char* dst, size_t n);
  // One read of up to n bytes; 0 on end of stream, -1 on error or timeout.
  ssize_t ReadSome(char* dst, size_t n);

 private:
  int fd_ = -1;
};

// Accepts connections and runs each one on its own thread.
class Listener {
 public:
  using Handler = std::function<void(Socket&)>;

  ~Listener() { Stop(); }

  // Port 0 picks a free one; port() reports it.
  Status Start(const std::string& host, uint16_t port, Handler handler);
  void Stop();  // closes every connection and waits for the handlers to return
  uint16_t port() const { return port_; }

 private:
  struct Connection {
    Socket socket;
    std::thread thread;
    std::atomic<bool> done{false};
  };

  void AcceptLoop();
  void Reap(bool all);

  Handler handler_;
  int listen_fd_ = -1;
  uint16_t port_ = 0;
  std::atomic<bool> stopping_{false};
  std::thread accept_thread_;
  std::mutex mu_;
  std::list<Connection> connections_;
};

}  // namespace strata::net
