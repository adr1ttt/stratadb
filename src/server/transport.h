#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "net/socket.h"
#include "raft/types.h"
#include "server/store.h"

namespace strata::server {

struct PeerAddress {
  std::string host;
  uint16_t raft_port = 0;
  uint16_t http_port = 0;
};

struct IncomingSnapshot {
  raft::NodeId from = raft::kNoNode;
  uint64_t index = 0;
  uint64_t term = 0;
  std::unique_ptr<Store::Writer> writer;
};

// Moves Raft messages and snapshots between nodes over TCP. Delivery is best effort: a message
// that cannot be sent is dropped, because Raft recovers from loss on its own.
class Transport {
 public:
  struct Handlers {
    std::function<void(raft::Message)> on_message;
    std::function<Status(std::unique_ptr<Store::Writer>*)> new_snapshot_writer;
    // Returns true once the snapshot has been installed.
    std::function<bool(IncomingSnapshot)> on_snapshot;
    std::function<void(raft::NodeId to, bool ok)> on_snapshot_sent;
  };

  Transport(raft::NodeId self, std::map<raft::NodeId, PeerAddress> peers);
  ~Transport() { Stop(); }

  Status Start(const std::string& bind_host, Handlers handlers);
  void Stop();

  void Send(std::vector<raft::Message> messages);
  void SendSnapshot(raft::NodeId to, std::unique_ptr<Store::Reader> reader);

  // Simulates a network partition: nothing gets in or out.
  void SetIsolated(bool isolated) { isolated_ = isolated; }
  bool isolated() const { return isolated_; }

  uint64_t bytes_sent() const { return bytes_sent_; }

 private:
  struct Peer {
    raft::NodeId id;
    PeerAddress address;
    std::mutex mu;
    std::condition_variable cv;
    std::deque<std::string> queue;  // encoded frames
    size_t queued_bytes = 0;
    std::unique_ptr<Store::Reader> snapshot;
    std::thread sender;
    std::thread snapshot_sender;
  };

  void SendLoop(Peer* peer);
  void SnapshotLoop(Peer* peer);
  bool TransferSnapshot(const Peer& peer, Store::Reader* reader);
  void Receive(net::Socket& socket);
  bool ReceiveSnapshot(net::Socket& socket, std::string_view header);

  const raft::NodeId self_;
  Handlers handlers_;
  std::map<raft::NodeId, std::unique_ptr<Peer>> peers_;
  uint16_t listen_port_;
  net::Listener listener_;
  std::atomic<bool> stopping_{false};
  std::atomic<bool> isolated_{false};
  std::atomic<uint64_t> bytes_sent_{0};
};

}  // namespace strata::server
