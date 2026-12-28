#include "server/transport.h"

#include <chrono>

#include "common/coding.h"
#include "common/crc32c.h"

namespace strata::server {
namespace {

// Frame: [masked crc32c of the rest : 4][length : 4][kind : 1][payload]
enum FrameKind : char { kRaftMessage = 1, kSnapshotBegin = 2, kSnapshotChunk = 3, kSnapshotEnd = 4 };

constexpr size_t kFrameHeader = 9;
constexpr uint32_t kMaxFrame = 64 << 20;
constexpr size_t kMaxQueuedBytes = 64 << 20;
constexpr size_t kSnapshotChunkBytes = 256 << 10;
constexpr int kConnectTimeoutMs = 500;
constexpr int kIoTimeoutMs = 2000;
constexpr int kSnapshotTimeoutMs = 30000;

std::string Frame(FrameKind kind, std::string_view payload) {
  std::string out(kFrameHeader, '\0');
  EncodeFixed32(out.data() + 4, static_cast<uint32_t>(payload.size()));
  out[8] = kind;
  out.append(payload);
  EncodeFixed32(out.data(), crc32c::Mask(crc32c::Extend(0, out.data() + 4, out.size() - 4)));
  return out;
}

bool ReadFrame(net::Socket& socket, char* kind, std::string* payload) {
  char header[kFrameHeader];
  if (!socket.ReadExactly(header, kFrameHeader)) return false;
  const uint32_t length = DecodeFixed32(header + 4);
  if (length > kMaxFrame) return false;
  payload->resize(length);
  if (!socket.ReadExactly(payload->data(), length)) return false;
  uint32_t crc = crc32c::Extend(0, header + 4, kFrameHeader - 4);
  crc = crc32c::Extend(crc, payload->data(), length);
  *kind = header[8];
  return crc == crc32c::Unmask(DecodeFixed32(header));
}

}  // namespace

Transport::Transport(raft::NodeId self, std::map<raft::NodeId, PeerAddress> peers) : self_(self) {
  for (auto& [id, address] : peers) {
    if (id == self) {
      listen_port_ = address.raft_port;
      continue;
    }
    auto peer = std::make_unique<Peer>();
    peer->id = id;
    peer->address = std::move(address);
    peers_[id] = std::move(peer);
  }
}

Status Transport::Start(const std::string& bind_host, Handlers handlers) {
  handlers_ = std::move(handlers);
  STRATA_RETURN_IF_ERROR(
      listener_.Start(bind_host, listen_port_, [this](net::Socket& s) { Receive(s); }));
  for (auto& [id, peer] : peers_) {
    peer->sender = std::thread(&Transport::SendLoop, this, peer.get());
    peer->snapshot_sender = std::thread(&Transport::SnapshotLoop, this, peer.get());
  }
  return Status::OK();
}

void Transport::Stop() {
  if (stopping_.exchange(true)) return;
  for (auto& [id, peer] : peers_) {
    {
      std::lock_guard lock(peer->mu);
      peer->cv.notify_all();
    }
    if (peer->sender.joinable()) peer->sender.join();
    if (peer->snapshot_sender.joinable()) peer->snapshot_sender.join();
  }
  listener_.Stop();
}

void Transport::Send(std::vector<raft::Message> messages) {
  if (isolated_) return;
  for (const raft::Message& m : messages) {
    auto it = peers_.find(m.to);
    if (it == peers_.end()) continue;
    std::string frame = Frame(kRaftMessage, raft::EncodeMessage(m));
    Peer& peer = *it->second;
    std::lock_guard lock(peer.mu);
    if (peer.queued_bytes + frame.size() > kMaxQueuedBytes) continue;
    peer.queued_bytes += frame.size();
    peer.queue.push_back(std::move(frame));
    peer.cv.notify_all();
  }
}

void Transport::SendLoop(Peer* peer) {
  net::Socket socket;
  std::string batch;
  while (true) {
    batch.clear();
    {
      std::unique_lock lock(peer->mu);
      peer->cv.wait(lock, [&] { return stopping_ || !peer->queue.empty(); });
      if (stopping_) return;
      for (const std::string& frame : peer->queue) batch += frame;
      peer->queue.clear();
      peer->queued_bytes = 0;
    }
    if (isolated_) {
      socket.Close();
      continue;
    }
    if (!socket.valid()) {
      if (!net::Socket::Connect(peer->address.host, peer->address.raft_port, kConnectTimeoutMs,
                                &socket)
               .ok()) {
        std::unique_lock lock(peer->mu);
        peer->cv.wait_for(lock, std::chrono::milliseconds(50), [&] { return stopping_.load(); });
        continue;
      }
      socket.SetTimeout(kIoTimeoutMs);
    }
    if (socket.WriteAll(batch)) {
      bytes_sent_ += batch.size();
    } else {
      socket.Close();
    }
  }
}

void Transport::SendSnapshot(raft::NodeId to, std::unique_ptr<Store::Reader> reader) {
  Peer& peer = *peers_.at(to);
  std::lock_guard lock(peer.mu);
  peer.snapshot = std::move(reader);
  peer.cv.notify_all();
}

void Transport::SnapshotLoop(Peer* peer) {
  while (true) {
    std::unique_ptr<Store::Reader> reader;
    {
      std::unique_lock lock(peer->mu);
      peer->cv.wait(lock, [&] { return stopping_ || peer->snapshot != nullptr; });
      if (stopping_) return;
      reader = std::move(peer->snapshot);
    }
    const bool ok = TransferSnapshot(*peer, reader.get());
    reader.reset();
    handlers_.on_snapshot_sent(peer->id, ok);
  }
}

bool Transport::TransferSnapshot(const Peer& peer, Store::Reader* reader) {
  net::Socket socket;
  if (isolated_ || !net::Socket::Connect(peer.address.host, peer.address.raft_port,
                                         kConnectTimeoutMs, &socket)
                        .ok()) {
    return false;
  }
  socket.SetTimeout(kSnapshotTimeoutMs);
  std::string header;
  PutVarint(&header, self_);
  PutVarint(&header, reader->index());
  PutVarint(&header, reader->term());
  if (!socket.WriteAll(Frame(kSnapshotBegin, header))) return false;
  std::string chunk;
  while (true) {
    if (stopping_ || isolated_ || !reader->Next(kSnapshotChunkBytes, &chunk).ok()) return false;
    if (chunk.empty()) break;
    if (!socket.WriteAll(Frame(kSnapshotChunk, chunk))) return false;
    bytes_sent_ += chunk.size();
  }
  char reply = 0;
  return socket.WriteAll(Frame(kSnapshotEnd, "")) && socket.ReadExactly(&reply, 1) && reply == 1;
}

void Transport::Receive(net::Socket& socket) {
  char kind;
  std::string payload;
  while (!stopping_ && ReadFrame(socket, &kind, &payload)) {
    if (isolated_) return;
    if (kind == kSnapshotBegin) {
      const char reply = ReceiveSnapshot(socket, payload) ? 1 : 0;
      (void)socket.WriteAll({&reply, 1});
      return;
    }
    raft::Message m;
    if (kind != kRaftMessage || !raft::DecodeMessage(payload, &m).ok()) return;
    handlers_.on_message(std::move(m));
  }
}

bool Transport::ReceiveSnapshot(net::Socket& socket, std::string_view header) {
  IncomingSnapshot snapshot;
  uint64_t from;
  if (!GetVarint(&header, &from) || !GetVarint(&header, &snapshot.index) ||
      !GetVarint(&header, &snapshot.term) ||
      !handlers_.new_snapshot_writer(&snapshot.writer).ok()) {
    return false;
  }
  snapshot.from = static_cast<raft::NodeId>(from);
  socket.SetTimeout(kSnapshotTimeoutMs);
  char kind;
  std::string chunk;
  while (!stopping_ && !isolated_ && ReadFrame(socket, &kind, &chunk)) {
    if (kind == kSnapshotEnd) return handlers_.on_snapshot(std::move(snapshot));
    if (kind != kSnapshotChunk || !snapshot.writer->Add(chunk).ok()) return false;
  }
  return false;
}

}  // namespace strata::server
