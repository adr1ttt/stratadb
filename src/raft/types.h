#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"

namespace strata::raft {

using NodeId = uint32_t;
inline constexpr NodeId kNoNode = 0;

struct Entry {
  uint64_t index = 0;
  uint64_t term = 0;
  std::string data;  // empty for the marker entry a new leader appends

  bool operator==(const Entry&) const = default;
};

// The part of a node's state that must reach disk before it answers anybody.
struct HardState {
  uint64_t term = 0;
  NodeId vote = kNoNode;

  bool operator==(const HardState&) const = default;
};

enum class MessageType : uint8_t {
  kPreVote = 1,
  kPreVoteReply,
  kVote,
  kVoteReply,
  kAppend,
  kAppendReply,
  kHeartbeat,
  kHeartbeatReply,
};

struct Message {
  MessageType type = MessageType::kHeartbeat;
  NodeId from = kNoNode;
  NodeId to = kNoNode;
  uint64_t term = 0;

  // kAppend: position of the entry just before `entries`.
  // votes: position of the candidate's last entry.
  // kAppendReply: last index known to match, or the rejected position.
  uint64_t index = 0;
  uint64_t log_term = 0;

  uint64_t commit = 0;
  bool reject = false;
  uint64_t hint_index = 0;  // on rejection, where the logs may still agree
  uint64_t hint_term = 0;
  uint64_t round = 0;  // heartbeat round, echoed back to confirm leadership for reads
  std::vector<Entry> entries;
};

std::string EncodeMessage(const Message& m);
Status DecodeMessage(std::string_view in, Message* out);

void EncodeEntry(std::string* dst, const Entry& e);
bool DecodeEntry(std::string_view* in, Entry* out);

}  // namespace strata::raft
