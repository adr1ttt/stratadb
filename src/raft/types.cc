#include "raft/types.h"

#include "common/coding.h"

namespace strata::raft {

void EncodeEntry(std::string* dst, const Entry& e) {
  PutVarint(dst, e.index);
  PutVarint(dst, e.term);
  PutLengthPrefixed(dst, e.data);
}

bool DecodeEntry(std::string_view* in, Entry* out) {
  std::string_view data;
  if (!GetVarint(in, &out->index) || !GetVarint(in, &out->term) || !GetLengthPrefixed(in, &data)) {
    return false;
  }
  out->data = data;
  return true;
}

std::string EncodeMessage(const Message& m) {
  std::string out;
  out.push_back(static_cast<char>(m.type));
  out.push_back(m.reject ? 1 : 0);
  for (uint64_t v : {uint64_t{m.from}, uint64_t{m.to}, m.term, m.index, m.log_term, m.commit,
                     m.hint_index, m.hint_term, m.round, uint64_t{m.entries.size()}}) {
    PutVarint(&out, v);
  }
  for (const Entry& e : m.entries) EncodeEntry(&out, e);
  return out;
}

Status DecodeMessage(std::string_view in, Message* out) {
  const Status bad = Status::Corruption("malformed raft message");
  if (in.size() < 2) return bad;
  const auto type = static_cast<uint8_t>(in[0]);
  if (type < static_cast<uint8_t>(MessageType::kPreVote) ||
      type > static_cast<uint8_t>(MessageType::kHeartbeatReply)) {
    return bad;
  }
  out->type = static_cast<MessageType>(type);
  out->reject = in[1] != 0;
  in.remove_prefix(2);
  uint64_t from, to, count;
  for (uint64_t* v : {&from, &to, &out->term, &out->index, &out->log_term, &out->commit,
                      &out->hint_index, &out->hint_term, &out->round, &count}) {
    if (!GetVarint(&in, v)) return bad;
  }
  out->from = static_cast<NodeId>(from);
  out->to = static_cast<NodeId>(to);
  out->entries.clear();
  for (uint64_t i = 0; i < count; i++) {
    Entry e;
    if (!DecodeEntry(&in, &e)) return bad;
    out->entries.push_back(std::move(e));
  }
  return Status::OK();
}

}  // namespace strata::raft
