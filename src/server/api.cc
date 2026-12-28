#include "server/api.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>

#include "common/json.h"

namespace strata::server {
namespace {

constexpr size_t kMaxKeyBytes = 4096;
constexpr size_t kMaxValueBytes = 4 << 20;
constexpr size_t kMaxScan = 10000;

std::string ErrorBody(std::string_view message) {
  return JsonWriter().BeginObject().Key("error").String(message).EndObject().str();
}

uint64_t ParseUint(const std::string& s, uint64_t fallback) {
  if (s.empty() || s.find_first_not_of("0123456789") != std::string::npos) return fallback;
  return std::strtoull(s.c_str(), nullptr, 10);
}

}  // namespace

void Api::Handle(const net::HttpRequest& request, net::HttpResponse* response) {
  if (request.path.starts_with("/v1/kv/")) return HandleKey(request, response);
  if (request.path == "/v1/scan") return HandleScan(request, response);
  if (request.path == "/v1/status") return HandleStatus(response);
  if (request.path == "/metrics") return HandleMetrics(response);
  if (request.path == "/health") {
    response->body = "{\"ok\":true}";
    return;
  }
  if (allow_faults_ && request.path == "/v1/debug/digest") return HandleDigest(response);
  if (allow_faults_ && request.path == "/v1/debug/isolate" && request.method == "POST") {
    node_->SetIsolated(request.Query("on") == "1");
    response->body = "{}";
    return;
  }
  response->status = 404;
  response->body = ErrorBody("no such endpoint");
}

void Api::Fail(const Status& s, net::HttpResponse* response) {
  if (s.IsNotFound()) {
    response->status = 404;
    response->body = ErrorBody("key not found");
    return;
  }
  response->body = ErrorBody(s.ToString());
  if (s.code() != Status::Code::kUnavailable) {
    response->status = s.code() == Status::Code::kInvalidArgument ? 400 : 500;
    return;
  }
  const NodeStatus status = node_->GetStatus();
  if (status.leader == status.id) {
    response->status = 503;
  } else {
    response->status = 421;
    response->headers.emplace_back("X-Strata-Leader", std::to_string(status.leader));
  }
}

void Api::HandleKey(const net::HttpRequest& request, net::HttpResponse* response) {
  const std::string key =
      net::UrlDecode(std::string_view(request.path).substr(sizeof("/v1/kv/") - 1), false);
  if (key.empty() || key.size() > kMaxKeyBytes || request.body.size() > kMaxValueBytes) {
    return Fail(Status::InvalidArgument("key must be 1 to 4096 bytes and value at most 4 MiB"),
                response);
  }
  if (request.method == "GET") {
    std::string value;
    if (Status s = node_->Get(key, &value); !s.ok()) return Fail(s, response);
    response->content_type = "application/octet-stream";
    response->body = std::move(value);
    return;
  }

  Command command;
  command.key = key;
  command.client = ParseUint(request.Header("x-strata-client"), 0);
  command.sequence = ParseUint(request.Header("x-strata-sequence"), 0);
  if (request.method == "PUT") {
    command.op = Op::kPut;
    command.value = request.body;
    if (request.HasQuery("expect") || request.HasQuery("expect_absent")) {
      command.op = Op::kCompareAndSet;
      if (request.HasQuery("expect")) command.expected = request.Query("expect");
    }
  } else if (request.method == "DELETE") {
    command.op = Op::kDelete;
  } else {
    response->status = 405;
    response->body = ErrorBody("use GET, PUT or DELETE");
    return;
  }
  bool applied = false;
  if (Status s = node_->Write(command, &applied); !s.ok()) return Fail(s, response);
  if (!applied) response->status = 409;
  response->body = applied ? "{\"applied\":true}" : "{\"applied\":false}";
}

void Api::HandleScan(const net::HttpRequest& request, net::HttpResponse* response) {
  const size_t limit = std::min<uint64_t>(ParseUint(request.Query("limit"), 100), kMaxScan);
  std::vector<KeyValue> rows;
  if (Status s = node_->Scan(request.Query("start"), request.Query("prefix"), limit, &rows);
      !s.ok()) {
    return Fail(s, response);
  }
  JsonWriter json;
  json.BeginArray();
  for (const KeyValue& row : rows) {
    json.BeginObject().Key("key").String(row.key).Key("value").String(row.value).EndObject();
  }
  json.EndArray();
  response->body = json.str();
}

void Api::HandleStatus(net::HttpResponse* response) {
  const NodeStatus s = node_->GetStatus();
  const DBStats db = node_->store().GetStats();
  JsonWriter json;
  json.BeginObject();
  json.Key("id").Int(s.id).Key("role").String(s.role).Key("leader").Int(s.leader);
  json.Key("term").Int(s.term).Key("commit").Int(s.commit).Key("applied").Int(s.applied);
  json.Key("log_first").Int(s.log_first).Key("log_last").Int(s.log_last);
  json.Key("log_syncs").Int(s.log_syncs);
  json.Key("snapshots_sent").Int(s.snapshots_sent);
  json.Key("snapshots_installed").Int(s.snapshots_installed);
  json.Key("network_bytes_sent").Int(s.network_bytes_sent);
  json.Key("isolated").Bool(s.isolated);
  json.Key("uptime_ms")
      .Int(static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::steady_clock::now() - started_)
                                     .count()));
  json.Key("peers").BeginArray();
  for (const PeerStatus& p : s.peers) {
    json.BeginObject().Key("id").Int(p.id).Key("match").Int(p.match);
    json.Key("state").String(p.state).Key("active").Bool(p.active).EndObject();
  }
  json.EndArray();

  json.Key("storage").BeginObject();
  json.Key("levels").BeginArray();
  for (const LevelStats& level : db.levels) {
    json.BeginObject().Key("files").Int(static_cast<uint64_t>(level.files));
    json.Key("bytes").Int(level.bytes).EndObject();
  }
  json.EndArray();
  json.Key("memtable_bytes").Int(db.memtable_bytes);
  json.Key("immutable_memtables").Int(db.immutable_memtables);
  json.Key("user_bytes").Int(db.user_bytes).Key("wal_bytes").Int(db.wal_bytes);
  json.Key("flush_bytes").Int(db.flush_bytes);
  json.Key("compaction_write_bytes").Int(db.compaction_write_bytes);
  json.Key("flushes").Int(db.flushes).Key("compactions").Int(db.compactions);
  json.Key("tables_probed").Int(db.tables_probed).Key("tables_filtered").Int(db.tables_filtered);
  json.Key("cache_hits").Int(db.cache_hits).Key("cache_misses").Int(db.cache_misses);
  json.Key("recovered_records").Int(db.recovered_records);
  json.Key("recovery_ms").Double(static_cast<double>(db.recovery_micros) / 1000.0);
  json.EndObject().EndObject();
  response->body = json.str();
}

void Api::HandleMetrics(net::HttpResponse* response) {
  const NodeStatus s = node_->GetStatus();
  const DBStats db = node_->store().GetStats();
  std::string out;
  auto metric = [&](const char* name, const char* type, uint64_t v) {
    out += std::string("# TYPE strata_") + name + " " + type + "\nstrata_" + name + " " +
           std::to_string(v) + "\n";
  };
  metric("raft_is_leader", "gauge", s.role == "leader");
  metric("raft_term", "gauge", s.term);
  metric("raft_commit_index", "gauge", s.commit);
  metric("raft_applied_index", "gauge", s.applied);
  metric("raft_log_entries", "gauge", s.log_last + 1 - s.log_first);
  metric("raft_log_syncs_total", "counter", s.log_syncs);
  metric("raft_snapshots_sent_total", "counter", s.snapshots_sent);
  metric("raft_snapshots_installed_total", "counter", s.snapshots_installed);
  metric("network_sent_bytes_total", "counter", s.network_bytes_sent);
  metric("storage_memtable_bytes", "gauge", db.memtable_bytes);
  metric("storage_user_bytes_total", "counter", db.user_bytes);
  metric("storage_wal_bytes_total", "counter", db.wal_bytes);
  metric("storage_flush_bytes_total", "counter", db.flush_bytes);
  metric("storage_compaction_bytes_total", "counter", db.compaction_write_bytes);
  metric("storage_stall_micros_total", "counter", db.stall_micros);
  metric("storage_bloom_probes_total", "counter", db.tables_probed);
  metric("storage_bloom_filtered_total", "counter", db.tables_filtered);
  metric("storage_cache_hits_total", "counter", db.cache_hits);
  metric("storage_cache_misses_total", "counter", db.cache_misses);
  out += "# TYPE strata_storage_level_bytes gauge\n";
  for (int level = 0; level < kNumLevels; level++) {
    out += "strata_storage_level_bytes{level=\"" + std::to_string(level) + "\"} " +
           std::to_string(db.levels[level].bytes) + "\n";
  }
  response->content_type = "text/plain; version=0.0.4";
  response->body = std::move(out);
}

void Api::HandleDigest(net::HttpResponse* response) {
  uint64_t index, keys;
  uint32_t crc;
  if (Status s = node_->store().Digest(&index, &crc, &keys); !s.ok()) return Fail(s, response);
  JsonWriter json;
  json.BeginObject().Key("index").Int(index).Key("crc").Int(crc).Key("keys").Int(keys).EndObject();
  response->body = json.str();
}

}  // namespace strata::server
