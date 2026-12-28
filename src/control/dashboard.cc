#include "control/dashboard.h"

#include <algorithm>
#include <chrono>
#include <cstdio>

#include "common/json.h"
#include "control/assets.h"

namespace strata::control {
namespace {

constexpr int kPollMs = 250;
constexpr size_t kSamplesKept = 240;  // one minute
constexpr size_t kEventsKept = 60;

int64_t WallMillis() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::string WithCommas(uint64_t v) {
  std::string s = std::to_string(v);
  for (size_t i = s.size(); i > 3; i -= 3) s.insert(i - 3, ",");
  return s;
}

std::string Seconds(int64_t ms) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%.1f s", static_cast<double>(ms) / 1000.0);
  return buf;
}

}  // namespace

Dashboard::Dashboard(LocalCluster* cluster, int clients, int initial_rate)
    : cluster_(cluster), client_(cluster->endpoints(), 5000) {
  workload_ = std::make_unique<Workload>(cluster->endpoints(), clients, [this](int64_t ms) {
    AddEvent("stall", "Writes were on hold for " + Seconds(ms));
  });
  workload_->SetRate(initial_rate);
  poller_ = std::thread(&Dashboard::PollLoop, this);
}

void Dashboard::Shutdown() {
  std::lock_guard lock(mu_);
  stop_ = true;
  cv_.notify_all();
}

Dashboard::~Dashboard() {
  Shutdown();
  poller_.join();
  workload_.reset();
}

void Dashboard::AddEvent(const std::string& kind, const std::string& text) {
  std::lock_guard lock(mu_);
  events_.push_back({next_event_++, WallMillis(), kind, text});
  if (events_.size() > kEventsKept) events_.pop_front();
}

void Dashboard::PollLoop() {
  auto last = std::chrono::steady_clock::now();
  while (true) {
    {
      std::unique_lock lock(mu_);
      if (cv_.wait_for(lock, std::chrono::milliseconds(kPollMs), [&] { return stop_; })) return;
    }
    const auto now = std::chrono::steady_clock::now();
    PollOnce(std::chrono::duration_cast<std::chrono::milliseconds>(now - last).count());
    last = now;
  }
}

void Dashboard::PollOnce(int64_t span_ms) {
  struct Reading {
    bool running = false;
    std::string body;
    JsonValue status;
  };
  std::map<uint32_t, Reading> readings;
  for (uint32_t id : cluster_->ids()) {
    Reading& r = readings[id];
    r.running = cluster_->Running(id);
    if (!r.running) continue;
    const Endpoint e = cluster_->endpoint(id);
    net::HttpClient http(e.host, e.http_port);
    net::HttpClient::Reply reply;
    if (http.Do("GET", "/v1/status", {}, "", 200, &reply).ok() && ParseJson(reply.body, &r.status)) {
      r.body = std::move(reply.body);
    }
  }

  std::vector<std::pair<std::string, std::string>> news;
  std::unique_lock lock(mu_);
  uint64_t frontier = 0;
  for (auto& [id, r] : readings) frontier = std::max(frontier, r.status["commit"].AsInt());

  Sample sample;
  sample.at_ms = WallMillis();
  sample.span_ms = span_ms;
  for (auto& [id, r] : readings) {
    NodeView& n = nodes_[id];
    const std::string name = "Node " + std::to_string(id);
    if (n.running && !r.running) n.status_json.clear();
    const bool answered_before = !n.status_json.empty();
    n.running = r.running;
    n.status_json = std::move(r.body);
    if (n.status_json.empty()) continue;
    n.isolated = r.status["isolated"].boolean;
    n.applied = r.status["applied"].AsInt();
    n.snapshots_installed = r.status["snapshots_installed"].AsInt();
    sample.applied[id] = n.applied;
    if (!answered_before && !n.catching_up) {
      n.catching_up = true;
      n.returned_at_ms = sample.at_ms;
      n.returned_with = n.applied;
      n.snapshots_before = 0;
    }
    // Close enough: the reading of the leader is a few milliseconds older or newer.
    if (n.catching_up && !n.isolated && frontier > 0 && n.applied + 200 >= frontier) {
      n.catching_up = false;
      const uint64_t gained = n.applied - std::min(n.applied, n.returned_with);
      if (gained > 200 && n.returned_with > 0) {
        const bool snapshot = n.snapshots_installed > n.snapshots_before;
        news.emplace_back("caught-up", name + " caught up on " + WithCommas(gained) +
                                           " entries in " +
                                           Seconds(sample.at_ms - n.returned_at_ms) +
                                           (snapshot ? " using a snapshot" : " from the log"));
      }
    }
    if (r.status["role"].string == "leader" && r.status["term"].AsInt() > term_) {
      term_ = r.status["term"].AsInt();
      leader_ = id;
      news.emplace_back("leader", name + " was elected leader for term " + std::to_string(term_));
    }
  }
  sample.load = workload_->TakeInterval();
  samples_.push_back(std::move(sample));
  if (samples_.size() > kSamplesKept) samples_.pop_front();
  version_++;
  lock.unlock();
  for (const auto& [kind, text] : news) AddEvent(kind, text);
  cv_.notify_all();
}

std::string Dashboard::StateJson(uint64_t* last_event, size_t samples) {
  const Workload::Totals totals = workload_->totals();
  JsonWriter json;
  json.BeginObject();
  json.Key("rate").Int(static_cast<uint64_t>(workload_->rate()));
  json.Key("totals").BeginObject();
  json.Key("acknowledged").Int(totals.acknowledged).Key("verified").Int(totals.verified);
  json.Key("lost").Int(totals.lost).Key("unknown").Int(totals.unknown).EndObject();

  json.Key("nodes").BeginArray();
  for (const auto& [id, n] : nodes_) {
    json.BeginObject().Key("id").Int(id).Key("running").Bool(n.running);
    json.Key("isolated").Bool(n.running && n.isolated);
    json.Key("catching_up").Bool(n.running && n.catching_up);
    json.Key("status").Raw(n.status_json.empty() ? "null" : n.status_json).EndObject();
  }
  json.EndArray();

  json.Key("samples").BeginArray();
  const size_t first = samples_.size() > samples ? samples_.size() - samples : 0;
  for (size_t i = first; i < samples_.size(); i++) {
    const Sample& s = samples_[i];
    const double seconds = std::max<double>(1, static_cast<double>(s.span_ms)) / 1000.0;
    json.BeginObject().Key("t").Int(static_cast<uint64_t>(s.at_ms));
    json.Key("writes").Double(static_cast<double>(s.load.writes) / seconds);
    json.Key("reads").Double(static_cast<double>(s.load.reads) / seconds);
    json.Key("p50").Double(s.load.p50_ms).Key("p99").Double(s.load.p99_ms);
    json.Key("applied").BeginObject();
    for (const auto& [id, applied] : s.applied) json.Key(std::to_string(id)).Int(applied);
    json.EndObject().EndObject();
  }
  json.EndArray();

  json.Key("events").BeginArray();
  for (const Event& e : events_) {
    if (e.id <= *last_event) continue;
    json.BeginObject().Key("id").Int(e.id).Key("t").Int(static_cast<uint64_t>(e.at_ms));
    json.Key("kind").String(e.kind).Key("text").String(e.text).EndObject();
    *last_event = e.id;
  }
  json.EndArray().EndObject();
  return json.str();
}

void Dashboard::Handle(const net::HttpRequest& request, net::HttpResponse* response) {
  const std::string& path = request.path;
  if (request.method == "GET" && (path == "/" || path == "/index.html")) {
    response->content_type = "text/html; charset=utf-8";
    response->body = kIndexHtml;
    return;
  }
  if (request.method == "GET" && path == "/style.css") {
    response->content_type = "text/css; charset=utf-8";
    response->body = kStyleCss;
    return;
  }
  if (request.method == "GET" && path == "/app.js") {
    response->content_type = "text/javascript; charset=utf-8";
    response->body = kAppJs;
    return;
  }
  if (request.method == "GET" && path == "/api/stream") {
    response->content_type = "text/event-stream";
    response->headers.emplace_back("Cache-Control", "no-store");
    response->stream = [this](const net::HttpResponse::Write& write) {
      uint64_t seen = 0, last_event = 0;
      bool first = true;
      while (true) {
        std::string message;
        {
          std::unique_lock lock(mu_);
          cv_.wait(lock, [&] { return stop_ || version_ != seen; });
          if (stop_) return;
          seen = version_;
          message = "data: " + StateJson(&last_event, first ? kSamplesKept : 1) + "\n\n";
          first = false;
        }
        if (!write(message)) return;
      }
    };
    return;
  }
  // A custom header cannot be sent cross-origin without a preflight, which this server never
  // answers, so other web pages cannot press these buttons.
  if (request.method != "GET" && request.Header("x-strata-dashboard").empty()) {
    response->status = 400;
    response->body = "{\"error\":\"missing X-Strata-Dashboard header\"}";
    return;
  }
  if (request.method == "POST" && path.starts_with("/api/nodes/")) {
    return HandleNode(path.substr(sizeof("/api/nodes/") - 1), response);
  }
  if (request.method == "POST" && path == "/api/load") {
    const int rate = std::clamp(std::atoi(request.Query("rate").c_str()), 0, 20000);
    workload_->SetRate(rate);
    response->body = "{}";
    return;
  }
  if (path.starts_with("/api/kv/") || path == "/api/scan") return HandleKeys(request, response);
  response->status = 404;
  response->body = "{\"error\":\"not found\"}";
}

void Dashboard::HandleNode(const std::string& rest, net::HttpResponse* response) {
  const auto id = static_cast<uint32_t>(std::atoi(rest.c_str()));
  const size_t slash = rest.find('/');
  const std::string action = slash == std::string::npos ? "" : rest.substr(slash + 1);
  const std::string name = "Node " + std::to_string(id);
  const auto ids = cluster_->ids();
  response->body = "{}";
  if (std::find(ids.begin(), ids.end(), id) == ids.end()) {
    response->status = 404;
    return;
  }
  Status s;
  if (action == "kill") {
    if (!cluster_->Running(id)) return;
    bool was_leader;
    {
      std::lock_guard lock(mu_);
      was_leader = leader_ == id;
    }
    cluster_->Kill(id);
    AddEvent("kill", name + (was_leader ? ", the leader," : "") + " was killed with SIGKILL");
  } else if (action == "start") {
    {
      // Measured from here, because a restarted node can catch up between two polls.
      std::lock_guard lock(mu_);
      NodeView& n = nodes_[id];
      if (!n.running) {
        n.catching_up = true;
        n.returned_at_ms = WallMillis();
        n.returned_with = n.applied;
        n.snapshots_before = 0;
      }
    }
    s = cluster_->Start(id);
    if (s.ok()) AddEvent("start", name + " was started again");
  } else if (action == "isolate" || action == "rejoin") {
    const bool cut = action == "isolate";
    s = cluster_->Isolate(id, cut);
    if (s.ok()) {
      AddEvent(cut ? "isolate" : "rejoin",
               name + (cut ? " was cut off from the network" : " was reconnected"));
      std::lock_guard lock(mu_);
      NodeView& n = nodes_[id];
      if (!cut) {
        n.catching_up = true;
        n.returned_at_ms = WallMillis();
        n.returned_with = n.applied;
        n.snapshots_before = n.snapshots_installed;
      }
    }
  } else {
    response->status = 404;
    return;
  }
  if (!s.ok()) {
    response->status = 500;
    response->body = JsonWriter().BeginObject().Key("error").String(s.ToString()).EndObject().str();
  }
}

void Dashboard::HandleKeys(const net::HttpRequest& request, net::HttpResponse* response) {
  std::lock_guard lock(client_mu_);
  Status s;
  if (request.path == "/api/scan") {
    s = client_.Scan(request.Query("prefix"), "", 50, &response->body);
  } else {
    const std::string key =
        net::UrlDecode(std::string_view(request.path).substr(sizeof("/api/kv/") - 1), false);
    if (request.method == "GET") {
      std::string value;
      s = client_.Get(key, &value);
      response->body =
          JsonWriter().BeginObject().Key("value").String(value).EndObject().str();
    } else if (request.method == "PUT") {
      s = client_.Put(key, request.body);
      response->body = "{}";
    } else if (request.method == "DELETE") {
      s = client_.Delete(key);
      response->body = "{}";
    }
  }
  if (s.ok()) return;
  response->status = s.IsNotFound() ? 404 : 503;
  response->body = JsonWriter()
                       .BeginObject()
                       .Key("error")
                       .String(s.IsNotFound() ? "No value for that key"
                                              : "The cluster has no majority right now")
                       .EndObject()
                       .str();
}

}  // namespace strata::control
