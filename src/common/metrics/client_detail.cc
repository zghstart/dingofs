// Copyright (c) 2026 dingodb.com, Inc. All Rights Reserved
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "common/metrics/client_detail.h"

#include <gflags/gflags.h>

#include <algorithm>
#include <chrono>
#include <cstdio>

#include "common/metrics/prom_registry.h"

namespace dingofs {
namespace metrics {

DEFINE_uint64(obs_client_detail_slow_threshold_us, 5000,
              "latency threshold in microseconds to buffer client detail events");

namespace {

int64_t NowEpochMs() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

}  // namespace

ClientDetailTracker& ClientDetailTracker::Instance() {
  static ClientDetailTracker instance;
  return instance;
}

void ClientDetailTracker::Record(uint32_t uid, int32_t pid, uint64_t ino,
                                 const std::string& op,
                                 const std::string& result,
                                 const std::string& code, uint64_t bytes,
                                 uint64_t latency_us) {
  const int64_t now_ms = NowEpochMs();
  const bool is_err = (result != "ok");
  const bool is_slow = latency_us >= FLAGS_obs_client_detail_slow_threshold_us;

  std::lock_guard<std::mutex> lock(mutex_);
  ++total_ops_;
  if (is_err) ++total_errors_;
  if (is_slow) ++total_slow_ops_;

  auto key = std::make_tuple(uid, pid, op);
  auto it = actors_.find(key);
  if (it == actors_.end() && actors_.size() >= kMaxActors) {
    // Evict the oldest actor to keep bounded memory.
    auto oldest = std::min_element(
        actors_.begin(), actors_.end(), [](const auto& a, const auto& b) {
          return a.second.last_seen_ms < b.second.last_seen_ms;
        });
    if (oldest != actors_.end()) {
      actors_.erase(oldest);
    }
  }
  ActorStats& stats = actors_[std::move(key)];
  stats.count += 1;
  if (is_err) stats.error_count += 1;
  stats.bytes += bytes;
  stats.latency_us_sum += latency_us;
  if (latency_us > stats.max_latency_us) {
    stats.max_latency_us = latency_us;
  }
  stats.last_seen_ms = now_ms;

  if (is_err || is_slow) {
    if (events_.size() >= kMaxEvents) {
      events_.pop_front();
    }
    events_.push_back(SlowOrErrorEvent{
        now_ms, uid, pid, ino, op, result, code, bytes, latency_us});
  }
}

ClientDetailTracker::Summary ClientDetailTracker::GetSummary() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return Summary{actors_.size(), events_.size(), total_ops_, total_slow_ops_,
                 total_errors_};
}

std::string ClientDetailTracker::RenderJson() const {
  std::map<std::tuple<uint32_t, int32_t, std::string>, ActorStats> actors_copy;
  std::deque<SlowOrErrorEvent> events_copy;
  Summary summary;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    actors_copy = actors_;
    events_copy = events_;
    summary = Summary{actors_.size(), events_.size(), total_ops_,
                      total_slow_ops_, total_errors_};
  }

  std::string out;
  out.reserve(16384);
  char buf[256];
  out.append("{\"summary\":{\"active_actors\":");
  out.append(std::to_string(summary.active_actors));
  out.append(",\"buffered_events\":");
  out.append(std::to_string(summary.buffered_events));
  out.append(",\"total_ops\":");
  out.append(std::to_string(summary.total_ops));
  out.append(",\"total_slow_ops\":");
  out.append(std::to_string(summary.total_slow_ops));
  out.append(",\"total_errors\":");
  out.append(std::to_string(summary.total_errors));
  out.append(",\"slow_threshold_us\":");
  out.append(std::to_string(FLAGS_obs_client_detail_slow_threshold_us));
  out.append("},\"actors\":[");

  bool first = true;
  for (const auto& entry : actors_copy) {
    if (!first) out.push_back(',');
    first = false;
    const auto& key = entry.first;
    const auto& st = entry.second;
    const double avg_ms = st.count > 0
                              ? (static_cast<double>(st.latency_us_sum) /
                                 static_cast<double>(st.count)) /
                                    1000.0
                              : 0.0;
    const double max_ms = static_cast<double>(st.max_latency_us) / 1000.0;
    std::snprintf(buf, sizeof(buf),
                  "{\"uid\":%u,\"pid\":%d,\"op\":\"%s\",\"count\":%llu,"
                  "\"error_count\":%llu,\"bytes\":%llu,\"avg_ms\":%.3f,"
                  "\"max_ms\":%.3f,\"last_seen_ms\":%lld}",
                  std::get<0>(key), std::get<1>(key),
                  EscapePrometheusValue(std::get<2>(key)).c_str(),
                  static_cast<unsigned long long>(st.count),
                  static_cast<unsigned long long>(st.error_count),
                  static_cast<unsigned long long>(st.bytes), avg_ms, max_ms,
                  static_cast<long long>(st.last_seen_ms));
    out.append(buf);
  }

  out.append("],\"recent_events\":[");
  first = true;
  for (auto it = events_copy.rbegin(); it != events_copy.rend(); ++it) {
    if (!first) out.push_back(',');
    first = false;
    const auto& ev = *it;
    const double lat_ms = static_cast<double>(ev.latency_us) / 1000.0;
    std::snprintf(buf, sizeof(buf),
                  "{\"ts_ms\":%lld,\"uid\":%u,\"pid\":%d,\"ino\":%llu,"
                  "\"op\":\"%s\",\"result\":\"%s\",\"code\":\"%s\","
                  "\"bytes\":%llu,\"latency_ms\":%.3f}",
                  static_cast<long long>(ev.ts_ms), ev.uid, ev.pid,
                  static_cast<unsigned long long>(ev.ino),
                  EscapePrometheusValue(ev.op).c_str(),
                  EscapePrometheusValue(ev.result).c_str(),
                  EscapePrometheusValue(ev.code).c_str(),
                  static_cast<unsigned long long>(ev.bytes), lat_ms);
    out.append(buf);
  }
  out.append("]}\n");
  return out;
}

void ClientDetailTracker::ResetForTest() {
  std::lock_guard<std::mutex> lock(mutex_);
  actors_.clear();
  events_.clear();
  total_ops_ = 0;
  total_slow_ops_ = 0;
  total_errors_ = 0;
}

}  // namespace metrics
}  // namespace dingofs
