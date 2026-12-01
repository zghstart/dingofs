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

#ifndef DINGOFS_COMMON_METRICS_CLIENT_DETAIL_H_
#define DINGOFS_COMMON_METRICS_CLIENT_DETAIL_H_

#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <string>
#include <tuple>

namespace dingofs {
namespace metrics {

// Controlled high-cardinality on-demand inspector for P2 client diagnostics.
// Tracks bounded active (uid, pid, op) actor aggregates and a fixed ring
// buffer of slow/error operations for HTTP JSON inspection without ever putting
// uid/pid/inode/path labels into Prometheus.
class ClientDetailTracker {
 public:
  static constexpr size_t kMaxActors = 256;
  static constexpr size_t kMaxEvents = 128;

  struct ActorStats {
    uint64_t count{0};
    uint64_t error_count{0};
    uint64_t bytes{0};
    uint64_t latency_us_sum{0};
    uint64_t max_latency_us{0};
    int64_t last_seen_ms{0};
  };

  struct SlowOrErrorEvent {
    int64_t ts_ms{0};
    uint32_t uid{0};
    int32_t pid{0};
    uint64_t ino{0};
    std::string op;
    std::string result;
    std::string code;
    uint64_t bytes{0};
    uint64_t latency_us{0};
  };

  struct Summary {
    size_t active_actors{0};
    size_t buffered_events{0};
    uint64_t total_ops{0};
    uint64_t total_slow_ops{0};
    uint64_t total_errors{0};
  };

  static ClientDetailTracker& Instance();

  void Record(uint32_t uid, int32_t pid, uint64_t ino, const std::string& op,
              const std::string& result, const std::string& code,
              uint64_t bytes, uint64_t latency_us);

  Summary GetSummary() const;
  std::string RenderJson() const;
  void ResetForTest();

 private:
  ClientDetailTracker() = default;

  mutable std::mutex mutex_;
  std::map<std::tuple<uint32_t, int32_t, std::string>, ActorStats> actors_;
  std::deque<SlowOrErrorEvent> events_;
  uint64_t total_ops_{0};
  uint64_t total_slow_ops_{0};
  uint64_t total_errors_{0};
};

}  // namespace metrics
}  // namespace dingofs

#endif  // DINGOFS_COMMON_METRICS_CLIENT_DETAIL_H_
