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

#ifndef DINGOFS_COMMON_METRICS_OBS_METRICS_H_
#define DINGOFS_COMMON_METRICS_OBS_METRICS_H_

#include <atomic>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>

#include "common/status.h"

namespace dingofs {
namespace metrics {

enum class ReadTier : uint8_t {
  kNone = 0,
  kLocalCache = 1,
  kRemoteCache = 2,
  kObjectStore = 3,
};

enum class ReadTraffic : uint8_t {
  kForeground = 0,
  kPrefetch = 1,
  kWarmup = 2,
};

const char* ReadTierLabel(ReadTier tier);
const char* ReadTrafficLabel(ReadTraffic traffic);

// Process component identity (initialized once via InitComponentInfo).
const std::string& ComponentRole();
uint64_t NextProcessGeneration();
uint64_t CurrentProcessGeneration();

void InitComponentInfo(const std::string& component, const std::string& version,
                       const std::string& git_commit,
                       const std::string& storage_backend = "");
void SetCapability(const std::string& component, const std::string& capability,
                   const std::string& status);

inline std::string StatusCodeLabel(const Status& s) {
  if (s.ok()) return "OK";
  if (s.IsNotFound() || s.IsNotExist()) return "ENOENT";
  if (s.IsExist()) return "EEXIST";
  if (s.IsNameTooLong()) return "ENAMETOOLONG";
  if (s.IsNoSpace()) return "ENOSPC";
  if (s.IsBadFd()) return "EBADF";
  if (s.IsInvalidParam()) return "EINVAL";
  if (s.IsNoPermission() || s.IsNoPermitted()) return "EACCES";
  if (s.IsNotEmpty()) return "ENOTEMPTY";
  if (s.IsNotSupport()) return "ENOTSUP";
  if (s.IsOutOfRange()) return "ERANGE";
  if (s.IsNoData()) return "ENODATA";
  if (s.IsIoError()) return "EIO";
  if (s.IsStale()) return "ESTALE";
  if (s.IsNoSys()) return "ENOSYS";
  if (s.IsNetError()) return "ENETUNREACH";
  if (s.IsNotDirectory()) return "ENOTDIR";
  if (s.IsFileTooLarge()) return "EFBIG";
  if (s.IsEndOfFile()) return "EOF";
  if (s.IsAbort()) return "ECANCELED";
  if (s.IsStop()) return "ESHUTDOWN";
  if (s.IsTimeout()) return "ETIMEDOUT";
  if (s.IsOutOfMemory()) return "ENOMEM";
  if (s.IsCacheFull()) return "ECACHE_FULL";
  if (s.IsCacheDown()) return "ECACHE_DOWN";
  if (s.IsCacheUnhealthy()) return "ECACHE_UNHEALTHY";
  if (s.IsDeleted()) return "DELETED";
  if (s.IsInternal()) return "EINTERNAL";
  return "UNKNOWN";
}

inline const char* StatusResultLabel(const Status& s) {
  if (s.ok()) return "ok";
  if (s.IsAbort() || s.IsStop()) return "canceled";
  return "error";
}

std::string MdsErrCodeLabel(int errcode);
const char* MdsOpGroup(const std::string& method);

// OBS-04: Client VFS operations & probe isolation
void RecordClientOp(const std::string& op, const Status& s, uint64_t elapsed_us,
                    uint64_t io_bytes, bool is_probe);

// OBS-09: Client 4-stage write path & oldest inflight upload age
void RecordWriteStage(const std::string& stage, const Status& s,
                      uint64_t elapsed_us);
void SetClientDirtyBytes(uint64_t bytes);
void AddClientDirtyBytes(int64_t delta);

class InflightUploadTracker {
 public:
  static InflightUploadTracker& Instance();

  uint64_t BeginUpload(uint64_t generation);
  void EndUpload(uint64_t token);
  void RefreshMetrics();

 private:
  InflightUploadTracker();

  mutable std::mutex mutex_;
  uint64_t next_token_{1};
  // token -> {generation, start_steady_ns}
  std::map<uint64_t, std::pair<uint64_t, int64_t>> active_;
};

// OBS-10 / P2 Flow: BlockCache unique final read source & single-side data flow
void RecordCacheReadDecision(ReadTraffic traffic, ReadTier tier,
                             const Status& s);
void RecordClientFlow(const std::string& direction, ReadTier tier,
                      ReadTraffic traffic, uint64_t bytes);

// OBS-11: Submit throttle wait & admission rejection & circuit breaker
void RecordCacheSubmitWait(uint64_t elapsed_us);
void RecordCacheAdmissionRejected(const std::string& reason);
void RecordCircuitTrip();
void UpdateCircuitNodeStates(uint64_t closed_count, uint64_t open_count,
                             uint64_t half_open_count);

// OBS-12: Backend store logical completion vs attempt vs app retry
void RecordStoreLogical(const std::string& op, const Status& s);
void RecordStoreRetry(const std::string& op, const std::string& reason);
void RecordStoreAttempt(const std::string& op, const Status& s,
                        uint64_t elapsed_us, uint64_t bytes);

// OBS-06 / OBS-08: MDS RPCs & per-FS hot-path & metastore txns
void RecordMdsRpc(const std::string& method, int errcode, uint64_t elapsed_us,
                  uint64_t queue_wait_us, int64_t fs_id = -1);
void RecordMetastoreTxn(const std::string& engine, bool ok, bool conflict,
                        uint64_t elapsed_us);
void RecordMetastoreLogical(const std::string& engine, const std::string& op,
                            bool ok);

// OBS-13 / 14 / 16 / 20: Background & handover & reactor stats
void RecordWarmupTask(bool ok, uint64_t bytes);
void RecordCompactionTask(bool ok, uint64_t rewrite_bytes, uint64_t elapsed_us);
void RecordHandoverEvent(const std::string& stage, bool ok,
                         uint64_t elapsed_us);
void RecordHandoverWakeupStatfs();
void SetClientGenerationMetric(uint64_t generation);
void UpdateReactorShardMetrics(unsigned shard, double idle_seconds,
                               uint64_t sleeps, uint64_t pending_tasks);

}  // namespace metrics
}  // namespace dingofs

#endif  // DINGOFS_COMMON_METRICS_OBS_METRICS_H_
