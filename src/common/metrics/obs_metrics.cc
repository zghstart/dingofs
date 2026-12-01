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

#include "common/metrics/obs_metrics.h"

#include <chrono>
#include <vector>

#include "common/metrics/client_detail.h"
#include "common/metrics/prom_registry.h"

namespace dingofs {
namespace metrics {

namespace {

const std::vector<double> kFastLatencyBucketsSec = {
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025,
    0.05,   0.1,     0.25,   0.5,   1.0,    2.5,   5.0,  10.0};

const std::vector<double> kIoLatencyBucketsSec = {
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25,
    0.5,   1.0,   2.5,  5.0,   10.0, 30.0, 60.0};

const std::vector<double> kIoSizeBucketsBytes = {
    4096.0, 16384.0, 65536.0, 262144.0, 1048576.0, 4194304.0, 16777216.0};

std::string& RoleStorage() {
  static std::string role = "unknown";
  return role;
}

std::atomic<uint64_t>& ProcessGeneration() {
  static std::atomic<uint64_t> gen{1};
  return gen;
}

struct ObsFamilies {
  PromGaugeFamily* build_info;
  PromGaugeFamily* capability_info;
  PromGaugeFamily* client_generation;

  PromCounterFamily* client_op_total;
  PromCounterFamily* client_op_errors_total;
  PromHistogramFamily* client_op_latency_seconds;
  PromCounterFamily* client_io_bytes_total;
  PromHistogramFamily* client_io_size_bytes;
  PromCounterFamily* client_probe_op_total;

  PromHistogramFamily* client_write_stage_duration_seconds;
  PromCounterFamily* client_write_stage_total;
  PromGaugeFamily* client_dirty_bytes;
  PromGaugeFamily* client_inflight_uploads;
  PromGaugeFamily* client_oldest_upload_age_seconds;

  PromGaugeFamily* client_detail_active_actors;
  PromGaugeFamily* client_detail_buffered_events;
  PromCounterFamily* client_detail_slow_ops_total;
  PromGauge* slow_ops_gauge_shadow{nullptr};

  PromCounterFamily* cache_read_decisions_total;
  PromCounterFamily* flow_bytes_total;
  PromCounterFamily* flow_ops_total;

  PromHistogramFamily* cache_submit_wait_seconds;
  PromCounterFamily* cache_admission_rejected_total;
  PromCounterFamily* cache_circuit_trips_total;
  PromGaugeFamily* cache_circuit_nodes;

  PromCounterFamily* store_logical_requests_total;
  PromCounterFamily* store_retries_total;
  PromCounterFamily* store_attempts_total;
  PromCounterFamily* store_attempt_bytes_total;
  PromHistogramFamily* store_attempt_duration_seconds;
  PromCounterFamily* store_errors_total;

  PromCounterFamily* mds_rpc_total;
  PromCounterFamily* mds_rpc_errors_total;
  PromHistogramFamily* mds_rpc_duration_seconds;
  PromHistogramFamily* mds_rpc_queue_wait_seconds;
  PromCounterFamily* mds_fs_op_total;
  PromCounterFamily* mds_fs_op_duration_us_total;

  PromCounterFamily* metastore_txn_attempts_total;
  PromCounterFamily* metastore_txn_conflicts_total;
  PromHistogramFamily* metastore_txn_duration_seconds;
  PromCounterFamily* metastore_logical_requests_total;

  PromCounterFamily* warmup_tasks_total;
  PromCounterFamily* warmup_bytes_total;
  PromCounterFamily* compaction_tasks_total;
  PromCounterFamily* compaction_rewrite_bytes_total;
  PromHistogramFamily* compaction_duration_seconds;
  PromCounterFamily* handover_events_total;
  PromHistogramFamily* handover_duration_seconds;
  PromCounterFamily* handover_wakeup_statfs_total;

  PromGaugeFamily* reactor_idle_seconds_total;
  PromGaugeFamily* reactor_sleeps_total;
  PromGaugeFamily* reactor_pending_tasks;

  ObsFamilies() {
    auto& reg = PromRegistry::Instance();
    build_info = reg.RegisterGauge(
        "dingofs_build_info", "Static component build identity.",
        {"component", "version", "git_commit"});
    capability_info = reg.RegisterGauge(
        "dingofs_capability_info",
        "Explicit observability capability support declaration.",
        {"component", "capability", "status"});
    client_generation = reg.RegisterGauge(
        "dingofs_client_generation",
        "Client process lifecycle generation counter.", {});

    client_op_total = reg.RegisterCounter(
        "dingofs_client_op_total",
        "Total VFS user client operations by operation and outcome.",
        {"op", "result"});
    client_op_errors_total = reg.RegisterCounter(
        "dingofs_client_op_errors_total",
        "Total failed VFS user client operations by bounded error code.",
        {"op", "code"});
    client_op_latency_seconds = reg.RegisterHistogram(
        "dingofs_client_op_latency_seconds",
        "VFS user client operation latency distribution in seconds.",
        {"op", "result"}, kFastLatencyBucketsSec);
    client_io_bytes_total = reg.RegisterCounter(
        "dingofs_client_io_bytes_total",
        "Total VFS user IO bytes successfully transferred.", {"op"});
    client_io_size_bytes = reg.RegisterHistogram(
        "dingofs_client_io_size_bytes",
        "VFS user IO request size distribution in bytes.", {"op"},
        kIoSizeBucketsBytes);
    client_probe_op_total = reg.RegisterCounter(
        "dingofs_client_probe_op_total",
        "Isolated synthetic probe VFS operations excluded from user counters.",
        {"op", "result"});

    client_write_stage_duration_seconds = reg.RegisterHistogram(
        "dingofs_client_write_stage_duration_seconds",
        "Four-stage client write pipeline duration in seconds.",
        {"stage", "result"}, kIoLatencyBucketsSec);
    client_write_stage_total = reg.RegisterCounter(
        "dingofs_client_write_stage_total",
        "Four-stage client write pipeline completions.", {"stage", "result"});
    client_dirty_bytes = reg.RegisterGauge(
        "dingofs_client_dirty_bytes",
        "Estimated buffered dirty write bytes in client.", {});
    client_inflight_uploads = reg.RegisterGauge(
        "dingofs_client_inflight_uploads",
        "Current inflight block uploads tagged by process generation.",
        {"generation"});
    client_oldest_upload_age_seconds = reg.RegisterGauge(
        "dingofs_client_oldest_upload_age_seconds",
        "Age in seconds of the oldest inflight block upload.", {"generation"});

    client_detail_active_actors = reg.RegisterGauge(
        "dingofs_client_detail_active_actors",
        "Bounded active actor slots currently retained in client detail buffer.",
        {});
    client_detail_buffered_events = reg.RegisterGauge(
        "dingofs_client_detail_buffered_events",
        "Recent slow or error events currently buffered for client detail.", {});
    PromGaugeFamily* slow_fam = reg.RegisterGauge(
        "dingofs_client_detail_slow_ops_count",
        "Total slow client operations observed since process start.", {});
    slow_ops_gauge_shadow = slow_fam->Labels({});
    client_detail_slow_ops_total = reg.RegisterCounter(
        "dingofs_client_detail_slow_ops_observed_total",
        "Monotonic count of client slow operations observed.", {});

    cache_read_decisions_total = reg.RegisterCounter(
        "dingofs_cache_read_decisions_total",
        "Unique final cache tier read source decision per block read.",
        {"role", "traffic", "selected_tier", "result"});
    flow_bytes_total = reg.RegisterCounter(
        "dingofs_flow_bytes_total",
        "Measured single-side client data flow bytes across storage tiers.",
        {"src_component", "dst_tier", "traffic", "direction"});
    flow_ops_total = reg.RegisterCounter(
        "dingofs_flow_ops_total",
        "Measured single-side client data flow operations across storage tiers.",
        {"src_component", "dst_tier", "traffic", "direction"});

    cache_submit_wait_seconds = reg.RegisterHistogram(
        "dingofs_cache_submit_wait_seconds",
        "Time spent waiting for BlockCache inflight admission throttle.", {},
        kFastLatencyBucketsSec);
    cache_admission_rejected_total = reg.RegisterCounter(
        "dingofs_cache_admission_rejected_total",
        "Total BlockCache requests rejected during submit admission.",
        {"reason"});
    cache_circuit_trips_total = reg.RegisterCounter(
        "dingofs_cache_circuit_trips_total",
        "Total remote cache node circuit breaker trips.", {});
    cache_circuit_nodes = reg.RegisterGauge(
        "dingofs_cache_circuit_nodes",
        "Current remote cache node count per circuit breaker state.", {"state"});

    store_logical_requests_total = reg.RegisterCounter(
        "dingofs_store_logical_requests_total",
        "Logical ObjectStorage requests completed above retry loop.",
        {"op", "result"});
    store_retries_total = reg.RegisterCounter(
        "dingofs_store_retries_total",
        "ObjectStorage retry sub-attempts by layer and reason.",
        {"op", "retry_layer", "reason"});
    store_attempts_total = reg.RegisterCounter(
        "dingofs_store_attempts_total",
        "Individual backend BlockAccesser attempts executed.", {"op", "result"});
    store_attempt_bytes_total = reg.RegisterCounter(
        "dingofs_store_attempt_bytes_total",
        "Actual bytes transferred per backend BlockAccesser attempt.",
        {"op", "result"});
    store_attempt_duration_seconds = reg.RegisterHistogram(
        "dingofs_store_attempt_duration_seconds",
        "Backend BlockAccesser single-attempt latency in seconds.",
        {"op", "result"}, kIoLatencyBucketsSec);
    store_errors_total = reg.RegisterCounter(
        "dingofs_store_errors_total",
        "Backend BlockAccesser errors by bounded status code.",
        {"op", "code"});

    mds_rpc_total = reg.RegisterCounter(
        "dingofs_mds_rpc_total",
        "Total MDS service RPCs handled across all methods.",
        {"method", "result"});
    mds_rpc_errors_total = reg.RegisterCounter(
        "dingofs_mds_rpc_errors_total",
        "Total non-OK MDS service RPCs by error code.", {"method", "code"});
    mds_rpc_duration_seconds = reg.RegisterHistogram(
        "dingofs_mds_rpc_duration_seconds",
        "MDS service RPC total handling duration in seconds.",
        {"method", "result"}, kFastLatencyBucketsSec);
    mds_rpc_queue_wait_seconds = reg.RegisterHistogram(
        "dingofs_mds_rpc_queue_wait_seconds",
        "MDS service RPC queue wait time before execution in seconds.",
        {"method"}, kFastLatencyBucketsSec);
    mds_fs_op_total = reg.RegisterCounter(
        "dingofs_mds_fs_op_total",
        "Per-filesystem hot-path MDS metadata operations.",
        {"fs_id", "op_group", "result"});
    mds_fs_op_duration_us_total = reg.RegisterCounter(
        "dingofs_mds_fs_op_duration_us_total",
        "Cumulative MDS execution microseconds per filesystem and op group.",
        {"fs_id", "op_group"});

    metastore_txn_attempts_total = reg.RegisterCounter(
        "dingofs_metastore_txn_attempts_total",
        "MDS KV metastore transaction commit attempts.", {"engine", "result"});
    metastore_txn_conflicts_total = reg.RegisterCounter(
        "dingofs_metastore_txn_conflicts_total",
        "MDS KV metastore transaction conflict/retryable failures.", {"engine"});
    metastore_txn_duration_seconds = reg.RegisterHistogram(
        "dingofs_metastore_txn_duration_seconds",
        "MDS KV metastore transaction commit duration in seconds.",
        {"engine", "result"}, kFastLatencyBucketsSec);
    metastore_logical_requests_total = reg.RegisterCounter(
        "dingofs_metastore_logical_requests_total",
        "MDS KV metastore logical storage operations.",
        {"engine", "op", "result"});

    warmup_tasks_total = reg.RegisterCounter(
        "dingofs_warmup_tasks_total", "Client warmup tasks completed.",
        {"result"});
    warmup_bytes_total = reg.RegisterCounter(
        "dingofs_warmup_bytes_total", "Total bytes warmed into cache.", {});
    compaction_tasks_total = reg.RegisterCounter(
        "dingofs_compaction_tasks_total",
        "Client compaction tasks completed.", {"result"});
    compaction_rewrite_bytes_total = reg.RegisterCounter(
        "dingofs_compaction_rewrite_bytes_total",
        "Total rewritten bytes produced by client compaction.", {});
    compaction_duration_seconds = reg.RegisterHistogram(
        "dingofs_compaction_duration_seconds",
        "Client compaction task duration in seconds.", {"result"},
        kIoLatencyBucketsSec);
    handover_events_total = reg.RegisterCounter(
        "dingofs_handover_events_total",
        "FUSE hot-upgrade handover stage outcomes.", {"stage", "result"});
    handover_duration_seconds = reg.RegisterHistogram(
        "dingofs_handover_duration_seconds",
        "FUSE hot-upgrade handover stage duration in seconds.", {"stage"},
        kIoLatencyBucketsSec);
    handover_wakeup_statfs_total = reg.RegisterCounter(
        "dingofs_handover_wakeup_statfs_total",
        "Synthetic statfs wakeups excluded from user opStatfs.", {});

    reactor_idle_seconds_total = reg.RegisterGauge(
        "dingofs_cache_reactor_idle_seconds_total",
        "Cumulative idle time per BlockCache reactor shard in seconds.",
        {"shard"});
    reactor_sleeps_total = reg.RegisterGauge(
        "dingofs_cache_reactor_sleeps_total",
        "Cumulative sleep cycles per BlockCache reactor shard.", {"shard"});
    reactor_pending_tasks = reg.RegisterGauge(
        "dingofs_cache_reactor_pending_tasks",
        "Approximate pending task count per BlockCache reactor shard.",
        {"shard"});

    reg.RegisterCollector([]() {
      auto summary = ClientDetailTracker::Instance().GetSummary();
      auto& f = GetFamilies();
      f.client_detail_active_actors->Labels({})->Set(
          static_cast<double>(summary.active_actors));
      f.client_detail_buffered_events->Labels({})->Set(
          static_cast<double>(summary.buffered_events));
      f.slow_ops_gauge_shadow->Set(static_cast<double>(summary.total_slow_ops));
      InflightUploadTracker::Instance().RefreshMetrics();
    });
  }

  static ObsFamilies& GetFamilies() {
    static ObsFamilies fam;
    return fam;
  }
};

inline ObsFamilies& F() { return ObsFamilies::GetFamilies(); }

int64_t SteadyNowNs() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

}  // namespace

const char* ReadTierLabel(ReadTier tier) {
  switch (tier) {
    case ReadTier::kLocalCache:
      return "local_cache";
    case ReadTier::kRemoteCache:
      return "remote_cache";
    case ReadTier::kObjectStore:
      return "object_store";
    case ReadTier::kNone:
    default:
      return "none";
  }
}

const char* ReadTrafficLabel(ReadTraffic traffic) {
  switch (traffic) {
    case ReadTraffic::kPrefetch:
      return "prefetch";
    case ReadTraffic::kWarmup:
      return "warmup";
    case ReadTraffic::kForeground:
    default:
      return "foreground";
  }
}

const std::string& ComponentRole() { return RoleStorage(); }

uint64_t NextProcessGeneration() {
  uint64_t next = ProcessGeneration().fetch_add(1, std::memory_order_relaxed) + 1;
  SetClientGenerationMetric(next);
  return next;
}

uint64_t CurrentProcessGeneration() {
  return ProcessGeneration().load(std::memory_order_relaxed);
}

void InitComponentInfo(const std::string& component, const std::string& version,
                       const std::string& git_commit,
                       const std::string& storage_backend) {
  RoleStorage() = component;
  F().build_info->Labels({component, version, git_commit})->Set(1.0);
  SetCapability(component, "aggregatable_histograms", "supported");
  SetCapability(component, "client_detail_ring_buffer",
                component == "client" ? "supported" : "not_applicable");
  SetCapability(component, "s3_sdk_wire_retries",
                storage_backend == "s3" ? "unsupported_aws_sdk" : "unsupported");
  SetCapability(component, "nvme_smart", "unsupported");
  SetCapability(component, "rdma_pfc", "unsupported");
  SetCapability(component, "switch_telemetry", "unsupported");
  if (component == "client") {
    SetClientGenerationMetric(CurrentProcessGeneration());
  }
}

void SetCapability(const std::string& component, const std::string& capability,
                   const std::string& status) {
  F().capability_info->Labels({component, capability, status})->Set(1.0);
}

std::string MdsErrCodeLabel(int errcode) {
  switch (errcode) {
    case 0:
      return "OK";
    case 10000:
      return "EINTERNAL";
    case 10001:
      return "EILLEGAL_PARAMETER";
    case 10002:
      return "ENOT_SUPPORT";
    case 10003:
      return "ENOT_FOUND";
    case 10004:
      return "EEXISTED";
    case 10005:
      return "EBUSYING";
    case 10006:
      return "ECOORDINATOR";
    case 10007:
      return "EBACKEND_STORE";
    case 10008:
      return "EREQUEST_FULL";
    case 10009:
      return "EALLOC_ID";
    case 10010:
      return "EREDIRECT";
    case 10011:
      return "ENOT_EMPTY";
    case 10012:
      return "ENOT_FILE";
    case 10013:
      return "ENOT_SYMLINK";
    case 10014:
      return "EOUT_OF_RANGE";
    case 10015:
      return "ENO_DATA";
    case 10016:
      return "ENOT_SERVE";
    case 10017:
      return "EINODE_DELETED";
    case 10018:
      return "EROUTER_EPOCH_CHANGE";
    case 10019:
      return "EPARTIAL_SUCCESS";
    case 10020:
      return "EQUOTA_ILLEGAL";
    case 10021:
      return "EQUOTA_EXCEED";
    case 10022:
      return "ENO_PERMISSION";
    case 10023:
      return "ELOCKED";
    case 10024:
      return "ENOT_MATCH";
    case 10025:
      return "EINVALID_STATE";
    case 10026:
      return "ENOT_CAN_CONNECTED";
    case 10027:
      return "ETIMEOUT";
    case 10028:
      return "EDELETED";
    case 10029:
      return "ESERVICE_STOPPED";
    case 12000:
      return "ECACHE_FULL";
    case 12001:
      return "ECACHE_DOWN";
    case 12002:
      return "ECACHE_UNHEALTHY";
    case 12003:
      return "ECACHE_IO_ERROR";
    case 12004:
      return "ECACHE_BUSY";
    case 13000:
      return "ESTORE_MAYBE_RETRY";
    case 13001:
      return "ESTORE_TXN_WRITE_CONFLICT";
    case 13002:
      return "ESTORE_TXN_LOCK_CONFLICT";
    case 13003:
      return "ESTORE_TXN_NOT_FOUND";
    case 13004:
      return "ESTORE_TXN_PRIMARY_MISMATCH";
    case 13005:
      return "ESTORE_TXN_ROLLBACK";
    case 13006:
      return "ESTORE_TXN_MEM_LOCK_CONFLICT";
    default:
      return "ERR_" + std::to_string(errcode);
  }
}

const char* MdsOpGroup(const std::string& method) {
  if (method == "Lookup" || method == "BatchGetAttr" || method == "GetAttr") {
    return "lookup_attr";
  }
  if (method == "SetAttr" || method == "GetXAttr" || method == "SetXAttr" ||
      method == "RemoveXAttr" || method == "ListXAttr") {
    return "xattr_setattr";
  }
  if (method == "Create" || method == "MkNod" || method == "MkDir" ||
      method == "Symlink" || method == "Link" || method == "Open" ||
      method == "Release" || method == "FlushFile") {
    return "create_open";
  }
  if (method == "UnLink" || method == "BatchUnLink" || method == "RmDir" ||
      method == "Rename") {
    return "delete_rename";
  }
  if (method == "ReadDir") return "readdir";
  if (method == "AllocSliceId" || method == "WriteSlice" ||
      method == "ReadSlice" || method == "Fallocate" || method == "CompactChunk") {
    return "chunk_slice";
  }
  if (method.find("Quota") != std::string::npos) return "quota";
  if (method.find("Fs") != std::string::npos ||
      method.find("Heartbeat") != std::string::npos) {
    return "lifecycle";
  }
  return "other";
}

void RecordClientOp(const std::string& op, const Status& s, uint64_t elapsed_us,
                    uint64_t io_bytes, bool is_probe) {
  const std::string res = StatusResultLabel(s);
  if (is_probe) {
    F().client_probe_op_total->Labels({op, res})->Inc();
    return;
  }
  F().client_op_total->Labels({op, res})->Inc();
  F().client_op_latency_seconds->Labels({op, res})->ObserveUs(elapsed_us);
  if (!s.ok()) {
    F().client_op_errors_total->Labels({op, StatusCodeLabel(s)})->Inc();
  } else if (io_bytes > 0 && (op == "read" || op == "write")) {
    F().client_io_bytes_total->Labels({op})->Inc(io_bytes);
    F().client_io_size_bytes->Labels({op})->Observe(
        static_cast<double>(io_bytes));
  }
}

void RecordWriteStage(const std::string& stage, const Status& s,
                      uint64_t elapsed_us) {
  const std::string res = StatusResultLabel(s);
  F().client_write_stage_total->Labels({stage, res})->Inc();
  F().client_write_stage_duration_seconds->Labels({stage, res})
      ->ObserveUs(elapsed_us);
}

void SetClientDirtyBytes(uint64_t bytes) {
  F().client_dirty_bytes->Labels({})->Set(static_cast<double>(bytes));
}

void AddClientDirtyBytes(int64_t delta) {
  if (delta == 0) return;
  F().client_dirty_bytes->Labels({})->Add(static_cast<double>(delta));
}

InflightUploadTracker::InflightUploadTracker() = default;

InflightUploadTracker& InflightUploadTracker::Instance() {
  static InflightUploadTracker tracker;
  return tracker;
}

uint64_t InflightUploadTracker::BeginUpload(uint64_t generation) {
  std::lock_guard<std::mutex> lock(mutex_);
  uint64_t tok = next_token_++;
  active_[tok] = {generation, SteadyNowNs()};
  return tok;
}

void InflightUploadTracker::EndUpload(uint64_t token) {
  if (token == 0) return;
  std::lock_guard<std::mutex> lock(mutex_);
  active_.erase(token);
}

void InflightUploadTracker::RefreshMetrics() {
  std::map<uint64_t, std::pair<uint64_t, double>> per_gen;
  const std::string current_gen_str = std::to_string(CurrentProcessGeneration());
  const int64_t now_ns = SteadyNowNs();
  {
    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto& kv : active_) {
      uint64_t gen = kv.second.first;
      double age_s = static_cast<double>(now_ns - kv.second.second) / 1e9;
      if (age_s < 0.0) age_s = 0.0;
      auto& slot = per_gen[gen];
      slot.first += 1;
      if (age_s > slot.second) slot.second = age_s;
    }
  }
  F().client_inflight_uploads->Labels({current_gen_str})->Set(0.0);
  F().client_oldest_upload_age_seconds->Labels({current_gen_str})->Set(0.0);
  for (const auto& kv : per_gen) {
    const std::string gen_str = std::to_string(kv.first);
    F().client_inflight_uploads->Labels({gen_str})->Set(
        static_cast<double>(kv.second.first));
    F().client_oldest_upload_age_seconds->Labels({gen_str})->Set(
        kv.second.second);
  }
}

void RecordCacheReadDecision(ReadTraffic traffic, ReadTier tier,
                             const Status& s) {
  F().cache_read_decisions_total
      ->Labels({ComponentRole(), ReadTrafficLabel(traffic), ReadTierLabel(tier),
                StatusResultLabel(s)})
      ->Inc();
}

void RecordClientFlow(const std::string& direction, ReadTier tier,
                      ReadTraffic traffic, uint64_t bytes) {
  if (ComponentRole() != "client" || bytes == 0) return;
  const std::string tier_str = ReadTierLabel(tier);
  const std::string traffic_str = ReadTrafficLabel(traffic);
  F().flow_ops_total->Labels({"client", tier_str, traffic_str, direction})->Inc();
  F().flow_bytes_total->Labels({"client", tier_str, traffic_str, direction})
      ->Inc(bytes);
}

void RecordCacheSubmitWait(uint64_t elapsed_us) {
  F().cache_submit_wait_seconds->Labels({})->ObserveUs(elapsed_us);
}

void RecordCacheAdmissionRejected(const std::string& reason) {
  F().cache_admission_rejected_total->Labels({reason})->Inc();
}

void RecordCircuitTrip() { F().cache_circuit_trips_total->Labels({})->Inc(); }

void UpdateCircuitNodeStates(uint64_t closed_count, uint64_t open_count,
                             uint64_t half_open_count) {
  F().cache_circuit_nodes->Labels({"closed"})->Set(
      static_cast<double>(closed_count));
  F().cache_circuit_nodes->Labels({"open"})->Set(static_cast<double>(open_count));
  F().cache_circuit_nodes->Labels({"half_open"})
      ->Set(static_cast<double>(half_open_count));
}

void RecordStoreLogical(const std::string& op, const Status& s) {
  F().store_logical_requests_total->Labels({op, StatusResultLabel(s)})->Inc();
}

void RecordStoreRetry(const std::string& op, const std::string& reason) {
  F().store_retries_total->Labels({op, "app", reason})->Inc();
}

void RecordStoreAttempt(const std::string& op, const Status& s,
                        uint64_t elapsed_us, uint64_t bytes) {
  const std::string res = StatusResultLabel(s);
  F().store_attempts_total->Labels({op, res})->Inc();
  F().store_attempt_duration_seconds->Labels({op, res})->ObserveUs(elapsed_us);
  if (s.ok() && bytes > 0) {
    F().store_attempt_bytes_total->Labels({op, res})->Inc(bytes);
  }
  if (!s.ok()) {
    F().store_errors_total->Labels({op, StatusCodeLabel(s)})->Inc();
  }
}

void RecordMdsRpc(const std::string& method, int errcode, uint64_t elapsed_us,
                  uint64_t queue_wait_us, int64_t fs_id) {
  std::string result = "ok";
  if (errcode != 0) {
    const bool expected_not_found =
        (errcode == 10003) &&
        (method == "Lookup" || method == "GetAttr" || method == "GetXAttr" ||
         method == "BatchGetAttr");
    result = expected_not_found ? "expected_err" : "error";
    F().mds_rpc_errors_total->Labels({method, MdsErrCodeLabel(errcode)})->Inc();
  }
  F().mds_rpc_total->Labels({method, result})->Inc();
  F().mds_rpc_duration_seconds->Labels({method, result})->ObserveUs(elapsed_us);
  F().mds_rpc_queue_wait_seconds->Labels({method})->ObserveUs(queue_wait_us);

  if (fs_id >= 0) {
    const std::string fs_str = std::to_string(fs_id);
    const std::string group = MdsOpGroup(method);
    F().mds_fs_op_total->Labels({fs_str, group, result})->Inc();
    F().mds_fs_op_duration_us_total->Labels({fs_str, group})->Inc(elapsed_us);
  }
}

void RecordMetastoreTxn(const std::string& engine, bool ok, bool conflict,
                        uint64_t elapsed_us) {
  const std::string res = ok ? "ok" : (conflict ? "conflict" : "error");
  F().metastore_txn_attempts_total->Labels({engine, res})->Inc();
  F().metastore_txn_duration_seconds->Labels({engine, res})
      ->ObserveUs(elapsed_us);
  if (conflict) {
    F().metastore_txn_conflicts_total->Labels({engine})->Inc();
  }
}

void RecordMetastoreLogical(const std::string& engine, const std::string& op,
                            bool ok) {
  F().metastore_logical_requests_total
      ->Labels({engine, op, ok ? "ok" : "error"})
      ->Inc();
}

void RecordWarmupTask(bool ok, uint64_t bytes) {
  F().warmup_tasks_total->Labels({ok ? "ok" : "error"})->Inc();
  if (ok && bytes > 0) {
    F().warmup_bytes_total->Labels({})->Inc(bytes);
  }
}

void RecordCompactionTask(bool ok, uint64_t rewrite_bytes,
                          uint64_t elapsed_us) {
  const std::string res = ok ? "ok" : "error";
  F().compaction_tasks_total->Labels({res})->Inc();
  F().compaction_duration_seconds->Labels({res})->ObserveUs(elapsed_us);
  if (ok && rewrite_bytes > 0) {
    F().compaction_rewrite_bytes_total->Labels({})->Inc(rewrite_bytes);
  }
}

void RecordHandoverEvent(const std::string& stage, bool ok,
                         uint64_t elapsed_us) {
  F().handover_events_total->Labels({stage, ok ? "ok" : "error"})->Inc();
  F().handover_duration_seconds->Labels({stage})->ObserveUs(elapsed_us);
}

void RecordHandoverWakeupStatfs() {
  F().handover_wakeup_statfs_total->Labels({})->Inc();
}

void SetClientGenerationMetric(uint64_t generation) {
  F().client_generation->Labels({})->Set(static_cast<double>(generation));
}

void UpdateReactorShardMetrics(unsigned shard, double idle_seconds,
                               uint64_t sleeps, uint64_t pending_tasks) {
  const std::string shard_str = std::to_string(shard);
  F().reactor_idle_seconds_total->Labels({shard_str})->Set(idle_seconds);
  F().reactor_sleeps_total->Labels({shard_str})->Set(static_cast<double>(sleeps));
  F().reactor_pending_tasks->Labels({shard_str})
      ->Set(static_cast<double>(pending_tasks));
}

}  // namespace metrics
}  // namespace dingofs
