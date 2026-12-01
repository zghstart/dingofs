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

#ifndef DINGOFS_COMMON_METRICS_PROM_REGISTRY_H_
#define DINGOFS_COMMON_METRICS_PROM_REGISTRY_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

namespace dingofs {
namespace metrics {

class PromCounter {
 public:
  void Inc(uint64_t delta = 1) {
    value_.fetch_add(delta, std::memory_order_relaxed);
  }
  uint64_t Value() const { return value_.load(std::memory_order_relaxed); }

 private:
  std::atomic<uint64_t> value_{0};
};

class PromGauge {
 public:
  void Set(double value) { value_.store(value, std::memory_order_relaxed); }
  void Add(double delta);
  double Value() const { return value_.load(std::memory_order_relaxed); }

 private:
  std::atomic<double> value_{0.0};
};

class PromHistogram {
 public:
  explicit PromHistogram(std::vector<double> bounds);

  void Observe(double value);
  void ObserveUs(int64_t elapsed_us) {
    if (elapsed_us < 0) elapsed_us = 0;
    Observe(static_cast<double>(elapsed_us) / 1000000.0);
  }

  const std::vector<double>& Bounds() const { return bounds_; }
  void Snapshot(std::vector<uint64_t>* cumulative_buckets, uint64_t* count,
                double* sum) const;

 private:
  std::vector<double> bounds_;
  std::unique_ptr<std::atomic<uint64_t>[]> bucket_counts_;
  std::atomic<uint64_t> count_{0};
  std::atomic<double> sum_{0.0};
};

class PromFamilyBase {
 public:
  PromFamilyBase(std::string name, std::string help,
                 std::vector<std::string> label_names);
  virtual ~PromFamilyBase() = default;

  const std::string& Name() const { return name_; }
  const std::string& Help() const { return help_; }
  const std::vector<std::string>& LabelNames() const { return label_names_; }

  virtual void AppendPrometheusText(std::string* out) const = 0;

 protected:
  void AppendMetricPrefix(std::string* out, const std::string& suffix,
                          const std::vector<std::string>& values,
                          const char* extra_key = nullptr,
                          const std::string* extra_val = nullptr) const;

  std::string name_;
  std::string help_;
  std::vector<std::string> label_names_;
};

class PromCounterFamily final : public PromFamilyBase {
 public:
  using PromFamilyBase::PromFamilyBase;

  PromCounter* Labels(std::vector<std::string> values);
  void AppendPrometheusText(std::string* out) const override;

 private:
  mutable std::shared_mutex mutex_;
  std::map<std::vector<std::string>, std::unique_ptr<PromCounter>> series_;
};

class PromGaugeFamily final : public PromFamilyBase {
 public:
  using PromFamilyBase::PromFamilyBase;

  PromGauge* Labels(std::vector<std::string> values);
  void AppendPrometheusText(std::string* out) const override;

 private:
  mutable std::shared_mutex mutex_;
  std::map<std::vector<std::string>, std::unique_ptr<PromGauge>> series_;
};

class PromHistogramFamily final : public PromFamilyBase {
 public:
  PromHistogramFamily(std::string name, std::string help,
                      std::vector<std::string> label_names,
                      std::vector<double> bounds);

  PromHistogram* Labels(std::vector<std::string> values);
  void AppendPrometheusText(std::string* out) const override;

 private:
  std::vector<double> bounds_;
  mutable std::shared_mutex mutex_;
  std::map<std::vector<std::string>, std::unique_ptr<PromHistogram>> series_;
};

class PromRegistry {
 public:
  static PromRegistry& Instance();

  PromCounterFamily* RegisterCounter(std::string name, std::string help,
                                     std::vector<std::string> label_names);

  PromGaugeFamily* RegisterGauge(std::string name, std::string help,
                                 std::vector<std::string> label_names);

  PromHistogramFamily* RegisterHistogram(std::string name, std::string help,
                                         std::vector<std::string> label_names,
                                         std::vector<double> bounds);

  void RegisterCollector(std::function<void()> collector);

  std::string RenderText();

 private:
  PromRegistry() = default;

  std::mutex mutex_;
  std::map<std::string, std::unique_ptr<PromFamilyBase>> families_;
  std::mutex collector_mutex_;
  std::vector<std::function<void()>> collectors_;
};

std::string EscapePrometheusValue(const std::string& raw);

}  // namespace metrics
}  // namespace dingofs

#endif  // DINGOFS_COMMON_METRICS_PROM_REGISTRY_H_
