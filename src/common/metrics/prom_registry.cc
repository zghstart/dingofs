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

#include "common/metrics/prom_registry.h"

#include <algorithm>
#include <cmath>
#include <cstdio>

namespace dingofs {
namespace metrics {

namespace {

std::string FormatDouble(double value) {
  if (std::isnan(value)) return "NaN";
  if (std::isinf(value)) return value > 0 ? "+Inf" : "-Inf";
  char buf[64];
  int len = std::snprintf(buf, sizeof(buf), "%.12g", value);
  if (len <= 0) return "0";
  return std::string(buf, static_cast<size_t>(len));
}

void AtomicAddDouble(std::atomic<double>& target, double delta) {
  if (!std::isfinite(delta)) return;
  double current = target.load(std::memory_order_relaxed);
  while (!target.compare_exchange_weak(
      current, current + delta, std::memory_order_relaxed,
      std::memory_order_relaxed)) {
  }
}

}  // namespace

std::string EscapePrometheusValue(const std::string& raw) {
  std::string out;
  out.reserve(raw.size() + 4);
  for (unsigned char ch : raw) {
    if (ch == '\\') {
      out.append("\\\\");
    } else if (ch == '\n') {
      out.append("\\n");
    } else if (ch == '"') {
      out.append("\\\"");
    } else {
      out.push_back(static_cast<char>(ch));
    }
  }
  return out;
}

void PromGauge::Add(double delta) { AtomicAddDouble(value_, delta); }

PromHistogram::PromHistogram(std::vector<double> bounds)
    : bounds_(std::move(bounds)),
      bucket_counts_(
          std::make_unique<std::atomic<uint64_t>[]>(bounds_.size() + 1)) {
  std::sort(bounds_.begin(), bounds_.end());
  bounds_.erase(std::unique(bounds_.begin(), bounds_.end()), bounds_.end());
  for (size_t i = 0; i <= bounds_.size(); ++i) {
    bucket_counts_[i].store(0, std::memory_order_relaxed);
  }
}

void PromHistogram::Observe(double value) {
  if (!std::isfinite(value)) return;
  size_t idx = bounds_.size();
  for (size_t i = 0; i < bounds_.size(); ++i) {
    if (value <= bounds_[i]) {
      idx = i;
      break;
    }
  }
  bucket_counts_[idx].fetch_add(1, std::memory_order_relaxed);
  count_.fetch_add(1, std::memory_order_relaxed);
  AtomicAddDouble(sum_, value);
}

void PromHistogram::Snapshot(std::vector<uint64_t>* cumulative_buckets,
                             uint64_t* count, double* sum) const {
  cumulative_buckets->resize(bounds_.size() + 1);
  uint64_t running = 0;
  for (size_t i = 0; i < bounds_.size(); ++i) {
    running += bucket_counts_[i].load(std::memory_order_relaxed);
    (*cumulative_buckets)[i] = running;
  }
  running += bucket_counts_[bounds_.size()].load(std::memory_order_relaxed);
  (*cumulative_buckets)[bounds_.size()] = running;
  // Use the total summed across buckets or atomic count; keep +Inf consistent
  // with total observations.
  *count = running;
  *sum = sum_.load(std::memory_order_relaxed);
}

PromFamilyBase::PromFamilyBase(std::string name, std::string help,
                               std::vector<std::string> label_names)
    : name_(std::move(name)),
      help_(std::move(help)),
      label_names_(std::move(label_names)) {}

void PromFamilyBase::AppendMetricPrefix(std::string* out,
                                        const std::string& suffix,
                                        const std::vector<std::string>& values,
                                        const char* extra_key,
                                        const std::string* extra_val) const {
  out->append(name_);
  if (!suffix.empty()) out->append(suffix);
  const bool has_labels = !label_names_.empty() || extra_key != nullptr;
  if (!has_labels) return;

  out->push_back('{');
  bool first = true;
  const size_t n = std::min(label_names_.size(), values.size());
  for (size_t i = 0; i < n; ++i) {
    if (!first) out->push_back(',');
    first = false;
    out->append(label_names_[i]);
    out->append("=\"");
    out->append(EscapePrometheusValue(values[i]));
    out->push_back('"');
  }
  if (extra_key != nullptr && extra_val != nullptr) {
    if (!first) out->push_back(',');
    out->append(extra_key);
    out->append("=\"");
    out->append(EscapePrometheusValue(*extra_val));
    out->push_back('"');
  }
  out->push_back('}');
}

PromCounter* PromCounterFamily::Labels(std::vector<std::string> values) {
  {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto it = series_.find(values);
    if (it != series_.end()) return it->second.get();
  }
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto& slot = series_[std::move(values)];
  if (!slot) slot = std::make_unique<PromCounter>();
  return slot.get();
}

void PromCounterFamily::AppendPrometheusText(std::string* out) const {
  std::vector<std::pair<std::vector<std::string>, uint64_t>> snapshot;
  {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    if (series_.empty()) return;
    snapshot.reserve(series_.size());
    for (const auto& entry : series_) {
      snapshot.emplace_back(entry.first, entry.second->Value());
    }
  }
  out->append("# HELP ").append(name_).push_back(' ');
  out->append(EscapePrometheusValue(help_)).push_back('\n');
  out->append("# TYPE ").append(name_).append(" counter\n");
  for (const auto& item : snapshot) {
    AppendMetricPrefix(out, "", item.first);
    out->push_back(' ');
    out->append(std::to_string(item.second));
    out->push_back('\n');
  }
}

PromGauge* PromGaugeFamily::Labels(std::vector<std::string> values) {
  {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto it = series_.find(values);
    if (it != series_.end()) return it->second.get();
  }
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto& slot = series_[std::move(values)];
  if (!slot) slot = std::make_unique<PromGauge>();
  return slot.get();
}

void PromGaugeFamily::AppendPrometheusText(std::string* out) const {
  std::vector<std::pair<std::vector<std::string>, double>> snapshot;
  {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    if (series_.empty()) return;
    snapshot.reserve(series_.size());
    for (const auto& entry : series_) {
      snapshot.emplace_back(entry.first, entry.second->Value());
    }
  }
  out->append("# HELP ").append(name_).push_back(' ');
  out->append(EscapePrometheusValue(help_)).push_back('\n');
  out->append("# TYPE ").append(name_).append(" gauge\n");
  for (const auto& item : snapshot) {
    AppendMetricPrefix(out, "", item.first);
    out->push_back(' ');
    out->append(FormatDouble(item.second));
    out->push_back('\n');
  }
}

PromHistogramFamily::PromHistogramFamily(std::string name, std::string help,
                                         std::vector<std::string> label_names,
                                         std::vector<double> bounds)
    : PromFamilyBase(std::move(name), std::move(help), std::move(label_names)),
      bounds_(std::move(bounds)) {
  std::sort(bounds_.begin(), bounds_.end());
  bounds_.erase(std::unique(bounds_.begin(), bounds_.end()), bounds_.end());
}

PromHistogram* PromHistogramFamily::Labels(std::vector<std::string> values) {
  {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    auto it = series_.find(values);
    if (it != series_.end()) return it->second.get();
  }
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto& slot = series_[std::move(values)];
  if (!slot) slot = std::make_unique<PromHistogram>(bounds_);
  return slot.get();
}

void PromHistogramFamily::AppendPrometheusText(std::string* out) const {
  struct SeriesSnap {
    std::vector<std::string> values;
    std::vector<uint64_t> buckets;
    uint64_t count;
    double sum;
  };
  std::vector<SeriesSnap> snapshot;
  {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    if (series_.empty()) return;
    snapshot.reserve(series_.size());
    for (const auto& entry : series_) {
      SeriesSnap snap;
      snap.values = entry.first;
      entry.second->Snapshot(&snap.buckets, &snap.count, &snap.sum);
      snapshot.push_back(std::move(snap));
    }
  }
  out->append("# HELP ").append(name_).push_back(' ');
  out->append(EscapePrometheusValue(help_)).push_back('\n');
  out->append("# TYPE ").append(name_).append(" histogram\n");
  std::vector<std::string> le_labels;
  le_labels.reserve(bounds_.size() + 1);
  for (double b : bounds_) {
    le_labels.push_back(FormatDouble(b));
  }
  const std::string inf_str = "+Inf";
  for (const auto& item : snapshot) {
    for (size_t i = 0; i < bounds_.size(); ++i) {
      AppendMetricPrefix(out, "_bucket", item.values, "le", &le_labels[i]);
      out->push_back(' ');
      out->append(std::to_string(item.buckets[i]));
      out->push_back('\n');
    }
    AppendMetricPrefix(out, "_bucket", item.values, "le", &inf_str);
    out->push_back(' ');
    out->append(std::to_string(item.count));
    out->push_back('\n');

    AppendMetricPrefix(out, "_sum", item.values);
    out->push_back(' ');
    out->append(FormatDouble(item.sum));
    out->push_back('\n');

    AppendMetricPrefix(out, "_count", item.values);
    out->push_back(' ');
    out->append(std::to_string(item.count));
    out->push_back('\n');
  }
}

PromRegistry& PromRegistry::Instance() {
  static PromRegistry instance;
  return instance;
}

PromCounterFamily* PromRegistry::RegisterCounter(
    std::string name, std::string help, std::vector<std::string> label_names) {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = families_.find(name);
  if (it != families_.end()) {
    return dynamic_cast<PromCounterFamily*>(it->second.get());
  }
  auto family = std::make_unique<PromCounterFamily>(
      name, std::move(help), std::move(label_names));
  auto* ptr = family.get();
  families_.emplace(std::move(name), std::move(family));
  return ptr;
}

PromGaugeFamily* PromRegistry::RegisterGauge(
    std::string name, std::string help, std::vector<std::string> label_names) {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = families_.find(name);
  if (it != families_.end()) {
    return dynamic_cast<PromGaugeFamily*>(it->second.get());
  }
  auto family = std::make_unique<PromGaugeFamily>(
      name, std::move(help), std::move(label_names));
  auto* ptr = family.get();
  families_.emplace(std::move(name), std::move(family));
  return ptr;
}

PromHistogramFamily* PromRegistry::RegisterHistogram(
    std::string name, std::string help, std::vector<std::string> label_names,
    std::vector<double> bounds) {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = families_.find(name);
  if (it != families_.end()) {
    return dynamic_cast<PromHistogramFamily*>(it->second.get());
  }
  auto family = std::make_unique<PromHistogramFamily>(
      name, std::move(help), std::move(label_names), std::move(bounds));
  auto* ptr = family.get();
  families_.emplace(std::move(name), std::move(family));
  return ptr;
}

void PromRegistry::RegisterCollector(std::function<void()> collector) {
  std::lock_guard<std::mutex> lock(collector_mutex_);
  collectors_.push_back(std::move(collector));
}

std::string PromRegistry::RenderText() {
  {
    std::vector<std::function<void()>> snapshot;
    {
      std::lock_guard<std::mutex> lock(collector_mutex_);
      snapshot = collectors_;
    }
    for (const auto& fn : snapshot) {
      fn();
    }
  }

  std::vector<const PromFamilyBase*> families;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    families.reserve(families_.size());
    for (const auto& entry : families_) {
      families.push_back(entry.second.get());
    }
  }

  std::string out;
  out.reserve(65536);
  for (const auto* family : families) {
    family->AppendPrometheusText(&out);
  }
  return out;
}

}  // namespace metrics
}  // namespace dingofs
