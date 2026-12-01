/*
 * Copyright (c) 2026 dingodb.com, Inc. All Rights Reserved
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "blockcache/core/reactor/reactor.h"

#include <gflags/gflags.h>
#include <glog/logging.h>

#include <array>
#include <atomic>

#include "blockcache/core/memory/shard_allocator.h"
#include "blockcache/utils/validator.h"
#include "common/options/cache.h"

namespace dingofs {
namespace blockcache {

namespace {

constexpr size_t kMaxObservedShards = 256;

struct alignas(64) AtomicReactorSlot {
  std::atomic<bool> active{false};
  std::atomic<uint64_t> sleeps{0};
  std::atomic<uint64_t> idle_ns{0};
  std::atomic<uint64_t> pending_tasks{0};
};

std::array<AtomicReactorSlot, kMaxObservedShards> g_reactor_slots;

void PublishReactorSlot(unsigned shard_id, const ReactorStats& stats,
                        uint64_t pending) {
  if (shard_id >= kMaxObservedShards) return;
  auto& slot = g_reactor_slots[shard_id];
  slot.sleeps.store(stats.sleeps, std::memory_order_relaxed);
  slot.idle_ns.store(stats.idle_ns, std::memory_order_relaxed);
  slot.pending_tasks.store(pending, std::memory_order_relaxed);
}

}  // namespace

std::vector<ReactorShardSnapshot> SnapshotAllReactors() {
  std::vector<ReactorShardSnapshot> out;
  for (size_t i = 0; i < kMaxObservedShards; ++i) {
    const auto& slot = g_reactor_slots[i];
    if (!slot.active.load(std::memory_order_relaxed)) continue;
    ReactorShardSnapshot snap;
    snap.shard = static_cast<unsigned>(i);
    snap.sleeps = slot.sleeps.load(std::memory_order_relaxed);
    snap.idle_ns = slot.idle_ns.load(std::memory_order_relaxed);
    snap.pending_tasks = slot.pending_tasks.load(std::memory_order_relaxed);
    out.push_back(snap);
  }
  return out;
}

DEFINE_uint32(idle_poll_us, 200,
              "microseconds a reactor spins on an empty queue before it sleeps;"
              " ignored under --poll_mode, which never sleeps");
DEFINE_validator(idle_poll_us, Positive);

DEFINE_bool(poll_mode, false, "busy-poll the reactors");

Reactor::Reactor(unsigned shard_id)
    : shard_id_(shard_id),
      timers_(dispatcher_),
      idle_(FLAGS_poll_mode, uint64_t{FLAGS_idle_poll_us} * 1000) {
  CHECK(tls_reactor == nullptr) << "one reactor per thread";
  tls_reactor = this;
  if (shard_id_ < kMaxObservedShards) {
    auto& slot = g_reactor_slots[shard_id_];
    slot.sleeps.store(0, std::memory_order_relaxed);
    slot.idle_ns.store(0, std::memory_order_relaxed);
    slot.pending_tasks.store(0, std::memory_order_relaxed);
    slot.active.store(true, std::memory_order_release);
  }
}

Reactor::~Reactor() {
  if (shard_id_ < kMaxObservedShards) {
    g_reactor_slots[shard_id_].active.store(false, std::memory_order_release);
  }
  tls_reactor = nullptr;
}

// task -> submit event -> poll event -> idle spin -> sleep
void Reactor::Run() {
  constexpr uint32_t kFlushEvery = 16;
  Dispatcher::RunScope running(dispatcher_);  // preempt signal + quota tick
  for (;;) {
    tasks_.RunBatch([this] { pollers_.Flush(); }, kFlushEvery);
    if (stopped_) {
      break;
    }

    if (PollOnce() || !tasks_.empty()) {
      stats_.idle_ns += idle_.EndIdle();  // work: the idle streak (if any) ends
      PublishReactorSlot(shard_id_, stats_, tasks_.size());
      continue;
    }

    if (idle_.Spin()) {
      TrySleep();
    }
    PublishReactorSlot(shard_id_, stats_, tasks_.size());
  }

  tasks_.Drain();
  stats_.idle_ns += idle_.EndIdle();
  PublishReactorSlot(shard_id_, stats_, 0);
  stopped_ = false;
}

// Always posted via the inbox, so it runs on this thread: stopped_ stays plain.
[[gnu::noinline, gnu::cold]] void Reactor::Shutdown() {
  DCHECK(tls_reactor == this) << "Shutdown off the owning shard thread";
  stopped_ = true;
}

void Reactor::Wakeup() {
  if (bell_.ClaimWakeup()) {
    dispatcher_.Notify();
  }
}

bool Reactor::PollOnce() {
  bool work = dispatcher_.ProcessEvents() > 0;
  work |= memory::DrainCrossShardFree() > 0;
  work |= pollers_.Poll();
  return work;
}

bool Reactor::AnyWork() {
  return stopped_ || dispatcher_.HasReadyEvent() || pollers_.PurePoll() ||
         !tasks_.empty();
}

void Reactor::TrySleep() {
  bell_.Arm();
  if (AnyWork() || !pollers_.TryEnterInterruptMode()) {
    bell_.Disarm();
    return;
  }

  ++stats_.sleeps;
  dispatcher_.WaitForEvent();  // blocks until an event lands (no quota tick)
  bell_.Disarm();
  pollers_.ExitInterruptMode();
}

}  // namespace blockcache
}  // namespace dingofs
