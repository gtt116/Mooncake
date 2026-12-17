#include "storage/kvcs_manager.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <stdexcept>
#include <utility>
#include <gflags/gflags.h>
#include <glog/logging.h>

#include "kvcs_limits.h"

DEFINE_uint64(kvcs_max_pending_tasks, 0,
              "KVCS pending tasks (0 uses MOONCAKE_KVCS_MAX_PENDING_TASKS, "
              "default 16384)");
DEFINE_uint64(kvcs_max_pending_bytes, 0,
              "KVCS pending bytes (0 uses MOONCAKE_KVCS_MAX_PENDING_BYTES, "
              "default 2 GiB)");
DEFINE_uint64(kvcs_max_tasks_per_batch, 0,
              "KVCS tasks per poll (0 uses MOONCAKE_KVCS_MAX_TASKS_PER_BATCH, "
              "default 32)");

namespace mooncake {
namespace {
uint64_t Setting(const char* name, uint64_t fallback) {
    const char* value = std::getenv(name);
    if (!value) return fallback;
    auto end = value + std::string_view(value).size();
    uint32_t result;
    auto [ptr, ec] = std::from_chars(value, end, result);
    if (ec != std::errc{} || ptr != end) throw std::invalid_argument(name);
    return result;
}
}  // namespace
uint64_t KvcsManager::Now() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}
uint64_t KvcsManager::Expiry(uint64_t ttl) {
    const auto now = Now();
    return ttl ? now + std::min(ttl, UINT64_MAX - now) : 0;
}
KvcsManager::KvcsManager(uint64_t view, bool recovering)
    : view_(view),
      max_pending_tasks_(
          KvcsLimit(KvcsEnvironmentVariables::MOONCAKE_KVCS_MAX_PENDING_TASKS,
                    16384, FLAGS_kvcs_max_pending_tasks)),
      max_pending_bytes_(KvcsPendingBytesLimit(FLAGS_kvcs_max_pending_bytes)),
      max_tasks_per_batch_(
          KvcsLimit(KvcsEnvironmentVariables::MOONCAKE_KVCS_MAX_TASKS_PER_BATCH,
                    32, FLAGS_kvcs_max_tasks_per_batch)) {
    threshold_ = Setting("MOONCAKE_KVCS_PROMOTION_THRESHOLD", 2);
    window_ms_ = Setting("MOONCAKE_KVCS_PROMOTION_WINDOW_SEC", 60) * 1000;
    auto* setting = std::getenv("MOONCAKE_KVCS_CIRCUIT_BREAKER");
    std::string_view mode = setting ? setting : "off";
    if (mode == "force_open")
        mode_ = KvcsMode::ForceOpen;
    else if (mode == "auto")
        mode_ = KvcsMode::Auto;
    else if (mode != "off")
        throw std::invalid_argument("MOONCAKE_KVCS_CIRCUIT_BREAKER");
    probe_at_ = Now() + 10000;
    isolated_ =
        mode_ == KvcsMode::ForceOpen || (mode_ == KvcsMode::Auto && recovering);
}
void KvcsManager::ConfigureCapacity(std::unique_ptr<KvcsCapacityProvider> p,
                                    bool enabled, double high, double low) {
    provider_ = std::move(p);
    eviction_ = enabled;
    high_ = high;
    low_ = low;
}
DfsUsageSnapshot KvcsManager::Usage() const {
    std::lock_guard lock(mutex_);
    return usage_;
}
std::vector<std::pair<std::string, uint64_t>> KvcsManager::Refresh() {
    std::vector<QueueItem> cold;
    if (!provider_ || Isolated()) return cold;
    auto usage = provider_->GetCapacity();
    std::lock_guard lock(mutex_);
    usage_ = usage.value_or(DfsUsageSnapshot{});
    if (!eviction_ || Isolated() || !usage || !usage->enabled ||
        usage->used_bytes < high_ * usage->capacity_bytes)
        return cold;
    for (const auto& key : lru_) cold.emplace_back(key, entries_.at(key).id);
    return cold;
}
void KvcsManager::Track(const std::string& key, uint64_t id, uint64_t size,
                        uint64_t until) {
    std::lock_guard lock(mutex_);
    auto it = entries_.find(key);
    if (it != entries_.end()) {
        if (it->second.id == id) return;
        lru_.erase(it->second.position);
        entries_.erase(it);
    }
    entries_.emplace(key,
                     Entry{id, size, until, lru_.insert(lru_.end(), key), {}});
}
bool KvcsManager::Hit(const std::string& key, uint64_t id) {
    std::lock_guard lock(mutex_);
    auto it = entries_.find(key);
    if (Isolated() || it == entries_.end() || it->second.id != id) return false;
    auto& entry = it->second;
    lru_.splice(lru_.end(), lru_, entry.position);
    if (!threshold_ || work_.contains(key)) return false;
    auto& hits = entry.hits;
    const auto now = Now();
    std::erase_if(hits, [&](uint64_t t) { return t + window_ms_ < now; });
    hits.push_back(now);
    if (hits.size() < threshold_) return false;
    hits.clear();
    return true;
}
bool KvcsManager::CanEvict(const std::string& key, uint64_t id,
                           bool fallback) const {
    std::lock_guard lock(mutex_);
    auto it = entries_.find(key);
    return !Isolated() && it != entries_.end() && it->second.id == id &&
           !work_.contains(key) && !front_.contains(key) &&
           (fallback || it->second.pin_until <= Now());
}
bool KvcsManager::Room(uint64_t size) const {
    return !Isolated() &&
           work_.size() - pending_deletes_ < max_pending_tasks_ &&
           bytes_ <= max_pending_bytes_ && size <= max_pending_bytes_ - bytes_;
}
void KvcsManager::SetCleanup(const std::string& key, const KvcsState& state,
                             uint64_t sequence) {
    if (state.action == KvcsAction::None) {
        Drop(key);
        return;
    }
    Work cleanup;
    // A cancelled write can still report whether it reached the provider.
    if (state.uncertain) {
        auto it = work_.find(key);
        if (it != work_.end() && it->second.dispatched) cleanup = it->second;
    }
    cleanup.state = state;
    cleanup.task.key = key;
    cleanup.task.action = KvcsAction::Delete;
    cleanup.durable = sequence;
    Replace(key, std::move(cleanup));
}
void KvcsManager::Drop(const std::string& key) {
    auto it = work_.find(key);
    if (it == work_.end()) return;
    auto& w = it->second;
    if (w.state.action == KvcsAction::Delete) {
        --pending_deletes_;
        deleting_ -= w.deleting_bytes;
    } else
        bytes_ -= w.state.size;
    work_.erase(it);
}
void KvcsManager::Replace(const std::string& key, Work work) {
    Drop(key);
    if (work.state.action == KvcsAction::Delete) {
        ++pending_deletes_;
        if (!work.state.uncertain) work.deleting_bytes = work.state.size;
        deleting_ += work.deleting_bytes;
    } else
        bytes_ += work.state.size;
    auto& w = work_.emplace(key, std::move(work)).first->second;
    Queue(w);
}
void KvcsManager::Queue(Work& w) {
    if (w.state.uncertain) {
        LOG(ERROR) << "KVCS retaining cleanup for unconfirmed write, key="
                   << w.task.key;
        return;
    }
    // A failed or timed-out delete cannot cover the next watermark deficit.
    if (w.dispatched && w.deleting_bytes)
        deleting_ -= std::exchange(w.deleting_bytes, 0);
    w.dispatched = 0;
    w.task.fence = Fence(Next());
    auto& queue = (w.task.action == KvcsAction::Delete ||
                   w.task.action == KvcsAction::Recover)
                      ? deletes_
                      : queues_[w.worker];
    queue.emplace_back(w.task.key, w.task.fence.id);
}
// A client that went away will never poll its old dispatch queue.
void KvcsManager::PruneQueues() {
    auto stale = [this](const QueueItem& item) {
        auto it = work_.find(item.first);
        return it == work_.end() || it->second.task.fence.id != item.second;
    };
    std::erase_if(deletes_, stale);
    for (auto it = queues_.begin(); it != queues_.end();) {
        std::erase_if(it->second, stale);
        if (it->second.empty())
            it = queues_.erase(it);
        else
            ++it;
    }
}
void KvcsManager::Transition(bool open, uint64_t now) {
    if (isolated_.exchange(open) != open) {
        ++epoch_;
        LOG(INFO) << "KVCS isolated=" << open << ", epoch=" << epoch_.load();
    }
    passes_ = 0;
    probe_ = {};
    probe_at_ = now + 10000;
}
void KvcsManager::SetMode(KvcsMode mode) {
    std::lock_guard lock(mutex_);
    if (mode == mode_) return;
    mode_ = mode;
    nodes_.clear();
    Transition(
        mode == KvcsMode::ForceOpen || (mode == KvcsMode::Auto && Isolated()),
        Now());
    probe_at_ = mode == KvcsMode::Auto && Isolated() ? 0 : Now() + 10000;
}
void KvcsManager::ProbeResult(const UUID& client,
                              const KvcsCompletion& result) {
    std::lock_guard lock(mutex_);
    if (!probe_.id || probe_ != result.fence || probe_client_ != client) return;
    probe_ = {};
    VLOG(1) << "KVCS probe node=" << probe_node_
            << ", status=" << result.status;
    if (mode_ == KvcsMode::ForceOpen) {
        probe_at_ = Now() + 10000;
        return;
    }
    if (!Isolated()) {
        if (result.status != ErrorCode::OK)
            nodes_[probe_node_].until = Now() + 10000;
        probe_at_ = Now() + 10000;
        return;
    }
    if (result.status != ErrorCode::OK) {
        passes_ = 0;
        probe_at_ = Now() + 10000;
    } else if (++passes_ >= 3 && mode_ == KvcsMode::Auto) {
        nodes_.clear();
        Transition(false, Now());
    } else
        probe_at_ = Now() + 1000;
}
void KvcsManager::Poll(const UUID& client, const KvcsExchange& req,
                       KvcsReply& reply) {
    std::lock_guard lock(mutex_);
    const auto now = Now();
    bool local = false;
    if (mode_ == KvcsMode::Auto) {
        auto& node = nodes_[req.node];
        if (now >= node.start + 10000) {
            node.start = now;
            node.calls = 0;
            node.failures = 0;
        }
        node.last = now;
        node.calls += req.calls;
        node.failures += req.failures;
        if (req.calls && node.calls >= 20 && node.failures * 2 >= node.calls)
            node.until = now + 10000;
        local = node.until > now;
        size_t failed = 0;
        std::erase_if(nodes_, [&](const auto& pair) {
            if (pair.second.last + 30000 < now) return true;
            if (pair.second.until > now) ++failed;
            return false;
        });
        if (!Isolated() && failed * 2 > nodes_.size()) Transition(true, now);
    }
    reply.view = view_;
    reply.epoch = epoch_;
    reply.mode = mode_;
    reply.isolated = Isolated() || local;
    if (!req.credit) return;
    if (mode_ != KvcsMode::Off && now >= probe_at_ &&
        (Isolated() || nodes_[req.node].calls < 20) &&
        (req.node != probe_node_ || nodes_.size() < 2 ||
         now >= probe_at_ + 1000)) {
        probe_node_ = req.node;
        if (probe_.id) passes_ = 0;
        probe_client_ = client;
        probe_ = Fence(Next());
        probe_at_ = now + 10000;
        KvcsTask task;
        task.action = KvcsAction::Probe;
        task.fence = probe_;
        task.key = "__mooncake_kvcs_probe_" + std::to_string(view_) + "_" +
                   std::to_string(probe_.id);
        reply.tasks.push_back(std::move(task));
    }
    if (reply.isolated) return;
    uint64_t credit = req.credit;
    auto take = [&](auto& queue) {
        auto n = queue.size();
        while (n-- && reply.tasks.size() < max_tasks_per_batch_) {
            auto item = std::move(queue.front());
            queue.pop_front();
            auto it = work_.find(item.first);
            if (it == work_.end() || it->second.task.fence.id != item.second)
                continue;
            auto& w = it->second;
            const bool cleanup = w.task.action == KvcsAction::Delete;
            if (w.next > now || (!cleanup && (w.task.size > credit ||
                                              now >= w.state.deadline_ms))) {
                queue.push_back(std::move(item));
                continue;
            }
            if (!cleanup) credit -= w.task.size;
            w.worker = client;
            w.dispatched = now;
            w.task.fence = Fence(Next());
            ++w.attempts;
            reply.tasks.push_back(w.task);
        }
    };
    take(deletes_);
    if (auto it = queues_.find(client); it != queues_.end()) {
        take(it->second);
        if (it->second.empty()) queues_.erase(it);
    }
}
}  // namespace mooncake
