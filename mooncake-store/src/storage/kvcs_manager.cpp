#include "storage/kvcs_manager.h"

#include <algorithm>
#include <chrono>
#include <utility>
#include <glog/logging.h>

namespace mooncake {
uint64_t KvcsManager::Now() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}
uint64_t KvcsManager::Expiry(uint64_t ttl) {
    const auto now = Now();
    return ttl ? now + std::min(ttl, UINT64_MAX - now) : 0;
}
KvcsManager::KvcsManager(uint64_t view) : view_(view) {}
bool KvcsManager::Room(uint64_t size) const {
    return work_.size() - pending_deletes_ < kQueueLimit &&
           bytes_ <= kBytesLimit && size <= kBytesLimit - bytes_;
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
void KvcsManager::Poll(const UUID& client, const KvcsExchange& req,
                       KvcsReply& reply) {
    std::lock_guard lock(mutex_);
    const auto now = Now();
    reply.view = view_;
    reply.epoch = epoch_;
    if (!req.credit) return;
    uint64_t credit = req.credit;
    auto take = [&](auto& queue) {
        auto n = queue.size();
        while (n-- && reply.tasks.size() < 32) {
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
