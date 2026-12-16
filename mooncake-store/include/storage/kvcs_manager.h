#pragma once

#include <atomic>
#include <boost/functional/hash.hpp>
#include <deque>
#include <mutex>
#include <unordered_map>

#include "storage/kvcs_protocol.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"

namespace mooncake {

class MasterService;

// The object lock is always acquired before this manager's mutex. A work item
// names the executor of this attempt; a committed DFS replica has no owner.
class KvcsManager final {
   public:
    explicit KvcsManager(uint64_t view);
    KvcsFence Fence(uint64_t id) const { return {view_, epoch_, id}; }
    bool Current(const KvcsFence& f) const { return f == Fence(f.id); }
    static uint64_t Now();
    static uint64_t Expiry(uint64_t ttl);

   private:
    friend class MasterService;
    struct Front {
        KvcsFence fence;
        bool sync;
        bool fenced;
        uint64_t expires;
    };
    struct Work {
        KvcsState state;
        KvcsTask task;
        UUID worker{};
        uint64_t durable = 0;
        uint64_t next = 0;
        uint64_t dispatched = 0;
        unsigned attempts = 0;
        bool may_have_written = false;
        uint64_t deleting_bytes = 0;
    };
    static constexpr size_t kQueueLimit = 4096;
    static constexpr uint64_t kBytesLimit = 512ULL << 20;
    bool Room(uint64_t size) const;
    void Replace(const std::string& key, Work work);
    void SetCleanup(const std::string& key, const KvcsState& state,
                    uint64_t sequence);
    void Drop(const std::string& key);
    void Queue(Work& work);
    void PruneQueues();
    void Poll(const UUID& client, const KvcsExchange& req, KvcsReply& reply);
    uint64_t Next() { return ++counter_; }
    mutable std::mutex mutex_;
    const uint64_t view_;
    const uint64_t epoch_ = 1;
    std::atomic<uint64_t> counter_{0};
    struct PollState {
        uint64_t serial = 0, last = 0;
    };
    std::unordered_map<UUID, PollState, boost::hash<UUID>> serials_;
    std::unordered_map<std::string, Front> front_;
    std::unordered_map<std::string, Work> work_;
    using QueueItem = std::pair<std::string, uint64_t>;
    std::unordered_map<UUID, std::deque<QueueItem>, boost::hash<UUID>> queues_;
    std::deque<QueueItem> deletes_;
    uint64_t bytes_ = 0, deleting_ = 0;
    size_t pending_deletes_ = 0;
    uint64_t skipped_ = 0, published_ = 0;
    uint64_t last_report_ = 0;
};

}  // namespace mooncake
