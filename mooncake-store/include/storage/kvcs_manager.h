#pragma once

#include <atomic>
#include <boost/functional/hash.hpp>
#include <deque>
#include <list>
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
    explicit KvcsManager(uint64_t view, bool recovering);
    bool Isolated() const { return isolated_.load(); }
    void SetMode(KvcsMode mode);
    KvcsFence Fence(uint64_t id) const { return {view_, epoch_.load(), id}; }
    bool Current(const KvcsFence& f) const { return f == Fence(f.id); }
    void ConfigureCapacity(std::unique_ptr<KvcsCapacityProvider> provider,
                           bool enabled, double high, double low);
    DfsUsageSnapshot Usage() const;
    std::vector<std::pair<std::string, uint64_t>> Refresh();
    void Track(const std::string& key, uint64_t id, uint64_t size,
               uint64_t until);
    bool Hit(const std::string& key, uint64_t id);
    bool CanEvict(const std::string& key, uint64_t id, bool fallback) const;
    static uint64_t Now();
    static uint64_t Expiry(uint64_t ttl);

   private:
    friend class MasterService;
    struct Front {
        KvcsFence fence;
        uint64_t ttl;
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
        bool copying = false;
        bool may_have_written = false;
        uint64_t deleting_bytes = 0;
    };
    struct Entry {
        uint64_t id, size, pin_until;
        std::list<std::string>::iterator position;
        std::vector<uint64_t> hits;
    };
    struct Node {
        uint64_t last = 0, start = 0, until = 0;
        uint64_t calls = 0, failures = 0;
    };
    bool Room(uint64_t size) const;
    void Replace(const std::string& key, Work work);
    void SetCleanup(const std::string& key, const KvcsState& state,
                    uint64_t sequence);
    void Drop(const std::string& key);
    void Queue(Work& work);
    void PruneQueues();
    void Poll(const UUID& client, const KvcsExchange& req, KvcsReply& reply);
    void Transition(bool open, uint64_t now);
    void ProbeResult(const UUID& client, const KvcsCompletion& result);
    uint64_t Next() { return ++counter_; }
    mutable std::mutex mutex_;
    const uint64_t view_;
    const uint64_t max_pending_tasks_;
    const uint64_t max_pending_bytes_;
    const uint64_t max_tasks_per_batch_;
    std::atomic<uint64_t> epoch_{1};
    std::atomic<bool> isolated_{false};
    std::atomic<uint64_t> counter_{0};
    KvcsMode mode_ = KvcsMode::Off;
    uint64_t probe_at_ = 0;
    KvcsFence probe_{};
    UUID probe_client_{};
    std::string probe_node_;
    unsigned passes_ = 0;
    std::unordered_map<std::string, Node> nodes_;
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
    uint64_t skipped_ = 0, published_ = 0, promoted_ = 0,
             failed_promotions_ = 0;
    uint64_t last_report_ = 0;
    std::list<std::string> lru_;
    std::unordered_map<std::string, Entry> entries_;
    uint64_t threshold_ = 2, window_ms_ = 60000;
    std::unique_ptr<KvcsCapacityProvider> provider_;
    bool eviction_ = false;
    double high_ = 0.9, low_ = 0.7;
    DfsUsageSnapshot usage_;
};

}  // namespace mooncake
