#pragma once
#include <atomic>
#include <chrono>
#include <mutex>
#include <thread>
#include <unordered_map>
#include "storage/kvcs_protocol.h"
#include "replica.h"

namespace mooncake {
class Client;

class KvcsWorker final {
   public:
    explicit KvcsWorker(Client& owner);
    ~KvcsWorker();
    bool Allowed() const;
    bool Sync() const { return sync_; }
    bool ParallelGet() const { return parallel_get_; }
    bool PipelineH2D(size_t keys) const {
        return pipeline_h2d_ && keys > max_keys_per_batch_;
    }
    int64_t GetDeadlineNs(std::chrono::steady_clock::time_point start) const;
    void Record(ErrorCode status);
    void RememberSession(const std::string& key, const KvcsFence& fence);
    std::vector<tl::expected<void, ErrorCode>> FinishSessions(
        const std::vector<std::string>& keys, bool revoke);
    void Read(const std::string& key, const Replica::Descriptor& descriptor,
              ErrorCode status);

   private:
    void Run(uint64_t credit);
    void Execute(const std::vector<KvcsTask>& tasks,
                 std::vector<KvcsCompletion>& results);
    bool Copy(const KvcsTask& task, void* staging, bool publish);
    Client& owner_;
    bool sync_;
    bool parallel_get_;
    bool pipeline_h2d_;
    size_t max_keys_per_batch_;
    std::chrono::milliseconds get_timeout_;
    std::mutex mutex_;
    KvcsExchange pending_;
    std::unordered_map<std::string, KvcsFence> sessions_;
    std::atomic<bool> stop_{false}, isolated_{true}, enabled_{true};
    std::atomic<int64_t> expires_{0};
    std::thread thread_;
};
}  // namespace mooncake
