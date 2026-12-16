#pragma once
#include <atomic>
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
    bool Sync() const { return sync_; }
    void RememberSession(const std::string& key, const KvcsFence& fence);
    std::vector<tl::expected<void, ErrorCode>> FinishSessions(
        const std::vector<std::string>& keys, bool revoke);
    void Read(const std::string& key, const Replica::Descriptor& descriptor,
              ErrorCode status);

   private:
    void Run();
    void Execute(const std::vector<KvcsTask>& tasks,
                 std::vector<KvcsCompletion>& results);
    bool Copy(const KvcsTask& task, void* staging, bool publish);
    Client& owner_;
    bool sync_;
    std::mutex mutex_;
    KvcsExchange pending_;
    std::unordered_map<std::string, KvcsFence> sessions_;
    std::atomic<bool> stop_{false};
    std::thread thread_;
};
}  // namespace mooncake
