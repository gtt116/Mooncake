#include "storage/kvcs_worker.h"

#include "client_service.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {
namespace {
int64_t Tick() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}
}  // namespace
KvcsWorker::KvcsWorker(Client& owner) : owner_(owner), thread_() {
    thread_ = std::thread(&KvcsWorker::Run, this);
}
KvcsWorker::~KvcsWorker() {
    stop_ = true;
    thread_.join();
}
void KvcsWorker::Read(const std::string& key, const Replica::Descriptor& desc,
                      ErrorCode status) {
    if (!desc.is_dfs_replica()) return;
    if (!desc.kvcs_fence || status != ErrorCode::OBJECT_NOT_FOUND) return;
    std::lock_guard lock(mutex_);
    if (pending_.reads.size() < 4096)
        pending_.reads.push_back({key, *desc.kvcs_fence, status});
}
void KvcsWorker::RememberSession(const std::string& key,
                                 const KvcsFence& fence) {
    std::lock_guard lock(mutex_);
    sessions_[key] = fence;
}
std::vector<tl::expected<void, ErrorCode>> KvcsWorker::FinishSessions(
    const std::vector<std::string>& keys, bool revoke) {
    KvcsExchange request;
    {
        std::lock_guard lock(mutex_);
        for (auto& key : keys) {
            auto it = sessions_.find(key);
            request.finalize.push_back(
                {key, it != sessions_.end() ? it->second : KvcsFence{},
                 std::nullopt,
                 revoke ? ErrorCode::INVALID_PARAMS : ErrorCode::OK});
        }
    }
    auto reply = owner_.master_client_.ExchangeKvcsTasks(request);
    std::vector<tl::expected<void, ErrorCode>> results(keys.size());
    std::lock_guard lock(mutex_);
    for (size_t i = 0; i < keys.size(); ++i) {
        auto code = !reply ? reply.error()
                    : reply->results.size() != keys.size()
                        ? ErrorCode::INTERNAL_ERROR
                        : reply->results[i];
        if (code != ErrorCode::OK &&
            !(revoke && code == ErrorCode::INVALID_PARAMS)) {
            results[i] = tl::unexpected(code);
            continue;
        }
        auto it = sessions_.find(keys[i]);
        if (it != sessions_.end() && it->second == request.finalize[i].fence)
            sessions_.erase(it);
    }
    return results;
}
void KvcsWorker::Execute(const std::vector<KvcsTask>& tasks,
                         std::vector<KvcsCompletion>& out) {
    auto& backend = *owner_.dfs_storage_backend_;
    std::vector<std::string> deletes;
    for (const auto& task : tasks) {
        if (task.action != KvcsAction::Delete) return;
        deletes.push_back(task.key);
    }
    auto results = backend.BatchDeleteObjects(deletes);
    if (results.size() != tasks.size()) return;
    for (size_t i = 0; i < tasks.size(); ++i)
        out[i].status = results[i] ? ErrorCode::OK : results[i].error();
}

void KvcsWorker::Run() {
    KvcsExchange req;
    uint64_t serial = Tick();
    for (;;) {
        if (!req.serial) {
            std::lock_guard lock(mutex_);
            std::swap(req, pending_);
            req.node = owner_.host_id_;
            req.credit = 512ULL << 20;
            req.serial = ++serial;
        }
        // Report the last batch on close without accepting more work.
        const bool draining = stop_;
        if (draining) {
            if (req.completed.empty()) break;
            req.credit = 0;
            req.reads.clear();
        }
        auto reply = owner_.master_client_.ExchangeKvcsTasks(req);
        if (draining) {
            if (!reply)
                LOG(WARNING) << "Failed to report " << req.completed.size()
                             << " KVCS completions on close, error="
                             << toString(reply.error());
            break;
        }
        if (reply) {
            req = {};
            std::vector<KvcsCompletion> completed;
            for (auto& t : reply->tasks)
                completed.push_back({t.key, t.fence, ErrorCode::INTERNAL_ERROR,
                                     t.source, t.target});
            if (!completed.empty()) {
                try {
                    Execute(reply->tasks, completed);
                } catch (const std::exception& e) {
                    LOG(ERROR) << "KVCS worker failed, error=" << e.what();
                    for (auto& result : completed)
                        result.status = ErrorCode::INTERNAL_ERROR;
                }
                std::lock_guard lock(mutex_);
                pending_.completed = std::move(completed);
            }
            if (!reply->tasks.empty()) continue;
        }
        std::this_thread::sleep_for(
            std::chrono::milliseconds(reply ? 50 : 200));
    }
}
}  // namespace mooncake
