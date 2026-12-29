#include "storage/kvcs_worker.h"

#include <array>
#include <cstring>
#include "client_service.h"
#include "device/accelerator_registry.h"
#include "environ.h"
#include "environment_variables.h"
#include "kvcs_limits.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/kvcs/kvcs_driver.h"
#include "storage/distributed/kvcs/kvcs_capi_driver.h"
#include "storage/distributed/kvcs/kvcs_efc_target.h"

namespace mooncake {
namespace {
int64_t Tick() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}
template <typename Results>
ErrorCode KvcsStatus(const Results& results) {
    if (results.size() != 1) return ErrorCode::INTERNAL_ERROR;
    return results[0] ? ErrorCode::OK : results[0].error();
}
ErrorCode Probe(const KvcsTask& task) {
    auto index = LoadKvcsMountpointIndex();
    if (!index) return index.error();
    auto driver = CreateKvcsLowLevelDriver(*index, true);
    if (!driver) return driver.error();
    if (auto ready = (*driver)->Init(); !ready) return ready.error();
    // Separate physical namespace, so cleanup can never touch a user mc1 key.
    auto key = "mc-probe:" + task.key;
    uint64_t data = task.fence.id;
    KvcsIoRequest request{key, {{&data, sizeof(data)}}, sizeof(data)};
    auto status = KvcsStatus((*driver)->BatchPut({&request, 1}));
    if (status == ErrorCode::NO_AVAILABLE_HANDLE ||
        status == ErrorCode::DFS_QUOTA_EXCEEDED) {
        auto read = KvcsStatus((*driver)->BatchGet({&request, 1}));
        auto cleanup = KvcsStatus((*driver)->BatchDelete({&key, 1}));
        if (read != ErrorCode::OK && read != ErrorCode::OBJECT_NOT_FOUND)
            return read;
        if (cleanup != ErrorCode::OK && cleanup != ErrorCode::OBJECT_NOT_FOUND)
            return cleanup;
        return ErrorCode::OK;
    }
    if (status != ErrorCode::OK) return status;
    data = 0;
    status = KvcsStatus((*driver)->BatchGet({&request, 1}));
    auto cleanup = KvcsStatus((*driver)->BatchDelete({&key, 1}));
    if (status != ErrorCode::OK) return status;
    return data == task.fence.id ? cleanup : ErrorCode::CHECKSUM_MISMATCH;
}
}  // namespace
KvcsWorker::KvcsWorker(Client& owner)
    : owner_(owner),
      sync_(Environ::ReadOr(KvcsEnvironmentVariables::MOONCAKE_KVCS_SYNC_WRITE,
                            false)),
      parallel_get_(Environ::ReadOr(
          KvcsEnvironmentVariables::MOONCAKE_KVCS_PARALLEL_GET, true)),
      pipeline_h2d_(Environ::ReadOr(
          KvcsEnvironmentVariables::MOONCAKE_KVCS_PIPELINE_H2D, true)),
      max_keys_per_batch_(Environ::ReadOr(
          KvcsEnvironmentVariables::MOONCAKE_KVCS_MAX_KEYS_PER_BATCH,
          kKvcsDefaultMaxKeysPerBatch)),
      get_timeout_(Environ::ReadOr(
          KvcsEnvironmentVariables::MOONCAKE_KVCS_GET_TIMEOUT_MS, uint32_t{0})),
      thread_() {
    KvcsExchange initial;
    initial.node = owner_.host_id_;
    if (auto state = owner_.master_client_.ExchangeKvcsTasks(initial)) {
        enabled_ = state->mode != KvcsMode::Off;
        expires_ = Tick() + 2000;
        isolated_ = state->isolated;
    }
    thread_ = std::thread(&KvcsWorker::Run, this, KvcsPendingBytesLimit());
}
KvcsWorker::~KvcsWorker() {
    stop_ = true;
    thread_.join();
}
bool KvcsWorker::Allowed() const {
    return !isolated_ && (!enabled_ || Tick() < expires_);
}
int64_t KvcsWorker::GetDeadlineNs(
    std::chrono::steady_clock::time_point start) const {
    using namespace std::chrono;
    if (!get_timeout_.count()) return 0;
    return duration_cast<nanoseconds>((start + get_timeout_).time_since_epoch())
        .count();
}
void KvcsWorker::Record(ErrorCode status) {
    if (status == ErrorCode::OBJECT_NOT_FOUND ||
        status == ErrorCode::DFS_QUOTA_EXCEEDED ||
        status == ErrorCode::INVALID_PARAMS ||
        status == ErrorCode::DFS_PARTIAL_WRITE ||
        status == ErrorCode::REPLICA_IS_NOT_READY)
        return;
    std::lock_guard lock(mutex_);
    ++pending_.calls;
    if (status == ErrorCode::RPC_TIMEOUT ||
        status == ErrorCode::DFS_NETWORK_TIMEOUT ||
        status == ErrorCode::DFS_SERVICE_UNAVAILABLE ||
        status == ErrorCode::DFS_STALE_HANDLE || status == ErrorCode::RPC_FAIL)
        ++pending_.failures;
}
void KvcsWorker::Read(const std::string& key, const Replica::Descriptor& desc,
                      ErrorCode status) {
    if (!desc.is_dfs_replica()) return;
    Record(status);
    if (!desc.kvcs_fence ||
        (status != ErrorCode::OK && status != ErrorCode::OBJECT_NOT_FOUND))
        return;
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
bool KvcsWorker::Copy(const KvcsTask& task, void* staging, bool publish) {
    std::lock_guard lock(owner_.mounted_segments_mutex_);
    for (auto& [id, segment] : owner_.mounted_segments_) {
        if (task.address < segment.base || task.size > segment.size ||
            task.address - segment.base > segment.size - task.size)
            continue;
        auto* address = reinterpret_cast<void*>(task.address);
        auto accelerators =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        device::PointerInfo info{};
        if (auto* device = accelerators.FindDeviceForPointer(address, &info)) {
            device->SetContext(info.device_id);
            return publish ? device->Copy(address, staging, task.size,
                                          device::CopyDirection::kHostToDevice)
                           : device->Copy(staging, address, task.size,
                                          device::CopyDirection::kDeviceToHost);
        }
        if (publish)
            std::memcpy(address, staging, task.size);
        else
            std::memcpy(staging, address, task.size);
        return true;
    }
    return false;
}
void KvcsWorker::Execute(const std::vector<KvcsTask>& tasks,
                         std::vector<KvcsCompletion>& out) {
    auto& backend = *owner_.dfs_storage_backend_;
    std::vector<std::vector<char>> buffers(tasks.size());
    std::vector<DfsReadRequest> reads;
    std::vector<DfsWriteRequest> writes;
    std::vector<std::string> deletes;
    std::vector<size_t> read_ids, write_ids, delete_ids, ready;
    auto descriptor = [](const KvcsTask& task) {
        DistributedFSDescriptor desc;
        desc.object_size = desc.aligned_size = task.size;
        desc.shard_idx = -1;
        return desc;
    };
    auto apply = [&](const auto& ids, const auto& results) {
        for (size_t j = 0; j < ids.size(); ++j)
            out[ids[j]].status = results.size() != ids.size()
                                     ? ErrorCode::INTERNAL_ERROR
                                 : results[j] ? ErrorCode::OK
                                              : results[j].error();
    };
    for (size_t i = 0; i < tasks.size(); ++i) {
        auto& task = tasks[i];
        if (task.action == KvcsAction::Probe) {
            out[i].status = Probe(task);
        } else if (!Allowed()) {
            out[i].status = ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        } else if (task.action == KvcsAction::Delete) {
            deletes.push_back(task.key);
            delete_ids.push_back(i);
        } else if (task.action == KvcsAction::Recover) {
            auto exists = backend.IsExist(task.key, task.size);
            out[i].status =
                exists ? (*exists ? ErrorCode::OK : ErrorCode::OBJECT_NOT_FOUND)
                       : exists.error();
        } else {
            buffers[i].resize(task.size);
            auto* staging = buffers[i].data();
            if (task.action == KvcsAction::Promote) {
                reads.push_back(
                    {task.key, descriptor(task), {{staging, task.size}}});
                read_ids.push_back(i);
            } else if (task.action == KvcsAction::Write) {
                out[i].status = Copy(task, staging, false)
                                    ? ErrorCode::OK
                                    : ErrorCode::INVALID_WRITE;
            }
        }
    }
    if (!deletes.empty())
        apply(delete_ids, backend.BatchDeleteObjects(deletes));
    if (!reads.empty()) apply(read_ids, backend.BatchRead(reads));
    // Recheck once per batch after staging, before either publishing to a
    // memory address or submitting the physical writes.
    KvcsExchange req;
    for (size_t i = 0; i < tasks.size(); ++i) {
        const auto& t = tasks[i];
        if (buffers[i].empty() || out[i].status != ErrorCode::OK) continue;
        if (t.checksum) {
            std::vector<Slice> slices{{buffers[i].data(), t.size}};
            auto checksum =
                owner_.ComputeObjectChecksumForSlices(t.key, slices, t.size);
            if (!checksum || *checksum != *t.checksum) {
                out[i].status =
                    checksum ? ErrorCode::CHECKSUM_MISMATCH : checksum.error();
                continue;
            }
        }
        req.prepare.push_back(out[i]);
        ready.push_back(i);
        out[i].status = ErrorCode::INVALID_WRITE;
    }
    if (ready.empty()) return;
    auto reply = owner_.master_client_.ExchangeKvcsTasks(req);
    if (!reply || reply->results.size() != ready.size()) return;
    for (size_t j = 0; j < ready.size(); ++j) {
        auto i = ready[j];
        if (reply->results[j] != ErrorCode::OK || !Allowed()) continue;
        const auto& task = tasks[i];
        auto* staging = buffers[i].data();
        if (task.action == KvcsAction::Write) {
            writes.push_back({task.key,
                              descriptor(task),
                              {{staging, task.size}},
                              &out[i].may_have_written});
            write_ids.push_back(i);
        } else if (Copy(task, staging, true)) {
            out[i].status = ErrorCode::OK;
        }
    }
    if (!writes.empty()) apply(write_ids, backend.BatchWrite(writes));
}

void KvcsWorker::Run(uint64_t credit) {
    KvcsExchange req;
    uint64_t serial = Tick();
    for (;;) {
        if (!req.serial) {
            std::lock_guard lock(mutex_);
            std::swap(req, pending_);
            req.node = owner_.host_id_;
            req.credit = credit;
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
            enabled_ = reply->mode != KvcsMode::Off;
            expires_ = Tick() + 2000;
            isolated_ = reply->isolated;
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
                for (size_t i = 0; i < completed.size(); ++i)
                    if (reply->tasks[i].action != KvcsAction::Probe)
                        Record(completed[i].status);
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
