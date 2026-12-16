#include "master_service.h"

#include <algorithm>
#include "storage/kvcs_manager.h"

namespace mooncake {
namespace {
constexpr uint64_t kTaskTtlMs = 30000;
OpLogEntry Image(const std::string& key, std::string payload = {}) {
    OpLogEntry e;
    e.op_type = payload.empty() ? OpType::REMOVE : OpType::PUT_END;
    e.object_key = key;
    e.payload = std::move(payload);
    return e;
}
KvcsState Cleanup(uint64_t id, uint64_t bytes, bool uncertain = false) {
    return {.action = KvcsAction::Delete,
            .operation = id,
            .size = bytes,
            .uncertain = uncertain};
}
bool TimedOut(ErrorCode result) {
    return result == ErrorCode::DFS_NETWORK_TIMEOUT ||
           result == ErrorCode::RPC_TIMEOUT;
}
}  // namespace

MasterService::KvcsSequence MasterService::PersistKvcs(
    const std::string& key, const KvcsState& state,
    std::optional<OpLogEntry> image, DurableFinalizeCallback callback) {
    if (!enable_oplog_) return 0;
    std::vector<OpLogEntry> batch;
    if (image) batch.push_back(std::move(*image));
    auto data = struct_pack::serialize(state);
    OpLogEntry entry;
    entry.object_key = key;
    entry.op_type = OpType::KVCS_STATE;
    entry.payload.assign(data.begin(), data.end());
    batch.push_back(std::move(entry));
    return AppendOpLogBatchWithDurableFinalize(std::move(batch),
                                               std::move(callback));
}
tl::expected<void, ErrorCode> MasterService::WaitKvcs(uint64_t sequence) {
    if (!sequence) return {};
    auto status = ordered_oplog_writer_->AwaitDurable(sequence).get();
    if (status != ErrorCode::OK) return tl::unexpected(status);
    return {};
}

MasterService::KvcsSequence MasterService::BeginKvcs(
    const std::string& key, const ReplicateConfig& config,
    std::vector<Replica::Descriptor>& descriptors) {
    if (descriptors.empty()) return tl::unexpected(ErrorCode::INVALID_PARAMS);
    auto& k = *kvcs_;
    std::lock_guard lock(k.mutex_);
    KvcsManager::Front front{k.Fence(descriptors.front().id),
                             config.dfs_replica_num != 0,
                             config.dfs_soft_pin_ttl_ms.has_value(),
                             KvcsManager::Expiry(kTaskTtlMs)};
    uint64_t seq = 0;
    if (front.sync) {
        auto dfs = std::ranges::find_if(
            descriptors, [](auto& r) { return r.is_dfs_replica(); });
        if (dfs == descriptors.end())
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        KvcsState write{KvcsAction::Write,
                        k.Next(),
                        dfs->id,
                        dfs->get_dfs_descriptor().object_size,
                        front.expires,
                        0,
                        true};
        auto saved = PersistKvcs(key, write);
        if (!saved) return tl::unexpected(saved.error());
        seq = *saved;
        k.Drop(key);
    }
    k.front_[key] = front;
    descriptors.front().kvcs_fence = front.fence;
    return seq;
}

MasterService::KvcsSequence MasterService::CommitKvcs(
    const std::string& key, ObjectMetadata& metadata) {
    auto& k = *kvcs_;
    std::unique_lock lock(k.mutex_);
    auto it = k.front_.find(key);
    if (it == k.front_.end()) return tl::unexpected(ErrorCode::INVALID_WRITE);
    auto front = it->second;
    if (front.expires <= KvcsManager::Now() ||
        (front.sync && !k.Current(front.fence)))
        return tl::unexpected(ErrorCode::INVALID_WRITE);
    auto* dfs = metadata.GetFirstReplica([](const Replica& r) {
        return r.is_dfs_replica() && r.is_completed();
    });
    KvcsState state;
    if (!dfs) {
        if (auto old = k.work_.find(key); old != k.work_.end())
            state = old->second.state;
    }
    auto saved = PersistKvcs(key, state,
                             Image(key, SerializeMetadataForOpLog(metadata)));
    if (!saved) return saved;
    k.front_.erase(it);
    if (dfs) k.Drop(key);
    return saved;
}

tl::expected<void, ErrorCode> MasterService::RevokeKvcs(const UUID& client,
                                                        const KvcsFinalize& f) {
    uint64_t seq = 0;
    {
        std::shared_lock shared(master_state_mutex_);
        MetadataAccessorRW a(
            this, MakeObjectIdentityForRequest(f.key, TenantId::Default()));
        if (!a.IsPublished() || a.Get().client_id != client ||
            !a.InProcessing())
            return tl::unexpected(ErrorCode::INVALID_WRITE);
        auto& meta = a.Get();
        auto& k = *kvcs_;
        std::unique_lock lock(k.mutex_);
        auto it = k.front_.find(f.key);
        if (it == k.front_.end() || it->second.fence != f.fence ||
            !meta.GetReplicaByID(f.fence.id))
            return tl::unexpected(ErrorCode::INVALID_WRITE);
        if (it->second.sync) {
            auto state =
                f.may_have_written
                    ? Cleanup(k.Next(), meta.TotalLength(), TimedOut(f.result))
                    : KvcsState{};
            auto saved = PersistKvcs(f.key, state);
            if (!saved) return tl::unexpected(saved.error());
            seq = *saved;
            k.SetCleanup(f.key, state, seq);
        }
        k.front_.erase(it);
        lock.unlock();
        EraseReplicasWithCacheTotalAccounting(meta, &Replica::fn_is_processing);
        a.EraseFromProcessing();
        if (!meta.CountReplicas()) a.Erase();
    }
    return WaitKvcs(seq);
}

void MasterService::RestoreKvcs(const std::string& key, const KvcsState& state,
                                ObjectMetadata*) {
    auto& k = *kvcs_;
    if (state.action == KvcsAction::None) return;
    KvcsManager::Work job;
    job.state = state;
    job.task.key = key;
    job.task.action = state.action;
    std::lock_guard lock(k.mutex_);
    if (state.action == KvcsAction::Write) {
        // An incomplete foreground write needs cleanup once the writer is live.
        job.task.action = KvcsAction::Recover;
        job.may_have_written = true;
        job.state.deadline_ms = 1;
        job.next = UINT64_MAX;
    }
    k.Replace(key, std::move(job));
}

// Called under the object lock. A queued delete cannot be dispatched until
// the exact post-image that stopped advertising K has reached the HA backend.
MasterService::KvcsSequence MasterService::RemoveKvcs(
    const std::string& key, ObjectMetadata& m, std::optional<ReplicaID> id,
    bool physical) {
    auto& k = *kvcs_;
    std::unique_lock lock(k.mutex_);
    auto* dfs = m.GetFirstReplica([](const Replica& r) {
        return r.is_dfs_replica() && r.is_completed();
    });
    if (id && (!dfs || dfs->id() != *id || dfs->get_refcnt()))
        return tl::unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    auto it = k.work_.find(key);
    bool writing =
        it != k.work_.end() && it->second.state.action == KvcsAction::Write;
    KvcsState state;
    const bool in_flight = writing && it->second.dispatched;
    if (physical &&
        (dfs || in_flight || (writing && it->second.may_have_written)))
        state = Cleanup(k.Next(), m.TotalLength(), in_flight);
    else if (it != k.work_.end() &&
             it->second.state.action == KvcsAction::Delete)
        state = it->second.state;
    std::vector<ReplicaID> ids;
    std::vector<Replica::Descriptor> remaining;
    for (const auto& r : m.GetAllReplicas()) {
        if (!r.is_completed()) continue;
        if (!id || r.id() == *id)
            ids.push_back(r.id());
        else
            remaining.push_back(r.get_descriptor());
    }
    auto saved = PersistKvcs(
        key, state,
        Image(key, remaining.empty()
                       ? std::string{}
                       : SerializeMetadataForOpLogFromReplicaDescriptors(
                             m, remaining)),
        [this, ids](const OpLogEntry& e) {
            if (e.op_type != OpType::KVCS_STATE)
                FinalizeRemovedReplicasAfterDurable(e, ids);
        });
    if (!saved) return saved;
    k.SetCleanup(key, state, *saved);
    lock.unlock();
    if (enable_oplog_) {
        for (auto rid : ids) m.GetReplicaByID(rid)->mark_removed();
    } else if (id) {
        EraseReplicasWithCacheTotalAccounting(
            m, [&](const Replica& r) { return r.id() == *id; });
    }
    return saved;
}

void MasterService::CompleteKvcs(const UUID& client,
                                 const KvcsCompletion& result, bool expired) {
    auto& k = *kvcs_;
    const auto& key = result.key;
    std::shared_lock shared(master_state_mutex_);
    MetadataAccessorRW a(
        this, MakeObjectIdentityForRequest(key, TenantId::Default()));
    std::unique_lock lock(k.mutex_);
    auto it = k.work_.find(key);
    if (it == k.work_.end()) return;
    auto& w = it->second;
    if (w.task.fence != result.fence || w.worker != client ||
        w.task.source != result.source || w.task.target != result.target ||
        (!expired && !w.dispatched))
        return;
    const bool current = k.Current(w.task.fence);
    const bool success = current && !expired && result.status == ErrorCode::OK;
    w.may_have_written |= result.may_have_written;
    if (w.state.action == KvcsAction::Delete) {
        if (w.state.uncertain) {
            // This is the matching completion of the cancelled write, not a
            // DELETE.
            if (expired || (result.may_have_written && TimedOut(result.status)))
                return;
            auto state = w.may_have_written ? Cleanup(k.Next(), w.state.size)
                                            : KvcsState{};
            if (auto saved = PersistKvcs(key, state))
                k.SetCleanup(key, state, *saved);
            return;
        }
        if (success ||
            (current && result.status == ErrorCode::OBJECT_NOT_FOUND)) {
            if (PersistKvcs(key, {})) {
                k.Drop(key);
                return;
            }
        }
        w.next = KvcsManager::Expiry(1000);
        k.Queue(w);
        return;
    }
    const bool uncertain =
        expired ? w.dispatched != 0
                : result.may_have_written && TimedOut(result.status);
    auto state = w.may_have_written || uncertain
                     ? Cleanup(k.Next(), w.state.size, uncertain)
                     : KvcsState{};
    auto saved = PersistKvcs(key, state);
    if (!saved) return;
    ++k.skipped_;
    k.SetCleanup(key, state, *saved);
}

tl::expected<KvcsReply, ErrorCode> MasterService::ExchangeKvcsTasks(
    const UUID& client, const KvcsExchange& request) {
    if (!kvcs_) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto& k = *kvcs_;
    KvcsReply reply;
    uint64_t last_sequence = 0;
    for (const auto& f : request.finalize) {
        auto status = f.result == ErrorCode::OK
                          ? CommitPutEnd(client, ObjectMeta{f.key, f.checksum},
                                         TenantId::Default(), ReplicaType::ALL,
                                         &f.fence, last_sequence)
                          : RevokeKvcs(client, f);
        reply.results.push_back(status ? f.result : status.error());
    }
    if (auto durable = WaitKvcs(last_sequence); !durable)
        return tl::unexpected(durable.error());
    if (!request.credit && !request.finalize.empty()) return reply;
    if (request.serial) {
        std::lock_guard lock(k.mutex_);
        auto& poll = k.serials_[client];
        poll.last = KvcsManager::Now();
        auto& last = poll.serial;
        if (request.serial <= last) {
            reply.view = k.view_;
            reply.epoch = k.epoch_;
            return reply;
        }
        last = request.serial;
    }
    for (const auto& result : request.completed) {
        CompleteKvcs(client, result);
    }
    for (const auto& hit : request.reads) {
        if (!k.Current(hit.fence)) continue;
        if (hit.status == ErrorCode::OBJECT_NOT_FOUND) {
            auto evicted =
                EvictDiskReplicaIfCurrent(client, hit.key, TenantId::Default(),
                                          ReplicaType::DFS, hit.fence.id);
            if (!evicted)
                VLOG(1) << "KVCS miss reconciliation skipped for " << hit.key;
        }
    }
    k.Poll(client, request, reply);
    uint64_t seq = 0;
    {
        std::lock_guard lock(k.mutex_);
        for (auto& task : reply.tasks) {
            auto it = k.work_.find(task.key);
            if (it != k.work_.end()) seq = std::max(seq, it->second.durable);
        }
    }
    if (auto waited = WaitKvcs(seq); !waited)
        return tl::unexpected(waited.error());
    {
        std::lock_guard lock(k.mutex_);
        std::erase_if(reply.tasks, [&](const KvcsTask& task) {
            auto it = k.work_.find(task.key);
            return it == k.work_.end() || !k.Current(task.fence) ||
                   it->second.task.fence != task.fence;
        });
    }
    return reply;
}

void MasterService::RefreshKvcsDfsUsage() {
    if (!kvcs_) return;
    auto& k = *kvcs_;
    std::vector<std::pair<UUID, KvcsCompletion>> expired;
    std::vector<std::pair<std::string, KvcsFence>> abandoned;
    {
        std::lock_guard lock(k.mutex_);
        auto now = KvcsManager::Now();
        std::erase_if(k.serials_, [now](const auto& e) {
            return e.second.last + 60000 < now;
        });
        for (const auto& [key, f] : k.front_)
            if (f.expires <= now) abandoned.emplace_back(key, f.fence);
        k.PruneQueues();
        uint64_t oldest = now;
        for (auto& [key, w] : k.work_) {
            if (w.state.deadline_ms >= kTaskTtlMs)
                oldest = std::min(oldest, w.state.deadline_ms - kTaskTtlMs);
            if (w.state.action == KvcsAction::Delete) {
                if (!w.state.uncertain && w.dispatched &&
                    w.dispatched + kTaskTtlMs <= now)
                    k.Queue(w);
                continue;
            }
            if (now >= w.state.deadline_ms ||
                (w.task.action != KvcsAction::Recover &&
                 !k.Current(w.task.fence)))
                expired.emplace_back(
                    w.worker,
                    KvcsCompletion{key, w.task.fence, ErrorCode::RPC_TIMEOUT,
                                   w.task.source, w.task.target});
        }
        if (now >= k.last_report_ + 30000) {
            k.last_report_ = now;
            LOG(INFO) << "action=kvcs_tiering, pending_bytes=" << k.bytes_
                      << ", oldest_ms=" << now - oldest
                      << ", pending_deletes=" << k.pending_deletes_
                      << ", deleting_bytes=" << k.deleting_
                      << ", skipped=" << k.skipped_
                      << ", published=" << k.published_;
        }
    }
    for (auto& [key, fence] : abandoned) {
        std::shared_lock shared(master_state_mutex_);
        MetadataAccessorRW a(
            this, MakeObjectIdentityForRequest(key, TenantId::Default()));
        std::unique_lock lock(k.mutex_);
        auto it = k.front_.find(key);
        if (it == k.front_.end() || it->second.fence != fence) continue;
        if (it->second.sync) {
            auto state = Cleanup(
                k.Next(), a.IsPublished() ? a.Get().TotalLength() : 0, true);
            auto saved = PersistKvcs(key, state);
            if (!saved) continue;
            k.SetCleanup(key, state, *saved);
        }
        k.front_.erase(it);
    }
    for (auto& [client, r] : expired) CompleteKvcs(client, r, true);
    if (!dfs_kvcs_capacity_provider_) return;

    auto capacity = dfs_kvcs_capacity_provider_->GetCapacity();
    if (capacity) {
        {
            std::lock_guard lock(dfs_kvcs_usage_mutex_);
            dfs_kvcs_usage_ = *capacity;
        }
        RunKvcsDfsEviction(*capacity);
    } else {
        // Do not let a stale success drive a later watermark decision.
        std::lock_guard lock(dfs_kvcs_usage_mutex_);
        dfs_kvcs_usage_ = {};
        VLOG(1) << "KVCS DFS capacity is unknown: "
                << toString(capacity.error());
    }
}

}  // namespace mooncake
