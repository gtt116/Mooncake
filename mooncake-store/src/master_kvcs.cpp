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

tl::expected<void, ErrorCode> MasterService::SetKvcsCircuitBreaker(
    KvcsMode mode) {
    if (!kvcs_) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    kvcs_->SetMode(mode);
    return {};
}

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

bool MasterService::BindKvcsMemory(const Replica& memory, KvcsTask& task,
                                   UUID& client) {
    if (!memory.is_memory_replica() || memory.has_invalid_mem_handle() ||
        IsAwaitingRemount(memory))
        return false;
    auto names = memory.get_segment_names();
    if (names.empty() || !names.front()) return false;
    auto access = segment_manager_.getSegmentAccess();
    if (access.GetClientIdBySegmentName(*names.front(), client) !=
        ErrorCode::OK)
        return false;
    const auto buffer =
        memory.get_descriptor().get_memory_descriptor().buffer_descriptor;
    task.address = buffer.buffer_address_;
    return task.address && buffer.size_ >= task.size;
}

MasterService::KvcsSequence MasterService::BeginKvcs(
    const std::string& key, const ReplicateConfig& config,
    std::vector<Replica::Descriptor>& descriptors) {
    if (descriptors.empty()) return tl::unexpected(ErrorCode::INVALID_PARAMS);
    auto& k = *kvcs_;
    std::lock_guard lock(k.mutex_);
    KvcsManager::Front front{
        k.Fence(descriptors.front().id), config.dfs_soft_pin_ttl_ms.value_or(0),
        config.dfs_replica_num != 0, config.dfs_soft_pin_ttl_ms.has_value(),
        KvcsManager::Expiry(kTaskTtlMs)};
    uint64_t seq = 0;
    if (front.sync) {
        if (k.Isolated())
            return tl::unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        auto dfs = std::ranges::find_if(
            descriptors, [](auto& r) { return r.is_dfs_replica(); });
        if (dfs == descriptors.end())
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        KvcsState write{KvcsAction::Write,
                        k.Next(),
                        dfs->id,
                        dfs->get_dfs_descriptor().object_size,
                        front.expires,
                        front.ttl,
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
        (front.sync && (!k.Current(front.fence) || k.Isolated())))
        return tl::unexpected(ErrorCode::INVALID_WRITE);
    auto* dfs = metadata.GetFirstReplica([](const Replica& r) {
        return r.is_dfs_replica() && r.is_completed();
    });
    auto size = metadata.TotalLength();
    KvcsManager::Work work;
    Replica* source = nullptr;
    if (dfs) {
        auto entry = k.entries_.find(key);
        work.state.pin_ms = entry != k.entries_.end()
                                ? entry->second.pin_until
                                : KvcsManager::Expiry(front.ttl);
    } else if (k.Room(size) && k.Current(front.fence)) {
        work.task.key = key;
        work.task.size = size;
        work.task.action = KvcsAction::Write;
        work.task.checksum = metadata.GetPart(0).checksum();
        source = metadata.GetFirstReplica([&](const Replica& r) {
            return r.is_completed() &&
                   BindKvcsMemory(r, work.task, work.worker);
        });
        if (source) {
            work.state = {KvcsAction::Write,
                          k.Next(),
                          source->id(),
                          size,
                          KvcsManager::Expiry(kTaskTtlMs),
                          front.ttl};
            work.task.source = source->id();
            work.task.target = work.state.operation;
        }
    }
    if (!source && !dfs) {
        if (auto old = k.work_.find(key); old != k.work_.end())
            work.state = old->second.state;
        ++k.skipped_;
        VLOG(1) << "KVCS offload skipped for " << key;
    }
    auto saved = PersistKvcs(key, work.state,
                             Image(key, SerializeMetadataForOpLog(metadata)));
    if (!saved) return saved;
    k.front_.erase(it);
    if (source) {
        source->inc_refcnt();
        work.durable = *saved;
        k.Replace(key, std::move(work));
    } else if (dfs) {
        k.Drop(key);
        lock.unlock();
        k.Track(key, dfs->id(), size, work.state.pin_ms);
    }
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
                                ObjectMetadata* m) {
    auto& k = *kvcs_;
    if (m) {
        if (auto* dfs = m->GetFirstReplica(&Replica::fn_is_dfs_replica)) {
            k.Track(key, dfs->id(), m->TotalLength(), state.pin_ms);
            return;
        }
    }
    if (state.action == KvcsAction::None) return;
    KvcsManager::Work job;
    job.state = state;
    job.task.key = key;
    job.task.action = state.action;
    std::lock_guard lock(k.mutex_);
    if (state.action == KvcsAction::Write) {
        auto* source = m ? m->GetReplicaByID(state.source) : nullptr;
        job.task.source = state.source;
        job.task.target = state.operation;
        job.task.size = state.size;
        job.task.action = KvcsAction::Recover;
        // The previous leader may have lost the completion after SDK success.
        job.may_have_written = true;
        if (state.sync || !source) {
            // No durable publish and no surviving source. The maintenance
            // loop turns the intent into DELETE once the log writer is live.
            job.state.deadline_ms = 1;
            job.next = UINT64_MAX;
        } else {
            source->inc_refcnt();
            job.task.checksum = m->GetPart(0).checksum();
        }
    }
    k.Replace(key, std::move(job));
}

void MasterService::PromoteKvcs(const KvcsCompletion& hit) {
    auto& k = *kvcs_;
    if (!k.Current(hit.fence) || !k.Hit(hit.key, hit.fence.id) ||
        segment_manager_.GetMemoryUsage().used_ratio() >=
            eviction_high_watermark_ratio_)
        return;
    std::shared_lock shared(master_state_mutex_);
    MetadataAccessorRW a(
        this, MakeObjectIdentityForRequest(hit.key, TenantId::Default()));
    if (!a.Exists() || a.InProcessing() || a.HasReplicationTask()) return;
    auto& m = a.Get();
    auto* dfs = m.GetReplicaByID(hit.fence.id);
    if (!dfs || !dfs->is_dfs_replica() || !dfs->is_completed() ||
        m.HasReplica(&Replica::fn_is_memory_replica) || !m.group_id.empty())
        return;
    const auto size = m.TotalLength();
    if (!a.Grow(size)) return;
    auto memory = AllocateReplicas(hit.key, size, ReplicateConfig{}, "");
    if (!memory || memory->size() != 1) return;
    KvcsManager::Work w;
    w.task.key = hit.key;
    w.task.action = KvcsAction::Promote;
    w.task.size = size;
    w.task.source = dfs->id();
    w.task.target = memory->front().id();
    w.task.checksum = m.GetPart(0).checksum();
    if (!BindKvcsMemory(memory->front(), w.task, w.worker)) return;
    std::lock_guard lock(k.mutex_);
    if (!k.Current(hit.fence) || !k.Room(size) || k.work_.contains(hit.key))
        return;
    w.state = {KvcsAction::Promote, k.Next(), dfs->id(), size,
               KvcsManager::Expiry(kTaskTtlMs)};
    dfs->inc_refcnt();
    m.AddReplicas(std::move(*memory));
    k.Replace(hit.key, std::move(w));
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
    if (id && (!dfs || dfs->id() != *id || dfs->get_refcnt() || k.Isolated()))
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
    if (dfs) {
        auto current = k.entries_.find(key);
        if (current != k.entries_.end()) {
            k.lru_.erase(current->second.position);
            k.entries_.erase(current);
        }
    }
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
    auto* m = a.IsPublished() ? &a.Get() : nullptr;
    std::unique_lock lock(k.mutex_);
    auto it = k.work_.find(key);
    if (it == k.work_.end()) return;
    auto& w = it->second;
    if (w.task.fence != result.fence || w.worker != client ||
        w.task.source != result.source || w.task.target != result.target ||
        (!expired && !w.dispatched))
        return;
    const bool current = k.Current(w.task.fence) && !k.Isolated();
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
    auto* source = m ? m->GetReplicaByID(w.task.source) : nullptr;
    if (w.state.action == KvcsAction::Promote) {
        auto* target = m ? m->GetReplicaByID(w.task.target) : nullptr;
        // After granting copy permission the buffer belongs to the worker
        // until completion or unmount, even when publication has timed out.
        if (expired && w.copying && target && !target->has_invalid_mem_handle())
            return;
        if (source && source->get_refcnt()) source->dec_refcnt();
        if (target && target->is_processing()) {
            if (success && source && source->is_completed() &&
                !target->has_invalid_mem_handle()) {
                target->mark_complete();
                if (enable_oplog_ && !AppendOpLogVisibleBeforeDurable(
                                         OpType::PUT_END, m->tenant_id.value(),
                                         key, SerializeMetadataForOpLog(*m)))
                    target->mark_processing();
            }
            if (target->is_processing()) {
                ++k.failed_promotions_;
                EraseReplicasWithCacheTotalAccounting(
                    *m,
                    [&](const Replica& r) { return r.id() == w.task.target; });
            } else {
                ++k.promoted_;
                SyncCacheTotalAccounting(*m);
                PublishKvStored(key, *m, m->tenant_id);
            }
        }
        k.Drop(key);
        return;
    }
    if (success && m && source && source->is_completed() &&
        !source->has_invalid_mem_handle()) {
        DistributedFSDescriptor desc;
        desc.object_size = desc.aligned_size = w.state.size;
        desc.shard_idx = -1;
        std::vector<Replica> replicas;
        replicas.emplace_back(std::move(desc), ReplicaStatus::COMPLETE);
        auto id = replicas.front().id();
        auto until = KvcsManager::Expiry(w.state.pin_ms);
        std::vector<Replica::Descriptor> post;
        for (auto& r : m->GetAllReplicas())
            if (r.is_completed()) post.push_back(r.get_descriptor());
        post.push_back(replicas.front().get_descriptor());
        auto committed = PersistKvcs(
            key, {.pin_ms = until},
            Image(key,
                  SerializeMetadataForOpLogFromReplicaDescriptors(*m, post)),
            [this, source_id = source->id()](const OpLogEntry& durable) {
                if (durable.op_type != OpType::PUT_END) return;
                std::shared_lock shared(master_state_mutex_);
                MetadataAccessorRW a(
                    this, MakeObjectIdentityForRequest(durable.object_key,
                                                       TenantId::Default()));
                if (!a.IsPublished()) return;
                auto* original = a.Get().GetReplicaByID(source_id);
                if (original && original->get_refcnt()) original->dec_refcnt();
            });
        if (!committed) return;
        if (!*committed && source->get_refcnt()) source->dec_refcnt();
        ++k.published_;
        k.Drop(key);
        lock.unlock();
        m->AddReplicas(std::move(replicas));
        SyncCacheTotalAccounting(*m);
        k.Track(key, id, m->TotalLength(), until);
        PublishKvStored(key, *m, m->tenant_id);
        return;
    }
    if (current && !expired && w.task.action == KvcsAction::Recover && source &&
        KvcsManager::Now() < w.state.deadline_ms) {
        const bool missing = result.status == ErrorCode::OBJECT_NOT_FOUND;
        // A size mismatch / corrupt header (DFS_PARTIAL_WRITE) on Recover
        // indicates a truncated or conflicting object: keep
        // may_have_written=true and switch to Write so PutBatch triggers EFC
        // eviction on truncated chunks or confirms a foreign complete object
        // conflict without deleting it.
        const bool rewrite =
            missing || result.status == ErrorCode::DFS_PARTIAL_WRITE;
        if (missing) w.may_have_written = false;
        if (rewrite && BindKvcsMemory(*source, w.task, w.worker)) {
            w.task.action = KvcsAction::Write;
            w.attempts = 0;
        } else
            w.next = KvcsManager::Expiry(500);
        k.Queue(w);
        return;
    }
    if (current && !expired && w.task.action == KvcsAction::Write &&
        result.status == ErrorCode::INVALID_PARAMS &&
        !result.may_have_written) {
        // PutBatch confirmed via EEXIST + post-put recheck that a complete
        // object with a different size already owns this key (or rejected the
        // request before writing); do not schedule a DELETE cleanup.
        w.may_have_written = false;
    }
    if (current && !expired && w.attempts < 3 && source &&
        KvcsManager::Now() < w.state.deadline_ms && !TimedOut(result.status) &&
        result.status != ErrorCode::INVALID_PARAMS &&
        result.status != ErrorCode::CHECKSUM_MISMATCH) {
        w.next = KvcsManager::Expiry(200 * w.attempts);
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
    if (source && source->get_refcnt()) source->dec_refcnt();
    ++k.skipped_;
    k.SetCleanup(key, state, *saved);
}

tl::expected<KvcsReply, ErrorCode> MasterService::ExchangeKvcsTasks(
    const UUID& client, const KvcsExchange& request) {
    if (!kvcs_) return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto& k = *kvcs_;
    KvcsReply reply;
    if (!request.prepare.empty()) {
        std::shared_lock shared(master_state_mutex_);
        for (const auto& f : request.prepare) {
            MetadataAccessorRW a(
                this, MakeObjectIdentityForRequest(f.key, TenantId::Default()));
            std::lock_guard lock(k.mutex_);
            auto it = k.work_.find(f.key);
            bool valid =
                it != k.work_.end() && it->second.worker == client &&
                it->second.dispatched && it->second.task.fence == f.fence &&
                it->second.task.target == f.target &&
                it->second.task.source == f.source && k.Current(f.fence) &&
                !k.Isolated() &&
                it->second.state.deadline_ms > KvcsManager::Now() + 1000;
            if (valid) {
                const auto& task = it->second.task;
                auto* memory = a.Exists() ? a.Get().GetReplicaByID(
                                                task.action == KvcsAction::Write
                                                    ? task.source
                                                    : task.target)
                                          : nullptr;
                valid =
                    memory && memory->is_memory_replica() &&
                    !memory->has_invalid_mem_handle() &&
                    (task.action == KvcsAction::Write
                         ? memory->is_completed()
                         : memory->is_processing()) &&
                    memory->get_descriptor()
                            .get_memory_descriptor()
                            .buffer_descriptor.buffer_address_ == task.address;
            }
            if (valid && it->second.task.action == KvcsAction::Promote)
                it->second.copying = true;
            reply.results.push_back(valid ? ErrorCode::OK
                                          : ErrorCode::INVALID_WRITE);
        }
        return reply;
    }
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
            reply.mode = k.mode_;
            reply.view = k.view_;
            reply.epoch = k.epoch_;
            reply.isolated = k.Isolated();
            return reply;
        }
        last = request.serial;
    }
    for (const auto& result : request.completed) {
        if (!result.target && !result.source) k.ProbeResult(client, result);
        CompleteKvcs(client, result);
    }
    for (const auto& hit : request.reads) {
        if (!k.Current(hit.fence) || k.Isolated()) continue;
        if (hit.status == ErrorCode::OK)
            PromoteKvcs(hit);
        else if (hit.status == ErrorCode::OBJECT_NOT_FOUND) {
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
            if (task.action == KvcsAction::Probe) return task.fence != k.probe_;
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
    std::vector<std::pair<std::string, KvcsFence>> abandoned, unassigned;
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
            if (w.task.action == KvcsAction::Write && !w.dispatched &&
                now < w.state.deadline_ms && k.Current(w.task.fence) &&
                !k.Isolated()) {
                auto poll = k.serials_.find(w.worker);
                if (poll == k.serials_.end() || poll->second.last + 5000 < now)
                    unassigned.emplace_back(key, w.task.fence);
            }
            if (now >= w.state.deadline_ms ||
                (w.task.action != KvcsAction::Recover &&
                 (!k.Current(w.task.fence) || k.Isolated())))
                expired.emplace_back(
                    w.worker,
                    KvcsCompletion{key, w.task.fence, ErrorCode::RPC_TIMEOUT,
                                   w.task.source, w.task.target});
        }
        if (now >= k.last_report_ + 30000) {
            k.last_report_ = now;
            LOG(INFO) << "action=kvcs_tiering, indexed=" << k.entries_.size()
                      << ", pending_bytes=" << k.bytes_
                      << ", oldest_ms=" << now - oldest
                      << ", pending_deletes=" << k.pending_deletes_
                      << ", deleting_bytes=" << k.deleting_
                      << ", skipped=" << k.skipped_
                      << ", published=" << k.published_
                      << ", promoted=" << k.promoted_
                      << ", failed_promotions=" << k.failed_promotions_
                      << ", isolated=" << k.Isolated();
        }
    }
    // A disconnected executor can leave another complete replica available.
    // Rebind only an undispatched write and retain its original deadline.
    for (auto& [key, fence] : unassigned) {
        std::shared_lock shared(master_state_mutex_);
        MetadataAccessorRW a(
            this, MakeObjectIdentityForRequest(key, TenantId::Default()));
        if (!a.Exists()) continue;
        std::lock_guard lock(k.mutex_);
        auto it = k.work_.find(key);
        if (it == k.work_.end() || it->second.task.fence != fence ||
            it->second.dispatched)
            continue;
        auto candidate = it->second;
        auto& m = a.Get();
        auto* replacement = m.GetFirstReplica([&](const Replica& r) {
            return r.id() != candidate.task.source && r.is_completed() &&
                   BindKvcsMemory(r, candidate.task, candidate.worker) &&
                   k.serials_.contains(candidate.worker);
        });
        if (!replacement) continue;
        candidate.state.source = replacement->id();
        auto saved = PersistKvcs(key, candidate.state);
        if (!saved) continue;
        if (auto* source = m.GetReplicaByID(candidate.task.source);
            source && source->get_refcnt())
            source->dec_refcnt();
        replacement->inc_refcnt();
        candidate.task.source = replacement->id();
        candidate.durable = *saved;
        k.Replace(key, std::move(candidate));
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
    auto cold = k.Refresh();
    for (bool fallback : {false, true}) {
        if (fallback && !allow_evict_soft_pinned_objects_) break;
        for (const auto& [key, id] : cold) {
            {
                std::lock_guard lock(k.mutex_);
                if (k.usage_.used_bytes <=
                    k.usage_.capacity_bytes * k.low_ + k.deleting_)
                    return;
            }
            std::shared_lock shared(master_state_mutex_);
            MetadataAccessorRW a(
                this, MakeObjectIdentityForRequest(key, TenantId::Default()));
            if (!a.Exists() || a.InProcessing() || a.HasReplicationTask())
                continue;
            auto& m = a.Get();
            auto now = std::chrono::system_clock::now();
            if (!m.group_id.empty() || !m.IsLeaseExpired(now) ||
                m.IsHardPinned() || (!fallback && IsSoftPinActive(m, now)) ||
                !k.CanEvict(key, id, fallback))
                continue;
            auto bytes = m.TotalLength();
            if (RemoveKvcs(key, m, id, true)) {
                MasterMetricManager::instance().inc_eviction_success(1, bytes);
                if (!enable_oplog_ && !m.CountReplicas()) a.Erase();
            } else {
                MasterMetricManager::instance().inc_eviction_fail();
            }
        }
    }
}

}  // namespace mooncake
