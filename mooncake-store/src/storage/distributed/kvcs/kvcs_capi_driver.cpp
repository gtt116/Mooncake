#include "storage/distributed/kvcs/kvcs_capi_driver.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <mutex>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <dlfcn.h>
#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"
#include "kvcs_batch_window.h"
#include "storage/distributed/kvcs/kvcs_driver.h"
#include "storage/distributed/kvcs/kvcs_scatter.h"

#ifdef MOONCAKE_HAVE_KVCS_SDK
#include <kvcs_capi.h>
#ifdef MOONCAKE_HAVE_KVCS_IOV_REGIONS
#pragma weak kvcs_ll_get_iov_regions
#endif
#ifdef MOONCAKE_HAVE_KVCS_BATCH_SIZE
#pragma weak kvcs_ll_batch_size
#endif
#endif

namespace mooncake {
namespace {
#ifdef MOONCAKE_HAVE_KVCS_SDK

#ifdef MOONCAKE_HAVE_KVCS_IOV_REGIONS
using KvcsIovRegion = kvcs_iov_region_t;
using KvcsWorkerType = kvcs_worker_type_t;
constexpr KvcsWorkerType kKvcsWorkerGet = KVCS_WORKER_GET;
static_assert(std::is_same_v<KvcsWorkerType, int32_t>,
              "kvcs_worker_type_t ABI changed");
static_assert(KVCS_WORKER_GET == 0, "KVCS_WORKER_GET enum value changed");
#else
// ABI-compatible fallback so wheels built against libkvcs 0.6.0 headers can
// dynamically resolve kvcs_ll_get_iov_regions() when running with libkvcs
// 1.0.5+ at runtime.
struct KvcsIovRegion {
    void* base;
    size_t size;
};
using KvcsWorkerType = int32_t;
constexpr KvcsWorkerType kKvcsWorkerGet = 0;
#endif

using KvcsGetIovRegionsFn = int (*)(kvcs_ll_client_t*, KvcsWorkerType,
                                    const KvcsIovRegion**, size_t*);

#ifdef MOONCAKE_HAVE_KVCS_BATCH_SIZE
using KvcsSizeResult = kvcs_size_result_t;
static_assert(sizeof(KvcsSizeResult) == 16, "kvcs_size_result_t ABI changed");
static_assert(offsetof(KvcsSizeResult, status) == 0 &&
                  offsetof(KvcsSizeResult, size) == 8,
              "kvcs_size_result_t layout changed");
#else
// ABI-compatible fallback so wheels built against libkvcs 0.6.0 headers can
// dynamically resolve kvcs_ll_batch_size() when running with libkvcs 1.0.5+.
struct KvcsSizeResult {
    int status;
    int64_t size;
};
#endif

using KvcsBatchSizeFn = int (*)(kvcs_ll_client_t*, const char* const*, int,
                                KvcsSizeResult*, int, int64_t,
                                const kvcs_ll_batch_opts_t*);

// Resolve an optional SDK symbol strictly from the same loaded object that
// provides kvcs_ll_create(). Using dlopen(dli_fname, RTLD_NOLOAD) works even
// when libkvcs.so is loaded in a Python extension's RTLD_LOCAL scope, while
// avoiding cross-wiring a mock/test kvcs_ll_create() with a real libkvcs.so.
void* ResolveKvcsSymbol(const char* symbol_name, const void* weak_symbol) {
    Dl_info create_info{};
    const bool has_create_info =
        dladdr(reinterpret_cast<const void*>(&kvcs_ll_create), &create_info) !=
            0 &&
        create_info.dli_fbase != nullptr;

    auto same_object = [&](const void* sym) {
        if (!sym) return false;
        if (!has_create_info) return true;
        Dl_info sym_info{};
        return dladdr(sym, &sym_info) != 0 &&
               sym_info.dli_fbase == create_info.dli_fbase;
    };

    if (weak_symbol && same_object(weak_symbol)) {
        return const_cast<void*>(weak_symbol);
    }

    auto lookup_in = [&](const char* path) -> void* {
        void* handle =
            dlopen(path, path ? (RTLD_LAZY | RTLD_NOLOAD) : RTLD_LAZY);
        if (!handle) return nullptr;
        void* sym = dlsym(handle, symbol_name);
        dlclose(handle);
        if (!same_object(sym)) return nullptr;
        return sym;
    };

    if (has_create_info && create_info.dli_fname &&
        create_info.dli_fname[0] != '\0') {
        if (void* sym = lookup_in(create_info.dli_fname)) return sym;
    }
    return lookup_in(nullptr);
}

KvcsGetIovRegionsFn ResolveGetIovRegionsFn() {
    const void* weak_sym = nullptr;
#ifdef MOONCAKE_HAVE_KVCS_IOV_REGIONS
    weak_sym = reinterpret_cast<const void*>(kvcs_ll_get_iov_regions);
#endif
    return reinterpret_cast<KvcsGetIovRegionsFn>(
        ResolveKvcsSymbol("kvcs_ll_get_iov_regions", weak_sym));
}

KvcsBatchSizeFn ResolveBatchSizeFn() {
    const void* weak_sym = nullptr;
#ifdef MOONCAKE_HAVE_KVCS_BATCH_SIZE
    weak_sym = reinterpret_cast<const void*>(kvcs_ll_batch_size);
#endif
    return reinterpret_cast<KvcsBatchSizeFn>(
        ResolveKvcsSymbol("kvcs_ll_batch_size", weak_sym));
}

bool IsBatchSizeUnsupported(int status) {
    return status == -ENOSYS || status == -ENOTSUP || status == -EOPNOTSUPP;
}

constexpr int kMaxWindow = 256;

struct Config {
    std::string socket = "/var/run/kvcs/efc-grpc.sock";
    uint64_t max_value_size = 4ULL * 1024 * 1024;
    uint32_t max_key_size = kKvcsDefaultMaxKeySize;
    int max_keys_per_batch = kKvcsDefaultMaxKeysPerBatch;
    int read_window = 8;
    int write_window = 8;
    int get_workers = 8;
    // Write path is off the foreground GET path; defaulting to 1 SET worker
    // avoids ~40% unused SHM/RSS per client (override via MOONCAKE_KVCS_SET_WORKERS).
    int set_workers = 1;
    int simple_workers = 1;
    uint64_t operation_timeout_ms = 30000;
    int64_t probe_deadline_ns = 0;
};

tl::expected<Config, ErrorCode> ReadConfig() {
    Config config;
    using Variables = KvcsEnvironmentVariables;
    config.socket = Environ::ReadOr(Variables::MOONCAKE_KVCS_EFC_SOCKET,
                                    std::move(config.socket));
    config.max_value_size = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_MAX_VALUE_SIZE, config.max_value_size);
    const int max_key_size =
        Environ::ReadOr(Variables::MOONCAKE_KVCS_MAX_KEY_SIZE,
                        static_cast<int>(config.max_key_size));
    config.max_keys_per_batch = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_MAX_KEYS_PER_BATCH, config.max_keys_per_batch);
    config.read_window = Environ::ReadOr(Variables::MOONCAKE_KVCS_READ_WINDOW,
                                         config.read_window);
    config.write_window = Environ::ReadOr(Variables::MOONCAKE_KVCS_WRITE_WINDOW,
                                          config.write_window);
    config.get_workers = Environ::ReadOr(Variables::MOONCAKE_KVCS_GET_WORKERS,
                                         config.get_workers);
    config.set_workers = Environ::ReadOr(Variables::MOONCAKE_KVCS_SET_WORKERS,
                                         config.set_workers);
    config.simple_workers = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_SIMPLE_WORKERS, config.simple_workers);
    config.operation_timeout_ms =
        Environ::ReadOr(Variables::MOONCAKE_KVCS_OPERATION_TIMEOUT_MS,
                        config.operation_timeout_ms);

    const uint64_t timeout_limit =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / 1000000);
    if (config.socket.empty() || config.max_value_size == 0 ||
        config.max_value_size >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        max_key_size <= 0 || max_key_size > static_cast<int>(kKvcsMaxKeySize) ||
        config.max_keys_per_batch <= 0 || config.read_window < 0 ||
        config.read_window > kMaxWindow || config.write_window < 0 ||
        config.write_window > kMaxWindow || config.get_workers < 0 ||
        config.set_workers < 0 || config.simple_workers < 0 ||
        config.operation_timeout_ms == 0 ||
        config.operation_timeout_ms > timeout_limit) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.max_key_size = static_cast<uint32_t>(max_key_size);
    return config;
}

ErrorCode CallError(int status) {
    const auto code = status < 0 ? -static_cast<int64_t>(status) : status;
    switch (code) {
        // Only an item status can establish that a particular key is absent.
        case KVCS_NOT_FOUND:
        case KVCS_NAMESPACE_NOT_FOUND:
        case KVCS_INCOMPLETE:
        case KVCS_UNAVAILABLE:
        case KVCS_INVALID_MOUNT_POINT:
            return ErrorCode::DFS_SERVICE_UNAVAILABLE;
        case KVCS_RESOURCE_EXHAUSTED:
            return ErrorCode::NO_AVAILABLE_HANDLE;
        case KVCS_BUFFER_TOO_SMALL:
            return ErrorCode::FILE_READ_FAIL;
        case KVCS_INVALID_ARGUMENT:
            return ErrorCode::INVALID_PARAMS;
        case KVCS_ALREADY_EXISTS:
            return ErrorCode::OBJECT_ALREADY_EXISTS;
        case ETIMEDOUT:
            return ErrorCode::RPC_TIMEOUT;
        default:
            return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode ItemError(int status) {
    const auto code = status < 0 ? -static_cast<int64_t>(status) : status;
    switch (code) {
        case ENOENT:
            return ErrorCode::OBJECT_NOT_FOUND;
        case EEXIST:
            return ErrorCode::OBJECT_ALREADY_EXISTS;
        case ENOSPC:
        case ENOMEM:
            return ErrorCode::NO_AVAILABLE_HANDLE;
        case EIO:
        case ECONNRESET:
        case ECONNREFUSED:
        case EHOSTUNREACH:
        case ENETUNREACH:
        case ENODEV:
        case KVCS_INVALID_MOUNT_POINT:
            return ErrorCode::DFS_SERVICE_UNAVAILABLE;
        case EAGAIN:
            // Per-key transient busy/deleting state (e.g., truncated-object
            // eviction accepted by EFC): fail the write without publishing
            // metadata, but do not count as a node-level availability failure
            // in the circuit breaker.
            return ErrorCode::REPLICA_IS_NOT_READY;
        case ETIMEDOUT:
            return ErrorCode::RPC_TIMEOUT;
        case EINVAL:
        case E2BIG:
        case ENAMETOOLONG:
            return ErrorCode::INVALID_PARAMS;
        default:
            return ErrorCode::INTERNAL_ERROR;
    }
}

int64_t SteadyClockNs() {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
}

int64_t DeadlineNs(uint64_t timeout_ms) {
    const auto ns = SteadyClockNs();
    const uint64_t increment = timeout_ms * 1000000;
    return increment >= static_cast<uint64_t>(INT64_MAX - ns)
               ? INT64_MAX
               : ns + static_cast<int64_t>(increment);
}

template <typename Results>
Results Errors(size_t count, ErrorCode error) {
    Results results;
    results.reserve(count);
    for (size_t i = 0; i < count; ++i)
        results.emplace_back(tl::make_unexpected(error));
    return results;
}

template <typename T, typename IsValid>
std::vector<size_t> CollectValidIndices(std::span<const T> items,
                                        IsValid&& is_valid,
                                        KvcsIoResults& results) {
    std::vector<size_t> indices;
    indices.reserve(items.size());
    for (size_t i = 0; i < items.size(); ++i) {
        if (is_valid(items[i]))
            indices.push_back(i);
        else
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return indices;
}

void SetBatchError(KvcsIoResults& results, const std::vector<size_t>& indices,
                   size_t begin, size_t count, ErrorCode error) {
    for (size_t i = 0; i < count; ++i)
        results[indices[begin + i]] = tl::make_unexpected(error);
}

class KvcsLowLevelDriver final : public KvcsDriver {
   public:
    KvcsLowLevelDriver(Config config, uint32_t index)
        : config_(std::move(config)),
          options_{.mountpoint_index = index},
          read_window_(config_.read_window),
          write_window_(config_.write_window) {}
    ~KvcsLowLevelDriver() override {
        // BatchGet is synchronous: owners must join callers before destruction.
        // Destroy copy streams before releasing the registered SDK mappings.
        bool drained = true;
        for (auto& slot : copies_) drained &= slot.copy->Drain();
        if (!drained) {
            // CUDA no longer guarantees completion. Preserve both streams and
            // their source mappings until process exit instead of unmapping.
            for (auto& slot : copies_) (void)slot.copy.release();
            LOG(ERROR)
                << "KVCS retains CUDA resources and client after drain failure";
            return;
        }
        copies_.clear();
        if (!registration_.Unregister()) {
            LOG(ERROR) << "KVCS retains client mappings after GET IOV "
                          "unregister failure";
            return;
        }
        if (client_) kvcs_ll_client_destroy(client_);
    }

    tl::expected<void, ErrorCode> Init() override {
        if (client_) return {};
        kvcs_ll_config_t config{};
        config.efc_socket = config_.socket.c_str();
        config.max_key_size = static_cast<int>(config_.max_key_size);
        config.max_value_size = static_cast<int64_t>(config_.max_value_size);
        config.max_keys_per_batch = config_.max_keys_per_batch;
        config.get_workers = config_.get_workers;
        config.set_workers = config_.set_workers;
        config.simple_workers = config_.simple_workers;
        client_ = kvcs_ll_create(&config);
        if (!client_)
            return tl::make_unexpected(
                errno == EINVAL ? ErrorCode::INVALID_PARAMS
                                : ErrorCode::DFS_SERVICE_UNAVAILABLE);
        batch_size_fn_ = ResolveBatchSizeFn();
        size_probe_supported_.store(batch_size_fn_ != nullptr,
                                    std::memory_order_release);
        if (!config_.probe_deadline_ns) {
            LOG(INFO) << "KVCS read_window=" << config_.read_window
                      << " write_window=" << config_.write_window
                      << " max_keys_per_batch=" << config_.max_keys_per_batch
                      << " get_workers=" << config_.get_workers
                      << " set_workers=" << config_.set_workers;
        }
        return {};
    }
    uint64_t MaxValueSize() const override { return config_.max_value_size; }
    uint32_t MaxKeySize() const override { return config_.max_key_size; }

    tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() override {
        if (!client_) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        std::vector<kvcs_mountpoint_stat_t> native(KVCS_MOUNTPOINT_MAX);
        int count = 0;
        const auto deadline = (config_.probe_deadline_ns
                                   ? config_.probe_deadline_ns
                                   : DeadlineNs(config_.operation_timeout_ms));
        auto stat = [&] {
            return kvcs_ll_mp_stat(client_, native.data(),
                                   static_cast<int>(native.size()), &count,
                                   deadline);
        };
        int call = stat();
        if (call == -KVCS_BUFFER_TOO_SMALL &&
            count > static_cast<int>(native.size())) {
            native.resize(count);
            call = stat();
        }
        if (call < 0) return tl::make_unexpected(CallError(call));
        if (count < 0 || static_cast<size_t>(count) > native.size())
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);

        std::vector<KvcsMountpointStat> stats;
        stats.reserve(static_cast<size_t>(count));
        for (int i = 0; i < count; ++i) {
            const auto& stat = native[static_cast<size_t>(i)];
            const auto* end = static_cast<const char*>(
                std::memchr(stat.id, '\0', KVCS_MOUNTPOINT_ID_MAX));
            const size_t id_size = end ? static_cast<size_t>(end - stat.id)
                                       : KVCS_MOUNTPOINT_ID_MAX;
            stats.push_back({.index = stat.index,
                             .id = std::string(stat.id, id_size),
                             .total_bytes = stat.total_bytes,
                             .used_bytes = stat.used_bytes});
        }
        return stats;
    }

    KvcsIoResults BatchQuery(std::span<const KvcsIoRequest> keys) override {
        if (!client_)
            return Errors<KvcsIoResults>(keys.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(keys.size());
        auto indices = CollectValidIndices(
            keys,
            [this](const KvcsIoRequest& key) {
                return IsKvcsKeyStringSafe(key.logical_key,
                                           config_.max_key_size);
            },
            results);
        const size_t limit = config_.max_keys_per_batch;
        for (size_t begin = 0; begin < indices.size(); begin += limit) {
            const int count =
                static_cast<int>(std::min(limit, indices.size() - begin));
            std::vector<const char*> names(count);
            for (int i = 0; i < count; ++i)
                names[i] = keys[indices[begin + i]].logical_key.c_str();
            const auto deadline = (config_.probe_deadline_ns
                                       ? config_.probe_deadline_ns
                                       : DeadlineNs(config_.operation_timeout_ms));

            std::vector<size_t> legacy_indices;
            if (batch_size_fn_ &&
                size_probe_supported_.load(std::memory_order_acquire)) {
                std::vector<KvcsSizeResult> sizes(count);
                const int rc =
                    batch_size_fn_(client_, names.data(), count, sizes.data(),
                                   count, deadline, &options_);
                if (IsBatchSizeUnsupported(rc)) {
                    if (size_probe_supported_.exchange(
                            false, std::memory_order_acq_rel)) {
                        LOG(INFO) << "KVCS kvcs_ll_batch_size is unsupported "
                                     "by the active EFC/backend; falling back "
                                     "to kvcs_ll_batch_query";
                    }
                    legacy_indices.assign(indices.begin() + begin,
                                          indices.begin() + begin + count);
                } else if (rc != 0) {
                    auto error =
                        rc < 0 ? CallError(rc) : ErrorCode::INTERNAL_ERROR;
                    SetBatchError(results, indices, begin, count, error);
                    continue;
                } else {
                    for (int i = 0; i < count; ++i) {
                        const auto& item = sizes[i];
                        const size_t idx = indices[begin + i];
                        if (IsBatchSizeUnsupported(item.status)) {
                            legacy_indices.push_back(idx);
                            continue;
                        }
                        const auto expected = keys[idx].size;
                        if (item.status == 0) {
                            if (item.size < 0) {
                                results[idx] = tl::unexpected(
                                    ErrorCode::DFS_PARTIAL_WRITE);
                            } else if (expected == 0) {
                                if (item.size == 0) {
                                    results[idx] = tl::make_unexpected(
                                        ErrorCode::OBJECT_NOT_FOUND);
                                }
                            } else if (static_cast<uint64_t>(item.size) !=
                                       expected) {
                                results[idx] = tl::unexpected(
                                    ErrorCode::DFS_PARTIAL_WRITE);
                            }
                        } else if (item.status == -EBADMSG) {
                            results[idx] =
                                tl::unexpected(ErrorCode::DFS_PARTIAL_WRITE);
                        } else {
                            results[idx] =
                                tl::make_unexpected(ItemError(item.status));
                        }
                    }
                    if (legacy_indices.size() == static_cast<size_t>(count) &&
                        size_probe_supported_.exchange(
                            false, std::memory_order_acq_rel)) {
                        LOG(INFO) << "KVCS kvcs_ll_batch_size is unsupported "
                                     "by the active EFC/backend; falling back "
                                     "to kvcs_ll_batch_query";
                    }
                    if (legacy_indices.empty()) continue;
                }
            } else {
                legacy_indices.assign(indices.begin() + begin,
                                      indices.begin() + begin + count);
            }

            const int legacy_count = static_cast<int>(legacy_indices.size());
            std::vector<const char*> legacy_names(legacy_count);
            for (int i = 0; i < legacy_count; ++i)
                legacy_names[i] = keys[legacy_indices[i]].logical_key.c_str();
            std::vector<kvcs_query_result_t> native(legacy_count);
            const int rc = kvcs_ll_batch_query(
                client_, legacy_names.data(), legacy_count, native.data(),
                legacy_count, deadline, &options_);
            if (rc != legacy_count) {
                auto error = rc < 0 ? CallError(rc) : ErrorCode::INTERNAL_ERROR;
                SetBatchError(results, legacy_indices, 0, legacy_indices.size(),
                              error);
            } else {
                for (int i = 0; i < legacy_count; ++i) {
                    const auto& item = native[i];
                    const size_t idx = legacy_indices[i];
                    const std::string_view status(
                        item.status, strnlen(item.status, sizeof(item.status)));
                    const auto expected = keys[idx].size;
                    if (status == "ok" &&
                        (item.total_size < 0 ||
                         (expected && item.total_size > 0 &&
                          static_cast<uint64_t>(item.total_size) != expected)))
                        results[idx] =
                            tl::unexpected(ErrorCode::DFS_PARTIAL_WRITE);
                    else if (status != "ok")
                        results[idx] = tl::make_unexpected(
                            status == "not_found"
                                ? ErrorCode::OBJECT_NOT_FOUND
                                : ErrorCode::DFS_SERVICE_UNAVAILABLE);
                }
            }
            kvcs_query_result_free(native.data(), legacy_count);
        }
        return results;
    }

    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        if (!client_)
            return Errors<KvcsIoResults>(requests.size(),
                                         ErrorCode::INTERNAL_ERROR);
        const auto deadline = config_.probe_deadline_ns
                                  ? config_.probe_deadline_ns
                                  : DeadlineNs(config_.operation_timeout_ms);
        KvcsIoResults results(requests.size());
        auto valid_indices = CollectValidIndices(
            requests, [this](const auto& request) { return Valid(request); },
            results);

        auto put = [&](size_t begin, size_t count) {
            std::vector<std::vector<const void*>> pointers(count);
            std::vector<std::vector<size_t>> sizes(count);
            std::vector<kvcs_ll_put_item_t> items(count);
            std::vector<kvcs_put_result_t> native(count);
            for (size_t i = 0; i < count; ++i) {
                const auto& request = requests[valid_indices[begin + i]];
                pointers[i].reserve(request.slices.size());
                sizes[i].reserve(request.slices.size());
                for (const auto& slice : request.slices) {
                    pointers[i].push_back(slice.ptr);
                    sizes[i].push_back(slice.size);
                }
                items[i] = {.key = request.logical_key.c_str(),
                            .value_segs = pointers[i].data(),
                            .seg_lens = sizes[i].data(),
                            .seg_count = static_cast<int>(sizes[i].size())};
            }
            const int call = kvcs_ll_batch_put(
                client_, items.data(), static_cast<int>(count), native.data(),
                static_cast<int>(count), deadline, &options_);
            if (call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              CallError(call));
                return;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                results[result_index] =
                    native[i].status != 0
                        ? tl::expected<void, ErrorCode>(
                              tl::make_unexpected(ItemError(native[i].status)))
                        : tl::expected<void, ErrorCode>();
            }
        };
        write_window_.Run({}, valid_indices, config_.max_keys_per_batch,
                          deadline, results, put);
        return results;
    }

    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests,
                           int64_t budget_ns) override {
        if (!client_)
            return Errors<KvcsIoResults>(requests.size(),
                                         ErrorCode::INTERNAL_ERROR);
        const auto sdk_deadline =
            config_.probe_deadline_ns
                ? config_.probe_deadline_ns
                : DeadlineNs(config_.operation_timeout_ms);
        const bool limited = budget_ns > 0 && budget_ns < sdk_deadline;
        const auto deadline = limited ? budget_ns : sdk_deadline;
        KvcsIoResults results(requests.size());
        auto valid_indices = CollectValidIndices(
            requests,
            [this](const auto& request) {
                return (request.scatter || request.slices.size() == 1) &&
                       Valid(request);
            },
            results);

        auto fetch = [&](size_t begin, size_t count) {
            const std::span<const size_t> sub_indices(
                valid_indices.data() + begin, count);
            if (std::any_of(sub_indices.begin(), sub_indices.end(),
                            [&](size_t index) {
                                return requests[index].scatter != nullptr;
                            })) {
                auto completed =
                    ReadScatter(requests, sub_indices, deadline, limited);
                for (size_t i = 0; i < count; ++i) {
                    const size_t index = sub_indices[i];
                    results[index] = std::move(completed[i]);
                    if (results[index] && requests[index].on_ready)
                        requests[index].on_ready();
                }
                return;
            }
            std::vector<kvcs_ll_get_item_t> items(count);
            std::vector<void*> buffers(count);
            std::vector<size_t> capacities(count);
            std::vector<int> statuses(count);
            std::vector<size_t> lengths(count);
            for (size_t i = 0; i < count; ++i) {
                const auto& request = requests[valid_indices[begin + i]];
                items[i] = {.key = request.logical_key.c_str()};
                buffers[i] = request.slices.front().ptr;
                capacities[i] = static_cast<size_t>(request.size);
            }
            const int call = kvcs_ll_batch_get_into(
                client_, items.data(), static_cast<int>(count), buffers.data(),
                capacities.data(), statuses.data(), lengths.data(), deadline,
                &options_);
            // Classify each completion before waiting for slower sub-batches.
            const auto remaining_ns = deadline - SteadyClockNs();
            auto read_error = [&](ErrorCode error) {
                return error == ErrorCode::RPC_TIMEOUT
                           ? KvcsReadTimeout(limited, remaining_ns)
                           : error;
            };
            if (call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              read_error(CallError(call)));
                return;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                const auto& request = requests[result_index];
                if (statuses[i] == 0) {
                    results[result_index] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                }
                if (statuses[i] < 0) {
                    results[result_index] =
                        tl::make_unexpected(read_error(ItemError(statuses[i])));
                    continue;
                }
                if (lengths[i] != request.size) {
                    results[result_index] =
                        tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                    continue;
                }
                results[result_index] = {};
                if (request.on_ready) request.on_ready();
            }
        };
        read_window_.Run(requests, valid_indices, config_.max_keys_per_batch,
                         deadline, results, fetch, KvcsReadTimeout(limited, 0));
        return results;
    }

    KvcsIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        if (!client_)
            return Errors<KvcsIoResults>(keys.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(keys.size());
        auto valid_indices = CollectValidIndices(
            keys,
            [this](const ObjectKey& key) {
                return IsKvcsKeyStringSafe(key, config_.max_key_size);
            },
            results);

        const size_t limit = static_cast<size_t>(config_.max_keys_per_batch);
        for (size_t begin = 0; begin < valid_indices.size(); begin += limit) {
            const size_t count = std::min(limit, valid_indices.size() - begin);
            std::vector<const char*> pointers(count);
            std::vector<int> statuses(count);
            for (size_t i = 0; i < count; ++i)
                pointers[i] = keys[valid_indices[begin + i]].c_str();
            const int call = kvcs_ll_batch_delete(
                client_, pointers.data(), static_cast<int>(count),
                statuses.data(), static_cast<int>(count),
                (config_.probe_deadline_ns
                     ? config_.probe_deadline_ns
                     : DeadlineNs(config_.operation_timeout_ms)),
                &options_);
            if (call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              CallError(call));
                continue;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                const auto error = ItemError(statuses[i]);
                results[result_index] =
                    statuses[i] != 0 && error != ErrorCode::OBJECT_NOT_FOUND
                        ? tl::expected<void, ErrorCode>(
                              tl::make_unexpected(error))
                        : tl::expected<void, ErrorCode>();
            }
        }
        return results;
    }

   private:
    void PinGetRegions(const KvcsIoRequest& request) {
        if (!request.host_registration) return;
        std::call_once(pin_once_, [&] {
            if (!Environ::ReadOr(
                    KvcsEnvironmentVariables::MOONCAKE_KVCS_PIN_GET_IOV, true))
                return;
            if (const auto get_iov_regions = ResolveGetIovRegionsFn()) {
                const KvcsIovRegion* regions = nullptr;
                size_t count = 0;
                const int rc = get_iov_regions(client_, kKvcsWorkerGet,
                                               &regions, &count);
                if (rc == 0 && regions && count) {
                    std::vector<Slice> mappings;
                    mappings.reserve(count);
                    for (size_t i = 0; i < count; ++i)
                        mappings.push_back({regions[i].base, regions[i].size});
                    const auto device = std::find_if(
                        request.device_ids.begin(), request.device_ids.end(),
                        [](int id) { return id >= 0; });
                    registration_.Register(
                        mappings, *request.host_registration,
                        device == request.device_ids.end() ? -1 : *device);
                    LOG(INFO) << "KVCS registered GET IOV regions="
                              << registration_.Regions().size() << "/" << count;
                    return;
                }
                LOG(WARNING) << "KVCS GET IOV query failed or empty, rc=" << rc;
            }
            LOG(INFO) << "KVCS GET IOV registration unavailable; using "
                         "pageable copies";
        });
    }

    struct CopyLease {
        KvcsLowLevelDriver& owner;
        size_t index;
        KvcsScatterCopy& copy;
        ~CopyLease() {
            // Reclaim failed slots that have safely drained so transient CUDA
            // errors do not grow copies_ without bound; undrained slots remain
            // isolated until driver teardown.
            std::unique_ptr<KvcsScatterCopy> retired;
            const bool reclaimable = copy.failed_ && copy.Drain();
            {
                std::lock_guard lock(owner.copies_mutex_);
                if (reclaimable) {
                    retired = std::move(owner.copies_[index].copy);
                    owner.copies_[index].copy =
                        std::make_unique<KvcsScatterCopy>();
                }
                owner.copies_[index].busy = false;
            }
        }
    };

    CopyLease BorrowCopy() {
        std::lock_guard lock(copies_mutex_);
        size_t i = 0;
        for (; i < copies_.size(); ++i)
            if (!copies_[i].busy && !copies_[i].copy->failed_) break;
        if (i == copies_.size())
            copies_.push_back({std::make_unique<KvcsScatterCopy>(), false});
        copies_[i].busy = true;
        return {*this, i, *copies_[i].copy};
    }

    KvcsIoResults ReadScatter(std::span<const KvcsIoRequest> requests,
                              std::span<const size_t> indices,
                              int64_t deadline, bool limited) {
        const size_t batch_size = indices.size();
        std::vector<kvcs_ll_get_item_t> items(batch_size);
        bool gpu = false;
        for (size_t i = 0; i < batch_size; ++i) {
            const auto& request = requests[indices[i]];
            PinGetRegions(request);
            gpu |= request.host_registration != nullptr;
            items[i] = {.key = request.logical_key.c_str()};
        }
        auto lease = BorrowCopy();
        KvcsScatterBatch batch(
            requests, gpu ? registration_.Regions() : std::span<const Slice>{},
            &lease.copy, indices, /*allow_contiguous_fallback=*/true);
        auto read_error = [&](ErrorCode error) {
            return error == ErrorCode::RPC_TIMEOUT
                       ? KvcsReadTimeout(limited, deadline - SteadyClockNs())
                       : error;
        };
        const int call = kvcs_ll_batch_get(
            client_, items.data(), static_cast<int>(items.size()),
            KvcsScatterBatch::Receive, &batch, deadline, &options_);
        if (call < 0)
            return Errors<KvcsIoResults>(batch_size,
                                         read_error(CallError(call)));
        KvcsIoResults results(batch_size);
        std::vector<size_t> pending;
        for (size_t i = 0; i < batch_size; ++i) {
            switch (batch[i]) {
                case KvcsReadState::Copied:
                    break;
                case KvcsReadState::InvalidLength:
                    results[i] = tl::unexpected(ErrorCode::FILE_READ_FAIL);
                    break;
                case KvcsReadState::Submitted:
                case KvcsReadState::CopyFailed:
                    results[i] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
                    break;
                case KvcsReadState::Pending:
                    pending.push_back(i);
                    break;
            }
        }
        // The callback reports hits but not final per-key failures. Resolve
        // pending keys in batches without exceeding one value's scratch space.
        for (size_t begin = 0; begin < pending.size();) {
            if (SteadyClockNs() >= deadline) {
                SetBatchError(results, pending, begin, pending.size() - begin,
                              KvcsReadTimeout(limited, 0));
                break;
            }
            size_t end = begin, bytes = 0;
            while (end < pending.size() &&
                   requests[indices[pending[end]]].size <=
                       config_.max_value_size - bytes)
                bytes += requests[indices[pending[end++]]].size;
            const size_t count = end - begin;
            auto storage = std::make_unique_for_overwrite<char[]>(bytes);
            std::vector<kvcs_ll_get_item_t> fallback_items(count);
            std::vector<void*> buffers(count);
            std::vector<size_t> capacities(count), lengths(count);
            std::vector<int> statuses(count);
            size_t offset = 0;
            for (size_t j = 0; j < count; ++j) {
                const size_t i = pending[begin + j];
                const auto& request = requests[indices[i]];
                fallback_items[j] = items[i];
                buffers[j] = storage.get() + offset;
                capacities[j] = request.size;
                offset += capacities[j];
            }
            const int rc = SteadyClockNs() >= deadline
                               ? -ETIMEDOUT
                               : kvcs_ll_batch_get_into(
                                     client_, fallback_items.data(),
                                     static_cast<int>(count), buffers.data(),
                                     capacities.data(), statuses.data(),
                                     lengths.data(), deadline, &options_);
            for (size_t j = 0; j < count; ++j) {
                const size_t i = pending[begin + j];
                const auto& request = requests[indices[i]];
                if (rc < 0)
                    results[i] = tl::unexpected(read_error(CallError(rc)));
                else if (statuses[j] <= 0)
                    results[i] = tl::unexpected(
                        statuses[j] == 0 ? ErrorCode::OBJECT_NOT_FOUND
                                         : read_error(ItemError(statuses[j])));
                else if (lengths[j] != request.size)
                    results[i] = tl::unexpected(ErrorCode::FILE_READ_FAIL);
                else if (!request.scatter) {
                    std::memcpy(request.slices.front().ptr, buffers[j],
                                request.size);
                } else {
                    lease.copy.pinned_source_ = false;
                    const bool submitted =
                        lease.copy.Copy(request, buffers[j]);
                    const bool finished = lease.copy.Finish();
                    if (!submitted || !finished)
                        results[i] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
                }
            }
            begin = end;
        }
        VLOG(1) << "KVCS IOV batch keys=" << batch_size
                << " registered_source_hits=" << batch.PinnedCopies()
                << " pending_fallback=" << pending.size();
        return results;
    }

    template <typename Request>
    bool Valid(const Request& request) const {
        if (!IsKvcsKeyStringSafe(request.logical_key, config_.max_key_size) ||
            request.size == 0 || request.slices.empty() ||
            request.slices.size() > INT_MAX)
            return false;
        if (request.size > config_.max_value_size) {
            LOG_FIRST_N(ERROR, 10)
                << "KVCS request size " << request.size
                << " exceeds max_value_size " << config_.max_value_size
                << " (key=" << request.logical_key
                << "); increase MOONCAKE_KVCS_MAX_VALUE_SIZE";
            return false;
        }
        uint64_t size = 0;
        for (const auto& slice : request.slices) {
            if (!slice.ptr || !slice.size || slice.size > request.size - size ||
                slice.size >
                    UINTPTR_MAX - reinterpret_cast<uintptr_t>(slice.ptr))
                return false;
            size += slice.size;
        }
        return size == request.size;
    }

    Config config_;
    kvcs_ll_batch_opts_t options_;
    KvcsBatchWindow read_window_;
    KvcsBatchWindow write_window_;
    kvcs_ll_client_t* client_ = nullptr;
    KvcsBatchSizeFn batch_size_fn_ = nullptr;
    std::atomic<bool> size_probe_supported_{false};
    std::once_flag pin_once_;
    KvcsIovRegistration registration_;
    // Protects pool membership and busy flags, never CUDA or SDK calls.
    std::mutex copies_mutex_;
    struct CopySlot {
        std::unique_ptr<KvcsScatterCopy> copy;
        bool busy = false;
    };
    std::vector<CopySlot> copies_;
};

#endif  // MOONCAKE_HAVE_KVCS_SDK
}  // namespace

tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode> CreateKvcsLowLevelDriver(
    uint32_t mountpoint_index, bool probe) {
#ifdef MOONCAKE_HAVE_KVCS_SDK
    auto config = ReadConfig();
    if (!config) return tl::make_unexpected(config.error());
    if (probe) {
        // Probe only reads/writes an 8-byte sentinel key under a 1s deadline;
        // avoid allocating full-sized GET/SET SHM IOV worker pools.
        config->max_value_size = 4096;
        config->max_keys_per_batch = 1;
        config->read_window = 1;
        config->write_window = 1;
        config->get_workers = 1;
        config->set_workers = 1;
        config->simple_workers = 1;
        config->probe_deadline_ns = DeadlineNs(1000);
    }
    return std::unique_ptr<KvcsDriver>(
        std::make_unique<KvcsLowLevelDriver>(*config, mountpoint_index));
#else
    (void)probe;
    (void)mountpoint_index;
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
}

}  // namespace mooncake
