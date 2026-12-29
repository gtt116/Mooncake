#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"

#include <array>
#include <algorithm>
#include <cstring>
#include <limits>
#include <unordered_set>
#include <utility>

#include <glog/logging.h>

#include "device/accelerator_registry.h"
#include "environ.h"
#include "environment_variables.h"
#include "storage/distributed/kvcs/kvcs_scatter.h"
#ifdef USE_CUDA
#include <cuda.h>
#include <cuda_runtime.h>
#include <dlfcn.h>
#endif

#include "storage/distributed/kvcs/kvcs_capi_driver.h"
#include "storage/distributed/kvcs/kvcs_efc_target.h"

namespace mooncake {
namespace {

#ifdef USE_CUDA
// A device ordinal cannot represent a thread with no current CUDA context.
class CudaContextGuard {
   public:
    CudaContextGuard() = default;
    CudaContextGuard(const CudaContextGuard&) = delete;
    CudaContextGuard& operator=(const CudaContextGuard&) = delete;
    ~CudaContextGuard() { Restore(); }

    cudaError_t Select(int device) {
        if (!saved_) {
            const auto rc = cuCtxGetCurrent(&original_);
            if (rc != CUDA_SUCCESS) {
                LOG(ERROR) << "KVCS could not save CUDA context, rc=" << rc;
                return rc == CUDA_ERROR_DEINITIALIZED ? cudaErrorCudartUnloading
                                                      : cudaErrorUnknown;
            }
            saved_ = true;
        }
        if (current_device_ == device) return cudaSuccess;
        const auto rc = cudaSetDevice(device);
        if (rc == cudaSuccess) current_device_ = device;
        LOG_IF(ERROR, rc != cudaSuccess)
            << "KVCS could not select CUDA device=" << device << ": "
            << cudaGetErrorString(rc);
        return rc;
    }

    bool Restore() {
        if (!saved_) return true;
        saved_ = false;
        current_device_ = -1;
        const auto rc = cuCtxSetCurrent(original_);
        LOG_IF(ERROR, rc != CUDA_SUCCESS)
            << "KVCS could not restore CUDA context, rc=" << rc;
        return rc == CUDA_SUCCESS;
    }

   private:
    CUcontext original_ = nullptr;
    int current_device_ = -1;
    bool saved_ = false;
};

const KvcsHostRegistration kCudaHostRegistration{
    [](void* base, size_t size, int device) {
        CudaContextGuard context;
        if (context.Select(device) != cudaSuccess) return false;
        const auto rc = cudaHostRegister(base, size, cudaHostRegisterPortable);
        LOG_IF(WARNING, rc != cudaSuccess)
            << "KVCS GET IOV register failed, bytes=" << size << ": "
            << cudaGetErrorString(rc);
        // A successful registration remains owned even if restoration fails.
        return rc == cudaSuccess;
    },
    [](void* base, int device) {
        CudaContextGuard context;
        auto rc = context.Select(device);
        if (rc == cudaSuccess) rc = cudaHostUnregister(base);
        if (rc == cudaSuccess) return true;
        if (rc == cudaErrorCudartUnloading) {
            // Copies are drained before unregistering SDK mappings.
            LOG(WARNING)
                << "CUDA runtime is unloading; continue KVCS client cleanup";
            return true;
        }
        LOG(ERROR) << "KVCS GET IOV unregister failed: "
                   << cudaGetErrorString(rc);
        return false;
    }};

KvcsScatterCopy::Completion FinishCuda(KvcsScatterCopy& copy) noexcept {
    bool ok = true;
    CudaContextGuard context;
    for (auto& stream : copy.streams_) {
        if (!stream.pending) continue;
        auto rc = context.Select(stream.device);
        if (rc == cudaSuccess)
            rc =
                cudaStreamSynchronize(static_cast<cudaStream_t>(stream.handle));
        LOG_IF(ERROR, rc != cudaSuccess)
            << "KVCS H2D wait failed, device=" << stream.device << ": "
            << cudaGetErrorString(rc);
        ok &= rc == cudaSuccess;
        stream.pending = rc != cudaSuccess;
    }
    ok &= context.Restore();
    return {ok,
            std::none_of(copy.streams_.begin(), copy.streams_.end(),
                         [](const auto& stream) { return stream.pending; })};
}

void DestroyCuda(KvcsScatterCopy& copy) noexcept {
    CudaContextGuard context;
    for (const auto& stream : copy.streams_) {
        auto rc = context.Select(stream.device);
        if (rc == cudaSuccess)
            rc = cudaStreamDestroy(static_cast<cudaStream_t>(stream.handle));
        LOG_IF(ERROR, rc != cudaSuccess)
            << "KVCS stream destroy failed, device=" << stream.device;
    }
}

// Self-contained CUDA 12.8 driver ABI (version 12080) definitions so one binary
// works across CUDA 12.x/13.x toolkits and gracefully falls back on <12.8 drivers.
struct KvcsCuMemLocation {
    int type;
    int id;
};
struct KvcsCuMemcpyAttrs12080 {
    int src_access_order;
    KvcsCuMemLocation src_loc_hint;
    KvcsCuMemLocation dst_loc_hint;
    unsigned int flags;
};
using CuMemcpyBatchAsync12080Fn = CUresult (*)(
    CUdeviceptr* dsts, CUdeviceptr* srcs, size_t* sizes, size_t count,
    KvcsCuMemcpyAttrs12080* attrs, size_t* attrs_idxs, size_t num_attrs,
    size_t* fail_idx, CUstream stream);
using CuMemGetAddressRangeFn = CUresult (*)(CUdeviceptr* base, size_t* size,
                                            CUdeviceptr ptr);

void* OpenLibCuda() {
    static void* handle = []() -> void* {
        void* h = dlopen("libcuda.so.1", RTLD_LAZY | RTLD_LOCAL);
        if (!h) h = dlopen("libcuda.so", RTLD_LAZY | RTLD_LOCAL);
        return h;
    }();
    return handle;
}

CuMemcpyBatchAsync12080Fn LoadCuMemcpyBatchAsync12080() {
    static CuMemcpyBatchAsync12080Fn fn = []() -> CuMemcpyBatchAsync12080Fn {
        using GetProcAddrV2Fn = CUresult (*)(const char*, void**, int,
                                             cuuint64_t,
                                             CUdriverProcAddressQueryResult*);
        void* h = OpenLibCuda();
        auto* resolve = reinterpret_cast<GetProcAddrV2Fn>(
            dlsym(h ? h : RTLD_DEFAULT, "cuGetProcAddress_v2"));
        if (!resolve) return nullptr;
        void* sym = nullptr;
        CUdriverProcAddressQueryResult status{};
        // Request the explicit 12.8 ABI (9 args including failIdx) so CUDA 12.8,
        // 12.9 and 13.0+ drivers all match our exact signature.
        const CUresult rc =
            resolve("cuMemcpyBatchAsync", &sym, 12080, 1, &status);
        if (rc != CUDA_SUCCESS || status != CU_GET_PROC_ADDRESS_SUCCESS || !sym)
            return nullptr;
        return reinterpret_cast<CuMemcpyBatchAsync12080Fn>(sym);
    }();
    return fn;
}

CuMemGetAddressRangeFn LoadCuMemGetAddressRange() {
    static CuMemGetAddressRangeFn fn = []() -> CuMemGetAddressRangeFn {
        void* h = OpenLibCuda();
        void* sym = dlsym(h ? h : RTLD_DEFAULT, "cuMemGetAddressRange_v2");
        if (!sym) sym = dlsym(h ? h : RTLD_DEFAULT, "cuMemGetAddressRange");
        return reinterpret_cast<CuMemGetAddressRangeFn>(sym);
    }();
    return fn;
}

struct CudaRangeEntry {
    uintptr_t begin;
    uintptr_t end;
    int device;
};

struct CudaRangeCache {
    std::vector<CudaRangeEntry> entries;
    CudaContextGuard ctx_guard;

    int Lookup(uintptr_t ptr, size_t size) const noexcept {
        const uintptr_t end = ptr + size;
        for (const auto& e : entries) {
            if (ptr >= e.begin && end <= e.end) return e.device;
        }
        return -1;
    }

    void TryInsert(const void* ptr, size_t size, int device) {
        auto* range_fn = LoadCuMemGetAddressRange();
        if (!range_fn || device < 0) return;
        const auto addr = reinterpret_cast<uintptr_t>(ptr);
        CUdeviceptr base = 0;
        size_t alloc_size = 0;
        CUresult rc = range_fn(&base, &alloc_size, static_cast<CUdeviceptr>(addr));
        if (rc == CUDA_ERROR_INVALID_CONTEXT) {
            if (ctx_guard.Select(device) == cudaSuccess) {
                rc = range_fn(&base, &alloc_size, static_cast<CUdeviceptr>(addr));
            }
        }
        if (rc == CUDA_SUCCESS && base != 0 && alloc_size > 0) {
            const auto b = static_cast<uintptr_t>(base);
            if (alloc_size <= UINTPTR_MAX - b && addr >= b &&
                addr + size <= b + alloc_size) {
                entries.push_back({b, b + alloc_size, device});
            }
        }
    }
};
#endif

bool ScatterFromHost(KvcsScatterCopy& copy, const KvcsIoRequest& request,
                     const void* data) {
    auto* src = static_cast<const char*>(data);
#ifdef USE_CUDA
    if (request.device_ids.size() != request.slices.size()) return false;
    copy.finish_ = FinishCuda;
    copy.destroy_ = DestroyCuda;
    CudaContextGuard context;
    int last_device = -1;
    size_t last_stream_idx = std::numeric_limits<size_t>::max();
    auto ensure_stream = [&](int device) -> KvcsScatterCopy::Stream* {
        if (context.Select(device) != cudaSuccess) return nullptr;
        size_t stream_idx = last_stream_idx;
        if (device != last_device || stream_idx >= copy.streams_.size()) {
            stream_idx = copy.streams_.size();
            for (size_t j = 0; j < copy.streams_.size(); ++j) {
                if (copy.streams_[j].device == device) {
                    stream_idx = j;
                    break;
                }
            }
            if (stream_idx == copy.streams_.size()) {
                // Allocate the vector slot before creating the CUDA resource.
                copy.streams_.push_back({device, nullptr});
                cudaStream_t stream = nullptr;
                const auto rc =
                    cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking);
                if (rc != cudaSuccess) {
                    copy.streams_.pop_back();
                    LOG(ERROR) << "KVCS stream create failed: "
                               << cudaGetErrorString(rc);
                    return nullptr;
                }
                copy.streams_.back().handle = stream;
            }
            last_device = device;
            last_stream_idx = stream_idx;
        }
        return &copy.streams_[stream_idx];
    };
    auto submit_one = [&](int device, void* dst_ptr, const char* src_ptr,
                          size_t bytes) -> bool {
        auto* slot = ensure_stream(device);
        if (!slot) return false;
        const auto rc =
            cudaMemcpyAsync(dst_ptr, src_ptr, bytes, cudaMemcpyHostToDevice,
                            static_cast<cudaStream_t>(slot->handle));
        if (rc != cudaSuccess) {
            LOG(ERROR) << "KVCS H2D submit failed, device=" << device
                       << ", bytes=" << bytes << ": "
                       << cudaGetErrorString(rc);
            return false;
        }
        slot->pending = true;
        return true;
    };
    constexpr size_t kBatchAsyncMinSlices = 16;
    auto* batch_fn = request.slices.size() >= kBatchAsyncMinSlices
                         ? LoadCuMemcpyBatchAsync12080()
                         : nullptr;
    const bool use_batch_async = batch_fn != nullptr;
    thread_local std::vector<CUdeviceptr> batch_dsts;
    thread_local std::vector<CUdeviceptr> batch_srcs;
    thread_local std::vector<size_t> batch_sizes;
    batch_dsts.clear();
    batch_srcs.clear();
    batch_sizes.clear();
    int batch_device = -1;
    auto flush_batch = [&]() -> bool {
        if (batch_dsts.empty()) return true;
        if (batch_dsts.size() < kBatchAsyncMinSlices) {
            bool ok = true;
            for (size_t k = 0; k < batch_dsts.size(); ++k) {
                if (!submit_one(
                        batch_device,
                        reinterpret_cast<void*>(batch_dsts[k]),
                        reinterpret_cast<const char*>(batch_srcs[k]),
                        batch_sizes[k])) {
                    ok = false;
                    break;
                }
            }
            batch_dsts.clear();
            batch_srcs.clear();
            batch_sizes.clear();
            return ok;
        }
        auto* slot = ensure_stream(batch_device);
        if (!slot) return false;
        // src_access_order=1 (CU_MEMCPY_SRC_ACCESS_ORDER_STREAM),
        // src_loc=Host(2), dst_loc=Device(1).
        KvcsCuMemcpyAttrs12080 attr{};
        attr.src_access_order = 1;
        attr.src_loc_hint = {2, 0};
        attr.dst_loc_hint = {1, batch_device};
        size_t attr_idx = 0;
        size_t fail_idx = static_cast<size_t>(-1);
        const CUresult cu_rc =
            batch_fn(batch_dsts.data(), batch_srcs.data(), batch_sizes.data(),
                     batch_dsts.size(), &attr, &attr_idx, 1, &fail_idx,
                     static_cast<CUstream>(slot->handle));
        if (cu_rc == CUDA_ERROR_NOT_SUPPORTED) {
            for (size_t k = 0; k < batch_dsts.size(); ++k) {
                if (!submit_one(
                        batch_device,
                        reinterpret_cast<void*>(batch_dsts[k]),
                        reinterpret_cast<const char*>(batch_srcs[k]),
                        batch_sizes[k])) {
                    batch_dsts.clear();
                    batch_srcs.clear();
                    batch_sizes.clear();
                    return false;
                }
            }
            batch_dsts.clear();
            batch_srcs.clear();
            batch_sizes.clear();
            return true;
        }
        if (cu_rc != CUDA_SUCCESS) {
            LOG(ERROR) << "KVCS cuMemcpyBatchAsync failed, device="
                       << batch_device << ", count=" << batch_dsts.size()
                       << ", fail_idx=" << fail_idx << ", rc=" << cu_rc;
            batch_dsts.clear();
            batch_srcs.clear();
            batch_sizes.clear();
            return false;
        }
        slot->pending = true;
        batch_dsts.clear();
        batch_srcs.clear();
        batch_sizes.clear();
        return true;
    };
    for (size_t i = 0; i < request.slices.size(); ++i) {
        const auto& slice = request.slices[i];
        const int device = request.device_ids[i];
        if (device < 0) {
            if (use_batch_async && !flush_batch()) return false;
            std::memcpy(slice.ptr, src, slice.size);
            src += slice.size;
            continue;
        }
        // Coalesce contiguous slices targeting the same GPU into one H2D DMA.
        void* dst_ptr = slice.ptr;
        size_t total_bytes = slice.size;
        while (i + 1 < request.slices.size() &&
               request.device_ids[i + 1] == device &&
               reinterpret_cast<uintptr_t>(dst_ptr) + total_bytes ==
                   reinterpret_cast<uintptr_t>(request.slices[i + 1].ptr)) {
            total_bytes += request.slices[++i].size;
        }
        if (use_batch_async) {
            if (!batch_dsts.empty() && device != batch_device) {
                if (!flush_batch()) return false;
            }
            batch_device = device;
            batch_dsts.push_back(reinterpret_cast<CUdeviceptr>(dst_ptr));
            batch_srcs.push_back(reinterpret_cast<CUdeviceptr>(src));
            batch_sizes.push_back(total_bytes);
        } else if (!submit_one(device, dst_ptr, src, total_bytes)) {
            return false;
        }
        src += total_bytes;
    }
    if (use_batch_async && !flush_batch()) return false;
    return context.Restore();
#else
    (void)copy;
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    for (const auto& slice : request.slices) {
        if (!runtime.CopyFromHost(slice.ptr, src, slice.size)) return false;
        src += slice.size;
    }
#endif
    return true;
}

#ifdef USE_CUDA
bool PrepareScatter(KvcsIoRequest& request, CudaRangeCache& range_cache) {
    request.device_ids.reserve(request.slices.size());
    for (const auto& slice : request.slices) {
        const int cached_device = range_cache.Lookup(
            reinterpret_cast<uintptr_t>(slice.ptr), slice.size);
        if (cached_device >= 0) {
            request.host_registration = &kCudaHostRegistration;
            request.device_ids.push_back(cached_device);
            continue;
        }
        cudaPointerAttributes attr{};
        const auto rc = cudaPointerGetAttributes(&attr, slice.ptr);
        if (rc == cudaErrorNoDevice) {
            // No device is visible to this process, so these are host slices.
            // Other CUDA errors do not establish that a pointer is host memory.
            cudaGetLastError();
            request.device_ids.assign(request.slices.size(), -1);
            break;
        }
        if (rc != cudaSuccess) {
            LOG(ERROR) << "KVCS destination lookup failed: "
                       << cudaGetErrorString(rc);
            return false;
        }
        int device = -1;
        if (attr.type == cudaMemoryTypeDevice ||
            attr.type == cudaMemoryTypeManaged) {
            if (attr.device < 0) return false;
            device = attr.device;
            request.host_registration = &kCudaHostRegistration;
            if (attr.type == cudaMemoryTypeDevice) {
                range_cache.TryInsert(slice.ptr, slice.size, device);
            }
        }
        request.device_ids.push_back(device);
    }
    request.scatter = ScatterFromHost;
    return true;
}
#else
bool PrepareScatter(KvcsIoRequest& request) {
    request.scatter = ScatterFromHost;
    return true;
}
#endif

template <typename T>
std::vector<tl::expected<T, ErrorCode>> Errors(size_t count, ErrorCode error) {
    std::vector<tl::expected<T, ErrorCode>> results;
    results.reserve(count);
    for (size_t i = 0; i < count; ++i)
        results.emplace_back(tl::make_unexpected(error));
    return results;
}

template <typename T, typename Call, typename Convert>
void RunKvcsBatch(const std::vector<size_t>& request_indices,
                  std::vector<tl::expected<T, ErrorCode>>& results, Call&& call,
                  Convert&& convert) {
    if (request_indices.empty()) return;
    try {
        auto driver_results = call();
        if (driver_results.size() != request_indices.size()) {
            for (size_t index : request_indices)
                results[index] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            return;
        }
        for (size_t i = 0; i < driver_results.size(); ++i) {
            results[request_indices[i]] =
                convert(std::move(driver_results[i]), request_indices[i]);
        }
    } catch (...) {
        for (size_t index : request_indices)
            results[index] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

}  // namespace

KvcsObjectStorageAdapter::KvcsObjectStorageAdapter(
    std::unique_ptr<KvcsDriver> driver)
    : driver_(std::move(driver)) {}

KvcsObjectStorageAdapter::~KvcsObjectStorageAdapter() = default;

bool KvcsObjectStorageAdapter::SupportsScatterRead() const {
    return Environ::ReadOr(KvcsEnvironmentVariables::MOONCAKE_KVCS_IOV_READ,
                           false);
}

tl::expected<ObjectKey, ErrorCode> KvcsObjectStorageAdapter::EncodeKey(
    std::string_view logical_key) const {
    if (logical_key.empty() || !driver_)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    auto encoded = EncodeKvcsKey(logical_key);
    if (!IsKvcsKeyStringSafe(encoded, driver_->MaxKeySize()))
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    return encoded;
}

tl::expected<void, ErrorCode> KvcsObjectStorageAdapter::Init() {
    if (initialized_) return {};
    auto index = LoadKvcsMountpointIndex();
    if (!index) return tl::make_unexpected(index.error());
    if (!driver_) {
        auto driver = CreateKvcsLowLevelDriver(*index);
        if (!driver) return tl::make_unexpected(driver.error());
        driver_ = std::move(*driver);
    }
    if (!driver_) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    auto init = driver_->Init();
    if (!init) return init;
    if (driver_->MaxValueSize() == 0 || driver_->MaxKeySize() == 0 ||
        driver_->MaxKeySize() > kKvcsMaxKeySize)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    initialized_ = true;
    LOG(INFO) << "KVCS Low Level mountpoint_index=" << *index;
    return {};
}

tl::expected<void, ErrorCode> KvcsObjectStorageAdapter::Put(
    const std::string& key, std::span<const char> data) {
    iovec iov{const_cast<char*>(data.data()), data.size()};
    return PutV(key, &iov, 1);
}

tl::expected<void, ErrorCode> KvcsObjectStorageAdapter::PutV(
    const std::string& key, const iovec* iov, int iovcnt) {
    auto results = PutBatch({{key, iov, iovcnt}});
    return std::move(results.front());
}

std::vector<tl::expected<void, ErrorCode>> KvcsObjectStorageAdapter::PutBatch(
    const std::vector<ObjectPutRequest>& requests) {
    if (!initialized_)
        return Errors<void>(requests.size(), ErrorCode::INTERNAL_ERROR);
    ObjectStorageIoResults results(requests.size());
    std::vector<KvcsIoRequest> puts;
    std::vector<size_t> put_indices;
    puts.reserve(requests.size());
    put_indices.reserve(requests.size());
    std::unordered_set<std::string> keys;
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        if (request.may_have_written) *request.may_have_written = false;
        if (!request.iov || request.iovcnt <= 0) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        auto key = EncodeKey(request.logical_key);
        if (!key) {
            results[i] = tl::make_unexpected(key.error());
            continue;
        }
        std::vector<Slice> slices;
        slices.reserve(static_cast<size_t>(request.iovcnt));
        uint64_t size = 0;
        bool valid = true;
        for (int j = 0; j < request.iovcnt; ++j) {
            const auto& iov = request.iov[j];
            if (!iov.iov_base || iov.iov_len == 0) {
                valid = false;
                break;
            }
            if (iov.iov_len > driver_->MaxValueSize() - size) {
                LOG_FIRST_N(ERROR, 10)
                    << "KVCS put size exceeds max_value_size "
                    << driver_->MaxValueSize() << " (key=" << request.logical_key
                    << ", accumulated=" << size << ", iov_len=" << iov.iov_len
                    << "); increase MOONCAKE_KVCS_MAX_VALUE_SIZE";
                valid = false;
                break;
            }
            size += iov.iov_len;
            slices.push_back({iov.iov_base, iov.iov_len});
        }
        if (!valid || size == 0) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        if (!keys.insert(*key).second) {
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        puts.push_back({std::move(*key), std::move(slices), size});
        put_indices.push_back(i);
    }

    auto query = [&](const auto& indices, const auto& batch,
                     bool map_mismatch_to_invalid) {
        RunKvcsBatch<void>(
            indices, results, [&] { return driver_->BatchQuery(batch); },
            [map_mismatch_to_invalid](
                auto result, size_t) -> tl::expected<void, ErrorCode> {
                if (map_mismatch_to_invalid && !result &&
                    result.error() == ErrorCode::DFS_PARTIAL_WRITE)
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                return result;
            });
    };
    query(put_indices, puts, false);

    std::vector<KvcsIoRequest> pending;
    size_t reused = 0;
    std::vector<size_t> pending_indices;
    for (size_t i = 0; i < puts.size(); ++i) {
        const auto index = put_indices[i];
        if (results[index]) ++reused;
        // Forward only missing keys and size-mismatched / corrupt-header probes
        // (DFS_PARTIAL_WRITE) to BatchPut: on a truncated disk chunk EFC evicts
        // the broken object and returns -EAGAIN (REPLICA_IS_NOT_READY, so it
        // fails without publishing metadata or tripping the circuit breaker),
        // whereas on a real complete object with a different size EFC returns
        // -EEXIST and the post-put probe below rejects it with INVALID_PARAMS.
        // Ordinary parameter errors (INVALID_PARAMS) never enter BatchPut.
        const bool should_put =
            !results[index] &&
            (results[index].error() == ErrorCode::OBJECT_NOT_FOUND ||
             results[index].error() == ErrorCode::DFS_PARTIAL_WRITE);
        if (!should_put) continue;
        pending.push_back(std::move(puts[i]));
        pending_indices.push_back(index);
        if (auto* flag = requests[index].may_have_written) *flag = true;
    }
    RunKvcsBatch<void>(
        pending_indices, results, [&] { return driver_->BatchPut(pending); },
        [](auto result, size_t) { return result; });

    // A competing immutable write may have won between query and create.
    uint64_t written = 0;
    puts.clear();
    put_indices.clear();
    for (size_t i = 0; i < pending.size(); ++i) {
        const auto index = pending_indices[i];
        if (results[index]) written += pending[i].size;
        if (results[index] ||
            results[index].error() != ErrorCode::OBJECT_ALREADY_EXISTS)
            continue;
        if (auto* flag = requests[index].may_have_written) *flag = false;
        puts.push_back(std::move(pending[i]));
        put_indices.push_back(index);
    }
    query(put_indices, puts, true);
    VLOG(1) << "action=kvcs_put, reused=" << reused
            << ", written_bytes=" << written << ", conflicts=" << puts.size();
    return results;
}

tl::expected<size_t, ErrorCode> KvcsObjectStorageAdapter::Get(
    const std::string& key, void* buf, size_t len) {
    auto results = GetBatch({{key, buf, len}});
    return std::move(results.front());
}

std::vector<tl::expected<size_t, ErrorCode>> KvcsObjectStorageAdapter::GetBatch(
    const std::vector<ObjectGetRequest>& requests) {
    return GetBatchWithDeadline(requests, 0);
}

std::vector<tl::expected<size_t, ErrorCode>>
KvcsObjectStorageAdapter::GetBatchWithDeadline(
    const std::vector<ObjectGetRequest>& requests, int64_t deadline_ns) {
    if (!initialized_)
        return Errors<size_t>(requests.size(), ErrorCode::INTERNAL_ERROR);
    std::vector<tl::expected<size_t, ErrorCode>> results(requests.size());
    std::vector<KvcsIoRequest> gets;
    std::vector<size_t> get_indices;
    gets.reserve(requests.size());
    get_indices.reserve(requests.size());
#ifdef USE_CUDA
    CudaRangeCache cuda_range_cache;
#endif
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        auto key = EncodeKey(request.logical_key);
        if (!key || (!request.buffer && request.destinations.empty()) ||
            request.size == 0) {
            results[i] = tl::make_unexpected(key ? ErrorCode::INVALID_PARAMS
                                                 : key.error());
            continue;
        }
        if (request.size > driver_->MaxValueSize()) {
            LOG_FIRST_N(ERROR, 10)
                << "KVCS get size " << request.size
                << " exceeds max_value_size " << driver_->MaxValueSize()
                << " (key=" << request.logical_key
                << "); increase MOONCAKE_KVCS_MAX_VALUE_SIZE";
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        KvcsIoRequest get{std::move(*key), {}, request.size, request.on_ready};
        if (request.destinations.empty()) {
            get.slices.push_back({request.buffer, request.size});
        } else {
            size_t remaining = request.size;
            for (const auto& slice : request.destinations) {
                if (!remaining) break;
                if (!slice.size) continue;
                const size_t bytes = std::min(remaining, slice.size);
                if (!slice.ptr ||
                    bytes >
                        UINTPTR_MAX - reinterpret_cast<uintptr_t>(slice.ptr))
                    break;
                get.slices.push_back({slice.ptr, bytes});
                remaining -= bytes;
            }
            if (remaining) {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
#ifdef USE_CUDA
            if (!PrepareScatter(get, cuda_range_cache)) {
#else
            if (!PrepareScatter(get)) {
#endif
                results[i] = tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
                continue;
            }
        }
        gets.push_back(std::move(get));
        get_indices.push_back(i);
    }
    RunKvcsBatch<size_t>(
        get_indices, results,
        [&] { return driver_->BatchGet(gets, deadline_ns); },
        [&](auto result,
            size_t request_index) -> tl::expected<size_t, ErrorCode> {
            if (!result) return tl::make_unexpected(result.error());
            return requests[request_index].size;
        });
    return results;
}

tl::expected<bool, ErrorCode> KvcsObjectStorageAdapter::Exists(
    const std::string& key) {
    return Exists(key, 0);
}

tl::expected<bool, ErrorCode> KvcsObjectStorageAdapter::Exists(
    const std::string& key, size_t expected_size) {
    if (!initialized_) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    auto encoded = EncodeKey(key);
    if (!encoded) return tl::make_unexpected(encoded.error());
    KvcsIoRequest request{std::move(*encoded), {}, expected_size};
    auto results = driver_->BatchQuery({&request, 1});
    if (results.size() != 1)
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    if (results.front()) return true;
    if (results.front().error() == ErrorCode::OBJECT_NOT_FOUND) return false;
    return tl::make_unexpected(results.front().error());
}

tl::expected<void, ErrorCode> KvcsObjectStorageAdapter::Delete(
    const std::string& key) {
    const std::array<std::string, 1> keys{key};
    auto result = DeleteBatch(keys);
    return std::move(result.front());
}

ObjectStorageIoResults KvcsObjectStorageAdapter::DeleteBatch(
    std::span<const std::string> keys) {
    if (!initialized_)
        return Errors<void>(keys.size(), ErrorCode::INTERNAL_ERROR);
    ObjectStorageIoResults results(keys.size());
    std::vector<ObjectKey> encoded_keys;
    std::vector<size_t> delete_indices;
    encoded_keys.reserve(keys.size());
    delete_indices.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto encoded = EncodeKey(keys[i]);
        if (!encoded) {
            results[i] = tl::make_unexpected(encoded.error());
            continue;
        }
        encoded_keys.push_back(std::move(*encoded));
        delete_indices.push_back(i);
    }
    RunKvcsBatch<void>(
        delete_indices, results,
        [&] { return driver_->BatchDelete(encoded_keys); },
        [](auto result, size_t) { return result; });
    return results;
}

tl::expected<std::vector<KeyInfo>, ErrorCode>
KvcsObjectStorageAdapter::ListKeys() {
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
}

}  // namespace mooncake
