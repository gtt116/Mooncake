// Fake the public SDK boundary; exercise the production driver without EFC.
#include <kvcs_capi.h>
#include <gtest/gtest.h>

#include <array>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "storage/distributed/kvcs/kvcs_capi_driver.h"
#include "storage/distributed/kvcs/kvcs_scatter.h"
#ifdef USE_CUDA
#include <cuda.h>
#include <cuda_runtime.h>
#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"
#endif

namespace {
struct FakeSdk {
    char region[4] = {'d', 'a', 't', 'a'};
    int queries = 0, pins = 0, unpins = 0, destroyed = 0, copies = 0;
    int batch_size_calls = 0;
    int batch_query_calls = 0;
    int batch_size_rc = 0;
    int batch_size_override_status = 0;
    bool use_batch_size_override = false;
    int fallbacks = 0;
    int fallback_error = 0;
    bool expire_after_fallback = false;
    std::vector<int> fallback_counts;
    std::vector<size_t> fallback_bytes;
    int64_t deadline = 0;
    bool unpin_fails = false;
    bool pin_fails = false;
    bool copy_fails = false;
    bool finish_fails = false;
    bool pending = false;
#ifdef USE_CUDA
    const mooncake::KvcsHostRegistration* cuda_registration = nullptr;
    cudaError_t unpin_result = cudaSuccess;
#endif
    std::vector<std::string> events;
} sdk;

#ifdef USE_CUDA
struct FakeCuda {
    std::array<bool, 4> active{};
    std::unordered_map<const void*, int> devices;
    std::vector<int> registered, unregistered, destroyed;
    CUresult save_error = CUDA_SUCCESS;
    int restore_failures = 0;
    cudaError_t select_error = cudaSuccess;
    cudaError_t copy_error = cudaSuccess;
    cudaError_t wait_error = cudaSuccess;
    cudaError_t register_error = cudaSuccess;
} cuda_state;
thread_local CUcontext current = nullptr;
CUcontext Context(int device) {
    return reinterpret_cast<CUcontext>(static_cast<uintptr_t>(device + 1));
}
int CurrentDevice() {
    return current ? static_cast<int>(reinterpret_cast<uintptr_t>(current)) - 1
                   : 0;
}
#endif

const mooncake::KvcsHostRegistration registration{
    [](void*, size_t, int) {
        ++sdk.pins;
        return !sdk.pin_fails;
    },
    [](void*, int device) {
        ++sdk.unpins;
        sdk.events.push_back("unpin");
#ifdef USE_CUDA
        if (sdk.cuda_registration)
            return sdk.cuda_registration->unpin(sdk.region, device);
#endif
        return !sdk.unpin_fails;
    }};

bool Copy(mooncake::KvcsScatterCopy& context,
          const mooncake::KvcsIoRequest& request, const void* source) {
    ++sdk.copies;
    context.finish_ = [](mooncake::KvcsScatterCopy&) noexcept {
        return mooncake::KvcsScatterCopy::Completion{!sdk.finish_fails,
                                                     !sdk.pending};
    };
    context.destroy_ = [](mooncake::KvcsScatterCopy&) noexcept {
        sdk.events.push_back("streams");
    };
    if (sdk.copy_fails) return false;
    auto* src = static_cast<const char*>(source);
    for (const auto& slice : request.slices) {
        std::memcpy(slice.ptr, src, slice.size);
        src += slice.size;
    }
    return true;
}

class KvcsCapiScatterTest : public ::testing::Test {
   protected:
    void SetUp() override {
        sdk = FakeSdk{};
#ifdef USE_CUDA
        cuda_state = FakeCuda{};
        current = nullptr;
#endif
        for (const auto* name :
             {"MOONCAKE_KVCS_PIN_GET_IOV", "MOONCAKE_KVCS_READ_WINDOW",
              "MOONCAKE_KVCS_MAX_VALUE_SIZE",
              "MOONCAKE_KVCS_MAX_KEYS_PER_BATCH"}) {
            const char* value = std::getenv(name);
            saved.emplace_back(
                name, value ? std::optional<std::string>(value) : std::nullopt);
        }
        setenv("MOONCAKE_KVCS_PIN_GET_IOV", "true", 1);
        setenv("MOONCAKE_KVCS_READ_WINDOW", "1", 1);
        setenv("MOONCAKE_KVCS_MAX_VALUE_SIZE", "4194304", 1);
        setenv("MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", "8", 1);
    }
    void TearDown() override {
        for (const auto& [name, value] : saved) {
            if (value)
                setenv(name.c_str(), value->c_str(), 1);
            else
                unsetenv(name.c_str());
        }
    }
    std::vector<std::pair<std::string, std::optional<std::string>>> saved;
};
}  // namespace

extern "C" {
#ifdef USE_CUDA
// Model CUDA 12 device selection and thread-local contexts without a GPU.
CUresult cuCtxGetCurrent(CUcontext* context) {
    *context = current;
    return cuda_state.save_error;
}
CUresult cuCtxSetCurrent(CUcontext context) {
    if (cuda_state.restore_failures > 0) {
        --cuda_state.restore_failures;
        return CUDA_ERROR_UNKNOWN;
    }
    current = context;
    return CUDA_SUCCESS;
}
cudaError_t cudaGetDevice(int* device) {
    *device = CurrentDevice();
    return cudaSuccess;
}
cudaError_t cudaSetDevice(int device) {
    if (cuda_state.select_error != cudaSuccess) return cuda_state.select_error;
    if (device < 0 || device >= 4) return cudaErrorInvalidDevice;
    cuda_state.active[device] = true;
    current = Context(device);
    return cudaSuccess;
}
cudaError_t cudaPointerGetAttributes(cudaPointerAttributes* attr,
                                     const void* pointer) {
    *attr = {};
    const auto it = cuda_state.devices.find(pointer);
    attr->device = it == cuda_state.devices.end() ? 0 : it->second;
    attr->type = attr->device < 0 ? cudaMemoryTypeHost : cudaMemoryTypeDevice;
    return cudaSuccess;
}
cudaError_t cudaHostRegister(void* base, size_t size, unsigned int flags) {
    EXPECT_EQ(base, sdk.region);
    EXPECT_EQ(size, sizeof(sdk.region));
    EXPECT_EQ(flags, cudaHostRegisterPortable);
    if (!current) cudaSetDevice(0);
    cuda_state.registered.push_back(CurrentDevice());
    return cuda_state.register_error;
}
cudaError_t cudaHostUnregister(void* base) {
    EXPECT_EQ(base, sdk.region);
    if (!current) cudaSetDevice(0);
    cuda_state.unregistered.push_back(CurrentDevice());
    return sdk.unpin_result;
}
cudaError_t cudaStreamCreateWithFlags(cudaStream_t* stream, unsigned int) {
    *stream = reinterpret_cast<cudaStream_t>(current);
    return cudaSuccess;
}
cudaError_t cudaStreamSynchronize(cudaStream_t stream) {
    EXPECT_EQ(reinterpret_cast<CUcontext>(stream), current);
    return cuda_state.wait_error;
}
cudaError_t cudaStreamDestroy(cudaStream_t stream) {
    EXPECT_EQ(reinterpret_cast<CUcontext>(stream), current);
    cuda_state.destroyed.push_back(CurrentDevice());
    return cudaSuccess;
}
cudaError_t cudaMemcpyAsync(void* dst, const void* src, size_t size,
                            cudaMemcpyKind kind, cudaStream_t stream) {
    EXPECT_EQ(reinterpret_cast<CUcontext>(stream), current);
    EXPECT_EQ(kind, cudaMemcpyHostToDevice);
    EXPECT_EQ(CurrentDevice(), cuda_state.devices.at(dst));
    if (cuda_state.copy_error != cudaSuccess) return cuda_state.copy_error;
    std::memcpy(dst, src, size);
    return cudaSuccess;
}
#endif
kvcs_ll_client_t* kvcs_ll_create(const kvcs_ll_config_t*) {
    return reinterpret_cast<kvcs_ll_client_t*>(&sdk);
}
void kvcs_ll_client_destroy(kvcs_ll_client_t*) {
    ++sdk.destroyed;
    sdk.events.push_back("destroy");
}
#if defined(MOONCAKE_HAVE_KVCS_IOV_REGIONS) && \
    !defined(MOONCAKE_KVCS_TEST_NO_REGION_SYMBOL)
int kvcs_ll_get_iov_regions(kvcs_ll_client_t*, kvcs_worker_type_t type,
                            const kvcs_iov_region_t** regions, size_t* count) {
    EXPECT_EQ(type, KVCS_WORKER_GET);
    ++sdk.queries;
    static const kvcs_iov_region_t region{sdk.region, sizeof(sdk.region)};
    *regions = &region;
    *count = 1;
    return 0;
}
#endif
int kvcs_ll_batch_get(kvcs_ll_client_t*, const kvcs_ll_get_item_t* items, int n,
                      kvcs_mem_construct_fn_t receive, void* context,
                      int64_t deadline, const kvcs_ll_batch_opts_t*) {
    sdk.deadline = deadline;
    std::vector<const void*> data(n, sdk.region);
    std::vector<size_t> lengths(n, 4);
    std::vector<int> statuses(n, 0);
    for (int i = 0; i < n; ++i) {
        const std::string key(items[i].key);
        if (key == "hit" || key == "mc1:686974" || key == "short")
            statuses[i] = 4;
        if (key == "short") lengths[i] = 3;
    }
    receive(n, data.data(), lengths.data(), statuses.data(), context);
    receive(n, data.data(), lengths.data(), statuses.data(), context);
    return 0;
}
int kvcs_ll_batch_get_into(kvcs_ll_client_t*, const kvcs_ll_get_item_t* items,
                           int n, void* const* buffers,
                           const size_t* capacities, int* statuses,
                           size_t* lengths, int64_t deadline,
                           const kvcs_ll_batch_opts_t*) {
    EXPECT_EQ(deadline, sdk.deadline);
    sdk.fallback_counts.push_back(n);
    size_t bytes = 0;
    for (int i = 0; i < n; ++i) bytes += capacities[i];
    sdk.fallback_bytes.push_back(bytes);
    if (sdk.fallback_error) return sdk.fallback_error;
    if (sdk.expire_after_fallback) {
        while (std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
                   .count() < deadline)
            std::this_thread::yield();
    }
    for (int i = 0; i < n; ++i) {
        ++sdk.fallbacks;
        const std::string key(items[i].key);
        EXPECT_NE(key, "hit");
        if (key == "late" || key == "late-short") {
            EXPECT_GE(capacities[i], 4);
            std::memcpy(buffers[i], sdk.region, 4);
            statuses[i] = 4;
            lengths[i] = key == "late-short" ? 3 : 4;
        } else if (key == "sized") {
            std::memset(buffers[i], 'x', capacities[i]);
            statuses[i] = 1;
            lengths[i] = capacities[i];
        } else {
            statuses[i] = key == "timeout" ? -ETIMEDOUT : 0;
            lengths[i] = 0;
        }
    }
    return 0;
}
int kvcs_ll_batch_put(kvcs_ll_client_t*, const kvcs_ll_put_item_t* items, int n,
                      kvcs_put_result_t* results_out, int, int64_t,
                      const kvcs_ll_batch_opts_t*) {
    if (n > 0 && std::string(items[0].key) == "evict-again") {
        for (int i = 0; i < n; ++i) {
            results_out[i] = {};
            results_out[i].status = -EAGAIN;
        }
        return 0;
    }
    return -KVCS_UNAVAILABLE;
}
int kvcs_ll_batch_delete(kvcs_ll_client_t*, const char* const*, int, int*, int,
                         int64_t, const kvcs_ll_batch_opts_t*) {
    return -KVCS_UNAVAILABLE;
}
#ifdef MOONCAKE_HAVE_KVCS_BATCH_SIZE
int kvcs_ll_batch_size(kvcs_ll_client_t*, const char* const* keys, int n,
                       kvcs_size_result_t* results_out, int, int64_t,
                       const kvcs_ll_batch_opts_t*) {
    ++sdk.batch_size_calls;
    if (sdk.batch_size_rc != 0) return sdk.batch_size_rc;
    for (int i = 0; i < n; ++i) {
        if (sdk.use_batch_size_override) {
            results_out[i] = {sdk.batch_size_override_status, 0};
            continue;
        }
        const std::string key(keys[i]);
        if (key == "exact") {
            results_out[i] = {0, 4};
        } else if (key == "short") {
            results_out[i] = {0, 3};
        } else if (key == "over") {
            results_out[i] = {0, 5};
        } else if (key == "zero") {
            results_out[i] = {0, 0};
        } else if (key == "negative") {
            results_out[i] = {0, -1};
        } else if (key == "badmsg") {
            results_out[i] = {-EBADMSG, 0};
        } else if (key == "einval") {
            results_out[i] = {-EINVAL, 0};
        } else if (key == "unsupported") {
            results_out[i] = {-ENOTSUP, 0};
        } else if (key == "missing") {
            results_out[i] = {-ENOENT, 0};
        } else if (key == "again") {
            results_out[i] = {-EAGAIN, 0};
        } else if (key == "timeout") {
            results_out[i] = {-ETIMEDOUT, 0};
        } else {
            results_out[i] = {-ENOENT, 0};
        }
    }
    return 0;
}
#endif
int kvcs_ll_batch_query(kvcs_ll_client_t*, const char* const* keys, int n,
                        kvcs_query_result_t* results_out, int, int64_t,
                        const kvcs_ll_batch_opts_t*) {
    ++sdk.batch_query_calls;
    for (int i = 0; i < n; ++i) {
        std::memset(&results_out[i], 0, sizeof(results_out[i]));
        const std::string key(keys[i]);
        if (key == "exact") {
            std::strncpy(results_out[i].status, "ok",
                         sizeof(results_out[i].status) - 1);
            results_out[i].total_size = 4;
        } else if (key == "short" || key == "badmsg" || key == "unsupported") {
            std::strncpy(results_out[i].status, "ok",
                         sizeof(results_out[i].status) - 1);
            results_out[i].total_size = 0;
        } else {
            std::strncpy(results_out[i].status, "not_found",
                         sizeof(results_out[i].status) - 1);
        }
    }
    return n;
}
void kvcs_query_result_free(kvcs_query_result_t*, int) {}
int kvcs_ll_mp_stat(kvcs_ll_client_t*, kvcs_mountpoint_stat_t*, int, int*,
                    int64_t) {
    return -KVCS_UNAVAILABLE;
}
}  // extern "C"

namespace {
using namespace mooncake;

TEST_F(KvcsCapiScatterTest, ResolvesPendingOnlyAndPreservesErrorsAndDeadline) {
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());
    std::array<std::array<char, 4>, 6> outputs{};
    std::vector<KvcsIoRequest> requests;
    const std::array<const char*, 6> keys{"hit",     "miss",  "late",
                                          "timeout", "short", "late-short"};
    std::array<int, 6> notifications{};
    for (size_t i = 0; i < keys.size(); ++i) {
        requests.push_back({keys[i],
                            {{outputs[i].data(), 4}},
                            4,
                            {},
                            Copy,
                            {},
                            &registration});
        requests.back().on_ready = [&, i] {
            EXPECT_EQ(std::string(outputs[i].data(), 4), "data");
            EXPECT_FALSE(sdk.pending);
            ++notifications[i];
        };
    }
    const auto results = (*driver)->BatchGet(requests);
    ASSERT_EQ(results.size(), keys.size());
    EXPECT_TRUE(results[0]);
    EXPECT_TRUE(results[2]);
    EXPECT_EQ(results[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(results[3].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(results[4].error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(results[5].error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(notifications, (std::array<int, 6>{1, 0, 1, 0, 0, 0}));
    EXPECT_EQ(sdk.fallbacks, 4);
    EXPECT_EQ(sdk.fallback_counts, (std::vector<int>{4}));
    EXPECT_EQ(sdk.copies, 2);
    EXPECT_EQ(std::string(outputs[0].data(), 4), "data");
    EXPECT_EQ(std::string(outputs[2].data(), 4), "data");
}

TEST_F(KvcsCapiScatterTest, BoundsFallbackBuffersAndPreservesOrder) {
    setenv("MOONCAKE_KVCS_MAX_VALUE_SIZE", "8", 1);
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());
    const std::array<size_t, 5> sizes{4, 4, 8, 5, 4};
    std::array<std::array<char, 10>, 5> outputs;
    std::vector<KvcsIoRequest> requests;
    for (size_t i = 0; i < sizes.size(); ++i) {
        outputs[i].fill('?');
        requests.push_back(
            {"sized", {{outputs[i].data() + 1, sizes[i]}}, sizes[i], {}, Copy});
    }
    const auto results = (*driver)->BatchGet(requests);
    ASSERT_EQ(results.size(), sizes.size());
    for (size_t i = 0; i < sizes.size(); ++i) {
        EXPECT_TRUE(results[i]);
        EXPECT_EQ(std::string(outputs[i].data() + 1, sizes[i]),
                  std::string(sizes[i], 'x'));
        EXPECT_EQ(outputs[i].front(), '?');
        EXPECT_EQ(outputs[i][sizes[i] + 1], '?');
    }
    EXPECT_EQ(sdk.fallback_counts, (std::vector<int>{2, 1, 1, 1}));
    EXPECT_EQ(sdk.fallback_bytes, (std::vector<size_t>{8, 8, 5, 4}));
}

TEST_F(KvcsCapiScatterTest, FallbackCallErrorAffectsOnlyPendingItems) {
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());
    sdk.fallback_error = -KVCS_UNAVAILABLE;
    std::array<std::array<char, 4>, 3> outputs{};
    const std::array<KvcsIoRequest, 3> requests{{
        {"late", {{outputs[0].data(), 4}}, 4, {}, Copy},
        {"hit", {{outputs[1].data(), 4}}, 4, {}, Copy},
        {"miss", {{outputs[2].data(), 4}}, 4, {}, Copy},
    }};
    const auto results = (*driver)->BatchGet(requests);
    ASSERT_EQ(results.size(), 3);
    EXPECT_EQ(results[0].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_TRUE(results[1]);
    EXPECT_EQ(results[2].error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(sdk.fallback_counts, (std::vector<int>{2}));
    EXPECT_EQ(sdk.copies, 1);
    EXPECT_EQ(std::string(outputs[1].data(), 4), "data");
}

TEST_F(KvcsCapiScatterTest, ExpiredDeadlineSkipsRemainingFallbackGroups) {
    setenv("MOONCAKE_KVCS_MAX_VALUE_SIZE", "8", 1);
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());
    sdk.expire_after_fallback = true;
    std::array<std::array<char, 4>, 3> outputs{};
    std::vector<KvcsIoRequest> requests;
    for (auto& output : outputs)
        requests.push_back({"late", {{output.data(), 4}}, 4, {}, Copy});
    const auto deadline =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch() +
            std::chrono::seconds(1))
            .count();
    const auto results = (*driver)->BatchGet(requests, deadline);
    ASSERT_EQ(results.size(), 3);
    EXPECT_TRUE(results[0]);
    EXPECT_TRUE(results[1]);
    EXPECT_EQ(results[2].error(), ErrorCode::KVCS_GET_BUDGET_EXHAUSTED);
    EXPECT_EQ(sdk.fallback_counts, (std::vector<int>{2}));
    EXPECT_EQ(sdk.copies, 2);
}

TEST_F(KvcsCapiScatterTest, RegistersOnceAndDestroysStreamsBeforeSdkMappings) {
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());
    char output[4];
    const KvcsIoRequest request{"hit", {{output, 4}}, 4, {}, Copy,
                                {0},   &registration};
    EXPECT_TRUE((*driver)->BatchGet({&request, 1})[0]);
    EXPECT_TRUE((*driver)->BatchGet({&request, 1})[0]);
    driver->reset();
#if defined(MOONCAKE_HAVE_KVCS_IOV_REGIONS) && \
    !defined(MOONCAKE_KVCS_TEST_NO_REGION_SYMBOL)
    EXPECT_EQ(sdk.queries, 1);
    EXPECT_EQ(sdk.pins, 1);
    EXPECT_EQ(sdk.unpins, 1);
    EXPECT_EQ(sdk.events,
              (std::vector<std::string>{"streams", "unpin", "destroy"}));
#else
    EXPECT_EQ(sdk.pins, 0);
    EXPECT_EQ(sdk.events, (std::vector<std::string>{"streams", "destroy"}));
#endif
    EXPECT_EQ(sdk.destroyed, 1);
}


TEST_F(KvcsCapiScatterTest, ProbeDriverUsesLightweightConfig) {
    setenv("MOONCAKE_KVCS_MAX_VALUE_SIZE", "33554432", 1);
    setenv("MOONCAKE_KVCS_GET_WORKERS", "8", 1);
    setenv("MOONCAKE_KVCS_SET_WORKERS", "8", 1);
    auto driver = CreateKvcsLowLevelDriver(0, /*probe=*/true);
    unsetenv("MOONCAKE_KVCS_MAX_VALUE_SIZE");
    unsetenv("MOONCAKE_KVCS_GET_WORKERS");
    unsetenv("MOONCAKE_KVCS_SET_WORKERS");
    ASSERT_TRUE(driver);
    EXPECT_EQ((*driver)->MaxValueSize(), 4096U);
    ASSERT_TRUE((*driver)->Init());
}

TEST_F(KvcsCapiScatterTest, CopyFailureIsNotRetriedOrReportedAsMiss) {
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());
    sdk.copy_fails = true;
    char output[4];
    int notifications = 0;
    const KvcsIoRequest request{
        "hit", {{output, 4}}, 4, [&] { ++notifications; }, Copy};
    auto results = (*driver)->BatchGet({&request, 1});
    EXPECT_EQ(notifications, 0);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(sdk.copies, 1);
    EXPECT_EQ(sdk.fallbacks, 0);
}

TEST_F(KvcsCapiScatterTest, SuccessfulDrainReleasesPreviouslyFailedContext) {
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());
    sdk.finish_fails = true;
    sdk.pending = true;
    char output[4];
    const KvcsIoRequest request{"hit", {{output, 4}}, 4, {}, Copy,
                                {0},   &registration};
    const auto results = (*driver)->BatchGet({&request, 1});
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::TRANSFER_FAIL);
    sdk.finish_fails = false;
    sdk.pending = false;
    driver->reset();
    EXPECT_EQ(sdk.destroyed, 1);
    EXPECT_EQ(sdk.unpins, sdk.pins);
}

TEST_F(KvcsCapiScatterTest, RestoreFailureDoesNotRetainCompletedCopies) {
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());
    // Model successful synchronization followed by failed device restoration.
    sdk.finish_fails = true;
    char output[4];
    const KvcsIoRequest request{"hit", {{output, 4}}, 4, {}, Copy,
                                {0},   &registration};
    const auto results = (*driver)->BatchGet({&request, 1});
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::TRANSFER_FAIL);
    driver->reset();
    EXPECT_EQ(sdk.destroyed, 1);
    EXPECT_EQ(sdk.unpins, sdk.pins);
}

#ifdef USE_CUDA
class KvcsCudaContextTest : public KvcsCapiScatterTest,
                            public ::testing::WithParamInterface<bool> {};

TEST_P(KvcsCudaContextTest, PreservesWorkerContextAndAvoidsDeviceZero) {
    if (!GetParam()) setenv("MOONCAKE_KVCS_PIN_GET_IOV", "false", 1);
    auto adapter = std::make_unique<KvcsObjectStorageAdapter>();
    ASSERT_TRUE(adapter->Init());
    char output[4]{};
    cuda_state.devices[output] = 1;
    cuda_state.devices[output + 2] = 2;
    const std::array<Slice, 2> slices{{{output, 2}, {output + 2, 2}}};
    for (const auto original : {CUcontext{}, Context(3)}) {
        std::thread worker([&] {
            current = original;
            const auto results =
                adapter->GetBatch({{"hit", nullptr, 4, {}, slices}});
            ASSERT_EQ(results.size(), 1);
            EXPECT_TRUE(results[0]);
            EXPECT_EQ(current, original);
        });
        worker.join();
        EXPECT_EQ(std::string(output, 4), "data");
    }
    // Cleanup runs on another thread with no current context.
    std::thread cleanup([&] {
        adapter.reset();
        EXPECT_EQ(current, nullptr);
    });
    cleanup.join();
    EXPECT_FALSE(cuda_state.active[0]);
    EXPECT_TRUE(cuda_state.active[1]);
    EXPECT_TRUE(cuda_state.active[2]);
    EXPECT_EQ(cuda_state.destroyed, (std::vector<int>{1, 2}));
#if defined(MOONCAKE_HAVE_KVCS_IOV_REGIONS) && \
    !defined(MOONCAKE_KVCS_TEST_NO_REGION_SYMBOL)
    const std::vector<int> expected =
        GetParam() ? std::vector<int>{1} : std::vector<int>{};
    EXPECT_EQ(cuda_state.registered, expected);
    EXPECT_EQ(cuda_state.unregistered, expected);
#endif
    EXPECT_EQ(sdk.destroyed, 1);
}

INSTANTIATE_TEST_SUITE_P(Pinning, KvcsCudaContextTest, ::testing::Bool());

TEST_F(KvcsCapiScatterTest, HostScatterDoesNotAccessCudaContexts) {
    cuda_state.save_error = CUDA_ERROR_NOT_INITIALIZED;
    char output[4]{};
    cuda_state.devices[output] = -1;
    const std::array<Slice, 1> slices{{{output, 4}}};
    KvcsObjectStorageAdapter adapter;
    ASSERT_TRUE(adapter.Init());
    int notifications = 0;
    const auto ready = [&] {
        EXPECT_EQ(std::string(output, 4), "data");
        ++notifications;
    };
    const auto results = adapter.GetBatch({{"hit", nullptr, 4, ready, slices}});
    EXPECT_EQ(notifications, 1);
    ASSERT_EQ(results.size(), 1);
    EXPECT_TRUE(results[0]);
    EXPECT_EQ(std::string(output, 4), "data");
    EXPECT_EQ(current, nullptr);
    EXPECT_EQ(cuda_state.active, (std::array<bool, 4>{}));
}

TEST_F(KvcsCapiScatterTest, ContextAndCopyFailuresPreserveCleanup) {
    setenv("MOONCAKE_KVCS_PIN_GET_IOV", "false", 1);
    for (int failure = 0; failure < 5; ++failure) {
        SCOPED_TRACE(failure);
        cuda_state = FakeCuda{};
        current = Context(3);
        char output[4]{};
        cuda_state.devices[output] = 1;
        const std::array<Slice, 1> slices{{{output, 4}}};
        auto adapter = std::make_unique<KvcsObjectStorageAdapter>();
        ASSERT_TRUE(adapter->Init());
        if (failure == 0) cuda_state.save_error = CUDA_ERROR_UNKNOWN;
        if (failure == 1) cuda_state.select_error = cudaErrorInvalidDevice;
        if (failure == 2) cuda_state.restore_failures = 1;
        if (failure == 3) cuda_state.copy_error = cudaErrorInvalidValue;
        if (failure == 4) cuda_state.wait_error = cudaErrorUnknown;
        const auto results =
            adapter->GetBatch({{"hit", nullptr, 4, {}, slices}});
        ASSERT_EQ(results.size(), 1);
        ASSERT_FALSE(results[0]);
        EXPECT_EQ(results[0].error(), ErrorCode::TRANSFER_FAIL);
        if (failure != 2) {
            EXPECT_EQ(current, Context(3));
        }
        cuda_state.save_error = CUDA_SUCCESS;
        cuda_state.select_error = cudaSuccess;
        cuda_state.wait_error = cudaSuccess;
        adapter.reset();
        EXPECT_EQ(sdk.destroyed, failure + 1);
        EXPECT_FALSE(cuda_state.active[0]);
    }
}
#endif

#if defined(MOONCAKE_HAVE_KVCS_IOV_REGIONS) && \
    !defined(MOONCAKE_KVCS_TEST_NO_REGION_SYMBOL)
#ifdef USE_CUDA
TEST_F(KvcsCapiScatterTest,
       RegistrationOwnershipSurvivesContextRestoreFailure) {
    for (bool fail_registration : {false, true}) {
        sdk = FakeSdk{};
        cuda_state = FakeCuda{};
        current = Context(3);
        char output[4]{};
        cuda_state.devices[output] = 1;
        cuda_state.restore_failures = 1;
        if (fail_registration) cuda_state.register_error = cudaErrorUnknown;
        const std::array<Slice, 1> slices{{{output, 4}}};
        auto adapter = std::make_unique<KvcsObjectStorageAdapter>();
        ASSERT_TRUE(adapter->Init());
        const auto results =
            adapter->GetBatch({{"hit", nullptr, 4, {}, slices}});
        ASSERT_EQ(results.size(), 1);
        EXPECT_TRUE(results[0]);
        EXPECT_EQ(std::string(output, 4), "data");
        adapter.reset();
        EXPECT_EQ(cuda_state.registered, (std::vector<int>{1}));
        EXPECT_EQ(cuda_state.unregistered.size(), fail_registration ? 0 : 1);
        EXPECT_EQ(sdk.destroyed, 1);
        EXPECT_FALSE(cuda_state.active[0]);
    }
}

// Obtain the actual adapter callbacks through its public request preparation.
class RegistrationProbe final : public KvcsDriver {
   public:
    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return sizeof(sdk.region); }
    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests,
                           int64_t) override {
        EXPECT_EQ(requests.size(), 1);
        sdk.cuda_registration = requests.front().host_registration;
        return KvcsIoResults(requests.size());
    }
    KvcsIoResults BatchPut(std::span<const KvcsIoRequest>) override {
        ADD_FAILURE() << "Unexpected write";
        return {};
    }
    KvcsIoResults BatchDelete(std::span<const ObjectKey>) override {
        ADD_FAILURE() << "Unexpected delete";
        return {};
    }
};

class KvcsCudaUnpinTest : public KvcsCapiScatterTest,
                          public ::testing::WithParamInterface<cudaError_t> {};

TEST_P(KvcsCudaUnpinTest, ReleasesClientOnlyAfterSafeUnpin) {
    KvcsObjectStorageAdapter adapter(std::make_unique<RegistrationProbe>());
    ASSERT_TRUE(adapter.Init());
    char output[4];
    const std::array<Slice, 1> slices{{{output, sizeof(output)}}};
    const auto prepared = adapter.GetBatch({{"hit", nullptr, 4, {}, slices}});
    ASSERT_EQ(prepared.size(), 1);
    ASSERT_TRUE(prepared.front());
    ASSERT_NE(sdk.cuda_registration, nullptr);

    sdk.unpin_result = GetParam();
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());
    const KvcsIoRequest request{"hit", {{output, 4}}, 4, {}, Copy,
                                {0},   &registration};
    ASSERT_TRUE((*driver)->BatchGet({&request, 1}).front());
    driver->reset();

    EXPECT_EQ(sdk.pins, 1);
    EXPECT_EQ(sdk.unpins, 1);
    const bool releases = GetParam() != cudaErrorInvalidValue;
    EXPECT_EQ(sdk.destroyed, releases ? 1 : 0);
    EXPECT_EQ(sdk.events,
              releases
                  ? (std::vector<std::string>{"streams", "unpin", "destroy"})
                  : (std::vector<std::string>{"streams", "unpin"}));
}

INSTANTIATE_TEST_SUITE_P(CudaResults, KvcsCudaUnpinTest,
                         ::testing::Values(cudaSuccess,
                                           cudaErrorCudartUnloading,
                                           cudaErrorInvalidValue));
#endif

TEST_F(KvcsCapiScatterTest, PinFailureFallsBackAndUnpinFailureRetainsClient) {
    for (bool fail_pin : {true, false}) {
        sdk = FakeSdk{};
        sdk.pin_fails = fail_pin;
        sdk.unpin_fails = true;
        auto driver = CreateKvcsLowLevelDriver(0);
        ASSERT_TRUE(driver);
        ASSERT_TRUE((*driver)->Init());
        char output[4];
        const KvcsIoRequest request{"hit", {{output, 4}}, 4, {}, Copy,
                                    {0},   &registration};
        EXPECT_TRUE((*driver)->BatchGet({&request, 1})[0]);
        driver->reset();
        EXPECT_EQ(sdk.pins, 1);
        EXPECT_EQ(sdk.unpins, fail_pin ? 0 : 1);
        EXPECT_EQ(sdk.destroyed, fail_pin ? 1 : 0);
    }
}
#endif

#ifdef MOONCAKE_HAVE_KVCS_BATCH_SIZE
TEST_F(KvcsCapiScatterTest, BatchQueryUsesBatchSizeForLengthValidation) {
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());

    const std::vector<KvcsIoRequest> sized_keys{
        {"exact", {}, 4},   {"short", {}, 4},   {"over", {}, 4},
        {"zero", {}, 4},    {"negative", {}, 4}, {"badmsg", {}, 4},
        {"einval", {}, 4},  {"missing", {}, 4}, {"again", {}, 4},
        {"timeout", {}, 4},
    };
    const auto res = (*driver)->BatchQuery(sized_keys);
    ASSERT_EQ(res.size(), sized_keys.size());
    EXPECT_TRUE(res[0]);
    EXPECT_EQ(res[1].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_EQ(res[2].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_EQ(res[3].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_EQ(res[4].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_EQ(res[5].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_EQ(res[6].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(res[7].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(res[8].error(), ErrorCode::REPLICA_IS_NOT_READY);
    EXPECT_EQ(res[9].error(), ErrorCode::RPC_TIMEOUT);

    // Per-key -EAGAIN from BatchPut (e.g., truncated-object eviction) also maps
    // to REPLICA_IS_NOT_READY so it does not trip the circuit breaker.
    char payload[4] = {'a', 'b', 'c', 'd'};
    const KvcsIoRequest put_again{"evict-again", {{payload, sizeof(payload)}},
                                  sizeof(payload)};
    const auto put_res = (*driver)->BatchPut({&put_again, 1});
    ASSERT_EQ(put_res.size(), 1u);
    ASSERT_FALSE(put_res[0]);
    EXPECT_EQ(put_res[0].error(), ErrorCode::REPLICA_IS_NOT_READY);
    EXPECT_EQ(sdk.batch_size_calls, 2);  // max_keys_per_batch=8 -> 8 + 2
    EXPECT_EQ(sdk.batch_query_calls, 0);

    // Exists-style probe (expected size == 0): positive size succeeds,
    // zero size is absent, negative size or EBADMSG reports DFS_PARTIAL_WRITE,
    // and ordinary EINVAL stays INVALID_PARAMS.
    const std::vector<KvcsIoRequest> exists_keys{
        {"exact", {}, 0},   {"zero", {}, 0}, {"negative", {}, 0},
        {"badmsg", {}, 0},  {"einval", {}, 0}};
    const auto exists_res = (*driver)->BatchQuery(exists_keys);
    ASSERT_EQ(exists_res.size(), exists_keys.size());
    EXPECT_TRUE(exists_res[0]);
    EXPECT_EQ(exists_res[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(exists_res[2].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_EQ(exists_res[3].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_EQ(exists_res[4].error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(KvcsCapiScatterTest,
       BatchQueryMixedItemUnsupportedPreservesDefinitiveSizeResults) {
    auto driver = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(driver);
    ASSERT_TRUE((*driver)->Init());

    // Legacy query returns ok/total_size=0 for short, badmsg, and unsupported.
    // Mixed item-level -ENOTSUP must only fall back the unsupported key and
    // must not clobber definitive short/badmsg results or disable batch_size.
    const std::vector<KvcsIoRequest> mixed{{"short", {}, 4},
                                           {"badmsg", {}, 4},
                                           {"unsupported", {}, 4},
                                           {"missing", {}, 4}};
    const auto first = (*driver)->BatchQuery(mixed);
    ASSERT_EQ(first.size(), 4u);
    EXPECT_EQ(first[0].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_EQ(first[1].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_TRUE(first[2]);
    EXPECT_EQ(first[3].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(sdk.batch_size_calls, 1);
    EXPECT_EQ(sdk.batch_query_calls, 1);

    const std::vector<KvcsIoRequest> follow_up{{"short", {}, 4}};
    const auto second = (*driver)->BatchQuery(follow_up);
    ASSERT_EQ(second.size(), 1u);
    EXPECT_EQ(second[0].error(), ErrorCode::DFS_PARTIAL_WRITE);
    EXPECT_EQ(sdk.batch_size_calls, 2);
    EXPECT_EQ(sdk.batch_query_calls, 1);
}

TEST_F(KvcsCapiScatterTest, BatchQueryFallsBackToLegacyQueryWhenSizeUnsupported) {
    for (bool call_level : {false, true}) {
        for (int unsupported_err : {-ENOSYS, -ENOTSUP}) {
            sdk = FakeSdk{};
            if (call_level) {
                sdk.batch_size_rc = unsupported_err;
            } else {
                sdk.use_batch_size_override = true;
                sdk.batch_size_override_status = unsupported_err;
            }
            auto driver = CreateKvcsLowLevelDriver(0);
            ASSERT_TRUE(driver);
            ASSERT_TRUE((*driver)->Init());

            const std::vector<KvcsIoRequest> keys{{"exact", {}, 4},
                                                  {"missing", {}, 4}};
            const auto first = (*driver)->BatchQuery(keys);
            ASSERT_EQ(first.size(), 2u);
            EXPECT_TRUE(first[0]);
            EXPECT_EQ(first[1].error(), ErrorCode::OBJECT_NOT_FOUND);
            EXPECT_EQ(sdk.batch_size_calls, 1);
            EXPECT_EQ(sdk.batch_query_calls, 1);

            // Subsequent calls stay on kvcs_ll_batch_query without retrying.
            const auto second = (*driver)->BatchQuery(keys);
            ASSERT_EQ(second.size(), 2u);
            EXPECT_TRUE(second[0]);
            EXPECT_EQ(second[1].error(), ErrorCode::OBJECT_NOT_FOUND);
            EXPECT_EQ(sdk.batch_size_calls, 1);
            EXPECT_EQ(sdk.batch_query_calls, 2);
        }
    }
}
#endif
}  // namespace
#ifdef USE_CUDA

TEST_F(KvcsCapiScatterTest, CoalescesContiguousSameDeviceSlices) {
    auto adapter = std::make_unique<KvcsObjectStorageAdapter>();
    ASSERT_TRUE(adapter->Init());
    char output[4]{};
    for (int i = 0; i < 4; ++i) cuda_state.devices[output + i] = 1;
    const std::array<Slice, 4> slices{
        {{output, 1}, {output + 1, 1}, {output + 2, 1}, {output + 3, 1}}};
    const auto results = adapter->GetBatch({{"hit", nullptr, 4, {}, slices}});
    ASSERT_EQ(results.size(), 1);
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(std::string(output, 4), "data");
}

#endif
