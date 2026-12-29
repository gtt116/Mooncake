#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "storage/distributed/kvcs/kvcs_capi_driver.h"
#include "storage/distributed/kvcs/kvcs_efc_target.h"
#include "storage/distributed/kvcs/kvcs_scatter.h"
#include "../src/storage/distributed/kvcs/kvcs_batch_window.h"
#include "../src/storage/distributed/kvcs/kvcs_read_pipeline.h"

#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <future>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#ifdef USE_CUDA
#include <cuda_runtime.h>
#endif

namespace mooncake {
namespace {

class MemoryDriver final : public KvcsDriver {
   public:
    explicit MemoryDriver(std::vector<KvcsMountpointStat> stats = {})
        : stats_(std::move(stats)) {}

    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 8; }
    tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() override {
        return stats_;
    }

    bool short_result = false;
    bool evict_truncated = false;
    size_t items_written = 0;
    size_t queries = 0;
    KvcsIoResults BatchQuery(std::span<const KvcsIoRequest> keys) override {
        ++queries;
        if (short_result) return {};
        KvcsIoResults results(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto& key = keys[i].logical_key;
            if (key == EncodeKvcsKey("timeout")) {
                results[i] = tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
            } else if (key == EncodeKvcsKey("einval")) {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            } else if (!values_.contains(key)) {
                results[i] = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                if (key == EncodeKvcsKey("race")) values_[key] = "win";
            } else if (keys[i].size && keys[i].size != values_.at(key).size()) {
                results[i] = tl::unexpected(ErrorCode::DFS_PARTIAL_WRITE);
            }
        }
        return results;
    }

    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        ++put_calls_;
        items_written += requests.size();
        KvcsIoResults results;
        for (const auto& request : requests) {
            if (values_.contains(request.logical_key)) {
                if (evict_truncated &&
                    values_.at(request.logical_key).size() != request.size) {
                    values_.erase(request.logical_key);
                    results.emplace_back(
                        tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY));
                    continue;
                }
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS));
                continue;
            }
            std::string value;
            for (const auto& slice : request.slices)
                value.append(static_cast<const char*>(slice.ptr), slice.size);
            values_[request.logical_key] = std::move(value);
            results.emplace_back();
        }
        return results;
    }

    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests,
                           int64_t) override {
        KvcsIoResults results;
        for (const auto& request : requests) {
            auto it = values_.find(request.logical_key);
            if (it == values_.end()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            size_t offset = 0;
            if (request.size != it->second.size()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::FILE_READ_FAIL));
                continue;
            }
            if (request.scatter) {
                results.emplace_back(
                    ScatterOne(request, it->second.data())
                        ? tl::expected<void, ErrorCode>{}
                        : tl::unexpected(ErrorCode::TRANSFER_FAIL));
                continue;
            }
            for (const auto& slice : request.slices) {
                std::memcpy(slice.ptr, it->second.data() + offset, slice.size);
                offset += slice.size;
            }
            if (offset == it->second.size())
                results.emplace_back();
            else
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        }
        return results;
    }

    KvcsIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        KvcsIoResults results;
        for (const auto& key : keys) {
            deleted_keys_.push_back(key);
            values_.erase(key);
            results.emplace_back();
        }
        return results;
    }

    size_t put_calls() const { return put_calls_; }
    const std::vector<ObjectKey>& deleted_keys() const { return deleted_keys_; }

   private:
    size_t put_calls_ = 0;
    std::map<ObjectKey, std::string> values_;
    std::vector<KvcsMountpointStat> stats_;
    std::vector<ObjectKey> deleted_keys_;
};

class ScopedEfcEnvironment {
   public:
    ScopedEfcEnvironment() {
        for (const char* name :
             {"MOONCAKE_KVCS_MOUNTPOINT_INDEX", "MOONCAKE_KVCS_READ_WINDOW",
              "MOONCAKE_KVCS_WRITE_WINDOW", "MOONCAKE_KVCS_GET_WORKERS",
              "MOONCAKE_KVCS_SET_WORKERS",
              "MOONCAKE_KVCS_MAX_KEYS_PER_BATCH"}) {
            const char* value = std::getenv(name);
            saved_.emplace_back(
                name, value ? std::optional<std::string>(value) : std::nullopt);
            unsetenv(name);
        }
    }
    ~ScopedEfcEnvironment() {
        for (const auto& [name, value] : saved_) {
            if (value)
                setenv(name.c_str(), value->c_str(), 1);
            else
                unsetenv(name.c_str());
        }
    }

   private:
    std::vector<std::pair<std::string, std::optional<std::string>>> saved_;
};

KvcsObjectStorageAdapter MakeAdapter() {
    return KvcsObjectStorageAdapter(std::make_unique<MemoryDriver>());
}

TEST(KvcsReadPipelineTest, CopiesReadyKeysWhileEarlierReadIsOutstanding) {
    KvcsReadPipeline pipeline(3);
    const auto caller = std::this_thread::get_id();
    std::promise<void> copied;
    std::vector<size_t> order;
    pipeline.Run(
        [&] {
            pipeline.Ready(2);
            ASSERT_EQ(copied.get_future().wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
            // Key 1 failed and must never reach the copy path.
            pipeline.Ready(0);
        },
        [&](size_t index) {
            EXPECT_EQ(std::this_thread::get_id(), caller);
            order.push_back(index);
            if (index == 2) copied.set_value();
        });
    EXPECT_EQ(order, (std::vector<size_t>{2, 0}));
}

TEST(KvcsReadPipelineTest, DrainsCompletionsBeforePropagatingReadError) {
    KvcsReadPipeline pipeline(2);
    size_t copies = 0;
    EXPECT_THROW(pipeline.Run(
                     [&] {
                         pipeline.Ready(0);
                         throw std::runtime_error("read failed");
                     },
                     [&](size_t) { ++copies; }),
                 std::runtime_error);
    EXPECT_EQ(copies, 1u);
}

TEST(KvcsBatchWindowTest, ForegroundTimeoutIncludesSdkMinimumWait) {
    EXPECT_EQ(KvcsReadTimeout(true, 1'000'001), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(KvcsReadTimeout(true, 1'000'000),
              ErrorCode::KVCS_GET_BUDGET_EXHAUSTED);
    EXPECT_EQ(KvcsReadTimeout(true, -1), ErrorCode::KVCS_GET_BUDGET_EXHAUSTED);
    EXPECT_EQ(KvcsReadTimeout(false, 1'000'000), ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(KvcsReadTimeout(false, 0), ErrorCode::RPC_TIMEOUT);
}

TEST(KvcsBatchWindowTest, ReadAndWriteRespectWidthAndSharedDeadline) {
    using namespace std::chrono_literals;
    const std::array<size_t, 10> indices{0, 1, 2, 3, 4, 5, 6, 7, 8, 9};
    std::array<char, indices.size()> buffers{};
    const auto caller = std::this_thread::get_id();
    for (bool read : {false, true}) {
        std::vector<KvcsIoRequest> destinations;
        if (read) {
            for (auto& c : buffers)
                destinations.push_back({"key", {{&c, 1}}, 1});
        }
        for (size_t width : {0, 1, 8}) {
            SCOPED_TRACE(::testing::Message() << read << "/" << width);
            KvcsBatchWindow window(width);
            KvcsIoResults results(indices.size());
            std::atomic<size_t> active{0}, calls{0};
            std::promise<void> full, last;
            auto release = full.get_future().share();
            auto refilled = last.get_future();
            window.Run(destinations, indices, 1, INT64_MAX, results,
                       [&](size_t i, size_t count) {
                           EXPECT_EQ(count, 1u);
                           ++calls;
                           if (width < 2) {
                               EXPECT_EQ(std::this_thread::get_id(), caller);
                               EXPECT_EQ(i + 1, calls.load());
                               return;
                           }
                           const auto running = ++active;
                           EXPECT_LE(running, width);
                           if (i < width) {
                               if (running == width) full.set_value();
                               EXPECT_EQ(release.wait_for(3s),
                                         std::future_status::ready);
                           }
                           if (i == 0) {
                               EXPECT_EQ(refilled.wait_for(3s),
                                         std::future_status::ready);
                           }
                           if (i == indices.back()) last.set_value();
                           --active;
                       });
            EXPECT_EQ(calls.load(), indices.size());
            window.Run(
                destinations, indices, 1, 0, results,
                [](size_t, size_t) { ADD_FAILURE() << "expired batch"; });
            for (const auto& result : results) {
                ASSERT_FALSE(result);
                EXPECT_EQ(result.error(), ErrorCode::RPC_TIMEOUT);
            }
        }
    }
}

TEST(KvcsBatchWindowTest, RefillsBeforeFirstBatchFinishesAndDrains) {
    using namespace std::chrono_literals;
    KvcsBatchWindow window(2);
    std::array<char, 6> buffers{};
    std::vector<KvcsIoRequest> requests;
    for (auto& buffer : buffers) requests.push_back({"key", {{&buffer, 1}}, 1});
    const std::array<size_t, 5> indices{0, 2, 3, 4, 5};
    KvcsIoResults results(requests.size());
    results[1] = tl::unexpected(ErrorCode::INVALID_PARAMS);
    std::promise<void> first, last, release;
    auto started = first.get_future();
    auto refilled = last.get_future();
    auto resume = release.get_future();
    std::atomic<size_t> calls{0};
    auto fetch = [&](size_t begin, size_t count) {
        ++calls;
        if (begin == 0) {
            first.set_value();
            resume.wait();
        } else if (begin == 2) {
            started.wait();
            results[indices[begin]] =
                tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
        } else {
            last.set_value();
        }
        EXPECT_EQ(count, begin == 4 ? 1u : 2u);
        for (size_t i = begin; i < begin + count; ++i)
            if (results[indices[i]]) buffers[indices[i]] = 'a' + i;
    };
    auto work = std::async(std::launch::async, [&] {
        window.Run(requests, indices, 2, INT64_MAX, results, fetch);
    });
    EXPECT_EQ(refilled.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(work.wait_for(0s), std::future_status::timeout);
    release.set_value();
    work.get();
    EXPECT_EQ(calls.load(), 3u);
    EXPECT_EQ(results[1].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(results[3].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(buffers, (std::array<char, 6>{'a', 0, 'b', 0, 'd', 'e'}));
}

TEST(KvcsBatchWindowTest, WritesRefillAndKeepPerBatchErrors) {
    using namespace std::chrono_literals;
    KvcsBatchWindow window(2);
    const std::array<size_t, 5> indices{0, 1, 2, 3, 4};
    KvcsIoResults results(indices.size());
    std::promise<void> release, last;
    auto resume = release.get_future();
    auto refilled = last.get_future();
    auto work = std::async(std::launch::async, [&] {
        window.Run({}, indices, 2, INT64_MAX, results,
                   [&](size_t begin, size_t count) {
                       if (begin == 0) {
                           resume.wait();
                       } else if (begin == 2) {
                           results[begin] =
                               tl::unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
                       } else {
                           EXPECT_EQ(count, 1u);
                           last.set_value();
                       }
                   });
    });
    EXPECT_EQ(refilled.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(work.wait_for(0s), std::future_status::timeout);
    release.set_value();
    work.get();
    ASSERT_FALSE(results[2]);
    EXPECT_EQ(results[2].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_TRUE(results[0] && results[1] && results[3] && results[4]);
}

TEST(KvcsBatchWindowTest, OverlappingDestinationsStayOrderedAndTimeoutSkipsIo) {
    KvcsBatchWindow window(8);
    char buffer[3]{};
    std::vector<KvcsIoRequest> requests{{"a", {{buffer, 2}}, 2},
                                        {"b", {{buffer + 1, 2}}, 2}};
    const std::array<size_t, 2> indices{0, 1};
    KvcsIoResults results(2);
    const auto caller = std::this_thread::get_id();
    auto fetch = [&](size_t begin, size_t) {
        EXPECT_EQ(std::this_thread::get_id(), caller);
        std::memset(buffer + begin, 'a' + begin, 2);
    };
    window.Run(requests, indices, 1, INT64_MAX, results, fetch);
    EXPECT_EQ(std::string(buffer, 3), "abb");
    window.Run(requests, indices, 1, 0, results,
               [](size_t, size_t) { ADD_FAILURE() << "expired read"; });
    for (const auto& result : results)
        EXPECT_EQ(result.error(), ErrorCode::RPC_TIMEOUT);
}

TEST(KvcsCapacityProviderTest, SelectsConfiguredMountpoint) {
    std::vector<KvcsMountpointStat> stats{
        {.index = 1, .id = "other", .total_bytes = 200, .used_bytes = 50},
        {.index = 2, .id = "target-mp", .total_bytes = 100, .used_bytes = 25}};
    KvcsCapacityProvider provider(
        2, std::make_unique<MemoryDriver>(std::move(stats)));
    auto capacity = provider.GetCapacity();
    ASSERT_TRUE(capacity.has_value()) << capacity.error();
    EXPECT_TRUE(capacity->enabled);
    EXPECT_EQ(capacity->used_bytes, 25u);
    EXPECT_EQ(capacity->capacity_bytes, 100u);
}

TEST(KvcsCapacityProviderTest, RejectsUnknownOrInconsistentCapacity) {
    auto get_capacity = [](std::vector<KvcsMountpointStat> stats) {
        KvcsCapacityProvider provider(
            2, std::make_unique<MemoryDriver>(std::move(stats)));
        return provider.GetCapacity();
    };
    EXPECT_FALSE(get_capacity({}).has_value());
    EXPECT_FALSE(
        get_capacity(
            {{.index = 3, .id = "other", .total_bytes = 100, .used_bytes = 25}})
            .has_value());
    EXPECT_FALSE(get_capacity({{.index = 2,
                                .id = "target-mp",
                                .total_bytes = 0,
                                .used_bytes = 0}})
                     .has_value());
    EXPECT_FALSE(get_capacity({{.index = 2,
                                .id = "target-mp",
                                .total_bytes = 100,
                                .used_bytes = 101}})
                     .has_value());
}

TEST(KvcsObjectStorageAdapterTest, PutGetAndRemove) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());

    std::string value = "12345678";
    iovec put_iov{value.data(), value.size()};
    ASSERT_TRUE(adapter.PutBatch({{"key", &put_iov, 1}})[0]);

    std::string output(value.size(), '\0');
    ASSERT_TRUE(adapter.GetBatch({{"key", output.data(), output.size()}})[0]);
    EXPECT_EQ(output, value);

    ASSERT_TRUE(adapter.Delete("key"));
    auto missing = adapter.GetBatch({{"key", output.data(), output.size()}});
    ASSERT_FALSE(missing[0]);
    EXPECT_EQ(missing[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(KvcsObjectStorageAdapterTest, ScatterTrimsCapacityAndPreservesGuards) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    const std::string value = "12345678";
    ASSERT_TRUE(adapter.Put("key", value));
    std::array<char, 16> output;
    output.fill('z');
    const std::array<Slice, 3> slices{
        {{output.data() + 10, 3}, {nullptr, 0}, {output.data() + 1, 8}}};
    const auto results = adapter.GetBatch({{"key", nullptr, 8, {}, slices}});
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(*results[0], 8);
    EXPECT_EQ(std::string(output.data(), output.size()), "z45678zzzz123zzz");
    const std::array<Slice, 1> short_slices{{{output.data(), 7}}};
    const auto invalid =
        adapter.GetBatch({{"key", nullptr, 8, {}, short_slices}});
    ASSERT_FALSE(invalid[0]);
    EXPECT_EQ(invalid[0].error(), ErrorCode::INVALID_PARAMS);
}

#ifdef USE_CUDA
TEST(KvcsObjectStorageAdapterTest, GpuScatterCompletesBeforeReturn) {
    int devices = 0;
    if (cudaGetDeviceCount(&devices) != cudaSuccess || !devices)
        GTEST_SKIP() << "No CUDA device";
    void* allocation = nullptr;
    ASSERT_EQ(cudaMalloc(&allocation, 16), cudaSuccess);
    const auto free_device = [](void* ptr) {
        EXPECT_EQ(cudaFree(ptr), cudaSuccess);
    };
    std::unique_ptr<void, decltype(free_device)> owner(allocation, free_device);
    auto* bytes = static_cast<char*>(allocation);
    ASSERT_EQ(cudaMemset(bytes, 'z', 16), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    const std::string value = "12345678";
    ASSERT_TRUE(adapter.Put("key", value));
    const std::array<Slice, 2> slices{{{bytes + 10, 3}, {bytes + 1, 8}}};
    int before = -1, after = -1;
    ASSERT_EQ(cudaGetDevice(&before), cudaSuccess);
    const auto results = adapter.GetBatch({{"key", nullptr, 8, {}, slices}});
    ASSERT_TRUE(results[0]);
    ASSERT_EQ(cudaGetDevice(&after), cudaSuccess);
    EXPECT_EQ(before, after);
    std::array<char, 16> actual{};
    ASSERT_EQ(
        cudaMemcpy(actual.data(), bytes, actual.size(), cudaMemcpyDeviceToHost),
        cudaSuccess);
    EXPECT_EQ(std::string(actual.data(), actual.size()), "z45678zzzz123zzz");
}
#endif

TEST(KvcsBatchWindowTest, OverlapInLaterSlicesSerializesBatches) {
    KvcsBatchWindow window(2);
    std::array<char, 4> output{};
    const std::array<KvcsIoRequest, 2> requests{
        {{"a", {{output.data(), 1}, {output.data() + 2, 1}}, 2},
         {"b", {{output.data() + 1, 1}, {output.data() + 2, 1}}, 2}}};
    const std::array<size_t, 2> indices{0, 1};
    const auto caller = std::this_thread::get_id();
    KvcsIoResults results(2);
    window.Run(requests, indices, 1, INT64_MAX, results, [&](size_t i, size_t) {
        EXPECT_EQ(std::this_thread::get_id(), caller);
        output[2] = 'a' + i;
    });
    EXPECT_EQ(output[2], 'b');
}

TEST(KvcsObjectStorageAdapterTest, RejectsOversizeBeforeProviderWrite) {
    auto driver = std::make_unique<MemoryDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string value(9, 'x');
    iovec put_iov{value.data(), value.size()};
    auto result = adapter.PutBatch({{"large", &put_iov, 1}});
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(driver_ptr->put_calls(), 0u);
}

TEST(KvcsObjectStorageAdapterTest, DeleteKeepsPerKeyErrorsIsolated) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    std::string value = "value";
    iovec put_iov{value.data(), value.size()};
    ASSERT_TRUE(adapter.PutBatch({{"valid", &put_iov, 1}})[0]);

    const std::array<std::string, 2> keys{"valid", std::string(300, 'x')};
    auto removed = adapter.DeleteBatch(keys);
    ASSERT_EQ(removed.size(), keys.size());
    EXPECT_TRUE(removed[0]);
    ASSERT_FALSE(removed[1]);
    EXPECT_EQ(removed[1].error(), ErrorCode::INVALID_PARAMS);
    std::string output(value.size(), '\0');
    auto missing = adapter.GetBatch({{"valid", output.data(), output.size()}});
    ASSERT_FALSE(missing[0]);
    EXPECT_EQ(missing[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(KvcsObjectStorageAdapterTest, GetRejectsMasterSizeMismatch) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    std::string value = "value";
    iovec put_iov{value.data(), value.size()};
    ASSERT_TRUE(adapter.PutBatch({{"key", &put_iov, 1}})[0]);
    std::string output(value.size() - 1, '\0');
    auto result = adapter.GetBatch({{"key", output.data(), output.size()}});
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::FILE_READ_FAIL);
}

TEST(KvcsObjectStorageAdapterTest, PutReusesAndKeepsErrorsIsolated) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    std::string first = "one";
    iovec first_iov{first.data(), first.size()};
    ASSERT_TRUE(adapter.PutBatch({{"key", &first_iov, 1}})[0]);
    std::string wrong_size = "longer";
    EXPECT_EQ(adapter.Put("key", wrong_size).error(),
              ErrorCode::INVALID_PARAMS);
    std::string replacement = "new";
    iovec replacement_iov{replacement.data(), replacement.size()};
    ASSERT_TRUE(adapter.PutBatch({{"key", &replacement_iov, 1}})[0]);
    std::string output(replacement.size(), '\0');
    ASSERT_TRUE(adapter.GetBatch({{"key", output.data(), output.size()}})[0]);
    EXPECT_EQ(output, first);

    std::string second = "two";
    iovec invalid_iov{nullptr, second.size()};
    iovec second_iov{second.data(), second.size()};
    const std::array<ObjectPutRequest, 2> requests{
        ObjectPutRequest{"second", &invalid_iov, 1},
        ObjectPutRequest{"second", &second_iov, 1}};
    auto invalid = adapter.PutBatch(
        std::vector<ObjectPutRequest>(requests.begin(), requests.end()));
    ASSERT_FALSE(invalid[0]);
    EXPECT_EQ(invalid[0].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(invalid[1]);
}

TEST(KvcsObjectStorageAdapterTest, RejectsInvalidRequests) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    std::string value = "x";
    iovec put_iov{value.data(), value.size()};
    auto result = adapter.PutBatch({{"", &put_iov, 1}});
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::INVALID_PARAMS);
}

TEST(KvcsObjectStorageAdapterTest, SingleIndexDefaultsToZero) {
    ScopedEfcEnvironment environment;
    ASSERT_EQ(LoadKvcsMountpointIndex().value(), 0u);
    for (auto value : {"0", "17", "4294967295"}) {
        setenv("MOONCAKE_KVCS_MOUNTPOINT_INDEX", value, 1);
        EXPECT_EQ(LoadKvcsMountpointIndex().value(), std::stoul(value));
    }
    for (auto value : {"", "-1", "2,3", "4294967296", "no"}) {
        setenv("MOONCAKE_KVCS_MOUNTPOINT_INDEX", value, 1);
        EXPECT_EQ(LoadKvcsMountpointIndex().error(), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(MakeAdapter().Init().error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST(KvcsCapacityProviderTest, UsesOnlyPoolTotal) {
    std::vector<KvcsMountpointStat> stats{
        {.index = 3, .id = "other", .total_bytes = 100, .used_bytes = 90},
        {.index = 0, .id = "total", .total_bytes = 400, .used_bytes = 205}};
    KvcsCapacityProvider provider(0, std::make_unique<MemoryDriver>(stats));
    auto usage = provider.GetCapacity();
    ASSERT_TRUE(usage);
    EXPECT_EQ(usage->capacity_bytes, 400);
    EXPECT_EQ(usage->used_bytes, 205);
    stats.push_back({.index = 0, .id = "duplicate", .total_bytes = 500});
    KvcsCapacityProvider duplicate(0, std::make_unique<MemoryDriver>(stats));
    EXPECT_FALSE(duplicate.GetCapacity());
}

TEST(KvcsObjectStorageAdapterTest, QueryBeforePutAndRecheckConflict) {
    auto driver = std::make_unique<MemoryDriver>();
    auto* d = driver.get();
    KvcsObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string value = "win";
    iovec v{value.data(), value.size()};
    ASSERT_TRUE(adapter.Put("hit", value));
    bool hit = true, timeout = true, miss = false, race = true;
    auto results = adapter.PutBatch({{"hit", &v, 1, &hit},
                                     {"timeout", &v, 1, &timeout},
                                     {"miss", &v, 1, &miss},
                                     {"race", &v, 1, &race}});
    ASSERT_EQ(results.size(), 4u);
    EXPECT_TRUE(results[0]);
    EXPECT_EQ(results[1].error(), ErrorCode::RPC_TIMEOUT);
    EXPECT_TRUE(results[2]);
    EXPECT_TRUE(results[3]);
    EXPECT_FALSE(hit);
    EXPECT_FALSE(timeout);
    EXPECT_TRUE(miss);
    EXPECT_FALSE(race);
    EXPECT_EQ(d->queries, 3u);
    EXPECT_EQ(d->items_written, 3u);
    ASSERT_TRUE(adapter.Put("hit", value));
    EXPECT_EQ(d->put_calls(), 2u);
    d->short_result = true;
    EXPECT_EQ(adapter.Put("short", value).error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(d->put_calls(), 2u);
    EXPECT_TRUE(d->deleted_keys().empty());
}

TEST(KvcsObjectStorageAdapterTest,
     PutForwardsSizeMismatchToEvictTruncatedObjectAndPreservesRealConflict) {
    auto driver = std::make_unique<MemoryDriver>();
    auto* d = driver.get();
    KvcsObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());

    // Seed a shorter stored value to simulate either a truncated chunk or a
    // genuine complete object with a different size.
    ASSERT_TRUE(adapter.Put("trunc", "ab"));
    ASSERT_TRUE(adapter.Put("conflict", "ab"));

    std::string full = "abcd";
    iovec full_iov{full.data(), full.size()};

    // Case 1: Genuine complete object with different size -> BatchPut sees
    // OBJECT_ALREADY_EXISTS, post-put probe still rejects with INVALID_PARAMS,
    // and may_have_written is cleared.
    bool conflict_written = true;
    auto conflict_res =
        adapter.PutBatch({{"conflict", &full_iov, 1, &conflict_written}});
    ASSERT_EQ(conflict_res.size(), 1u);
    ASSERT_FALSE(conflict_res[0]);
    EXPECT_EQ(conflict_res[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(conflict_written);

    // Case 2: Truncated chunk -> BatchPut triggers EFC eviction (-EAGAIN ->
    // REPLICA_IS_NOT_READY) so the caller retries cleanly without tripping the
    // circuit breaker or abandoning with INVALID_PARAMS.
    d->evict_truncated = true;
    auto evict_res = adapter.PutBatch({{"trunc", &full_iov, 1}});
    ASSERT_EQ(evict_res.size(), 1u);
    ASSERT_FALSE(evict_res[0]);
    EXPECT_EQ(evict_res[0].error(), ErrorCode::REPLICA_IS_NOT_READY);

    // Retry succeeds and stores the full value.
    auto retry_res = adapter.PutBatch({{"trunc", &full_iov, 1}});
    ASSERT_EQ(retry_res.size(), 1u);
    ASSERT_TRUE(retry_res[0]);
    std::string output(full.size(), '\0');
    ASSERT_TRUE(adapter.Get("trunc", output.data(), output.size()));
    EXPECT_EQ(output, full);

    // Case 3: Ordinary parameter error from BatchQuery (INVALID_PARAMS) must
    // NOT be forwarded to BatchPut and must leave may_have_written false.
    const size_t puts_before_einval = d->put_calls();
    bool einval_written = true;
    auto einval_res =
        adapter.PutBatch({{"einval", &full_iov, 1, &einval_written}});
    ASSERT_EQ(einval_res.size(), 1u);
    ASSERT_FALSE(einval_res[0]);
    EXPECT_EQ(einval_res[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(einval_written);
    EXPECT_EQ(d->put_calls(), puts_before_einval);

    // Size-verified Exists (used by Recover) reports DFS_PARTIAL_WRITE on size
    // mismatch (distinct from ordinary INVALID_PARAMS), and succeeds only when
    // stored size matches expected_size.
    auto exist_match = adapter.Exists("trunc", full.size());
    ASSERT_TRUE(exist_match);
    EXPECT_TRUE(*exist_match);
    auto exist_mismatch = adapter.Exists("conflict", full.size());
    ASSERT_FALSE(exist_mismatch);
    EXPECT_EQ(exist_mismatch.error(), ErrorCode::DFS_PARTIAL_WRITE);
    auto exist_einval = adapter.Exists("einval", full.size());
    ASSERT_FALSE(exist_einval);
    EXPECT_EQ(exist_einval.error(), ErrorCode::INVALID_PARAMS);
    auto exist_absent = adapter.Exists("absent", full.size());
    ASSERT_TRUE(exist_absent);
    EXPECT_FALSE(*exist_absent);
}

#ifdef MOONCAKE_KVCS_TEST_NO_SDK
TEST(KvcsObjectStorageAdapterTest, MissingSdkIsExplicitlyUnsupported) {
    ScopedEfcEnvironment environment;
    KvcsObjectStorageAdapter adapter;
    auto result = adapter.Init();
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::NOT_SUPPORTED);
}
#endif

#ifdef MOONCAKE_KVCS_TEST_SDK
TEST(KvcsObjectStorageAdapterTest, OfficialMockWorkerDefaultsAndOverrides) {
    if (!std::getenv("MOONCAKE_KVCS_TEST_MOCK")) GTEST_SKIP();
    ScopedEfcEnvironment env;
    auto check = [](const char* workers) {
        auto driver = CreateKvcsLowLevelDriver(0);
        ASSERT_TRUE(driver);
        testing::internal::CaptureStderr();
        auto result = (*driver)->Init();
        auto log = testing::internal::GetCapturedStderr();
        ASSERT_TRUE(result);
        EXPECT_NE(log.find(workers), std::string::npos) << log;
    };
    check("get_workers=8 set_workers=1");
    setenv("MOONCAKE_KVCS_GET_WORKERS", "3", 1);
    setenv("MOONCAKE_KVCS_SET_WORKERS", "5", 1);
    check("get_workers=3 set_workers=5");
}

TEST(KvcsObjectStorageAdapterTest, ValidatesWriteWindowIndependently) {
    ScopedEfcEnvironment env;
    setenv("MOONCAKE_KVCS_READ_WINDOW", "1", 1);
    for (const char* value : {"0", "1", "8", "256"}) {
        setenv("MOONCAKE_KVCS_WRITE_WINDOW", value, 1);
        EXPECT_TRUE(CreateKvcsLowLevelDriver(0));
    }
    for (const char* value : {"-1", "257"}) {
        setenv("MOONCAKE_KVCS_WRITE_WINDOW", value, 1);
        auto driver = CreateKvcsLowLevelDriver(0);
        ASSERT_FALSE(driver);
        EXPECT_EQ(driver.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST(KvcsObjectStorageAdapterTest, OfficialMockWindowedWrite) {
    if (!std::getenv("MOONCAKE_KVCS_TEST_MOCK")) GTEST_SKIP();
    ScopedEfcEnvironment env;
    setenv("MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", "2", 1);
    setenv("MOONCAKE_KVCS_WRITE_WINDOW", "2", 1);
    KvcsObjectStorageAdapter adapter;
    ASSERT_TRUE(adapter.Init());
    char prefix = 'v';
    std::array<char, 6> values{'a', 'b', 'c', 'd', 'e', 'f'};
    std::array<std::array<iovec, 2>, 6> buffers;
    std::vector<ObjectPutRequest> puts;
    for (size_t i = 0; i < values.size(); ++i) {
        buffers[i] = {iovec{&prefix, 1}, iovec{&values[i], 1}};
        puts.push_back({"write-" + std::to_string(i), buffers[i].data(), 2});
    }
    puts[1].iov = nullptr;
    const auto results = adapter.PutBatch(puts);
    ASSERT_EQ(results.size(), puts.size());
    for (size_t i = 0; i < puts.size(); ++i) {
        if (i == 1) {
            ASSERT_FALSE(results[i]);
            EXPECT_EQ(results[i].error(), ErrorCode::INVALID_PARAMS);
            continue;
        }
        ASSERT_TRUE(results[i]);
        char out[2]{};
        ASSERT_TRUE(adapter.Get(puts[i].logical_key, out, sizeof(out)));
        EXPECT_EQ(out[0], prefix);
        EXPECT_EQ(out[1], values[i]);
    }
}

TEST(KvcsObjectStorageAdapterTest, RejectsInvalidReadWindow) {
    ScopedEfcEnvironment env;
    for (const char* value : {"-1", "257"}) {
        setenv("MOONCAKE_KVCS_READ_WINDOW", value, 1);
        auto driver = CreateKvcsLowLevelDriver(0);
        ASSERT_FALSE(driver);
        EXPECT_EQ(driver.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST(KvcsObjectStorageAdapterTest, OfficialMockWindowedRead) {
    if (!std::getenv("MOONCAKE_KVCS_TEST_MOCK")) GTEST_SKIP();
    ScopedEfcEnvironment env;
    setenv("MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", "2", 1);
    setenv("MOONCAKE_KVCS_READ_WINDOW", "2", 1);
    KvcsObjectStorageAdapter adapter;
    ASSERT_TRUE(adapter.Init());
    std::array<char, 6> values{'a', 'b', 'c', 'd', 'e', 'f'}, output{};
    std::array<int, 6> notifications{};
    std::vector<ObjectGetRequest> gets;
    for (size_t i = 0; i < values.size(); ++i) {
        auto key = "window-" + std::to_string(i);
        if (i != 3) {
            ASSERT_TRUE(adapter.Put(key, {&values[i], 1}));
        }
        gets.push_back({key, &output[i], 1});
        gets.back().on_ready = [&, i] {
            EXPECT_EQ(output[i], values[i]);
            ++notifications[i];
        };
    }
    gets[1].buffer = nullptr;
    const auto results = adapter.GetBatch(gets);
    ASSERT_EQ(results.size(), gets.size());
    EXPECT_EQ(results[1].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(results[3].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(output, (std::array<char, 6>{'a', 0, 'c', 0, 'e', 'f'}));
    EXPECT_EQ(notifications, (std::array<int, 6>{1, 0, 1, 0, 1, 1}));

    output.fill(0);
    notifications.fill(0);
    const auto expired = adapter.GetBatchWithDeadline(gets, 1);
    ASSERT_EQ(expired.size(), gets.size());
    for (size_t i = 0; i < expired.size(); ++i) {
        ASSERT_FALSE(expired[i]);
        EXPECT_EQ(expired[i].error(),
                  i == 1 ? ErrorCode::INVALID_PARAMS
                         : ErrorCode::KVCS_GET_BUDGET_EXHAUSTED);
        EXPECT_EQ(output[i], 0);
        EXPECT_EQ(notifications[i], 0);
    }
}

TEST(KvcsObjectStorageAdapterTest, OfficialMockSingleValueRoundTrip) {
    if (!std::getenv("MOONCAKE_KVCS_TEST_MOCK")) GTEST_SKIP();
    ScopedEfcEnvironment environment;
    setenv("MOONCAKE_KVCS_MOUNTPOINT_INDEX", "1", 1);
    const auto index = LoadKvcsMountpointIndex();
    ASSERT_TRUE(index);
    auto created = CreateKvcsLowLevelDriver(*index);
    ASSERT_TRUE(created);
    auto& driver = **created;
    ASSERT_TRUE(driver.Init());
    auto stats = driver.GetMountpointStats();
    ASSERT_TRUE(stats);
    ASSERT_FALSE(stats->empty());
    EXPECT_GT(stats->front().total_bytes, 0u);
    std::string value = "value";
    const KvcsIoRequest put{.logical_key = "pr1-mock-roundtrip",
                            .slices = {{value.data(), value.size()}},
                            .size = value.size()};
    auto absent = driver.BatchQuery({&put, 1});
    ASSERT_EQ(absent.size(), 1u);
    ASSERT_FALSE(absent[0]);
    EXPECT_EQ(absent[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(driver.BatchPut({&put, 1})[0]);
    ASSERT_TRUE(driver.BatchQuery({&put, 1}).at(0));

    std::string output(value.size(), '\0');
    const KvcsIoRequest get{.logical_key = put.logical_key,
                            .slices = {{output.data(), output.size()}},
                            .size = output.size()};
    ASSERT_TRUE(driver.BatchGet({&get, 1})[0]);
    EXPECT_EQ(output, value);
    const std::array<ObjectKey, 1> keys{put.logical_key};
    ASSERT_TRUE(driver.BatchDelete(keys)[0]);
    auto after_delete = driver.BatchGet({&get, 1});
    ASSERT_FALSE(after_delete[0]);
    EXPECT_EQ(after_delete[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    auto probe = CreateKvcsLowLevelDriver(*index, true);
    ASSERT_TRUE(probe);
    ASSERT_TRUE((*probe)->Init());
    ASSERT_TRUE((*probe)->BatchPut({&put, 1})[0]);
    ASSERT_TRUE((*probe)->BatchGet({&get, 1})[0]);
    ASSERT_TRUE((*probe)->BatchDelete(keys)[0]);
}
#endif

}  // namespace
}  // namespace mooncake
