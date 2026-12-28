#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <future>
#include <map>
#include <optional>

#include "client_service.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "test_server_helpers.h"

namespace mooncake::testing {
namespace {

// NoF supplies a controllable TransferFuture on the same pending-transfer join
// used by MEMORY reads, without network timing or accelerator hardware.
class GatedInitiator : public NVMeoFInitiator {
   public:
    std::promise<void> submitted;
    std::atomic<bool> release{false};
    NofSegmentHandle* OpenSegment(const std::string&) override {
        return reinterpret_cast<NofSegmentHandle*>(this);
    }
    bool ProbeSegment(const std::string&, uint32_t, std::string*) override {
        return true;
    }
    uint32_t GetBlockSize(const NofSegmentHandle*) override { return 4; }
    int SubmitIO(NofSegmentHandle*, void* buffer, uint64_t, uint64_t size,
                 NofIOOp, NofIOAdaptor* adaptor) override {
        std::memset(buffer, 'm', size);
        pending_ = adaptor;
        submitted.set_value();
        return 0;
    }
    int64_t PollCompletion(NofSegmentHandle*, uint32_t) override {
        if (!pending_ || !release.load()) return 0;
        auto* pending = std::exchange(pending_, nullptr);
        pending->cb(pending->ctx, NofIOCompletion{.success = true});
        return 1;
    }
    ErrorCode RegisterMemory(void*, size_t) override { return ErrorCode::OK; }
    ErrorCode UnregisterMemory(void*) override { return ErrorCode::OK; }
    NofCapabilities GetCapabilities() const override { return {}; }

   private:
    // Only the NoF worker submitting/polling this handle accesses pending_.
    NofIOAdaptor* pending_ = nullptr;
};

class ObservedKvcsAdapter : public ObjectStorageAdapter {
   public:
    explicit ObservedKvcsAdapter(bool scatter) : scatter_(scatter) {}
    std::promise<void> started;
    bool SupportsScatterRead() const override { return scatter_; }
    tl::expected<void, ErrorCode> Init() override { return {}; }
    const char* GetName() const override { return "observed-kvcs"; }
    tl::expected<void, ErrorCode> Put(const std::string&,
                                      std::span<const char>) override {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    tl::expected<void, ErrorCode> PutV(const std::string&, const iovec*,
                                       int) override {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    tl::expected<size_t, ErrorCode> Get(const std::string&, void*,
                                        size_t) override {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    std::vector<tl::expected<size_t, ErrorCode>> GetBatchWithDeadline(
        const std::vector<ObjectGetRequest>& requests, int64_t) override {
        started.set_value();
        std::vector<tl::expected<size_t, ErrorCode>> results;
        for (const auto& request : requests) {
            EXPECT_EQ(!request.destinations.empty(), scatter_);
            if (scatter_) {
                for (const auto& slice : request.destinations)
                    std::memset(slice.ptr, 'k', slice.size);
            } else {
                std::memset(request.buffer, 'k', request.size);
            }
            results.emplace_back(request.size);
        }
        return results;
    }
    tl::expected<bool, ErrorCode> Exists(const std::string&) override {
        return true;
    }
    tl::expected<void, ErrorCode> Delete(const std::string&) override {
        return {};
    }
    tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() override {
        return std::vector<KeyInfo>{};
    }

   private:
    bool scatter_;
};

class KvcsMixedReadTest
    : public ::testing::TestWithParam<std::tuple<bool, bool>> {
   protected:
    void SetEnv(const char* name, const char* value) {
        const char* old = std::getenv(name);
        saved_[name] = old ? std::optional<std::string>(old) : std::nullopt;
        setenv(name, value, 1);
    }
    void TearDown() override {
        for (const auto& [name, value] : saved_) {
            if (value)
                setenv(name.c_str(), value->c_str(), 1);
            else
                unsetenv(name.c_str());
        }
    }
    std::map<std::string, std::optional<std::string>> saved_;
};

TEST_P(KvcsMixedReadTest, HonorsParallelSwitchWithBothDestinationLayouts) {
    const auto [scatter, parallel] = GetParam();
    SetEnv("MC_NOF_WORKERS", "1");
    SetEnv("MOONCAKE_DFS_FS_ADAPTER", "kvcs-lowlevel");
    SetEnv("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    SetEnv("MOONCAKE_KVCS_PARALLEL_GET", parallel ? "true" : "false");
    SetEnv("MOONCAKE_KVCS_GET_TIMEOUT_MS", "0");
    SetEnv("MOONCAKE_KVCS_CIRCUIT_BREAKER", "off");
    SetEnv("MOONCAKE_KVCS_PROMOTE_ON_GET", "false");
    InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    auto initiator = std::make_shared<GatedInitiator>();
    auto client = Client::Create("127.0.0.1:0", "P2PHANDSHAKE", "tcp",
                                 std::nullopt, master.master_address(), nullptr,
                                 {}, "default", initiator);
    ASSERT_TRUE(client);
    auto adapter = std::make_unique<ObservedKvcsAdapter>(scatter);
    auto started = adapter->started.get_future();
    auto submitted = initiator->submitted.get_future();
    FileStorageConfig file_config;
    DistributedStorageConfig config;
    config.fs_adapter_type = "kvcs-lowlevel";
    auto backend = std::make_shared<DistributedStorageBackend>(
        file_config, config, nullptr, std::move(adapter));
    ASSERT_TRUE(backend->Init());
    (*client)->SetDfsStorageBackend(backend);
    ASSERT_EQ((*client)->ParallelKvcsGet(), parallel);
    const auto expiry =
        std::chrono::steady_clock::now() + std::chrono::minutes(1);
    const std::vector<QueryResult> queries{
        QueryResult(
            {Replica::Descriptor{0, NoFDescriptor{{4, 0, "nof", "fake"}},
                                 ReplicaStatus::COMPLETE}},
            expiry),
        QueryResult(
            {Replica::Descriptor{1, DistributedFSDescriptor{"key", 0, 4, 4},
                                 ReplicaStatus::COMPLETE}},
            expiry)};
    alignas(4) std::array<char, 4> memory{}, kvcs{};
    std::unordered_map<std::string, std::vector<Slice>> destinations{
        {"memory", {{memory.data(), memory.size()}}},
        {"kvcs", {{kvcs.data(), kvcs.size()}}}};
    auto result = std::async(std::launch::async, [&] {
        return (*client)->BatchGet({"memory", "kvcs"}, queries, destinations,
                                   false);
    });
    // Every failure path releases the outstanding transfer before joining.
    struct Release {
        GatedInitiator& initiator;
        ~Release() { initiator.release = true; }
    } release{*initiator};
    EXPECT_EQ(submitted.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(
        started.wait_for(parallel ? std::chrono::milliseconds(5000)
                                  : std::chrono::milliseconds(200)),
        parallel ? std::future_status::ready : std::future_status::timeout);
    initiator->release = true;
    const auto results = result.get();
    ASSERT_EQ(results.size(), 2);
    EXPECT_TRUE(results[0]);
    EXPECT_TRUE(results[1]);
    EXPECT_EQ(std::string(memory.data(), memory.size()), "mmmm");
    EXPECT_EQ(std::string(kvcs.data(), kvcs.size()), "kkkk");
}

INSTANTIATE_TEST_SUITE_P(IovAndParallel, KvcsMixedReadTest,
                         ::testing::Combine(::testing::Bool(),
                                            ::testing::Bool()));
}  // namespace
}  // namespace mooncake::testing
