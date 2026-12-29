#include <gtest/gtest.h>

#include <fstream>
#include <mutex>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include <array>

#include <unistd.h>

#include "client_service.h"
#include "crc_checksum.h"
#include "real_client.h"
#include "device/accelerator_registry.h"
#include "../src/config/client_object_checksum_config.h"
#include "storage/distributed/shard_allocator.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"
#include "storage/distributed/kvcs/kvcs_driver.h"
#include "test_server_helpers.h"
#include "common/client_buffer_allocation.h"

namespace mooncake::test {

class FailingPosixFsAdapter : public PosixFsAdapter {
   public:
    int WriteCalls() const { return write_calls_.load(); }
    void FailWriteCall(int call) { fail_write_call_.store(call); }
    void ClearWriteFailure() { fail_write_call_.store(-1); }

    tl::expected<size_t, ErrorCode> WriteAt(int fd, const iovec* iov,
                                            int iovcnt,
                                            int64_t offset) override {
        const int call = ++write_calls_;
        const int fail = fail_write_call_.load();
        if (fail > 0 && call >= fail) {
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        return PosixFsAdapter::WriteAt(fd, iov, iovcnt, offset);
    }

   private:
    std::atomic<int> write_calls_{0};
    std::atomic<int> fail_write_call_{-1};
};

// A controllable file-backed SDK boundary. Everything above the driver,
// including the RPC protocol, worker, mc1 encoding and staging, is real.
class TestDiskDriver final : public KvcsDriver {
   public:
    explicit TestDiskDriver(std::string root) : root_(std::move(root)) {}
    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 4 << 20; }
    KvcsIoResults BatchQuery(std::span<const KvcsIoRequest> keys) override {
        std::lock_guard lock(mutex_);
        KvcsIoResults out(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!std::filesystem::exists(root_ / keys[i].logical_key))
                out[i] = tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
            else if (fail_query || keys[i].logical_key == failed_query_key) {
                ++query_errors;
                out[i] = tl::unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
        }
        return out;
    }
    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        ++puts;
        for (int i = 0; i < 500 && blocked; ++i)
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        std::lock_guard lock(mutex_);
        KvcsIoResults out(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            auto path = root_ / requests[i].logical_key;
            if (std::filesystem::exists(path)) {
                out[i] = tl::unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
                continue;
            }
            std::ofstream file(path, std::ios::binary);
            for (auto& s : requests[i].slices)
                file.write(static_cast<char*>(s.ptr), s.size);
            if (!file) out[i] = tl::unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        return out;
    }
    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests,
                           int64_t deadline_ns) override {
        reads += requests.size();
        last_deadline_ns = deadline_ns;
        std::this_thread::sleep_for(
            std::chrono::milliseconds(get_delay_ms.load()));
        if (auto error = get_error.load(); error != ErrorCode::OK)
            return KvcsIoResults(requests.size(), tl::unexpected(error));
        std::lock_guard lock(mutex_);
        KvcsIoResults out(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            std::ifstream file(root_ / requests[i].logical_key,
                               std::ios::binary);
            if (!file) {
                out[i] = tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }
            for (auto& s : requests[i].slices)
                file.read(static_cast<char*>(s.ptr), s.size);
            if (!file) {
                out[i] = tl::unexpected(ErrorCode::FILE_READ_FAIL);
            } else if (requests[i].on_ready) {
                ++notifications;
                requests[i].on_ready();
            }
        }
        return out;
    }
    KvcsIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        std::lock_guard lock(mutex_);
        for (auto& key : keys)
            if (std::filesystem::remove(root_ / key)) ++deletes;
        return KvcsIoResults(keys.size());
    }
    std::atomic<int> reads = 0;
    std::atomic<int> notifications = 0;
    std::atomic<int64_t> last_deadline_ns = 0;
    std::atomic<int> get_delay_ms = 0;
    std::atomic<ErrorCode> get_error = ErrorCode::OK;
    std::atomic<int> puts = 0;
    std::atomic<int> deletes = 0;
    std::atomic<int> query_errors = 0;
    std::atomic<bool> fail_query = false;
    ObjectKey failed_query_key;
    std::atomic<bool> blocked = false;

   private:
    std::filesystem::path root_;
    std::mutex mutex_;
};

class DfsSyncClientTest : public ::testing::Test {
   protected:
    virtual bool UseKvcs() const { return false; }
    TestDiskDriver* disk_ = nullptr;
    void SetUp() override {
        root_ = (std::filesystem::temp_directory_path() /
                 ("dfs_sync_client_" + std::to_string(::getpid()) + "_" +
                  std::to_string(++next_root_)))
                    .string();
        std::filesystem::create_directories(root_);

        SetEnv("MOONCAKE_ENABLE_DFS", "1");
        SetEnv("MOONCAKE_DFS_FS_ADAPTER",
               UseKvcs() ? "kvcs-lowlevel" : "posix");
        if (UseKvcs()) {
            SetEnv("MOONCAKE_KVCS_SYNC_WRITE", "false");
            SetEnv("MOONCAKE_KVCS_CIRCUIT_BREAKER", "off");
        }
        SetEnv("MOONCAKE_DFS_ROOT_DIR", root_);
        SetEnv("MOONCAKE_DFS_SHARD_COUNT", "2");
        SetEnv("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
        SetEnv("MOONCAKE_DFS_ALIGNMENT", "4096");
        SetEnv("MOONCAKE_DFS_EVICTION_ENABLED", "0");
        SetEnv("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
        SetEnv("MOONCAKE_DFS_SINGLE_TENANT", "true");

        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
        writer_ = CreateClient("127.0.0.1:18101");
        provider_ = CreateClient("127.0.0.1:18102");
        ASSERT_NE(writer_, nullptr);
        ASSERT_NE(provider_, nullptr);

        segment_size_ = 16 * 1024 * 1024;
        segment_ = allocate_buffer_allocator_memory(segment_size_);
        ASSERT_NE(segment_, nullptr);
        ASSERT_TRUE(provider_->MountSegment(segment_, segment_size_, "tcp")
                        .has_value());

        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = root_;

        DistributedStorageConfig distributed_config;
        distributed_config.fsdir = root_;
        distributed_config.fs_adapter_type = "posix";
        distributed_config.shard_count = 2;
        distributed_config.shard_capacity = 16 * 1024 * 1024;
        distributed_config.alignment = 4096;

        if (UseKvcs()) {
            distributed_config.fs_adapter_type = "kvcs-lowlevel";
            auto driver = std::make_unique<TestDiskDriver>(root_);
            disk_ = driver.get();
            backend_ = std::make_shared<DistributedStorageBackend>(
                file_config, distributed_config, nullptr,
                std::make_unique<KvcsObjectStorageAdapter>(std::move(driver)));
            ASSERT_TRUE(backend_->Init());
            writer_->SetDfsStorageBackend(backend_);
            provider_->SetDfsStorageBackend(backend_);
            return;
        }
        auto adapter = std::make_unique<FailingPosixFsAdapter>();
        adapter_ = adapter.get();
        backend_ = std::make_shared<DistributedStorageBackend>(
            file_config, distributed_config, std::move(adapter));
        ASSERT_TRUE(backend_->Init().has_value());
        writer_->SetDfsStorageBackend(backend_);
    }

    void TearDown() override {
        if (provider_ && segment_) {
            (void)provider_->UnmountSegment(segment_, segment_size_);
        }
        writer_.reset();
        provider_.reset();
        backend_.reset();
        master_.Stop();
        if (segment_) {
            std::free(segment_);
            segment_ = nullptr;
        }
        RestoreEnv();
        std::error_code ec;
        std::filesystem::remove_all(root_, ec);
    }

    std::shared_ptr<Client> CreateClient(const std::string& hostname) {
        auto client = Client::Create(hostname, "P2PHANDSHAKE", "tcp",
                                     std::nullopt, master_.master_address());
        return client ? *client : nullptr;
    }

    ReplicateConfig DfsConfig() const {
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;
        return config;
    }

    static ReplicateConfig DfsOnlyConfig() {
        ReplicateConfig config;
        config.replica_num = 0;
        config.dfs_replica_num = 1;
        return config;
    }

    // Reads through Query + Client::Get and checks that DFS is the only
    // replica.
    void ExpectDfsOnlyValue(const std::string& key,
                            const std::string& expected) {
        auto query = writer_->Query(key);
        ASSERT_TRUE(query.has_value()) << key;
        last_read_lease_deadline_ = query->lease_timeout;
        ASSERT_EQ(query->replicas.size(), 1) << key;
        ASSERT_TRUE(query->replicas[0].is_dfs_replica()) << key;
        std::string output(expected.size(), '\0');
        std::vector<Slice> slices{{output.data(), output.size()}};
        ASSERT_TRUE(writer_->Get(key, *query, slices).has_value()) << key;
        EXPECT_EQ(output, expected) << key;
    }

    void ExpectNotFound(const std::string& key) {
        auto query = writer_->Query(key);
        ASSERT_FALSE(query.has_value()) << key;
        EXPECT_EQ(query.error(), ErrorCode::OBJECT_NOT_FOUND) << key;
    }

    tl::expected<QueryResult, ErrorCode> QueryDfsOnly(const std::string& key) {
        auto query = writer_->Query(key);
        if (!query) {
            return tl::make_unexpected(query.error());
        }
        std::vector<Replica::Descriptor> replicas;
        for (const auto& replica : query->replicas) {
            if (replica.is_dfs_replica()) {
                replicas.push_back(replica);
            }
        }
        if (replicas.empty()) {
            return tl::make_unexpected(ErrorCode::INVALID_REPLICA);
        }
        return QueryResult(std::move(replicas), query->lease_timeout,
                           query->object_checksum);
    }

    void ExpectDfsValue(const std::string& key, const std::string& expected) {
        auto query = QueryDfsOnly(key);
        ASSERT_TRUE(query.has_value());
        last_read_lease_deadline_ = query->lease_timeout;
        std::vector<char> output(expected.size());
        const auto& descriptor = query->replicas[0].get_dfs_descriptor();
        auto results = backend_->BatchRead(
            {{key, descriptor, {{output.data(), output.size()}}}});
        ASSERT_EQ(results.size(), 1);
        ASSERT_TRUE(results[0].has_value());
        EXPECT_EQ(std::memcmp(output.data(), expected.data(), expected.size()),
                  0);
    }

    void WaitForReadLeaseExpiry() {
        // The verification read holds a lease too. Allow the master's deadline
        // to pass before testing the successful synchronous write path.
        std::this_thread::sleep_until(last_read_lease_deadline_ +
                                      std::chrono::milliseconds(100));
    }

    static std::vector<std::vector<Slice>> MakeSlices(
        std::vector<std::string>& values) {
        std::vector<std::vector<Slice>> slices;
        slices.reserve(values.size());
        for (auto& value : values) {
            slices.push_back({Slice{value.data(), value.size()}});
        }
        return slices;
    }

    void SetEnv(const std::string& key, std::optional<std::string> value) {
        const char* old_value = ::getenv(key.c_str());
        saved_env_.push_back({key, old_value
                                       ? std::optional<std::string>(old_value)
                                       : std::nullopt});
        if (value)
            ::setenv(key.c_str(), value->c_str(), 1);
        else
            ::unsetenv(key.c_str());
    }

    void RestoreEnv() {
        for (auto it = saved_env_.rbegin(); it != saved_env_.rend(); ++it) {
            if (it->second) {
                ::setenv(it->first.c_str(), it->second->c_str(), 1);
            } else {
                ::unsetenv(it->first.c_str());
            }
        }
        saved_env_.clear();
    }

    inline static std::atomic<int> next_root_{0};
    testing::InProcMaster master_;
    std::shared_ptr<Client> writer_;
    std::shared_ptr<Client> provider_;
    std::shared_ptr<DistributedStorageBackend> backend_;
    FailingPosixFsAdapter* adapter_ = nullptr;
    void* segment_ = nullptr;
    size_t segment_size_ = 0;
    std::string root_;
    std::chrono::steady_clock::time_point last_read_lease_deadline_{};
    std::vector<std::pair<std::string, std::optional<std::string>>> saved_env_;
};

class KvcsTieringClientTest : public DfsSyncClientTest {
   protected:
    bool UseKvcs() const override { return true; }
    void InitStore(RealClient& store) {
        store.client_ = writer_;
        auto allocator = ClientBufferAllocator::create(1 << 20);
        ASSERT_TRUE(allocator);
        ASSERT_TRUE(writer_->RegisterLocalMemory(
            allocator->getBase(), allocator->size(), kWildcardLocation, false));
        store.client_buffer_allocator_ = allocator;
    }

    template <class Predicate>
    bool Eventually(Predicate pred) {
        for (int i = 0; i < 300; ++i) {
            if (pred()) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return false;
    }
};

class KvcsMultiBufferGetTest
    : public KvcsTieringClientTest,
      public ::testing::WithParamInterface<const char*> {
   protected:
    void SetUp() override {
        SetEnv("MC_STORE_CLIENT_METRIC", "1");
        SetEnv("MOONCAKE_KVCS_PARALLEL_GET", GetParam());
        if (!*GetParam()) unsetenv("MOONCAKE_KVCS_PARALLEL_GET");
        KvcsTieringClientTest::SetUp();
    }
};

TEST_F(KvcsTieringClientTest, PipelinesDisjointDeviceReadsByDefault) {
    struct Device final : device::AcceleratorDevice {
        const device::AcceleratorVendor vendor =
            device::GetAcceleratorRegistry().GetDevice(
                device::AcceleratorVendor::kNvidia)
                ? device::AcceleratorVendor::kMusa
                : device::AcceleratorVendor::kNvidia;
        char dst[2][4]{};
        mutable int copies = 0;
        bool fail_first = false;
        device::AcceleratorVendor Vendor() const override { return vendor; }
        bool Available(bool) const override { return true; }
        device::PointerInfo QueryPointer(const void* ptr) const override {
            if (ptr == dst[0] || ptr == dst[1])
                return {device::MemoryKind::kDevice, 0};
            return {};
        }
        int32_t CurrentDeviceId() const override { return 0; }
        void SetContext(int32_t) const override {}
        bool Copy(void* to, const void* from, size_t size,
                  device::CopyDirection) const override {
            ++copies;
            if (fail_first && to == dst[0]) return false;
            std::memcpy(to, from, size);
            return true;
        }
        PinnedHostBuffer AllocatePinnedHost(size_t) const override {
            return {};
        }
    };
    // The registry keeps a pointer to the device for the life of the process.
    static Device gpu;
    const auto* existing =
        device::GetAcceleratorRegistry().GetDevice(gpu.Vendor());
    ASSERT_TRUE(!existing || existing == &gpu);
    static device::AcceleratorDeviceRegistrar registration(gpu);
    SetEnv("MOONCAKE_KVCS_PIPELINE_H2D", std::nullopt);
    SetEnv("MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", "1");
    writer_->SetDfsStorageBackend(backend_);
    std::vector<std::string> values{"abcd", "1234"};
    auto src = MakeSlices(values);
    ASSERT_TRUE(writer_->Put("a", src[0], DfsOnlyConfig()));
    ASSERT_TRUE(writer_->Put("b", src[1], DfsOnlyConfig()));
    RealClient store;
    ASSERT_NO_FATAL_FAILURE(InitStore(store));
    auto read = [&](void* second) {
        gpu.copies = 0;
        disk_->notifications = 0;
        return store.batch_get_into_multi_buffers(
            {"a", "b"}, {{gpu.dst[0]}, {second}}, {{4}, {4}}, false);
    };
    const int expected =
        ClientObjectChecksumConfig::IsEnabledAtFirstUse() ? 0 : 2;
    EXPECT_EQ(read(gpu.dst[1]), (std::vector<int>{4, 4}));
    EXPECT_EQ(disk_->notifications.load(), expected);
    EXPECT_EQ(gpu.copies, 2);
    EXPECT_EQ(std::string(gpu.dst[0], 4), "abcd");
    EXPECT_EQ(std::string(gpu.dst[1], 4), "1234");

    gpu.fail_first = true;
    EXPECT_EQ(read(gpu.dst[1]),
              (std::vector<int>{toInt(ErrorCode::TRANSFER_FAIL), 4}));
    EXPECT_EQ(gpu.copies, 2);
    gpu.fail_first = false;
    EXPECT_EQ(read(gpu.dst[0]), (std::vector<int>{4, 4}));
    EXPECT_EQ(disk_->notifications.load(), 0);

    SetEnv("MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", "2");
    writer_->SetDfsStorageBackend(backend_);
    EXPECT_EQ(read(gpu.dst[1]), (std::vector<int>{4, 4}));
    EXPECT_EQ(disk_->notifications.load(), 0);

    SetEnv("MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", "1");
    SetEnv("MOONCAKE_KVCS_PIPELINE_H2D", "false");
    writer_->SetDfsStorageBackend(backend_);
    EXPECT_EQ(read(gpu.dst[1]), (std::vector<int>{4, 4}));
    EXPECT_EQ(disk_->notifications.load(), 0);
}

TEST_F(KvcsTieringClientTest, NotifiesAfterScatteringStagedRead) {
    std::vector<std::string> values{"abcd"};
    auto src = MakeSlices(values);
    ASSERT_TRUE(writer_->Put("key", src[0], DfsOnlyConfig()));
    auto query = QueryDfsOnly("key");
    ASSERT_TRUE(query);
    char left[2]{}, right[2]{};
    DfsReadRequest request{"key",
                           query->replicas[0].get_dfs_descriptor(),
                           {{left, 2}, {right, 2}}};
    int copies = 0;
    request.on_ready = [&] {
        EXPECT_EQ(std::string(left, 2) + std::string(right, 2), "abcd");
        ++copies;
    };
    for (const char* iov : {"false", "true"}) {
        SetEnv("MOONCAKE_KVCS_IOV_READ", iov);
        copies = 0;
        std::memset(left, 0, sizeof(left));
        std::memset(right, 0, sizeof(right));
        ASSERT_TRUE(backend_->BatchRead({request})[0]);
        EXPECT_EQ(copies, 1);
    }
}

TEST_P(KvcsMultiBufferGetTest, MixedReadPreservesOrderAndIsolatesTimeouts) {
    std::vector<std::string> values{"abcd", "1234"};
    auto src = MakeSlices(values);
    ASSERT_TRUE(writer_->Put("hot", src[0], DfsConfig()));
    ASSERT_TRUE(writer_->Put("cold", src[1], DfsOnlyConfig()));
    RealClient store;
    ASSERT_NO_FATAL_FAILURE(InitStore(store));
    const std::vector<std::string> keys{"cold", "hot", "hot", "cold"};
    auto buffer = store.allocate_client_buffer(16);
    ASSERT_TRUE(buffer);
    std::span<char> dst(static_cast<char*>(buffer->ptr()), 16);
    std::vector<std::vector<void*>> buffers;
    for (size_t i = 0; i < keys.size(); ++i)
        buffers.push_back({dst.data() + i * 2, dst.data() + 8 + i * 2});
    const std::vector<std::vector<size_t>> sizes(keys.size(), {2, 2});
    ASSERT_EQ(store.batch_get_into_multi_buffers(keys, buffers, sizes, false),
              (std::vector<int>{4, 4, 4, 4}));
    EXPECT_EQ(std::string(dst.data(), dst.size()), "12abab1234cdcd34");
    EXPECT_EQ(disk_->reads.load(), 1);
    const auto summary = writer_->GetSummaryMetrics();
    ASSERT_TRUE(summary);
    const bool serial = std::string_view(GetParam()) == "false";
    EXPECT_NE(
        summary->find(serial ? "Batch Get: count=2" : "Batch Get: count=1"),
        std::string::npos)
        << *summary;

    std::memset(dst.data(), '?', dst.size());
    disk_->get_error = ErrorCode::KVCS_GET_BUDGET_EXHAUSTED;
    const int timeout = toInt(ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(store.batch_get_into_multi_buffers(keys, buffers, sizes, false),
              (std::vector<int>{timeout, 4, 4, timeout}));
    EXPECT_EQ(std::string(dst.data(), dst.size()), "??abab????cdcd??");
}

TEST_P(KvcsMultiBufferGetTest, DuplicateKeyPromotedDuringBatchQuery) {
    struct PromotingClient : RealClient {
        std::vector<tl::expected<QueryResult, ErrorCode>> snapshots;
        decltype(snapshots) batch_query(
            const std::vector<std::string>&) override {
            return snapshots;
        }
    } store;
    ASSERT_NO_FATAL_FAILURE(InitStore(store));
    std::string value = "abcd";
    std::vector<Slice> src{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put("key", src, DfsConfig()));
    // Only the second lookup sees the promoted MEMORY replica.
    store.snapshots.push_back(QueryDfsOnly("key"));
    store.snapshots.push_back(writer_->Query("key"));
    ASSERT_TRUE(store.snapshots[0] && store.snapshots[1]);
    ASSERT_EQ(store.snapshots[1]->replicas.size(), 2u);

    auto buffer = store.allocate_client_buffer(8);
    ASSERT_TRUE(buffer);
    auto* dst = static_cast<char*>(buffer->ptr());
    auto read = [&] {
        std::memset(dst, '?', 8);
        return store.batch_get_into_multi_buffers(
            {"key", "key"}, {{dst}, {dst + 4}}, {{4}, {4}}, false);
    };
    EXPECT_EQ(read(), (std::vector<int>{4, 4}));
    EXPECT_EQ(std::string_view(dst, 8), "abcdabcd");
    EXPECT_EQ(disk_->reads, 1);

    disk_->get_error = ErrorCode::KVCS_GET_BUDGET_EXHAUSTED;
    EXPECT_EQ(read(), (std::vector<int>{toInt(ErrorCode::RPC_TIMEOUT), 4}));
    EXPECT_EQ(std::string_view(dst, 8), "????abcd");
}

TEST_P(KvcsMultiBufferGetTest, ChecksumControlsDirectReadAndDestinationWrites) {
    struct SnapshotClient : RealClient {
        std::vector<tl::expected<QueryResult, ErrorCode>> snapshots;
        decltype(snapshots) batch_query(
            const std::vector<std::string>&) override {
            return snapshots;
        }
    } store;
    ASSERT_NO_FATAL_FAILURE(InitStore(store));
    std::string value = "abcd";
    std::vector<Slice> source{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put("checksum", source, DfsOnlyConfig()));
    auto query = QueryDfsOnly("checksum");
    ASSERT_TRUE(query);
    const auto crc = ComputeCrcChecksum(value.data(), value.size());
    const bool checksum = ClientObjectChecksumConfig::IsEnabledAtFirstUse();
    auto buffer = store.allocate_client_buffer(8);
    ASSERT_TRUE(buffer);
    auto* destination = static_cast<char*>(buffer->ptr());

    for (bool iov : {false, true}) {
        SetEnv("MOONCAKE_KVCS_IOV_READ", iov ? "true" : "false");
        EXPECT_EQ(writer_->SupportsKvcsScatterRead(), iov && !checksum);
        for (const auto expected : std::array<std::optional<uint64_t>, 3>{
                 crc, crc ^ uint64_t{1}, std::nullopt}) {
            SCOPED_TRACE(::testing::Message()
                         << "iov=" << iov << ", checksum=" << checksum
                         << ", expected=" << expected.value_or(0));
            store.snapshots.clear();
            store.snapshots.emplace_back(QueryResult(
                std::vector(query->replicas), query->lease_timeout, expected));
            std::memset(destination, '?', 8);
            const auto results = store.batch_get_into_multi_buffers(
                {"checksum"}, {{destination, destination + 4}}, {{2, 2}},
                false);
            ASSERT_EQ(results.size(), 1);
            if (checksum && expected && *expected != crc) {
                EXPECT_EQ(results[0], toInt(ErrorCode::CHECKSUM_MISMATCH));
                // No scatter to the final buffers may precede verification.
                EXPECT_EQ(std::string_view(destination, 8), "????????");
            } else {
                EXPECT_EQ(results[0], 4);
                EXPECT_EQ(std::string_view(destination, 8), "ab??cd??");
            }
        }
    }
}

INSTANTIATE_TEST_SUITE_P(ParallelGet, KvcsMultiBufferGetTest,
                         ::testing::Values("", "true", "false"));

TEST_F(KvcsTieringClientTest, BatchGetIntoAndGetIntoUseDirectKvcsIovRead) {
    SetEnv("MOONCAKE_KVCS_IOV_READ", "true");
    std::vector<std::string> values{"abcd", "1234", "wxyz"};
    auto src = MakeSlices(values);
    ASSERT_TRUE(writer_->Put("hot", src[0], DfsConfig()));
    ASSERT_TRUE(writer_->Put("cold1", src[1], DfsOnlyConfig()));
    ASSERT_TRUE(writer_->Put("cold2", src[2], DfsOnlyConfig()));
    RealClient store;
    ASSERT_NO_FATAL_FAILURE(InitStore(store));

    // Mixed MEMORY + DFS + duplicate DFS keys via batch_get_into.
    auto buffer = store.allocate_client_buffer(16);
    ASSERT_TRUE(buffer);
    auto* dst = static_cast<char*>(buffer->ptr());
    const std::vector<std::string> keys{"cold1", "hot", "cold2", "cold1"};
    const std::vector<void*> ptrs{dst, dst + 4, dst + 8, dst + 12};
    const std::vector<size_t> sizes{4, 4, 4, 4};
    EXPECT_EQ(store.batch_get_into(keys, ptrs, sizes),
              (std::vector<int64_t>{4, 4, 4, 4}));
    EXPECT_EQ(std::string_view(dst, 16), "1234abcdwxyz1234");
    EXPECT_EQ(disk_->reads.load(), 2);

    // Full-object single-key get_into.
    char single[4]{};
    EXPECT_EQ(store.get_into("cold2", single, sizeof(single)), 4);
    EXPECT_EQ(std::string_view(single, 4), "wxyz");

    // With zero temp-buffer capacity, staging reads fail with
    // NO_AVAILABLE_HANDLE while direct KVCS IOV reads still succeed.
    buffer.reset();
    store.client_buffer_allocator_ = ClientBufferAllocator::create(0);
    const bool checksum = ClientObjectChecksumConfig::IsEnabledAtFirstUse();
    const int64_t no_handle = toInt(ErrorCode::NO_AVAILABLE_HANDLE);

    char cold_dst[3][4]{};
    const std::vector<std::string> cold_keys{"cold1", "cold2", "cold1"};
    const std::vector<void*> cold_ptrs{cold_dst[0], cold_dst[1], cold_dst[2]};
    const std::vector<size_t> cold_sizes{4, 4, 4};

    SetEnv("MOONCAKE_KVCS_IOV_READ", "false");
    EXPECT_EQ(store.batch_get_into(cold_keys, cold_ptrs, cold_sizes),
              (std::vector<int64_t>{no_handle, no_handle, no_handle}));
    EXPECT_EQ(store.get_into("cold2", single, sizeof(single)), no_handle);

    SetEnv("MOONCAKE_KVCS_IOV_READ", "true");
    std::memset(cold_dst, '?', sizeof(cold_dst));
    std::memset(single, '?', sizeof(single));
    if (checksum) {
        EXPECT_EQ(store.batch_get_into(cold_keys, cold_ptrs, cold_sizes),
                  (std::vector<int64_t>{no_handle, no_handle, no_handle}));
        EXPECT_EQ(store.get_into("cold2", single, sizeof(single)), no_handle);
    } else {
        EXPECT_EQ(store.batch_get_into(cold_keys, cold_ptrs, cold_sizes),
                  (std::vector<int64_t>{4, 4, 4}));
        EXPECT_EQ(std::string_view(cold_dst[0], 4), "1234");
        EXPECT_EQ(std::string_view(cold_dst[1], 4), "wxyz");
        EXPECT_EQ(std::string_view(cold_dst[2], 4), "1234");
        EXPECT_EQ(store.get_into("cold2", single, sizeof(single)), 4);
        EXPECT_EQ(std::string_view(single, 4), "wxyz");
    }
}

TEST_F(KvcsTieringClientTest, ForegroundReadsCanOutliveTheLookupLease) {
    using namespace std::chrono;
    std::vector<std::string> values{"aa", "bb"};
    auto src = MakeSlices(values);
    ASSERT_TRUE(writer_->Put("hot", src[0], DfsConfig()));
    ASSERT_TRUE(writer_->Put("cold", src[1], DfsOnlyConfig()));
    auto hot = writer_->Query("hot"), cold = QueryDfsOnly("cold");
    ASSERT_TRUE(hot && cold);
    std::array<char, 4> data{};
    std::unordered_map<std::string, std::vector<Slice>> dst{
        {"hot", {{data.data(), 2}}}, {"cold", {{data.data() + 2, 2}}}};
    disk_->get_delay_ms = 350;
    const auto expiry = steady_clock::now() + milliseconds(250);
    QueryResult memory(std::vector(hot->replicas), expiry,
                       hot->object_checksum);
    QueryResult kvcs(std::vector(cold->replicas), expiry,
                     cold->object_checksum);
    auto result = writer_->BatchGet({"hot", "cold"}, {memory, kvcs}, dst, true);
    ASSERT_TRUE(memory.IsLeaseExpired());
    EXPECT_TRUE(result[0]);
    EXPECT_TRUE(result[1]);
    EXPECT_EQ(disk_->last_deadline_ns, 0);
    EXPECT_EQ(std::string_view(data.data(), 4), "aabb");

    auto stale = writer_->BatchGet({"hot", "cold"}, {memory, kvcs}, dst);
    for (const auto& item : stale) {
        ASSERT_FALSE(item);
        EXPECT_EQ(item.error(), ErrorCode::LEASE_EXPIRED);
    }
    if (ClientObjectChecksumConfig::IsEnabledAtFirstUse()) {
        ASSERT_TRUE(memory.object_checksum);
        QueryResult corrupt(std::vector(memory.replicas), expiry,
                            *memory.object_checksum ^ uint64_t{1});
        auto single = writer_->Get("hot", corrupt, dst["hot"]);
        ASSERT_FALSE(single);
        EXPECT_EQ(single.error(), ErrorCode::CHECKSUM_MISMATCH);
        auto batch = writer_->BatchGet({"hot"}, {corrupt}, dst);
        ASSERT_FALSE(batch[0]);
        EXPECT_EQ(batch[0].error(), ErrorCode::CHECKSUM_MISMATCH);
    }
    auto expired = writer_->Get("cold", kvcs, dst["cold"]);
    ASSERT_FALSE(expired);
    EXPECT_EQ(expired.error(), ErrorCode::LEASE_EXPIRED);
    EXPECT_EQ(disk_->reads, 1);

    data.fill(0);
    QueryResult fresh(std::vector(cold->replicas),
                      steady_clock::now() + milliseconds(250),
                      cold->object_checksum);
    EXPECT_TRUE(writer_->Get("cold", fresh, dst["cold"]));
    EXPECT_TRUE(fresh.IsLeaseExpired());
    EXPECT_EQ(std::string_view(data.data() + 2, 2), "bb");
}

TEST_F(KvcsTieringClientTest, ForegroundDeadlineUsesOnlyTheConfiguredBudget) {
    using namespace std::chrono;
    SetEnv("MOONCAKE_KVCS_GET_TIMEOUT_MS", "500");
    writer_->SetDfsStorageBackend(backend_);
    std::vector<std::string> keys{"a", "b"}, values{"aa", "bb"};
    auto src = MakeSlices(values);
    for (size_t i = 0; i < keys.size(); ++i)
        ASSERT_TRUE(writer_->Put(keys[i], src[i], DfsOnlyConfig()));
    auto a = QueryDfsOnly("a"), b = QueryDfsOnly("b");
    ASSERT_TRUE(a && b);
    std::array<char, 4> data{};
    std::unordered_map<std::string, std::vector<Slice>> dst{
        {"a", {{data.data(), 2}}}, {"b", {{data.data() + 2, 2}}}};
    const auto start = steady_clock::now();
    QueryResult long_lease({a->replicas.front()}, start + seconds(5),
                           a->object_checksum);
    QueryResult short_lease({b->replicas.front()}, start + milliseconds(300),
                            b->object_checksum);
    auto ns = [](auto t) {
        return duration_cast<nanoseconds>(t.time_since_epoch()).count();
    };
    auto mixed = writer_->BatchGet(keys, {long_lease, short_lease}, dst);
    ASSERT_TRUE(mixed[0] && mixed[1]);
    EXPECT_GE(disk_->last_deadline_ns, ns(start + milliseconds(500)));
    EXPECT_LE(disk_->last_deadline_ns,
              ns(steady_clock::now() + milliseconds(500)));

    QueryResult expired({b->replicas.front()}, start, b->object_checksum);
    const auto before = steady_clock::now();
    auto partial = writer_->BatchGet(keys, {long_lease, expired}, dst);
    ASSERT_TRUE(partial[0]);
    ASSERT_FALSE(partial[1]);
    EXPECT_EQ(partial[1].error(), ErrorCode::LEASE_EXPIRED);
    EXPECT_EQ(disk_->reads, 3);
    EXPECT_GE(disk_->last_deadline_ns, ns(before + milliseconds(500)));
    EXPECT_LE(disk_->last_deadline_ns,
              ns(steady_clock::now() + milliseconds(500)));
    ExpectDfsValue("a", values[0]);
    EXPECT_EQ(disk_->last_deadline_ns, 0);
}

TEST_F(KvcsTieringClientTest, ForegroundBudgetDoesNotTripAutoBreaker) {
    ASSERT_TRUE(master_.service()->SetKvcsCircuitBreaker(KvcsMode::Auto));
    const std::string key = "cold";
    std::string value(4096, 'v'), out(value.size(), 'x');
    std::vector<Slice> src{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, src, DfsOnlyConfig()));
    std::unordered_map<std::string, std::vector<Slice>> dst{
        {key, {{out.data(), out.size()}}}};
    auto q = QueryDfsOnly(key);
    ASSERT_TRUE(q);
    auto timeouts = [&](ErrorCode cause) {
        disk_->get_error = cause;
        for (int i = 0; i < 20; ++i) {
            auto results = writer_->BatchGet({key}, {*q}, dst);
            ASSERT_FALSE(results[0]);
            EXPECT_EQ(results[0].error(), ErrorCode::RPC_TIMEOUT);
        }
        disk_->get_error = ErrorCode::OK;
    };
    timeouts(ErrorCode::KVCS_GET_BUDGET_EXHAUSTED);
    // Promotion proves the master processed the worker's preceding reports.
    ExpectDfsOnlyValue(key, value);
    ExpectDfsOnlyValue(key, value);
    ASSERT_TRUE(Eventually([&] {
        auto replicas = writer_->Query(key);
        return replicas && replicas->replicas.size() == 2;
    }));
    EXPECT_EQ(disk_->last_deadline_ns, 0);
    timeouts(ErrorCode::RPC_TIMEOUT);
    EXPECT_TRUE(Eventually([&] {
        auto replicas = writer_->Query(key);
        return replicas && replicas->replicas.size() == 1 &&
               replicas->replicas.front().is_memory_replica();
    }));
}

TEST_F(KvcsTieringClientTest, AsyncOffloadSurvivesClientRestartAndPromotes) {
    std::string key = "cache", value(4096, 'a');
    std::vector<Slice> slices{{value.data(), value.size()}};
    disk_->blocked = true;
    ASSERT_TRUE(writer_->Put(key, slices, ReplicateConfig{}));
    ASSERT_TRUE(Eventually([&] { return disk_->puts.load() == 1; }));
    auto before = writer_->Query(key);
    ASSERT_TRUE(before);
    ASSERT_EQ(before->replicas.size(), 1u);
    ASSERT_TRUE(before->replicas.front().is_memory_replica());
    std::string memory(value.size(), 'x');
    std::vector<Slice> read_memory{{memory.data(), memory.size()}};
    ASSERT_TRUE(writer_->Get(key, *before, read_memory));
    EXPECT_EQ(memory, value);
    disk_->blocked = false;
    ASSERT_TRUE(Eventually([&] { return QueryDfsOnly(key).has_value(); }));
    ExpectDfsValue(key, value);
    ASSERT_TRUE(provider_->UnmountSegment(segment_, segment_size_));
    writer_.reset();
    provider_.reset();
    writer_ = CreateClient("127.0.0.1:18103");
    ASSERT_TRUE(writer_);
    writer_->SetDfsStorageBackend(backend_);
    ASSERT_TRUE(writer_->MountSegment(segment_, segment_size_, "tcp"));
    ExpectDfsOnlyValue(key, value);
    ExpectDfsOnlyValue(key, value);
    ASSERT_TRUE(Eventually([&] {
        auto q = writer_->Query(key);
        return q && q->replicas.size() == 2;
    }));
    auto query = writer_->Query(key);
    ASSERT_TRUE(query);
    std::string output(value.size(), 'x');
    std::vector<Slice> read{{output.data(), output.size()}};
    ASSERT_TRUE(writer_->Get(key, *query, read));
    EXPECT_EQ(output, value);
    EXPECT_EQ(disk_->puts.load(), 1);
    ASSERT_TRUE(writer_->Remove(key, true));
    ASSERT_TRUE(Eventually([&] {
        return !std::filesystem::exists(std::filesystem::path(root_) /
                                        EncodeKvcsKey(key));
    }));
    ASSERT_TRUE(writer_->UnmountSegment(segment_, segment_size_));
}

TEST_F(KvcsTieringClientTest, WorkerHonorsConfiguredByteCredit) {
    SetEnv("MOONCAKE_KVCS_MAX_PENDING_BYTES", "4096");
    provider_->SetDfsStorageBackend(backend_);
    std::string value(8192, 'a');
    std::vector<Slice> large{{value.data(), value.size()}};
    std::vector<Slice> small{{value.data(), 4096}};
    ASSERT_TRUE(writer_->Put("large", large, ReplicateConfig{}));
    ASSERT_TRUE(writer_->Put("small", small, ReplicateConfig{}));
    ASSERT_TRUE(Eventually([&] { return QueryDfsOnly("small").has_value(); }));
    EXPECT_FALSE(QueryDfsOnly("large"));

    SetEnv("MOONCAKE_KVCS_MAX_PENDING_BYTES", "8192");
    provider_->SetDfsStorageBackend(backend_);
    ASSERT_TRUE(Eventually([&] { return QueryDfsOnly("large").has_value(); }));
    ExpectDfsValue("large", value);
}

TEST_F(KvcsTieringClientTest, SyncSwitchWaitsForKvcsWithoutExplicitDfs) {
    SetEnv("MOONCAKE_KVCS_SYNC_WRITE", "true");
    writer_->SetDfsStorageBackend(backend_);
    const std::string key = "sync-switch";
    std::string value(4096, 'b');
    std::vector<Slice> slices{{value.data(), value.size()}};
    disk_->blocked = true;
    auto put = std::async(std::launch::async, [&] {
        return writer_->Put(key, slices, ReplicateConfig{});
    });
    EXPECT_TRUE(Eventually([&] { return disk_->puts.load() == 1; }));
    EXPECT_EQ(put.wait_for(std::chrono::milliseconds(30)),
              std::future_status::timeout);
    disk_->blocked = false;
    ASSERT_TRUE(put.get());
    ExpectDfsValue(key, value);
}

TEST_F(KvcsTieringClientTest, BatchSyncAndImmutableUpsert) {
    std::vector<std::string> keys{"k1", "k2"}, values{"same", "same"};
    auto slices = MakeSlices(values);
    for (auto& r : writer_->BatchPut(keys, slices, DfsConfig())) ASSERT_TRUE(r);
    for (auto& key : keys) ExpectDfsValue(key, "same");
    auto calls = disk_->puts.load();
    for (auto& r : writer_->BatchUpsert(keys, slices, DfsConfig()))
        ASSERT_TRUE(r);
    EXPECT_EQ(disk_->puts.load(), calls);
}

TEST_F(KvcsTieringClientTest, FailedQueriesNeverDeleteExistingObjects) {
    std::vector<std::string> values(2, "same");
    auto slices = MakeSlices(values);
    auto path = [&](auto key) {
        return std::filesystem::path(root_) / EncodeKvcsKey(key);
    };
    for (auto key : {"single", "batch", "async"})
        std::ofstream(path(key)) << values[0];
    disk_->fail_query = true;
    auto single = writer_->Put("single", slices[0], DfsOnlyConfig());
    ASSERT_FALSE(single);
    EXPECT_EQ(single.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    auto batch = writer_->BatchPut({"batch", "new"}, slices, DfsOnlyConfig());
    ASSERT_EQ(batch.size(), 2u);
    EXPECT_FALSE(batch[0]);
    ASSERT_TRUE(batch[1]);
    ASSERT_TRUE(writer_->Put("async", slices[0], ReplicateConfig{}));
    ASSERT_TRUE(Eventually([&] { return disk_->query_errors == 5; }));
    ASSERT_TRUE(writer_->Remove("new", true));
    ASSERT_TRUE(
        Eventually([&] { return !std::filesystem::exists(path("new")); }));
    EXPECT_EQ(disk_->puts, 1);
    for (auto key : {"single", "batch", "async"})
        EXPECT_TRUE(std::filesystem::exists(path(key))) << key;
}

TEST_F(KvcsTieringClientTest, MixedUpsertOnlyWritesMisses) {
    std::vector<std::string> keys{"existing", "failed", "missing"};
    std::vector<std::string> values(keys.size(), "same");
    auto slices = MakeSlices(values);
    for (auto i : {0, 1})
        std::ofstream(std::filesystem::path(root_) / EncodeKvcsKey(keys[i]))
            << values[i];
    disk_->failed_query_key = EncodeKvcsKey(keys[1]);
    auto results = writer_->BatchUpsert(keys, slices, DfsOnlyConfig());
    ASSERT_EQ(results.size(), 3u);
    EXPECT_TRUE(results[0] && !results[1] && results[2]);
    ExpectNotFound(keys[1]);
    EXPECT_EQ(disk_->puts, 1);
    EXPECT_EQ(disk_->deletes, 0);
    EXPECT_TRUE(writer_->Upsert(keys[0], slices[0], DfsOnlyConfig()));
    EXPECT_EQ(disk_->puts, 1);
}

TEST_F(KvcsTieringClientTest,
       TimeoutPreservesReplicaAndIsolationBlocksCachedReads) {
    const std::string key = "held";
    std::string value(4096, 'a'), output(value.size(), 'x');
    std::vector<Slice> data{{value.data(), value.size()}},
        read{{output.data(), output.size()}};
    ASSERT_TRUE(writer_->Put(key, data, DfsOnlyConfig()));
    auto cached = QueryDfsOnly(key);
    ASSERT_TRUE(cached);
    disk_->get_error = ErrorCode::RPC_TIMEOUT;
    EXPECT_FALSE(writer_->Get(key, *cached, read));
    EXPECT_GT(disk_->reads, 0);
    disk_->get_error = ErrorCode::OK;
    ASSERT_TRUE(QueryDfsOnly(key));
    ASSERT_TRUE(writer_->Get(key, *cached, read));
    ASSERT_EQ(output, value);
    ASSERT_TRUE(master_.service()->SetKvcsCircuitBreaker(KvcsMode::ForceOpen));
    ASSERT_TRUE(Eventually([&] { return !writer_->Get(key, *cached, read); }));
    const auto reads = disk_->reads.load();
    EXPECT_FALSE(writer_->Get(key, *cached, read));
    std::unordered_map<std::string, std::vector<Slice>> batch{{key, read}};
    auto results = writer_->BatchGet({key}, {*cached}, batch);
    ASSERT_EQ(results.size(), 1u);
    EXPECT_FALSE(results[0]);
    EXPECT_EQ(disk_->reads, reads);
    EXPECT_EQ(disk_->deletes, 0);
}

TEST_F(KvcsTieringClientTest, RemoveDuringOffloadCleansLateWrite) {
    auto caller = CreateClient("127.0.0.1:18109");
    ASSERT_TRUE(caller);
    std::string payload(4096, 'x');
    std::vector<Slice> slices{{payload.data(), payload.size()}};
    for (std::string key : {"single", "all"}) {
        auto file = std::filesystem::path(root_) / EncodeKvcsKey(key);
        auto before = disk_->puts.load();
        disk_->blocked = true;
        ASSERT_TRUE(writer_->Put(key, slices, ReplicateConfig{}));
        ASSERT_TRUE(Eventually([&] { return disk_->puts > before; }));
        if (key == "single") {
            ASSERT_TRUE(caller->Remove(key, true));
        } else {
            auto count = caller->RemoveAll(true);
            ASSERT_TRUE(count);
            ASSERT_EQ(*count, 1);
        }
        EXPECT_FALSE(caller->Query(key));
        disk_->blocked = false;
        ASSERT_TRUE(Eventually([&] { return disk_->deletes > before; }));
        EXPECT_FALSE(std::filesystem::exists(file));
    }
}

TEST_F(KvcsTieringClientTest, CloseUnmountsMemoryWhileStoreIsAlive) {
    RealClient store;
    store.client_ = std::move(provider_);
    FileStorageConfig config;
    config.storage_filepath = root_;
    config.local_buffer_size = segment_size_;
    store.file_storage_ =
        std::make_shared<FileStorage>(config, store.client_, "");

    std::string value(4096, 'x');
    std::vector<Slice> slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put("closing", slices, DfsConfig()));
    auto before = writer_->Query("closing");
    ASSERT_TRUE(before);
    ASSERT_EQ(before->replicas.size(), 2u);

    auto close =
        std::async(std::launch::async, [&] { return store.tearDownAll(); });
    ASSERT_TRUE(Eventually([&] {
        auto current = writer_->Query("closing");
        return current && current->replicas.size() == 1 &&
               current->replicas.front().is_dfs_replica();
    }));
    // A reader can receive the old address just before the unmount RPC.
    auto mem =
        std::find_if(before->replicas.begin(), before->replicas.end(),
                     [](const auto& r) { return r.is_memory_replica(); });
    ASSERT_NE(mem, before->replicas.end());
    QueryResult held({*mem}, before->lease_timeout, before->object_checksum);
    std::string output(value.size(), ' ');
    std::vector<Slice> read{{output.data(), output.size()}};
    EXPECT_TRUE(writer_->Get("closing", held, read));
    EXPECT_TRUE(output == value);
    ASSERT_EQ(close.get(), 0);
    ExpectDfsOnlyValue("closing", value);
}

TEST_F(KvcsTieringClientTest, CloseDrainsCancelledOffload) {
    RealClient store;
    store.client_ = provider_;  // Another reference keeps Client alive.
    std::string payload(4096, 'x');
    std::vector<Slice> slices{{payload.data(), payload.size()}};
    disk_->blocked = true;
    ASSERT_TRUE(writer_->Put("closing", slices, ReplicateConfig{}));
    ASSERT_TRUE(Eventually([&] { return disk_->puts == 1; }));
    ASSERT_TRUE(writer_->Remove("closing", true));
    auto close =
        std::async(std::launch::async, [&] { return store.tearDownAll(); });
    EXPECT_EQ(close.wait_for(std::chrono::milliseconds(200)),
              std::future_status::timeout);
    disk_->blocked = false;
    EXPECT_EQ(close.get(), 0);
    EXPECT_TRUE(Eventually([&] { return disk_->deletes == 1; }));
}

TEST_F(DfsSyncClientTest, PutAndUpsertReturnAfterDfsWrite) {
    const std::string key = "sync_put_upsert";
    std::string initial(4096, 'A');
    std::vector<Slice> initial_slices{{initial.data(), initial.size()}};
    ASSERT_TRUE(writer_->Put(key, initial_slices, DfsConfig()).has_value());
    ExpectDfsValue(key, initial);

    std::string updated(4096, 'B');
    std::vector<Slice> updated_slices{{updated.data(), updated.size()}};
    auto leased_upsert = writer_->Upsert(key, updated_slices, DfsConfig());
    ASSERT_FALSE(leased_upsert.has_value());
    EXPECT_EQ(leased_upsert.error(), ErrorCode::OBJECT_HAS_LEASE);
    WaitForReadLeaseExpiry();
    ASSERT_TRUE(writer_->Upsert(key, updated_slices, DfsConfig()).has_value());
    ExpectDfsValue(key, updated);
}

TEST_F(DfsSyncClientTest, BatchPutAndBatchUpsertReturnAfterDfsWrite) {
    std::vector<std::string> keys{"sync_batch_0", "sync_batch_1"};
    std::vector<std::string> initial{std::string(4096, 'C'),
                                     std::string(4096, 'D')};
    auto initial_slices = MakeSlices(initial);
    auto put_results = writer_->BatchPut(keys, initial_slices, DfsConfig());
    ASSERT_EQ(put_results.size(), keys.size());
    ASSERT_TRUE(put_results[0].has_value());
    ASSERT_TRUE(put_results[1].has_value());
    ExpectDfsValue(keys[0], initial[0]);
    ExpectDfsValue(keys[1], initial[1]);

    std::vector<std::string> updated{std::string(4096, 'E'),
                                     std::string(4096, 'F')};
    auto updated_slices = MakeSlices(updated);
    auto leased_upserts =
        writer_->BatchUpsert(keys, updated_slices, DfsConfig());
    ASSERT_EQ(leased_upserts.size(), keys.size());
    for (const auto& result : leased_upserts) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_HAS_LEASE);
    }
    WaitForReadLeaseExpiry();
    auto upsert_results =
        writer_->BatchUpsert(keys, updated_slices, DfsConfig());
    ASSERT_EQ(upsert_results.size(), keys.size());
    ASSERT_TRUE(upsert_results[0].has_value());
    ASSERT_TRUE(upsert_results[1].has_value());
    ExpectDfsValue(keys[0], updated[0]);
    ExpectDfsValue(keys[1], updated[1]);
}

TEST_F(DfsSyncClientTest, PreferSameNodeBatchPutReturnsAfterDfsWrite) {
    std::vector<std::string> keys{"sync_same_node_0", "sync_same_node_1"};
    std::vector<std::string> values{std::string(4096, 'J'),
                                    std::string(4096, 'K')};
    auto slices = MakeSlices(values);
    auto config = DfsConfig();
    config.prefer_alloc_in_same_node = true;

    auto results = writer_->BatchPut(keys, slices, config);
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(results[0].has_value());
    ASSERT_TRUE(results[1].has_value());
    ExpectDfsValue(keys[0], values[0]);
    ExpectDfsValue(keys[1], values[1]);
}

TEST_F(DfsSyncClientTest, BatchDfsFailureOnlyRevokesFailedKey) {
    std::vector<std::string> keys{"sync_success", "sync_failure"};
    std::vector<std::string> values{std::string(4096, 'G'),
                                    std::string(4096, 'H')};
    auto slices = MakeSlices(values);
    adapter_->FailWriteCall(adapter_->WriteCalls() + 2);

    auto results = writer_->BatchPut(keys, slices, DfsConfig());
    ASSERT_EQ(results.size(), keys.size());
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::FILE_WRITE_FAIL);
    ExpectDfsValue(keys[0], values[0]);

    auto failed_query = writer_->Query(keys[1]);
    ASSERT_FALSE(failed_query.has_value());
    EXPECT_EQ(failed_query.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(DfsSyncClientTest, MissingDfsBackendRevokesObject) {
    auto client_without_backend = CreateClient("127.0.0.1:18103");
    ASSERT_NE(client_without_backend, nullptr);
    std::string value(4096, 'I');
    std::vector<Slice> slices{{value.data(), value.size()}};

    auto result =
        client_without_backend->Put("sync_no_backend", slices, DfsConfig());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    auto query = client_without_backend->Query("sync_no_backend");
    ASSERT_FALSE(query.has_value());
    EXPECT_EQ(query.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(DfsSyncClientTest, ExistingClientUsesOnlineExpandedDfsCapacity) {
    const std::string old_key = "before_expansion";
    std::string old_value(4096, 'O');
    std::vector<Slice> old_slices{{old_value.data(), old_value.size()}};
    ASSERT_TRUE(writer_->Put(old_key, old_slices, DfsConfig()));
    auto old_query = QueryDfsOnly(old_key);
    ASSERT_TRUE(old_query);
    const auto old_path = old_query->replicas[0].get_dfs_descriptor().file_path;
    auto expanded = master_.service()->ExpandDfsShards(4);
    ASSERT_TRUE(expanded);
    EXPECT_EQ(*expanded, 4);

    std::string new_key;
    for (int i = 0; i < 1000; ++i) {
        new_key = "after_expansion_" + std::to_string(i);
        if (std::hash<std::string>{}(new_key) % 4 == 3) break;
    }
    ASSERT_EQ(std::hash<std::string>{}(new_key) % 4, 3);
    std::string value(4096, 'N');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(new_key, write_slices, DfsConfig()));
    auto query = QueryDfsOnly(new_key);
    ASSERT_TRUE(query);
    EXPECT_EQ(query->replicas[0].get_dfs_descriptor().shard_idx, 3);
    std::string output(value.size(), '\0');
    std::vector<Slice> read_slices{{output.data(), output.size()}};
    ASSERT_TRUE(writer_->Get(new_key, *query, read_slices));
    EXPECT_EQ(output, value);
    ExpectDfsValue(old_key, old_value);
    auto after = QueryDfsOnly(old_key);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->replicas[0].get_dfs_descriptor().file_path, old_path);
}

TEST_F(DfsSyncClientTest, GetReadsDfsIntoMultipleSlices) {
    const std::string key = "dfs_multi_slice_get";
    std::string value(4096, 'M');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    std::vector<char> first(1024), second(3072);
    std::vector<Slice> read_slices{{first.data(), first.size()},
                                   {second.data(), second.size()}};
    ASSERT_TRUE(writer_->Get(key, *query, read_slices).has_value());
    EXPECT_EQ(std::memcmp(value.data(), first.data(), first.size()), 0);
    EXPECT_EQ(
        std::memcmp(value.data() + first.size(), second.data(), second.size()),
        0);
}

TEST_F(DfsSyncClientTest, BatchGetUsesExplicitDfsDescriptors) {
    std::vector<std::string> keys{"dfs_batch_read_0", "dfs_batch_read_1"};
    std::vector<std::string> values{std::string(4096, 'N'),
                                    std::string(4096, 'O')};
    auto write_slices = MakeSlices(values);
    auto put_results = writer_->BatchPut(keys, write_slices, DfsConfig());
    ASSERT_EQ(put_results.size(), keys.size());
    ASSERT_TRUE(put_results[0].has_value());
    ASSERT_TRUE(put_results[1].has_value());

    std::vector<QueryResult> queries;
    queries.reserve(keys.size());
    for (const auto& key : keys) {
        auto query = QueryDfsOnly(key);
        ASSERT_TRUE(query.has_value());
        queries.push_back(*query);
    }

    std::vector<std::string> output{std::string(4096, '\0'),
                                    std::string(4096, '\0')};
    std::unordered_map<std::string, std::vector<Slice>> read_slices;
    for (size_t i = 0; i < keys.size(); ++i) {
        read_slices[keys[i]] = {{output[i].data(), output[i].size()}};
    }
    auto get_results = writer_->BatchGet(keys, queries, read_slices);
    ASSERT_EQ(get_results.size(), keys.size());
    ASSERT_TRUE(get_results[0].has_value());
    ASSERT_TRUE(get_results[1].has_value());
    EXPECT_EQ(output[0], values[0]);
    EXPECT_EQ(output[1], values[1]);
}

TEST_F(DfsSyncClientTest, BatchGetVerifiesDfsChecksum) {
    if (!ClientObjectChecksumConfig::IsEnabledAtFirstUse()) {
        GTEST_SKIP() << "MOONCAKE_STORE_CHECKSUM is not enabled";
    }

    const std::string key = "dfs_batch_checksum";
    std::string value(4096, 'P');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    ASSERT_TRUE(query->object_checksum.has_value());
    std::vector<Replica::Descriptor> replicas = query->replicas;
    std::vector<QueryResult> queries;
    queries.emplace_back(
        std::move(replicas), query->lease_timeout,
        std::optional<uint64_t>(*query->object_checksum ^ uint64_t{1}));

    std::string output(value.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> read_slices;
    read_slices[key] = {{output.data(), output.size()}};
    auto results = writer_->BatchGet({key}, queries, read_slices);
    ASSERT_EQ(results.size(), 1);
    ASSERT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::CHECKSUM_MISMATCH);
}

TEST_F(DfsSyncClientTest, GetVerifiesDfsChecksumAndRecordsError) {
    if (!ClientObjectChecksumConfig::IsEnabledAtFirstUse()) {
        GTEST_SKIP() << "MOONCAKE_STORE_CHECKSUM is not enabled";
    }
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }

    const std::string key = "dfs_single_checksum";
    std::string value(4096, 'V');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    ASSERT_TRUE(query->object_checksum.has_value());

    const std::array<std::string, 1> mismatch_label{
        toString(ErrorCode::CHECKSUM_MISMATCH)};
    const int64_t base_read_ops = metric->dfs_read_ops.value();
    const int64_t base_errors = metric->dfs_read_errors.value(mismatch_label);

    const std::optional<uint64_t> bad_checksum(*query->object_checksum ^
                                               uint64_t{1});
    std::vector<Replica::Descriptor> replicas = query->replicas;
    QueryResult corrupted(std::move(replicas), query->lease_timeout,
                          bad_checksum);

    std::vector<char> output(value.size());
    std::vector<Slice> read_slices{{output.data(), output.size()}};
    auto result = writer_->Get(key, corrupted, read_slices);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::CHECKSUM_MISMATCH);

    // The I/O completed, so it still counts as a read op, exactly as in the
    // batch path; the rejection lands in the error family instead.
    EXPECT_EQ(metric->dfs_read_ops.value(), base_read_ops + 1);
    EXPECT_EQ(metric->dfs_read_errors.value(mismatch_label), base_errors + 1);
}

TEST_F(DfsSyncClientTest, DfsMetricsCountSuccessfulWriteAndRead) {
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const int64_t base_write_ops = metric->dfs_write_ops.value();
    const int64_t base_write_bytes = metric->dfs_write_bytes.value();
    const int64_t base_read_ops = metric->dfs_read_ops.value();
    const int64_t base_read_bytes = metric->dfs_read_bytes.value();

    const std::string key = "dfs_metric_success";
    std::string value(4096, 'Q');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    EXPECT_EQ(metric->dfs_write_ops.value(), base_write_ops + 1);
    EXPECT_EQ(metric->dfs_write_bytes.value(),
              base_write_bytes + static_cast<int64_t>(value.size()));

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    std::vector<char> output(value.size());
    std::vector<Slice> read_slices{{output.data(), output.size()}};
    ASSERT_TRUE(writer_->Get(key, *query, read_slices).has_value());

    EXPECT_EQ(metric->dfs_read_ops.value(), base_read_ops + 1);
    EXPECT_EQ(metric->dfs_read_bytes.value(),
              base_read_bytes + static_cast<int64_t>(value.size()));
    // Host-resident slices never go through the D2H staging path.
    EXPECT_EQ(metric->dfs_writes_skipped.value(), 0);
}

TEST_F(DfsSyncClientTest, RangeReadMetricsCountWindowBytes) {
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const int64_t base_read_ops = metric->dfs_read_ops.value();
    const int64_t base_read_bytes = metric->dfs_read_bytes.value();

    const std::string key = "dfs_metric_window";
    std::string value(4096, 'W');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    ASSERT_FALSE(query->replicas.empty());

    constexpr size_t kWindow = 1024;
    std::vector<char> output(kWindow, '\0');
    auto results = writer_->BatchReadFileReplicaRanges(
        {key}, {query->replicas.front()}, {Slice{output.data(), kWindow}}, {0});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_TRUE(results[0].has_value()) << toString(results[0].error());
    EXPECT_EQ(std::memcmp(output.data(), value.data(), kWindow), 0);
    EXPECT_EQ(metric->dfs_read_ops.value(), base_read_ops + 1);
    EXPECT_EQ(metric->dfs_read_bytes.value(),
              base_read_bytes + static_cast<int64_t>(kWindow));
}

TEST_F(DfsSyncClientTest, DfsMetricsCountWriteFailureSeparatelyFromOps) {
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const std::array<std::string, 1> write_fail_label{
        toString(ErrorCode::FILE_WRITE_FAIL)};
    const int64_t base_write_ops = metric->dfs_write_ops.value();
    const int64_t base_errors =
        metric->dfs_write_errors.value(write_fail_label);

    std::vector<std::string> keys{"dfs_metric_ok", "dfs_metric_fail"};
    std::vector<std::string> values{std::string(4096, 'R'),
                                    std::string(4096, 'S')};
    auto slices = MakeSlices(values);
    adapter_->FailWriteCall(adapter_->WriteCalls() + 2);

    auto results = writer_->BatchPut(keys, slices, DfsConfig());
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());

    // The failed key must not inflate ops/bytes; it lands in the error family
    // instead, keyed by the ErrorCode name.
    EXPECT_EQ(metric->dfs_write_ops.value(), base_write_ops + 1);
    EXPECT_EQ(metric->dfs_write_errors.value(write_fail_label),
              base_errors + 1);
}

TEST_F(DfsSyncClientTest, DfsMetricsRecordUnavailableBackend) {
    auto client_without_backend = CreateClient("127.0.0.1:18104");
    ASSERT_NE(client_without_backend, nullptr);
    auto* metric = client_without_backend->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const std::array<std::string, 1> unavailable_label{
        toString(ErrorCode::DFS_SERVICE_UNAVAILABLE)};
    ASSERT_EQ(metric->dfs_write_errors.value(unavailable_label), 0);

    std::string value(4096, 'T');
    std::vector<Slice> slices{{value.data(), value.size()}};
    auto result = client_without_backend->Put("dfs_metric_no_backend", slices,
                                              DfsConfig());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(metric->dfs_write_errors.value(unavailable_label), 1);
    EXPECT_EQ(metric->dfs_write_ops.value(), 0);
}

TEST_F(DfsSyncClientTest, DfsMetricsAppearInSerializedOutput) {
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const std::string key = "dfs_metric_serialize";
    std::string value(4096, 'U');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto serialized = writer_->SerializeMetrics();
    ASSERT_TRUE(serialized.has_value());
    EXPECT_NE(serialized->find("mooncake_dfs_write_bytes_total"),
              std::string::npos);
    EXPECT_NE(serialized->find("mooncake_dfs_write_ops_total"),
              std::string::npos);

    auto summary = writer_->GetSummaryMetrics();
    ASSERT_TRUE(summary.has_value());
    EXPECT_NE(summary->find("=== DFS Metrics Summary ==="), std::string::npos);
}

TEST_F(DfsSyncClientTest, DfsOnlyPutGetRemoveAndReput) {
    const std::string key = "dfs_only_put";
    std::string value(4096, 'a');
    std::vector<Slice> slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, value);

    WaitForReadLeaseExpiry();
    ASSERT_TRUE(writer_->Remove(key).has_value());
    ExpectNotFound(key);

    std::string larger(8192, 'b');
    std::vector<Slice> larger_slices{{larger.data(), larger.size()}};
    ASSERT_TRUE(writer_->Put(key, larger_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, larger);
}

TEST_F(DfsSyncClientTest, DfsOnlyBatchFailureOnlyRevokesFailedKey) {
    std::vector<std::string> keys{"dfs_only_ok", "dfs_only_fail"};
    std::vector<std::string> values{std::string(4096, 'c'),
                                    std::string(4096, 'd')};
    auto slices = MakeSlices(values);
    adapter_->FailWriteCall(adapter_->WriteCalls() + 2);

    auto results = writer_->BatchPut(keys, slices, DfsOnlyConfig());
    adapter_->ClearWriteFailure();
    ASSERT_EQ(results.size(), keys.size());
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::FILE_WRITE_FAIL);
    ExpectDfsOnlyValue(keys[0], values[0]);
    ExpectNotFound(keys[1]);

    // The revoked key and its extent can be reused.
    std::vector<Slice> retry{{values[1].data(), values[1].size()}};
    ASSERT_TRUE(writer_->Put(keys[1], retry, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(keys[1], values[1]);
}

TEST_F(DfsSyncClientTest, DfsOnlyUpsertSameSizeResizeAndBatch) {
    const std::string key = "dfs_only_upsert";
    std::string initial(4096, 'e');
    std::vector<Slice> initial_slices{{initial.data(), initial.size()}};
    ASSERT_TRUE(
        writer_->Upsert(key, initial_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, initial);

    WaitForReadLeaseExpiry();
    std::string same_size(4096, 'f');
    std::vector<Slice> same_slices{{same_size.data(), same_size.size()}};
    ASSERT_TRUE(writer_->Upsert(key, same_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, same_size);

    WaitForReadLeaseExpiry();
    std::string resized(12288, 'g');
    std::vector<Slice> resized_slices{{resized.data(), resized.size()}};
    ASSERT_TRUE(
        writer_->Upsert(key, resized_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, resized);

    WaitForReadLeaseExpiry();
    std::vector<std::string> keys{key, "dfs_only_upsert_new"};
    std::vector<std::string> values{std::string(4096, 'h'),
                                    std::string(4096, 'i')};
    auto batch_slices = MakeSlices(values);
    auto results = writer_->BatchUpsert(keys, batch_slices, DfsOnlyConfig());
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(results[0].has_value());
    ASSERT_TRUE(results[1].has_value());
    ExpectDfsOnlyValue(keys[0], values[0]);
    ExpectDfsOnlyValue(keys[1], values[1]);
}

TEST_F(DfsSyncClientTest, DfsOnlyUpsertMatchesMemoryLostTopology) {
    const std::string key = "dfs_only_memory_lost";
    std::string initial(4096, 'j');
    std::vector<Slice> initial_slices{{initial.data(), initial.size()}};
    ASSERT_TRUE(writer_->Put(key, initial_slices, DfsConfig()).has_value());
    ASSERT_TRUE(provider_->UnmountSegment(segment_, segment_size_).has_value());
    ExpectDfsOnlyValue(key, initial);

    WaitForReadLeaseExpiry();
    std::string updated(4096, 'k');
    std::vector<Slice> updated_slices{{updated.data(), updated.size()}};
    auto mismatched = writer_->Upsert(key, updated_slices, DfsConfig());
    ASSERT_FALSE(mismatched.has_value());
    EXPECT_EQ(mismatched.error(), ErrorCode::INVALID_PARAMS);
    ExpectDfsOnlyValue(key, initial);

    WaitForReadLeaseExpiry();
    ASSERT_TRUE(
        writer_->Upsert(key, updated_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, updated);
}

}  // namespace mooncake::test
