#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"

#include <array>
#include <unordered_set>
#include <utility>

#include <glog/logging.h>

#include "storage/distributed/kvcs/kvcs_capi_driver.h"
#include "storage/distributed/kvcs/kvcs_efc_target.h"

namespace mooncake {
namespace {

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
            if (!iov.iov_base || iov.iov_len == 0 ||
                iov.iov_len > driver_->MaxValueSize() - size) {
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

    auto query = [&](const auto& indices, const auto& batch) {
        RunKvcsBatch<void>(
            indices, results, [&] { return driver_->BatchQuery(batch); },
            [](auto result, size_t) { return result; });
    };
    query(put_indices, puts);

    std::vector<KvcsIoRequest> pending;
    size_t reused = 0;
    std::vector<size_t> pending_indices;
    for (size_t i = 0; i < puts.size(); ++i) {
        const auto index = put_indices[i];
        if (results[index]) ++reused;
        if (results[index] ||
            results[index].error() != ErrorCode::OBJECT_NOT_FOUND)
            continue;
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
    query(put_indices, puts);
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
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        auto key = EncodeKey(request.logical_key);
        if (!key || !request.buffer || request.size == 0 ||
            request.size > driver_->MaxValueSize()) {
            results[i] = tl::make_unexpected(key ? ErrorCode::INVALID_PARAMS
                                                 : key.error());
            continue;
        }
        gets.push_back({std::move(*key),
                        {{request.buffer, request.size}},
                        request.size,
                        request.on_ready});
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
    if (!initialized_) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    auto encoded = EncodeKey(key);
    if (!encoded) return tl::make_unexpected(encoded.error());
    KvcsIoRequest request{std::move(*encoded), {}, 0};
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
