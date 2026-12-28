#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <latch>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "storage/distributed/kvcs/kvcs_driver.h"
#include "thread_pool.h"

namespace mooncake {

inline ErrorCode KvcsReadTimeout(bool budget_limited, int64_t remaining_ns) {
    // The SDK ring worker rejects reads with 1 ms or less left.
    constexpr int64_t kMinWaitNs = 1'000'000;
    return budget_limited && remaining_ns <= kMinWaitNs
               ? ErrorCode::KVCS_GET_BUDGET_EXHAUSTED
               : ErrorCode::RPC_TIMEOUT;
}

class KvcsBatchWindow {
   public:
    explicit KvcsBatchWindow(size_t width) : width_(width) {}

    // Each worker claims another slice as soon as its synchronous SDK call
    // returns. All workers must release the caller's buffers before Run
    // returns.
    template <typename Submit>
    void Run(std::span<const KvcsIoRequest> destinations,
             std::span<const size_t> indices, size_t batch_size,
             int64_t deadline_ns, KvcsIoResults& results, Submit&& submit,
             ErrorCode timeout = ErrorCode::RPC_TIMEOUT) {
        if (indices.empty()) return;
        const auto batches = 1 + (indices.size() - 1) / batch_size;
        std::atomic<size_t> next{0};
        auto drain = [&] {
            for (;;) {
                const size_t begin =
                    next.fetch_add(batch_size, std::memory_order_relaxed);
                if (begin >= indices.size()) return;
                const auto count = std::min(batch_size, indices.size() - begin);
                auto error = timeout;
                const auto now =
                    std::chrono::steady_clock::now().time_since_epoch();
                if (std::chrono::duration_cast<std::chrono::nanoseconds>(now)
                        .count() < deadline_ns) {
                    try {
                        submit(begin, count);
                        continue;
                    } catch (...) {
                        error = ErrorCode::INTERNAL_ERROR;
                    }
                }
                for (auto i : indices.subspan(begin, count))
                    results[i] = tl::unexpected(error);
            }
        };
        if (width_ <= 1 || batches == 1 ||
            (!destinations.empty() && Overlap(destinations, indices))) {
            drain();
            return;
        }
        const auto slots = std::min(width_, batches);
        if (slots <= 1) {
            drain();
            return;
        }
        const auto helpers = slots - 1;
        std::latch done(helpers);
        size_t submitted = 0;
        try {
            std::call_once(
                init_, [&] { pool_ = std::make_unique<ThreadPool>(width_); });
            for (; submitted < helpers; ++submitted) {
                pool_->enqueue([&] {
                    drain();
                    done.count_down();
                });
            }
        } catch (...) {
            LOG_EVERY_N(WARNING, 100)
                << "KVCS batch window could only start " << submitted << " of "
                << helpers << " tasks";
            done.count_down(helpers - submitted);
        }
        drain();
        done.wait();
    }

   private:
    static bool Overlap(std::span<const KvcsIoRequest> destinations,
                        std::span<const size_t> indices) {
        size_t total_slices = 0;
        for (auto i : indices) total_slices += destinations[i].slices.size();
        std::vector<std::pair<uintptr_t, uintptr_t>> ranges;
        ranges.reserve(total_slices);
        for (auto i : indices) {
            for (const auto& slice : destinations[i].slices) {
                const auto begin = reinterpret_cast<uintptr_t>(slice.ptr);
                ranges.emplace_back(begin, begin + slice.size);
            }
        }
        std::sort(ranges.begin(), ranges.end());
        for (size_t i = 1; i < ranges.size(); ++i)
            if (ranges[i].first < ranges[i - 1].second) return true;
        return false;
    }

    const size_t width_;
    std::once_flag init_;
    std::unique_ptr<ThreadPool> pool_;
};

}  // namespace mooncake
