#pragma once

#include <cstddef>
#include <cstring>
#include <span>
#include <vector>

#include "storage/distributed/kvcs/kvcs_driver.h"

namespace mooncake {

// The driver owns these streams. A batch borrows one copy context exclusively
// until all SDK callbacks have returned; Finish drains every used device.
class KvcsScatterCopy {
   public:
    struct Completion {
        bool ok;
        bool drained;
    };
    struct Stream {
        int device;
        void* handle;
        bool pending = false;
    };
    KvcsScatterCopy() = default;
    KvcsScatterCopy(const KvcsScatterCopy&) = delete;
    KvcsScatterCopy& operator=(const KvcsScatterCopy&) = delete;
    ~KvcsScatterCopy() {
        if (Drain() && destroy_) destroy_(*this);
    }
    bool Copy(const KvcsIoRequest& request, const void* data) noexcept {
        try {
            return !failed_ && request.scatter &&
                   request.scatter(*this, request, data);
        } catch (...) {
            // A later allocation can fail after earlier DMA submissions.
            Finish();
            return false;
        }
    }
    bool Finish() noexcept {
        Drain();
        return !failed_;
    }
    // Operation failures poison reuse, but do not prevent releasing resources
    // once all submitted work has completed (including after a later drain).
    bool Drain() noexcept {
        const auto result = finish_ ? finish_(*this) : Completion{true, true};
        failed_ |= !result.ok || !result.drained;
        return result.drained;
    }

    Completion (*finish_)(KvcsScatterCopy&) noexcept = nullptr;
    void (*destroy_)(KvcsScatterCopy&) noexcept = nullptr;
    std::vector<Stream> streams_;
    bool pinned_source_ = false;
    bool failed_ = false;
};

inline bool ScatterOne(const KvcsIoRequest& request, const void* data) {
    KvcsScatterCopy copy;
    const bool submitted = copy.Copy(request, data);
    const bool finished = copy.Finish();
    return submitted && finished;
}

// Only successful registrations belong to this driver. Failed unregistrations
// stay recorded so the caller can retain the SDK mappings instead of unmapping
// memory that CUDA may still own.
class KvcsIovRegistration {
   public:
    void Register(std::span<const Slice> regions,
                  const KvcsHostRegistration& registration, int device) {
        registration_ = &registration;
        device_ = device;
        regions_.reserve(regions.size());
        for (const auto& region : regions) {
            if (!region.ptr || !region.size ||
                region.size >
                    UINTPTR_MAX - reinterpret_cast<uintptr_t>(region.ptr))
                continue;
            if (registration.pin(region.ptr, region.size, device_))
                regions_.push_back(region);
        }
    }
    bool Unregister() noexcept {
        size_t remaining = 0;
        for (const auto& region : regions_) {
            if (!registration_->unpin(region.ptr, device_))
                regions_[remaining++] = region;
        }
        regions_.resize(remaining);
        return regions_.empty();
    }
    std::span<const Slice> Regions() const { return regions_; }

   private:
    const KvcsHostRegistration* registration_ = nullptr;
    int device_ = -1;
    std::vector<Slice> regions_;
};

enum class KvcsReadState {
    Pending,
    Submitted,
    Copied,
    InvalidLength,
    CopyFailed
};

class KvcsScatterBatch {
   public:
    explicit KvcsScatterBatch(std::span<const KvcsIoRequest> requests,
                              std::span<const Slice> pinned = {},
                              KvcsScatterCopy* copy = nullptr,
                              std::span<const size_t> indices = {},
                              bool allow_contiguous_fallback = false)
        : requests_(requests),
          indices_(indices),
          pinned_(pinned),
          states_(indices.empty() ? requests.size() : indices.size(),
                  KvcsReadState::Pending),
          copy_(copy ? *copy : owned_copy_),
          allow_contiguous_fallback_(allow_contiguous_fallback) {}

    static void Receive(int count, const void* const* data, const size_t* sizes,
                        const int* statuses, void* ctx) noexcept {
        auto& batch = *static_cast<KvcsScatterBatch*>(ctx);
        if (count < 0 || static_cast<size_t>(count) != batch.states_.size() ||
            !data || !sizes || !statuses) {
            for (auto& state : batch.states_)
                if (state == KvcsReadState::Pending)
                    state = KvcsReadState::CopyFailed;
            return;
        }
        for (size_t i = 0; i < batch.states_.size(); ++i) {
            auto& state = batch.states_[i];
            if (statuses[i] <= 0 || state != KvcsReadState::Pending) continue;
            const auto& request = batch.RequestAt(i);
            if (!data[i] || sizes[i] != request.size) {
                state = KvcsReadState::InvalidLength;
                continue;
            }
            try {
                if (!request.scatter && batch.allow_contiguous_fallback_) {
                    if (batch.copy_.failed_ || request.slices.empty()) {
                        state = KvcsReadState::CopyFailed;
                    } else {
                        std::memcpy(request.slices.front().ptr, data[i],
                                    request.size);
                        state = KvcsReadState::Submitted;
                    }
                    continue;
                }
                batch.copy_.pinned_source_ = batch.IsPinned(data[i], sizes[i]);
                state = batch.copy_.Copy(request, data[i])
                            ? KvcsReadState::Submitted
                            : KvcsReadState::CopyFailed;
                if (state == KvcsReadState::Submitted &&
                    batch.copy_.pinned_source_)
                    ++batch.pinned_copies_;
            } catch (...) {
                state = KvcsReadState::CopyFailed;
            }
        }
        // Even a failed submission can follow successful asynchronous copies.
        // The SDK may reuse every source address immediately after this
        // returns.
        const bool ready = batch.copy_.Finish();
        for (auto& state : batch.states_)
            if (state == KvcsReadState::Submitted)
                state =
                    ready ? KvcsReadState::Copied : KvcsReadState::CopyFailed;
    }
    KvcsReadState operator[](size_t i) const { return states_[i]; }
    size_t PinnedCopies() const { return pinned_copies_; }

   private:
    const KvcsIoRequest& RequestAt(size_t i) const noexcept {
        return indices_.empty() ? requests_[i] : requests_[indices_[i]];
    }
    bool IsPinned(const void* data, size_t size) const noexcept {
        const auto address = reinterpret_cast<uintptr_t>(data);
        for (const auto& region : pinned_) {
            const auto base = reinterpret_cast<uintptr_t>(region.ptr);
            if (base <= address && size <= region.size &&
                address - base <= region.size - size)
                return true;
        }
        return false;
    }
    std::span<const KvcsIoRequest> requests_;
    std::span<const size_t> indices_;
    std::span<const Slice> pinned_;
    std::vector<KvcsReadState> states_;
    KvcsScatterCopy owned_copy_;
    KvcsScatterCopy& copy_;
    size_t pinned_copies_ = 0;
    bool allow_contiguous_fallback_ = false;
};

}  // namespace mooncake
