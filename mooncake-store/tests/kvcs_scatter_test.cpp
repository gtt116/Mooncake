#include "storage/distributed/kvcs/kvcs_scatter.h"

#include <array>
#include <cstring>
#include <functional>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

struct DeferredCopy : KvcsScatterCopy {
    std::vector<std::function<void()>> pending;
    size_t submitted = 0;
    size_t waits = 0;
    bool fail_submit = false;
    bool fail_wait = false;
    DeferredCopy() {
        finish_ = [](KvcsScatterCopy& context) noexcept {
            auto& copy = static_cast<DeferredCopy&>(context);
            ++copy.waits;
            for (auto& task : copy.pending) task();
            copy.pending.clear();
            return Completion{!copy.fail_wait, !copy.fail_wait};
        };
    }
    ~DeferredCopy() {
        Finish();
        finish_ = nullptr;
    }
    static bool Submit(KvcsScatterCopy& context, const KvcsIoRequest& request,
                       const void* data) {
        auto& copy = static_cast<DeferredCopy&>(context);
        ++copy.submitted;
        copy.pending.push_back([&request, data] {
            auto* src = static_cast<const char*>(data);
            for (const auto& slice : request.slices) {
                std::memcpy(slice.ptr, src, slice.size);
                src += slice.size;
            }
        });
        return !copy.fail_submit;
    }
};

TEST(KvcsScatterTest, DrainsBeforeCallbackSourceReuseAndSkipsRepeatedHits) {
    std::array<char, 3> first{}, second{};
    char source[] = "abcdef";
    KvcsIoRequest request{"key",
                          {{first.data(), 3}, {second.data(), 3}},
                          6,
                          {},
                          DeferredCopy::Submit};
    DeferredCopy copy;
    KvcsScatterBatch batch({&request, 1}, {}, &copy);
    const void* data[] = {source};
    const size_t lengths[] = {6};
    const int status[] = {6};
    KvcsScatterBatch::Receive(1, data, lengths, status, &batch);
    std::memset(source, 'x', 6);  // The SDK can reuse its mapping immediately.
    KvcsScatterBatch::Receive(1, data, lengths, status, &batch);
    EXPECT_EQ(std::string(first.data(), 3), "abc");
    EXPECT_EQ(std::string(second.data(), 3), "def");
    EXPECT_EQ(batch[0], KvcsReadState::Copied);
    EXPECT_EQ(copy.submitted, 1);
    EXPECT_TRUE(copy.pending.empty());
}

TEST(KvcsScatterTest, PartialCallbacksLeaveOnlyUnfinishedKeysPending) {
    std::array<char, 4> destination{};
    std::array<KvcsIoRequest, 2> requests{
        {{"first", {{destination.data(), 2}}, 2, {}, DeferredCopy::Submit},
         {"second",
          {{destination.data() + 2, 2}},
          2,
          {},
          DeferredCopy::Submit}}};
    DeferredCopy copy;
    KvcsScatterBatch batch(requests, {}, &copy);
    const void* data[] = {"ab", "cd"};
    const size_t lengths[] = {2, 2};
    int statuses[] = {2, 0};
    KvcsScatterBatch::Receive(2, data, lengths, statuses, &batch);
    EXPECT_EQ(batch[0], KvcsReadState::Copied);
    EXPECT_EQ(batch[1], KvcsReadState::Pending);
    statuses[0] = -1;
    statuses[1] = 2;
    KvcsScatterBatch::Receive(2, data, lengths, statuses, &batch);
    EXPECT_EQ(std::string(destination.data(), 4), "abcd");
    EXPECT_EQ(copy.submitted, 2);
}

TEST(KvcsScatterTest, OneWaitCompletesAllItemsInCallback) {
    std::array<char, 4> destination{};
    std::array<KvcsIoRequest, 2> requests{
        {{"first", {{destination.data(), 2}}, 2, {}, DeferredCopy::Submit},
         {"second",
          {{destination.data() + 2, 2}},
          2,
          {},
          DeferredCopy::Submit}}};
    DeferredCopy copy;
    KvcsScatterBatch batch(requests, {}, &copy);
    const void* data[] = {"ab", "cd"};
    const size_t lengths[] = {2, 2};
    const int statuses[] = {2, 2};
    KvcsScatterBatch::Receive(2, data, lengths, statuses, &batch);
    EXPECT_EQ(copy.waits, 1);
    EXPECT_EQ(batch[0], KvcsReadState::Copied);
    EXPECT_EQ(batch[1], KvcsReadState::Copied);
    EXPECT_EQ(std::string(destination.data(), 4), "abcd");
}

TEST(KvcsScatterTest, FailedSubmissionStillDrainsAlreadySubmittedWork) {
    char destination = 0;
    KvcsIoRequest request{
        "key", {{&destination, 1}}, 1, {}, DeferredCopy::Submit};
    DeferredCopy copy;
    copy.fail_submit = true;
    KvcsScatterBatch batch({&request, 1}, {}, &copy);
    const void* data[] = {"x"};
    const size_t lengths[] = {1};
    const int statuses[] = {1};
    KvcsScatterBatch::Receive(1, data, lengths, statuses, &batch);
    EXPECT_EQ(batch[0], KvcsReadState::CopyFailed);
    EXPECT_EQ(destination, 'x');
    EXPECT_TRUE(copy.pending.empty());
}

TEST(KvcsScatterTest, FailedWaitCannotReportAHitOrReuseTheContext) {
    char destination = 0;
    KvcsIoRequest request{
        "key", {{&destination, 1}}, 1, {}, DeferredCopy::Submit};
    DeferredCopy copy;
    copy.fail_wait = true;
    KvcsScatterBatch batch({&request, 1}, {}, &copy);
    const void* data[] = {"x"};
    const size_t lengths[] = {1};
    const int statuses[] = {1};
    KvcsScatterBatch::Receive(1, data, lengths, statuses, &batch);
    EXPECT_EQ(batch[0], KvcsReadState::CopyFailed);
    EXPECT_FALSE(copy.Copy(request, "y"));
    EXPECT_EQ(copy.submitted, 1);
}

TEST(KvcsScatterTest, LaterDrainDoesNotClearFailureOrPermitReuse) {
    char destination = 0;
    KvcsIoRequest request{
        "key", {{&destination, 1}}, 1, {}, DeferredCopy::Submit};
    DeferredCopy copy;
    copy.fail_wait = true;
    KvcsScatterBatch batch({&request, 1}, {}, &copy);
    const void* data[] = {"x"};
    const size_t lengths[] = {1};
    const int statuses[] = {1};
    KvcsScatterBatch::Receive(1, data, lengths, statuses, &batch);
    EXPECT_FALSE(copy.Drain());
    copy.fail_wait = false;
    EXPECT_TRUE(copy.Drain());
    EXPECT_FALSE(copy.Finish());
    EXPECT_FALSE(copy.Copy(request, "y"));
    KvcsScatterBatch::Receive(1, data, lengths, statuses, &batch);
    EXPECT_EQ(batch[0], KvcsReadState::CopyFailed);
    EXPECT_EQ(copy.submitted, 1);
}

TEST(KvcsScatterTest, UnconfirmedCompletionDoesNotDestroyStreams) {
    KvcsScatterCopy copy;
    copy.finish_ = [](KvcsScatterCopy&) noexcept {
        return KvcsScatterCopy::Completion{false, false};
    };
    copy.destroy_ = [](KvcsScatterCopy&) noexcept {
        ADD_FAILURE() << "Unconfirmed copies must retain their streams";
    };
    EXPECT_FALSE(copy.Drain());
}

TEST(KvcsScatterTest, RejectsWrongLengthsAndMalformedCallbacks) {
    char destination = 'z';
    KvcsIoRequest request{
        "key", {{&destination, 1}}, 1, {}, DeferredCopy::Submit};
    DeferredCopy copy;
    KvcsScatterBatch batch({&request, 1}, {}, &copy);
    const void* data[] = {"xx"};
    const size_t lengths[] = {2};
    const int statuses[] = {2};
    KvcsScatterBatch::Receive(1, data, lengths, statuses, &batch);
    EXPECT_EQ(batch[0], KvcsReadState::InvalidLength);
    EXPECT_EQ(copy.submitted, 0);
    EXPECT_EQ(destination, 'z');
    KvcsScatterBatch malformed({&request, 1}, {}, &copy);
    KvcsScatterBatch::Receive(2, data, lengths, statuses, &malformed);
    EXPECT_EQ(malformed[0], KvcsReadState::CopyFailed);
}

TEST(KvcsScatterTest, RegisteredCoverageMustContainTheEntireSource) {
    char source[] = "abcd";
    std::array<char, 4> destination{};
    std::array<Slice, 1> regions{{{source, 3}}};
    std::array<KvcsIoRequest, 2> requests{
        {{"first", {{destination.data(), 2}}, 2, {}, DeferredCopy::Submit},
         {"second",
          {{destination.data() + 2, 2}},
          2,
          {},
          DeferredCopy::Submit}}};
    DeferredCopy copy;
    KvcsScatterBatch batch(requests, regions, &copy);
    const void* data[] = {source, source + 2};
    const size_t lengths[] = {2, 2};
    const int statuses[] = {2, 2};
    KvcsScatterBatch::Receive(2, data, lengths, statuses, &batch);
    EXPECT_EQ(batch.PinnedCopies(), 1);
    EXPECT_EQ(std::string(destination.data(), 4), "abcd");
}

std::vector<void*> pinned, unpinned;
bool fail_unpin = false;
const KvcsHostRegistration registration{[](void* ptr, size_t size, int device) {
                                            EXPECT_EQ(device, 2);
                                            if (size == 2) return false;
                                            pinned.push_back(ptr);
                                            return true;
                                        },
                                        [](void* ptr, int device) {
                                            EXPECT_EQ(device, 2);
                                            unpinned.push_back(ptr);
                                            return !fail_unpin;
                                        }};

TEST(KvcsScatterTest, RegistrationOwnsOnlySuccessesAndRetainsFailedUnpins) {
    char a[1], b[2], c[3];
    const std::array<Slice, 3> regions{{{a, 1}, {b, 2}, {c, 3}}};
    pinned.clear();
    unpinned.clear();
    KvcsIovRegistration owner;
    owner.Register(regions, registration, 2);
    ASSERT_EQ(owner.Regions().size(), 2);
    EXPECT_EQ(pinned, (std::vector<void*>{a, c}));
    fail_unpin = true;
    EXPECT_FALSE(owner.Unregister());
    EXPECT_EQ(owner.Regions().size(), 2);
    EXPECT_EQ(unpinned, pinned);
    fail_unpin = false;
    unpinned.clear();
    EXPECT_TRUE(owner.Unregister());
    EXPECT_EQ(unpinned, pinned);
    EXPECT_TRUE(owner.Regions().empty());
}

}  // namespace
}  // namespace mooncake
