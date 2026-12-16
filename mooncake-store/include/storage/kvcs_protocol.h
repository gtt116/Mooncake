#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "types.h"

namespace mooncake {

// Identifies one allocation or one dispatch, never part of the storage key.
struct KvcsFence {
    uint64_t view = 0;
    uint64_t epoch = 0;
    uint64_t id = 0;
    bool operator==(const KvcsFence&) const = default;
};
YLT_REFL(KvcsFence, view, epoch, id);

enum class KvcsAction : uint8_t {
    None,
    Write,
    Delete,
    Promote,
    Probe,
    Recover
};
enum class KvcsMode : uint8_t { Off, Auto, ForceOpen };

// The only KVCS-specific durable state. No worker ID, addresses or heat.
struct KvcsState {
    KvcsAction action = KvcsAction::None;
    uint64_t operation = 0;
    uint64_t source = 0;
    uint64_t size = 0;
    uint64_t deadline_ms = 0;
    uint64_t pin_ms =
        0;  // requested duration during WRITE, absolute after publish
    bool sync = false;
    bool uncertain = false;
};
YLT_REFL(KvcsState, action, operation, source, size, deadline_ms, pin_ms, sync,
         uncertain);

struct KvcsTask {
    std::string key;
    KvcsFence fence;
    KvcsAction action = KvcsAction::None;
    uint64_t source = 0;
    uint64_t target = 0;
    uint64_t size = 0;
    uint64_t address = 0;
    std::optional<uint64_t> checksum;
};
YLT_REFL(KvcsTask, key, fence, action, source, target, size, address, checksum);

struct KvcsCompletion {
    std::string key;
    KvcsFence fence;
    ErrorCode status = ErrorCode::OK;
    uint64_t source = 0;
    uint64_t target = 0;
    bool may_have_written = false;
};
YLT_REFL(KvcsCompletion, key, fence, status, source, target, may_have_written);

struct KvcsFinalize {
    std::string key;
    KvcsFence fence;
    std::optional<uint64_t> checksum;
    ErrorCode result = ErrorCode::OK;
    bool may_have_written = false;
};
YLT_REFL(KvcsFinalize, key, fence, checksum, result, may_have_written);

struct KvcsExchange {
    std::string node;
    uint64_t credit = 0;
    uint64_t serial = 0;
    uint32_t calls = 0;
    uint32_t failures = 0;
    std::vector<KvcsCompletion> prepare;
    std::vector<KvcsCompletion> completed;
    std::vector<KvcsCompletion> reads;
    std::vector<KvcsFinalize> finalize;
};
YLT_REFL(KvcsExchange, node, credit, serial, calls, failures, prepare,
         completed, reads, finalize);

struct KvcsReply {
    uint64_t view = 0;
    uint64_t epoch = 0;
    KvcsMode mode = KvcsMode::Off;
    bool isolated = false;
    std::vector<KvcsTask> tasks;
    std::vector<ErrorCode> results;
};
YLT_REFL(KvcsReply, view, epoch, mode, isolated, tasks, results);

}  // namespace mooncake
