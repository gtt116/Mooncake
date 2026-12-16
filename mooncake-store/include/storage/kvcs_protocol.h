#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "types.h"

namespace mooncake {

enum class KvcsAction : uint8_t {
    None,
    Write,
    Delete,
    Promote,
    Probe,
    Recover
};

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

}  // namespace mooncake
