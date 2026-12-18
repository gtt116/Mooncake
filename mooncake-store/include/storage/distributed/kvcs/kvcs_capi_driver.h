#pragma once

#include <cstdint>
#include <memory>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

class KvcsDriver;

// A probe driver shares a one-second deadline across the entire round trip.
tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode> CreateKvcsLowLevelDriver(
    uint32_t mountpoint_index, bool probe = false);

}  // namespace mooncake
