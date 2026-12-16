#pragma once

#include <cstdint>
#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

tl::expected<uint32_t, ErrorCode> LoadKvcsMountpointIndex();

}  // namespace mooncake
