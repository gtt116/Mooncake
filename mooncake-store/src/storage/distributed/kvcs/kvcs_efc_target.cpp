#include "storage/distributed/kvcs/kvcs_efc_target.h"

#include <charconv>
#include <cstdlib>
#include <string_view>

namespace mooncake {

tl::expected<uint32_t, ErrorCode> LoadKvcsMountpointIndex() {
    const char* value = std::getenv("MOONCAKE_KVCS_MOUNTPOINT_INDEX");
    if (!value) return 0;
    const auto end = value + std::string_view(value).size();
    uint32_t index;
    const auto [ptr, error] = std::from_chars(value, end, index);
    if (error != std::errc{} || ptr != end)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    return index;
}

}  // namespace mooncake
