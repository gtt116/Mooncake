#pragma once

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"

namespace mooncake {

inline uint64_t KvcsLimit(const EnvironmentVariable<uint64_t>& variable,
                          uint64_t fallback, uint64_t flag) {
    if (flag) return flag;
    const auto value = Environ::ReadOr(variable, fallback);
    if (value) return value;
    LOG(WARNING) << variable.name << " must be positive, using " << fallback;
    return fallback;
}

inline uint64_t KvcsPendingBytesLimit(uint64_t flag = 0) {
    return KvcsLimit(KvcsEnvironmentVariables::MOONCAKE_KVCS_MAX_PENDING_BYTES,
                     2ULL << 30, flag);
}

}  // namespace mooncake
