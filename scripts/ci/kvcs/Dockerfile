ARG BUILD_BASE=deps
ARG BASE_IMAGE=ubuntu:24.04
ARG KVCS_SDK_VERSION=0.6.0
FROM ${BASE_IMAGE} AS deps
ARG KVCS_SDK_VERSION
ENV DEBIAN_FRONTEND=noninteractive
WORKDIR /opt/mooncake
COPY dependencies.sh .
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates python3-dev && bash dependencies.sh -y --skip-submodules
ADD https://kvcachestore.oss-cn-hangzhou.aliyuncs.com/packages/libkvcs_${KVCS_SDK_VERSION}_amd64.deb /tmp/libkvcs.deb
ADD https://kvcachestore.oss-cn-hangzhou.aliyuncs.com/packages/libkvcs-dev_${KVCS_SDK_VERSION}_amd64.deb /tmp/libkvcs-dev.deb
RUN dpkg -i /tmp/libkvcs*.deb

FROM ${BUILD_BASE}
ARG KVCS_SDK_VERSION
ENV PATH="/usr/local/go/bin:${PATH}"
WORKDIR /src
COPY CMakeLists.txt .
COPY cmake cmake
COPY extern/pybind11 extern/pybind11
COPY mooncake-common mooncake-common
COPY mooncake-ep mooncake-ep
COPY mooncake-transfer-engine mooncake-transfer-engine
COPY mooncake-store mooncake-store
COPY mooncake-integration mooncake-integration
COPY python python
ARG BUILD_JOBS=4
ARG CMAKE_ARGS
RUN --mount=type=cache,target=/build,sharing=locked \
    set -eu; test "$(pkg-config --modversion kvcs)" = "${KVCS_SDK_VERSION}"; \
    cmake -B /build -G Ninja -DCMAKE_BUILD_TYPE=Debug -DENABLE_DEBUG_SYMBOLS=OFF \
      -DWITH_STORE_RUST=OFF -DBUILD_EXAMPLES=OFF -DBUILD_UNIT_TESTS=ON \
      -DSTORE_USE_ETCD=ON -DUSE_ETCD=ON ${CMAKE_ARGS:-}; \
    cmake --build /build --target build_etcd_wrapper; \
    cp -p /build/mooncake-common/etcd/libetcd_wrapper.h mooncake-common/etcd/; \
    tests="master_service_test master_service_ha_test dfs_sync_client_test kvcs_object_storage_adapter_test distributed_storage_config_test oplog_applier_test client_integration_test master_service_ssd_test"; \
    cmake --build /build -j "${BUILD_JOBS}" --target mooncake_master store $tests; \
    cp /build/mooncake-store/src/mooncake_master /usr/local/bin/; \
    for t in $tests; do cp /build/mooncake-store/tests/$t /usr/local/bin/; done; \
    cp /build/mooncake-integration/_store*.so /build/mooncake-common/libasio.so \
       /build/mooncake-common/etcd/libetcd_wrapper.so python/mooncake/
ENV PYTHONPATH=/src/python LD_LIBRARY_PATH=/src/python/mooncake
WORKDIR /work
