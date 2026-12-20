# syntax=docker/dockerfile:1.7
ARG PPU_BASE_IMAGE=egslingjun-registry.cn-wulanchabu.cr.aliyuncs.com/egslingjun/ppu:sdk2.2.2-cuda13.0-ubuntu24-py312-20261213@sha256:c44360c35d40b281c7823929891600cccb14148dd31f0afbe14a1bc138cef6e5
ARG KVCS_VERSION=0.6.0

FROM ${PPU_BASE_IMAGE} AS ppu-base
ARG PPU_CUDA_ROOT=/usr/local/PPU_SDK/CUDA_SDK
ENV PATH="/opt/mooncake-venv/bin:${PATH}" \
    LD_LIBRARY_PATH="/usr/local/lib:/usr/local/pccl/nccl_wrapper/lib:/usr/local/pccl/lib:${PPU_CUDA_ROOT}/lib64:/usr/local/PPU_SDK/lib"
COPY scripts/kvcs_runtime/verify_ppu_runtime.py /opt/mooncake/verify_ppu_runtime.py
RUN python3 /opt/mooncake/verify_ppu_runtime.py --capture /opt/mooncake/ppu-rdma.json

FROM ppu-base AS builder
ARG KVCS_VERSION
ARG BUILD_JOBS=4
WORKDIR /workspace
COPY docker/install-kvcs.sh /tmp/install-kvcs.sh
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        build-essential cmake ninja-build pkg-config git ca-certificates curl \
        python3.12-dev python3.12-venv libasio-dev libboost-dev \
        libcurl4-openssl-dev libgflags-dev libgoogle-glog-dev libjsoncpp-dev \
        libnuma-dev libssl-dev liburing-dev libxxhash-dev libyaml-cpp-dev libzstd-dev && \
    test -f /usr/include/infiniband/verbs.h && \
    bash /tmp/install-kvcs.sh "$KVCS_VERSION" dev && \
    pkg-config --atleast-version=0.6.0 kvcs && \
    python3 /opt/mooncake/verify_ppu_runtime.py --check-base /opt/mooncake/ppu-rdma.json && \
    python3 -m venv --system-site-packages /opt/mooncake-venv

COPY . .
RUN test -f extern/pybind11/CMakeLists.txt && \
    cmake -S . -B build -G Ninja \
        -DCMAKE_BUILD_TYPE=Release -DENABLE_DEBUG_SYMBOLS=OFF \
        -DPython3_EXECUTABLE=/opt/mooncake-venv/bin/python3 \
        -DCUDAToolkit_ROOT="$PPU_CUDA_ROOT" -DUSE_CUDA=ON \
        -DBUILD_UNIT_TESTS=OFF -DBUILD_BENCHMARK=OFF -DBUILD_EXAMPLES=ON \
        -DWITH_TE=ON -DWITH_STORE=ON -DWITH_STORE_RUST=OFF \
        -DUSE_HTTP=ON -DUSE_TCP=ON -DWITH_EP=OFF -DUSE_TENT=OFF && \
    cmake --build build --parallel "$BUILD_JOBS" && \
    PYTHON_VERSION=3.12 OUTPUT_DIR=dist bash scripts/build_wheel.sh

FROM ppu-base AS runtime
ARG KVCS_VERSION
COPY docker/install-kvcs.sh /tmp/install-kvcs.sh
COPY --from=builder /workspace/mooncake-wheel/dist/ /tmp/mooncake-wheel/
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        ca-certificates curl python3.12-venv libcurl4t64 libnuma1 liburing2 && \
    bash /tmp/install-kvcs.sh "$KVCS_VERSION" && \
    python3 -m venv --system-site-packages /opt/mooncake-venv && \
    python3 -m pip install --no-cache-dir /tmp/mooncake-wheel/*.whl && \
    python3 /opt/mooncake/verify_ppu_runtime.py /opt/mooncake/ppu-rdma.json \
        --kvcs-version "$KVCS_VERSION" && \
    rm -r /tmp/mooncake-wheel /tmp/install-kvcs.sh

ENTRYPOINT []
CMD ["/bin/bash"]
