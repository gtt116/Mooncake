#!/usr/bin/env bash
# Usage: KVCS_VERSION=0.6.0 BUILD_JOBS=16 bash docker/build-mooncake.sh <image:tag>
set -euo pipefail
cd "$(dirname "$0")/.."

image=${1:?Expected a local image name and tag}
version=${KVCS_VERSION:-0.6.0}
cuda=${CUDA_VERSION:-13.0.3}
ubuntu=${UBUNTU_VERSION:-22.04}

for stage in devel runtime; do
    tag="$cuda-$stage-ubuntu$ubuntu"
    docker image inspect "nvidia/cuda:$tag" >/dev/null 2>&1 || docker pull "nvidia/cuda:$tag"
    docker tag "nvidia/cuda:$tag" "local/mooncake-cuda:$tag"
done

docker buildx build --builder default --load --provenance=false \
    -f docker/mooncake.Dockerfile -t "$image" \
    --build-arg CUDA_IMAGE=local/mooncake-cuda \
    --build-arg "CUDA_VERSION=$cuda" --build-arg "UBUNTU_VERSION=$ubuntu" \
    --build-arg WITH_KVCS=1 --build-arg "KVCS_VERSION=$version" \
    --build-arg "BUILD_JOBS=${BUILD_JOBS:-2}" --build-arg CLEAN_BUILD_ARTIFACTS=1 \
    --label "io.kvcachestore.sdk.version=$version" \
    --label "org.opencontainers.image.created=$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --label "org.opencontainers.image.revision=$(git rev-parse HEAD)" \
    --label "org.opencontainers.image.source=${GITHUB_SERVER_URL:-https://github.com}/${GITHUB_REPOSITORY:-gtt116/Mooncake}" \
    .

installed=$(docker run --rm --entrypoint dpkg-query "$image" -W -f '${Version}' libkvcs)
echo "Installed libkvcs $installed"
[[ $installed == "$version" || $installed == "$version"-* ]]
docker run --rm -i --entrypoint bash "$image" -euo pipefail <<'SMOKE'
store=$(python -c 'from pathlib import Path; import mooncake; print(next(Path(mooncake.__file__).parent.glob("_store*.so")))')
ldd "$store" | grep -E 'libkvcs[^ ]* => /'
SMOKE
