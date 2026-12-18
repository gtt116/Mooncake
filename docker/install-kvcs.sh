#!/usr/bin/env bash
set -euo pipefail

repo=https://kvcachestore.oss-cn-hangzhou.aliyuncs.com
key=/etc/apt/keyrings/kvcachestore-release.asc
install -d -m 0755 /etc/apt/keyrings
curl -fsSL --retry 3 "$repo/gpg/kvcachestore-release.asc" -o "$key"
echo "deb [arch=$(dpkg --print-architecture) signed-by=$key] $repo stable main" \
    > /etc/apt/sources.list.d/kvcachestore.list

packages=("libkvcs=$1")
if [[ ${2:-} == dev ]]; then
    packages+=("libkvcs-dev=$1")
fi
apt-get update
apt-get install -y --no-install-recommends "${packages[@]}"
rm -rf /var/lib/apt/lists/*
