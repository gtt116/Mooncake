#!/usr/bin/env bash
set -euo pipefail

test "$(pkg-config --modversion kvcs)" = "$KVCS_VERSION"
sdk=$(dpkg-query -L libkvcs | grep -E '/libkvcs\.so\.[0-9]+$')
store=$(python -c 'from mooncake import _store; print(_store.__file__)')
package=$(dirname "$store")
for binary in "$store" "$package/mooncake_client" "$package/mooncake_master"; do
    linked=$(ldd "$binary" | awk '/libkvcs/ {print $3}')
    test "$linked" -ef "$sdk"
done
mooncake_client --version
mooncake_master --version
