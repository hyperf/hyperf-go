#!/usr/bin/env bash
# Run in a clean checkout. Keep output and metadata outside the source tree.
set -euo pipefail
umask 077
cd "$(dirname "$0")"
[[ $# == 1 && $1 == /* ]] || { echo 'supply absolute output path' >&2; exit 2; }
out=$1
mkdir "$out"
export GOTOOLCHAIN=local GOWORK=off
go version > "$out/build.txt"
go env GOOS GOARCH CGO_ENABLED GOWORK GOTOOLCHAIN >> "$out/build.txt"
git rev-parse HEAD >> "$out/build.txt"
git status --short >> "$out/build.txt"
echo 1 > "$out/exclusive"
go list -m all > "$out/modules.txt"
for name in rpc order tasks; do
    go build -trimpath -buildvcs=false -mod=readonly -o "$out/$name" "./$name"
    go version -m "$out/$name" >> "$out/build.txt"
done
flags=(-std=c11 -O2 -Wall -Wextra -Werror -fPIC -shared)
cc --version >> "$out/build.txt"
echo "cc ${flags[*]} launch.c" >> "$out/build.txt"
cc "${flags[@]}" -o "$out/launch.so" launch.c
(cd "$out"; sha256sum rpc order tasks launch.so > SHA256SUMS)
