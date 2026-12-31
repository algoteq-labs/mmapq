#!/usr/bin/env bash
# run.sh — install mmapq into a temporary directory and use it as a CMake package.
#
# 1. test/consumer finds, links and runs against the installed package.
# 2. find_package(mmapq X.Y) takes the right versions. While the major version is 0
#    a minor version may break the API, so 0.3 must not satisfy a request for 0.2.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"; ROOT="$(cd "$HERE/../.." && pwd)"
W=$(mktemp -d)
trap 'rm -rf -- "${W:?}"' EXIT
run() { "$@" > "$W/log" 2>&1 || { cat "$W/log" >&2; echo "ERROR: $*" >&2; exit 1; }; }

run cmake -S "$ROOT" -B "$W/build" -DCMAKE_INSTALL_PREFIX="$W/stage"
run cmake --build "$W/build" --parallel 2
run cmake --install "$W/build"
run cmake -S "$HERE" -B "$W/consumer" -DCMAKE_PREFIX_PATH="$W/stage"
run cmake --build "$W/consumer"
"$W/consumer/consumer"

V=$(sed -n 's/^ *VERSION \([0-9]*\.[0-9]*\.[0-9]*\)$/\1/p' "$ROOT/CMakeLists.txt")
IFS=. read -r major minor patch <<< "$V"
[ -n "$major" ] && [ -n "$minor" ] && [ -n "$patch" ] || { echo "ERROR: no version in CMakeLists.txt" >&2; exit 1; }

bad=0
want() { # want accepted|refused VERSION
    local got=accepted
    rm -rf -- "${W:?}/ask"; mkdir "$W/ask"
    printf 'cmake_minimum_required(VERSION 3.16)\nproject(ask C)\nfind_package(mmapq %s QUIET)\nfile(WRITE "%s" "${mmapq_FOUND}")\n' "$2" "$W/found" > "$W/ask/CMakeLists.txt"
    run cmake -S "$W/ask" -B "$W/ask/build" -DCMAKE_PREFIX_PATH="$W/stage"
    [ "$(cat "$W/found")" = 1 ] || got=refused
    if [ "$got" = "$1" ]; then echo "  find_package(mmapq $2): $got"; else echo "ERROR: mmapq $V: find_package(mmapq $2) is $got, not $1" >&2; bad=1; fi
}
want accepted ""
want accepted "$major.$minor"
want accepted "$V"
want refused "$major.$minor.$((patch + 1))"
want refused "$major.$((minor + 1))"
want refused "$((major + 1)).0"
if [ "$minor" -gt 0 ]; then
    if [ "$major" -eq 0 ]; then want refused "0.$((minor - 1))"; want refused "0.$((minor - 1)).2"; else want accepted "$major.$((minor - 1))"; fi
fi
[ "$bad" = 0 ] && echo "CMake package OK ($V)"
