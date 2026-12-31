#!/usr/bin/env bash
# no_warnings.sh — fail if the C build prints a compiler warning.
#
# Builds the library, the examples, mmapq-ids and mktsim with the Makefile's own
# flags, in a copy, so that nothing is taken from an earlier build. A warning in a
# file that is already built is never printed again, which is how one went unnoticed.
# --self-test: plant a warning in the copy and require the failure.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
W=$(mktemp -d)
trap 'rm -rf -- "${W:?}"' EXIT

cp -r "$ROOT/Makefile" "$ROOT/src" "$ROOT/include" "$ROOT/examples" "$ROOT/tools" "$ROOT/torture" "$W/"
find "$W" \( -name '*.o' -o -name '*.d' -o -name '*.a' \) -delete
if [ "${1:-}" = "--self-test" ]; then
    printf '\nint mmapqi_no_warnings_self_test(void);\nint mmapqi_no_warnings_self_test(void) { int unused; return 0; }\n' >> "$W/src/runtime.c"
fi

rc=0
(cd "$W" && make all && make mmapq-ids mktsim) > "$W/log" 2>&1 || rc=$?
n=$(grep -c 'warning:' "$W/log" || true)
units=$(grep -cE ' -MMD -MP -c src/[a-z_0-9]+\.c ' "$W/log" || true)
want=$(find "$ROOT/src" -maxdepth 1 -name '*.c' | wc -l)

if [ "${1:-}" = "--self-test" ]; then
    if [ "$rc" -eq 0 ] && [ "$n" -ge 1 ]; then echo "no_warnings.sh self-test: the planted warning is found"; exit 0; fi
    echo "ERROR: self-test: build exit $rc, $n warnings; expected exit 0 and at least one" >&2
    exit 1
fi
if [ "$rc" -ne 0 ] || [ "$n" -ne 0 ] || [ "$want" -eq 0 ] || [ "$units" -ne "$want" ]; then
    grep -A6 'warning:\|error:' "$W/log" >&2 || tail -20 "$W/log" >&2
    echo "ERROR: build exit $rc, $n warnings, $units of $want library files compiled" >&2
    exit 1
fi
echo "no warnings: $units library files, the examples, mmapq-ids and mktsim ($(gcc --version | head -1))"
