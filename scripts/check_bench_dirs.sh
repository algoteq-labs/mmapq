#!/usr/bin/env bash
# check_bench_dirs.sh — every bench client invocation in the latency scripts
# passes the queue directory.
#
# The scripts take BENCH_DIR (default /tmp) and hand it to the echo server
# and to `rm`; the client defaults to /tmp unless given --dir. Without
# --dir "$DIR" on the client lines, any BENCH_DIR other than /tmp hangs both
# external modes (the client polls a response queue nobody writes) and the
# internal mode silently runs in /tmp. This gate pins the fix: in each script,
# every line that runs the client ($BENCH ...) carries --dir "$DIR", and there
# are exactly three of them (internal, external async, external sync).
#
# FAILS-CLOSED: a missing script, or a script with a different number of
# client lines, exits non-zero.
#
# Usage: bash scripts/check_bench_dirs.sh   (from the mmapq repo or the workspace)
set -uo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
bad=0
for f in mmapq/scripts/bench.sh mmapq/scripts/batch_bench.sh \
         mmapq-rs/scripts/bench.sh mmapq-rs/scripts/batch_bench.sh; do
    p="$ROOT/$f"
    if [ ! -f "$p" ]; then
        echo "ERROR: missing $f (cannot verify its bench invocations)" >&2
        bad=1; continue
    fi
    n=$(grep -cE '^[[:space:]]*\$BENCH[[:space:]]' "$p" || true)
    if [ "$n" -ne 3 ]; then
        echo "ERROR: $f has $n bench client lines, expected 3 (internal, external async, external sync)" >&2
        bad=1
    fi
    miss=$(grep -nE '^[[:space:]]*\$BENCH[[:space:]]' "$p" | grep -vF -- '--dir "$DIR"' || true)
    if [ -n "$miss" ]; then
        echo "ERROR: $f: bench client line(s) without --dir \"\$DIR\":" >&2
        printf '%s\n' "$miss" | sed 's/^/  line /' >&2
        bad=1
    fi
done
if [ "$bad" -eq 0 ]; then
    echo "PASS: every bench client invocation passes --dir \"\$DIR\" (4 scripts)"
    exit 0
fi
exit 1
