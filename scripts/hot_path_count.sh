#!/usr/bin/env bash
# hot_path_count.sh — how many instructions each call on the message path runs,
# against the budget in test/hot_path_budget.txt.
#
# callgrind counts instructions, so the figures do not depend on the machine's
# speed or load, and a change that adds work to every message fails here. It is
# not a latency measurement: cache misses, branches and the kernel do not show.
# The figures belong to x86_64, one compiler version and one glibc version (its
# memcpy is counted), all named in the budget.
#
# A call may not differ from its budget by more than one instruction, in either
# direction: a saving that stays out of the budget would hide the next loss.
# When a change is worth its cost, put the new figure in the budget in the same
# commit and say why. --write does it.
#
# Usage: bash scripts/hot_path_count.sh [--write | --self-test]
# The self-test starts from the budget, so run the check itself first.
# Needs gcc and valgrind. Another architecture, compiler or glibc is an error,
# not a pass.
set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/.."
BUDGET=test/hot_path_budget.txt
CALLS="append poll_busy poll_idle read batch_append batch_poll batch_read"
W=$(mktemp -d)
trap 'rm -rf -- "${W:?}"' EXIT

machine() { echo "$(uname -m) gcc $(gcc -dumpfullversion) $(getconf GNU_LIBC_VERSION)"; }

# count TREE — "call instructions" a line, for the library in TREE
count() {
    local d; d=$(mktemp -d "$W/run.XXXX")
    # The library's release flags, for a generic CPU and without LTO, which
    # would inline the library into the loops.
    # shellcheck disable=SC2046
    (cd "$1" && gcc $(make -s NATIVE=0 LTO=0 print-cflags-release) -g -w -Iinclude -Isrc src/*.c "$OLDPWD/test/hot_paths.c" -o "$d/hot" -pthread -lm) || return 1
    mkdir "$d/q"
    valgrind --tool=callgrind --callgrind-out-file="$d/out" "$d/hot" "$d/q" > "$d/log" 2>&1 || { tail -5 "$d/log" >&2; return 1; }
    callgrind_annotate --inclusive=yes --threshold=100 "$d/out" | awk '
        /:measured_[a-z_]+/ { n = $0; sub(/.*:measured_/, "", n); sub(/[^a-z_].*/, "", n)
                              v = $1; gsub(/,/, "", v); if (v + 0 > ir[n] + 0) ir[n] = v }
        END { for (n in ir) printf "%s %.1f\n", n, ir[n] / 20000 }' | sort
}

# compare BUDGET COUNTED — 0 if every call is within one instruction
compare() {
    awk -v calls="$CALLS" '
        FNR == NR { if ($0 !~ /^#/ && NF == 2) want[$1] = $2; next }
        { got[$1] = $2 }
        END {
            n = split(calls, c, " ")
            for (i = 1; i <= n; i++) {
                k = c[i]
                if (!(k in want) || !(k in got)) { printf "  %-13s missing (budget %s, counted %s)\n", k, want[k], got[k]; bad = 1; continue }
                d = got[k] - want[k]; s = "ok"
                if (d > 1)  { s = "MORE than the budget"; bad = 1 }
                if (d < -1) { s = "less: lower the budget (--write)"; bad = 1 }
                printf "  %-13s budget %7.1f  counted %7.1f  %s\n", k, want[k], got[k], s
            }
            exit bad
        }' "$1" "$2"
}

command -v valgrind > /dev/null || { echo "FAIL: valgrind is not installed" >&2; exit 1; }
case "${1:-}" in
    --write)
        count . > "$W/now"
        { echo "# Instructions a call, 64-byte messages, synchronous mapping. See scripts/hot_path_count.sh."
          echo "# machine: $(machine)"; cat "$W/now"; } > "$BUDGET"
        cat "$BUDGET"; exit 0 ;;
    --self-test)
        # Ten instructions more in the library's append must fail, and only there.
        mkdir "$W/tree"; cp -r Makefile include src "$W/tree/"
        python3 - "$W/tree/src/indexed_appender.c" <<'P'
import re, sys
s = open(sys.argv[1]).read()
t, n = re.subn(r'(\nint64_t mmapq_indexed_appender_append\([^{;]*\)\s*\{)', r'\1\n    for (volatile int planted = 0; planted < 3; planted++) { }', s)
if n != 1: sys.exit('self-test: mmapq_indexed_appender_append not found')
open(sys.argv[1], 'w').write(t)
P
        count "$W/tree" > "$W/planted"
        if compare "$BUDGET" "$W/planted" > "$W/say"; then echo "FAIL: self-test: the planted instructions were not seen" >&2; cat "$W/say"; exit 1; fi
        [ "$(grep -c 'MORE' "$W/say")" = 1 ] && grep -q '^  append .*MORE' "$W/say" || { echo "FAIL: self-test: another result than expected" >&2; cat "$W/say"; exit 1; }
        sed 's/^read .*/read 9999/; /^batch_read/d' "$BUDGET" > "$W/wrong"
        if compare "$W/wrong" <(grep -v '^#' "$BUDGET") > "$W/say"; then echo "FAIL: self-test: a wrong budget passed" >&2; exit 1; fi
        [ "$(grep -c 'lower the budget\|missing' "$W/say")" = 2 ] || { echo "FAIL: self-test: another result than expected" >&2; cat "$W/say"; exit 1; }
        echo "hot_path_count.sh self-test: PASS"; exit 0 ;;
    "") ;;
    *) echo "usage: $0 [--write | --self-test]" >&2; exit 2 ;;
esac

want=$(sed -n 's/^# machine: //p' "$BUDGET")
if [ "$want" != "$(machine)" ]; then
    echo "FAIL: the budget is for $want, this is $(machine). For a new compiler or glibc, count the last release and this tree with it, and write a new budget." >&2
    exit 1
fi
count . > "$W/now"
if compare "$BUDGET" "$W/now"; then echo "PASS: 7 calls on the message path are within their instruction budget"; else
    echo "FAIL: the message path changed. If the cost is worth it, run --write and say why in the commit." >&2; exit 1; fi
