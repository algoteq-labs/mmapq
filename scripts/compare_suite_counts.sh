#!/usr/bin/env bash
# compare_suite_counts.sh — every suite runs the same number of tests in
# test.sh's two build loops (normal and release flags).
#
# test.sh already fails a suite with 0 tests, and knows the hook-only suites
# (0 tests without MMAPQ_TEST_HOOKS). Neither catches a release build that
# silently loses SOME tests of a suite (a RUN_TEST under a conditional that
# the release flags turn off): both loops would still pass. This compares
# the Unity summary count ("<n> Tests <f> Failures <i> Ignored") per suite.
# A test that is TEST_IGNOREd in one loop still counts, so ignores do not
# trip it; a missing RUN_TEST does.
#
# The normal loop defines MMAPQ_TEST_HOOKS and the release loop does not, so
# a suite whose main() has RUN_TESTs under `#ifdef MMAPQ_TEST_HOOKS` runs
# more tests in the normal loop. The expected difference is read from the
# suite's source: RUN_TESTs in hook-on branches minus those in hook-off
# branches (`#else` of the ifdef, or `#ifndef MMAPQ_TEST_HOOKS`). Any other
# difference fails.
#
# Usage: compare_suite_counts.sh HOOKED_RUNS PLAIN_RUNS SRC_DIR SUITE...
#        (each *_RUNS holds <suite>.log files, as test.sh writes them under
#        $OBJ_ROOT/runs/<label>; SRC_DIR holds <suite>.c)
#        compare_suite_counts.sh --self-test
# Suites with no summary in either log are skipped here (test.sh reports
# them itself). Exit: 0 all counts equal; 1 a difference (each one printed).
set -euo pipefail

count() {
    local f="$1"
    [ -f "$f" ] || return 0
    grep -E '^[0-9]+ Tests [0-9]+ Failures [0-9]+ Ignored' "$f" | tail -1 | awk '{print $1}'
}

# hook_delta SRC — RUN_TESTs in main() that only the hooked build runs,
# minus those only the plain build runs.
hook_delta() {
    awk '
    /^int main/ { m = 1 }
    !m { next }
    /^[[:space:]]*#[[:space:]]*if/ {
        v = 0
        if ($0 ~ /#[[:space:]]*ifndef[[:space:]]+MMAPQ_TEST_HOOKS/) v = -1
        else if ($0 ~ /MMAPQ_TEST_HOOKS/ && $0 !~ /!/) v = 1
        st[++d] = v; next
    }
    /^[[:space:]]*#[[:space:]]*else/ { if (d > 0) st[d] = -st[d]; next }
    /^[[:space:]]*#[[:space:]]*endif/ { if (d > 0) d--; next }
    /RUN_TEST[[:space:]]*\(/ {
        on = 0; off = 0
        for (i = 1; i <= d; i++) { if (st[i] == 1) on = 1; if (st[i] == -1) off = 1 }
        if (on && !off) n++; else if (off && !on) n--
    }
    END { print n + 0 }' "$1"
}

compare() {
    local a="$1" b="$2" src="$3" bad=0 s na nb want
    shift 3
    for s in "$@"; do
        na=$(count "$a/$s.log"); nb=$(count "$b/$s.log")
        [ -n "$na" ] && [ -n "$nb" ] || continue
        want=0
        [ -f "$src/$s.c" ] && want=$(hook_delta "$src/$s.c")
        if [ $((na - nb)) -ne "$want" ]; then
            echo "FAIL (counts): $s ran $na tests in $(basename "$a") and $nb in $(basename "$b"); its source gates $want on MMAPQ_TEST_HOOKS"
            bad=1
        fi
    done
    return "$bad"
}

self_test() {
    local t rc fails=0
    t=$(mktemp -d); trap 'rm -rf "$t"' RETURN
    mkdir -p "$t/normal" "$t/release" "$t/src"
    printf 'int main(void)\n{\n    RUN_TEST(a);\n#ifdef MMAPQ_TEST_HOOKS\n    RUN_TEST(b);\n    RUN_TEST(c);\n#else\n    RUN_TEST(d);\n#endif\n}\n' > "$t/src/s3.c"
    printf 'int main(void)\n{\n    RUN_TEST(a);\n}\n' > "$t/src/s2.c"
    printf 'x\n12 Tests 0 Failures 1 Ignored\nOK\n' > "$t/normal/s1.log"
    printf '12 Tests 0 Failures 0 Ignored\n' > "$t/release/s1.log"
    printf '5 Tests 0 Failures 0 Ignored\n' > "$t/normal/s2.log"
    printf '5 Tests 0 Failures 0 Ignored\n' > "$t/release/s2.log"
    printf '3 Tests 0 Failures 0 Ignored\n' > "$t/normal/s3.log"
    printf '2 Tests 0 Failures 0 Ignored\n' > "$t/release/s3.log"
    rc=0; compare "$t/normal" "$t/release" "$t/src" s1 s2 s3 >/dev/null || rc=1
    [ "$rc" -eq 0 ] && echo "  ok   equal counts, ignores differ, hook-gated delta 1: pass" || { echo "  FAIL pass case"; fails=1; }
    printf '4 Tests 0 Failures 0 Ignored\n' > "$t/release/s2.log"
    rc=0; compare "$t/normal" "$t/release" "$t/src" s1 s2 s3 >/dev/null || rc=1
    [ "$rc" -eq 1 ] && echo "  ok   one test lost in release: refused" || { echo "  FAIL lost test passed"; fails=1; }
    printf '5 Tests 0 Failures 0 Ignored\n' > "$t/release/s2.log"
    printf '1 Tests 0 Failures 0 Ignored\n' > "$t/release/s3.log"
    rc=0; compare "$t/normal" "$t/release" "$t/src" s1 s2 s3 >/dev/null || rc=1
    [ "$rc" -eq 1 ] && echo "  ok   a non-hook test lost beside hook-gated ones: refused" || { echo "  FAIL extra loss passed"; fails=1; }
    printf '2 Tests 0 Failures 0 Ignored\n' > "$t/release/s3.log"
    rm "$t/release/s2.log"
    rc=0; compare "$t/normal" "$t/release" "$t/src" s1 s2 s3 >/dev/null || rc=1
    [ "$rc" -eq 0 ] && echo "  ok   suite without a summary: left to test.sh" || { echo "  FAIL missing log"; fails=1; }
    [ "$fails" -eq 0 ] && { echo "self-test: PASS"; return 0; }
    echo "self-test: FAIL"; return 1
}

if [ "${1:-}" = "--self-test" ]; then self_test; exit $?; fi
[ $# -ge 3 ] || { echo "usage: $0 HOOKED_RUNS PLAIN_RUNS SRC_DIR SUITE... | --self-test" >&2; exit 1; }
compare "$@"
