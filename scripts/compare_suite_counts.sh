#!/usr/bin/env bash
# compare_suite_counts.sh — every suite runs the tests its source compiles in
# both of test.sh's build loops, apart from the differences the loops are
# meant to have.
#
# test.sh already fails a suite with 0 tests, and knows the hook-only suites
# (0 tests without MMAPQ_TEST_HOOKS). Neither catches a release build that
# silently loses SOME tests of a suite (a RUN_TEST under a conditional that
# the release flags turn off): both loops would still pass. This compares
# the Unity summary count ("<n> Tests <f> Failures <i> Ignored") per suite.
# A test that is TEST_IGNOREd in one loop still counts, so ignores do not
# trip it; a missing RUN_TEST does.
#
# The checked loop (A: normal, ASAN or TSAN) differs from the release loop
# (B) on purpose in a few preprocessor symbols: MMAPQ_TEST_HOOKS, and the
# compiler's __SANITIZE_ADDRESS__ / __SANITIZE_THREAD__ under a sanitizer
# (suites leave out tests that cannot run under TSan, for example). Those
# are the SANCTIONED symbols. The expected difference for a suite is read
# from its source with the compiler's own preprocessor: RUN_TESTs compiled
# with B's flags plus the sanctioned symbols, minus RUN_TESTs compiled with
# B's flags alone. Any other difference fails — in particular a test lost
# only because of B's other flags (NDEBUG, optimization), which is what this
# check exists for. Any condition form (#ifdef, #if !defined, compound) is
# evaluated exactly, because the preprocessor evaluates it.
#
# Usage: compare_suite_counts.sh A_RUNS B_RUNS SRC_DIR "B_CFLAGS" "SANCTIONED" SUITE...
#        A_RUNS / B_RUNS hold <suite>.log files, as test.sh writes them under
#        $OBJ_ROOT/runs/<label>; SRC_DIR holds <suite>.c; B_CFLAGS are the
#        release loop's flags; SANCTIONED is e.g. "-DMMAPQ_TEST_HOOKS
#        -D__SANITIZE_THREAD__". CC defaults to gcc.
#        compare_suite_counts.sh --self-test
# Suites with no summary in either log are skipped here (test.sh reports
# them itself). Exit: 0 all counts as expected; 1 a difference (each printed)
# or a source the preprocessor cannot read.
set -euo pipefail
CC="${CC:-gcc}"

count() {
    local f="$1"
    [ -f "$f" ] || return 0
    grep -E '^[0-9]+ Tests [0-9]+ Failures [0-9]+ Ignored' "$f" | tail -1 | awk '{print $1}'
}

# compiled SRC "FLAGS" — RUN_TESTs the preprocessor keeps with FLAGS
# (RUN_TEST expands to UnityDefaultTestRun(func, "func", line)).
compiled() {
    local out
    # shellcheck disable=SC2086
    out=$("$CC" $2 -E -P -x c "$1" 2>/dev/null) || return 1
    printf '%s\n' "$out" | grep -oE 'UnityDefaultTestRun\([A-Za-z_][A-Za-z0-9_]*, "' | wc -l
}

compare() {
    local a="$1" b="$2" src="$3" bflags="$4" sanctioned="$5" bad=0 s na nb ca cb want
    shift 5
    for s in "$@"; do
        na=$(count "$a/$s.log"); nb=$(count "$b/$s.log")
        [ -n "$na" ] && [ -n "$nb" ] || continue
        if ! ca=$(compiled "$src/$s.c" "$bflags $sanctioned") || ! cb=$(compiled "$src/$s.c" "$bflags"); then
            echo "FAIL (counts): cannot preprocess $src/$s.c"; bad=1; continue
        fi
        want=$((ca - cb))
        if [ $((na - nb)) -ne "$want" ]; then
            echo "FAIL (counts): $s ran $na tests in $(basename "$a") and $nb in $(basename "$b"); its source differs by $want under $sanctioned"
            bad=1
        fi
    done
    return "$bad"
}

self_test() {
    local t rc fails=0 B="-std=gnu11 -O3 -DNDEBUG"
    t=$(mktemp -d); trap 'rm -rf "$t"' RETURN
    mkdir -p "$t/a" "$t/b" "$t/src"
    printf '#define RUN_TEST(f) UnityDefaultTestRun(f, #f, __LINE__)\n' > "$t/src/unity.h"
    # s1: one hook-gated test, one test left out under TSan, one compound
    cat > "$t/src/s1.c" <<'EOF'
#include "unity.h"
int main(void)
{
    RUN_TEST(a);
#ifdef MMAPQ_TEST_HOOKS
    RUN_TEST(b);
#endif
#ifndef __SANITIZE_THREAD__
    RUN_TEST(c);
#endif
#if defined(MMAPQ_TEST_HOOKS) && !defined(__SANITIZE_THREAD__)
    RUN_TEST(d);
#endif
}
EOF
    # s2: a test lost only under NDEBUG (what the check exists to catch)
    cat > "$t/src/s2.c" <<'EOF'
#include "unity.h"
int main(void)
{
    RUN_TEST(a);
#ifndef NDEBUG
    RUN_TEST(b);
#endif
}
EOF
    t_case() {  # t_case NAME WANT_RC SANCTIONED A1 B1 A2 B2
        printf '%s Tests 0 Failures 0 Ignored\n' "$4" > "$t/a/s1.log"
        printf '%s Tests 0 Failures 0 Ignored\n' "$5" > "$t/b/s1.log"
        printf '%s Tests 0 Failures 0 Ignored\n' "$6" > "$t/a/s2.log"
        printf '%s Tests 0 Failures 0 Ignored\n' "$7" > "$t/b/s2.log"
        rc=0; compare "$t/a" "$t/b" "$t/src" "$B" "$3" s1 s2 >/dev/null || rc=1
        if [ "$rc" -eq "$2" ]; then echo "  ok   $1"; else echo "  FAIL $1 (exit $rc, want $2)"; fails=1; fi
    }
    #                                                         sanctioned                                  s1 a/b  s2 a/b
    t_case "normal: hook-gated tests explained"         0 "-DMMAPQ_TEST_HOOKS"                         4 2    1 1
    t_case "TSAN: hook-gated and TSan-excluded explained" 0 "-DMMAPQ_TEST_HOOKS -D__SANITIZE_THREAD__"  2 2    1 1
    t_case "TSAN: an extra loss beyond the source"      1 "-DMMAPQ_TEST_HOOKS -D__SANITIZE_THREAD__"   1 2    1 1
    t_case "normal: TSan exclusion not sanctioned"      1 "-DMMAPQ_TEST_HOOKS"                         2 2    1 1
    t_case "NDEBUG-only loss stays refused"             1 "-DMMAPQ_TEST_HOOKS"                         4 2    2 1
    printf '1 Tests 0 Failures 0 Ignored\n' > "$t/b/s2.log"; rm "$t/a/s2.log"
    rc=0; compare "$t/a" "$t/b" "$t/src" "$B" "-DMMAPQ_TEST_HOOKS" s2 >/dev/null || rc=1
    [ "$rc" -eq 0 ] && echo "  ok   suite without a summary: left to test.sh" || { echo "  FAIL missing log"; fails=1; }
    printf '1 Tests 0 Failures 0 Ignored\n' > "$t/a/s3.log"; printf '1 Tests 0 Failures 0 Ignored\n' > "$t/b/s3.log"
    rc=0; compare "$t/a" "$t/b" "$t/src" "$B" "-DMMAPQ_TEST_HOOKS" s3 >/dev/null || rc=1
    [ "$rc" -eq 1 ] && echo "  ok   unreadable source: refused" || { echo "  FAIL missing source passed"; fails=1; }
    [ "$fails" -eq 0 ] && { echo "self-test: PASS"; return 0; }
    echo "self-test: FAIL"; return 1
}

if [ "${1:-}" = "--self-test" ]; then self_test; exit $?; fi
[ $# -ge 5 ] || { echo "usage: $0 A_RUNS B_RUNS SRC_DIR \"B_CFLAGS\" \"SANCTIONED\" SUITE... | --self-test" >&2; exit 1; }
compare "$@"
