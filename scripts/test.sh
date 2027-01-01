#!/usr/bin/env bash
# test.sh — build and run the mmapq test suite
# Usage:
#   ./scripts/test.sh            # normal build + tests
#   ./scripts/test.sh --asan     # AddressSanitizer (leak + memory error detection)
#   ./scripts/test.sh --tsan     # ThreadSanitizer (data race detection)
#
# Suites run in parallel, MMAPQ_TEST_JOBS at a time (default: the number of
# CPUs this process may use, capped by a cgroup CPU quota; 1 runs them one
# after another). Every suite has its own directories under /tmp, so they cannot
# see each other's queues; check_tmp_paths below refuses a run where two suites
# name the same one. The output is printed in suite order either way, so logs
# read the same.

set -euo pipefail
cd "$(dirname "$0")/.."

TESTS=(
    test_file_initialiser
    test_file_mapper_single_ro
    test_file_mapper_single_rw
    test_file_mapper_rolled
    test_region_sync
    test_region_async
    test_region_ring
    test_region_ring_accessor
    test_regions_ahead
    test_fixed_size_region
    test_runtime
    test_header_codec
    test_appender_id_pool
    test_queue_meta
    test_readonly_open
    test_payload_walk
    test_indexed_queue
    test_shared_queue
    test_queue_transfer
    test_transfer_failures
    test_indexed_archiver
    test_indexed_batch_queue
    test_indexed_batch_archiver
    test_alloc_faults
    test_alloc_fail_paths
    test_flock_faults
    test_crash_composition
    test_cand54_pins
    test_c58_walk_pins
    test_c59_commit_floor_pins
    test_poll_arch_pins
    test_permanent_errors
    test_write_path_errors
    test_read_perm_errors
    test_start_index_reopen
    test_hdr_recreate_pins
    test_move_status
    test_position_errors
    test_c40_boundary_rejoin
)

# Hook-only suites (TEST-01): main() wraps every RUN_TEST in
# `#ifdef MMAPQ_TEST_HOOKS`, so under the release flags — which deliberately
# omit -DMMAPQ_TEST_HOOKS — they compile to ZERO tests. That is by design
# (CAND-58/CAND-59), so the release loop SKIPs them instead of failing. Any
# other suite that runs 0 tests is a defect and FAILs.
HOOK_ONLY_SUITES=(
    test_c58_walk_pins
    test_c59_commit_floor_pins
    test_poll_arch_pins
    test_hdr_recreate_pins
)

# MMAPQ_TEST_HOOKS enables the deterministic race/failure-injection hooks
# (CAND-30 pins P9/P15) in the normal loop only; the release loop below
# compiles without it, and the shipped library never contains the hooks
# (nm check at acceptance).
CFLAGS="-std=gnu11 -g -O0 -D_GNU_SOURCE -DMMAPQ_TEST_HOOKS -I include -I src"
LDFLAGS="-pthread -lm"
SRCS="$(ls src/*.c)"
UNITY="test/unity.c"

case "${1:-}" in
    --asan)
        MODE="ASAN"
        CFLAGS="$CFLAGS -fsanitize=address"
        export ASAN_OPTIONS="detect_leaks=1:abort_on_error=0"
        ;;
    --tsan)
        MODE="TSAN"
        CFLAGS="$CFLAGS -fsanitize=thread"
        export TSAN_OPTIONS="abort_on_error=0"
        ;;
    "")
        MODE="normal"
        ;;
    *)
        echo "Usage: $0 [--asan|--tsan]" >&2
        exit 1
        ;;
esac

echo "=== mmapq test suite ($MODE) ==="

# ── Gate A: umbrella header compiles with only -I include (no -I src) ────────
GATE_CFLAGS="-std=gnu11 -D_GNU_SOURCE -I include"
echo "--- Gate A: mmapq.h umbrella ---"
echo '#include "mmapq.h"' | gcc $GATE_CFLAGS -x c - -c -o /dev/null 2>&1 && \
    echo "PASS: mmapq.h compiles with -I include only" || \
    { echo "FAIL: mmapq.h umbrella header did not compile"; exit 1; }

# ── Suites run in parallel: no two may name the same directory under /tmp ───
# Reads the string literals. A bare "/tmp" or "/tmp/%s" is refused too: the name
# that follows it cannot be checked. "tmp-paths:" on a line, with the reason,
# exempts it.
check_tmp_paths() {
    awk '
        function bare() { print FILENAME ":" FNR ": a path directly in /tmp; give the suite a directory of its own"; bad = 1 }
        /tmp-paths:/ { next }
        /P_tmpdir/ { bare() }
        {
            line = $0
            while (match(line, /"([^"\\]|\\.)*"/)) {   # each string literal, and each path in it
                lit = substr(line, RSTART, RLENGTH)
                line = substr(line, RSTART + RLENGTH)
                while (match(lit, /\/tmp(\/[A-Za-z0-9_.-]*)?["%\/ ]/)) {
                    path = substr(lit, RSTART, RLENGTH - 1)
                    last = substr(lit, RSTART + RLENGTH - 1, 1)
                    lit = substr(lit, RSTART + RLENGTH - 1)
                    if (path == "/tmp" && last == " ") continue   # prose
                    sub(/^\/tmp\/?/, "", path)
                    if (path == "") { bare(); continue }
                    n++; root[n] = path; open_end[n] = (last == "%"); file[n] = FILENAME; at[n] = FNR
                }
            }
        }
        END {
            for (i = 1; i <= n; i++) for (j = 1; j <= n; j++) {
                if (file[i] == file[j]) continue
                if (root[i] == root[j] ? i < j : open_end[i] && index(root[j], root[i]) == 1) {
                    print file[i] ":" at[i] " and " file[j] ":" at[j] ": both use /tmp/" root[j]; bad = 1
                }
            }
            exit bad
        }' "$@"
}
echo "--- test directories ---"
if TMP_PATHS=$(check_tmp_paths test/test_*.c); then
    echo "PASS: every suite has its own directories under /tmp"
else
    echo "$TMP_PATHS"
    echo "FAIL: suites run in parallel and would share a path under /tmp"
    exit 1
fi

PASS=0
FAIL=0
SKIP=0

# ── Tools block (CAND-50 import): runs only when tools/mmapq-ids exists ────
# Conditional so the mirrored copy in the wrappers' c/ trees (which carry no
# tools/) is a provable no-op there. Fail-closed: a present tools dir with a
# broken build, a missing python3, or a failing suite is a counted FAIL,
# never a skip.
IDS_BIN=""
if [ -d tools/mmapq-ids ]; then
    echo "--- tools: mmapq-ids build ---"
    if make -C tools/mmapq-ids > /dev/null 2>&1 && \
       [ -x tools/mmapq-ids/build/release/mmapq-ids ]; then
        IDS_BIN="$PWD/tools/mmapq-ids/build/release/mmapq-ids"
        echo "PASS ($MODE): mmapq-ids build"
        PASS=$((PASS+1))
    else
        echo "FAIL ($MODE): mmapq-ids build"
        FAIL=$((FAIL+1))
    fi

    echo "--- tools: mmapq-ids unit/CLI suite (python3) ---"
    if ! command -v "${PYTHON:-python3}" >/dev/null 2>&1; then
        echo "FAIL ($MODE): mmapq-ids unit/CLI suite (python3 missing)"
        FAIL=$((FAIL+1))
    elif make -C tools/mmapq-ids test PYTHON="${PYTHON:-python3}" > /tmp/mmapq_ids_pytest.log 2>&1; then
        echo "PASS ($MODE): mmapq-ids unit/CLI suite"
        PASS=$((PASS+1))
    else
        echo "FAIL ($MODE): mmapq-ids unit/CLI suite"
        tail -20 /tmp/mmapq_ids_pytest.log
        FAIL=$((FAIL+1))
    fi
fi

# ── Shared compile + run + verify ──────────────────────────────────────────

# is_hook_only — is this suite in the by-design 0-test-in-release allow-list?
is_hook_only() {
    local t="$1" h
    for h in "${HOOK_ONLY_SUITES[@]}"; do
        if [ "$h" = "$t" ]; then
            return 0
        fi
    done
    return 1
}

# print_failure — TESTSH-FAIL-TAIL-01: a failing suite's Unity verdicts
# (":FAIL" lines and the summary) and any MMAP_ASSERT line first, then the
# last 20 lines. A sanitizer report printed at exit can be longer than 20
# lines and used to push the failing assertion out of the tail.
print_failure() {
    echo "  --- failed assertions ---"
    echo "$1" | grep -E ':FAIL|^[0-9]+ Tests [0-9]+ Failures [0-9]+ Ignored|ASSERTION FAILED' | head -20 || true
    echo "  --- last 20 lines ---"
    echo "$1" | tail -20
}

# classify_tests — TEST-01: a run that exits 0 is a PASS only if it actually
# ran tests. Parse the Unity summary; decide 0-test handling from the BUILD
# FLAGS (not the loop label), so the release loop is judged on what it
# compiled, not on what the caller thinks it is. Echoes the summary line on
# PASS (as before); prints its own FAIL/SKIP diagnostics. Returns 0 PASS,
# 1 FAIL, 2 SKIP.
classify_tests() {
    local test="$1" label="$2" cflags="$3" out="$4"
    local summary n_tests hooks_on=0
    summary=$(echo "$out" | grep -E '^[0-9]+ Tests [0-9]+ Failures [0-9]+ Ignored' | tail -1 || true)
    if [ -z "$summary" ]; then
        echo "FAIL ($label): $test (no Unity summary)"
        echo "$out" | tail -20
        return 1
    fi
    n_tests=$(echo "$summary" | awk '{print $1}')
    case "$cflags" in *-DMMAPQ_TEST_HOOKS*) hooks_on=1 ;; esac
    if is_hook_only "$test"; then
        if [ "$hooks_on" -eq 0 ] && [ "$n_tests" -eq 0 ]; then
            echo "SKIP ($label): $test (hook-only suite, 0 tests without MMAPQ_TEST_HOOKS)"
            return 2
        fi
        if [ "$n_tests" -eq 0 ]; then
            echo "FAIL ($label): $test (hook-only suite produced 0 tests with MMAPQ_TEST_HOOKS)"
            echo "$out" | tail -20
            return 1
        fi
        if [ "$hooks_on" -eq 0 ]; then
            echo "FAIL ($label): $test (allow-list stale: hook-only suite ran $n_tests tests)"
            echo "$out" | tail -20
            return 1
        fi
    elif [ "$n_tests" -eq 0 ]; then
        echo "FAIL ($label): $test (0 tests)"
        echo "$out" | tail -20
        return 1
    fi
    echo "$summary"
    return 0
}

# ── Compile once per loop (TEST-SPEED-01) ─────────────────────────────────
# Every suite used to recompile all of src/ (and Unity) for itself: 37
# suites × 40 sources, in both loops. The library sources, Unity and the
# transfer fault shims are now compiled once per loop, with exactly the
# flags the per-suite compile used, and each suite compiles only its own
# test file and links the shared objects. Link-time --wrap works the same
# on objects (calloc/realloc/flock/fstat references stay undefined in each
# object until the link). A source that does not compile fails the loop.
OBJ_ROOT="$(mktemp -d /tmp/mmapq_testobj.XXXXXX)"
trap 'rm -rf "$OBJ_ROOT"' EXIT
OBJDIR=""

build_objs() {   # build_objs LABEL CFLAGS — sets OBJDIR; 0 or 1
    local label="$1" cflags="$2"
    OBJDIR="$OBJ_ROOT/$label"
    mkdir -p "$OBJDIR"
    local src jobs=0 rc=0
    local -a pids=()
    for src in $SRCS $UNITY test/transfer_fault_normal.c test/transfer_fault_batch.c; do
        gcc $cflags -DUNITY_USE_FLUSH_STDOUT -Wno-missing-prototypes -Wno-strict-prototypes \
            -c "$src" -o "$OBJDIR/${src//\//_}.o" > "$OBJDIR/${src//\//_}.log" 2>&1 &
        pids+=($!)
        jobs=$((jobs+1))
        if [ "$jobs" -ge "$(nproc)" ]; then
            wait "${pids[0]}" || rc=1
            pids=("${pids[@]:1}")
            jobs=$((jobs-1))
        fi
    done
    local p
    for p in "${pids[@]}"; do wait "$p" || rc=1; done
    if [ "$rc" -ne 0 ]; then
        echo "FAIL ($label): library objects did not compile"
        cat "$OBJDIR"/*.log
    fi
    return "$rc"
}

# lib_objs — the shared library objects (one per src/*.c), in $SRCS order
lib_objs() {
    local src out=""
    for src in $SRCS; do out="$out $OBJDIR/${src//\//_}.o"; done
    echo "$out"
}

run_test() {
    local test="$1"
    local label="$2"
    local cflags="$3"
    local bin="/tmp/mmapq_${test}_${label}"

    local sources
    sources="$(lib_objs) $OBJDIR/test_unity.c.o"
    if [ "$test" = test_transfer_failures ]; then
        sources="${sources//$OBJDIR\/src_queue_transfer.c.o/}"
        sources="${sources//$OBJDIR\/src_batch_queue_transfer.c.o/}"
        sources="$sources $OBJDIR/test_transfer_fault_normal.c.o $OBJDIR/test_transfer_fault_batch.c.o"
    fi
    # Fault-injection tests route every calloc through __wrap_calloc.
    local extra_ldflags=""
    if [ "$test" = test_alloc_faults ]; then
        extra_ldflags="-Wl,--wrap=calloc"
    fi
    if [ "$test" = test_alloc_fail_paths ]; then
        extra_ldflags="-Wl,--wrap=calloc -Wl,--wrap=realloc"
    fi
    if [ "$test" = test_file_mapper_single_rw ]; then
        extra_ldflags="-Wl,--wrap=mmap"
    fi
    if [ "$test" = test_flock_faults ]; then
        extra_ldflags="-Wl,--wrap=flock -Wl,--wrap=fstat -Wl,--wrap=pwrite -Wl,--wrap=ftruncate"
    fi
    # -DUNITY_USE_FLUSH_STDOUT: Unity flushes after every test, so a binary
    # killed by the timeout below still shows the last test that finished
    # (stdout into $(...) is a pipe, fully buffered; without the flush a
    # killed binary prints nothing). Test builds only; both loops.
    if ! gcc $cflags -DUNITY_USE_FLUSH_STDOUT -Wno-missing-prototypes -Wno-strict-prototypes $sources "test/${test}.c" -o "$bin" $LDFLAGS $extra_ldflags 2>&1; then
        echo "FAIL ($label): $test (compile error)"
        return 1
    fi

    set +e
    OUT=$(timeout 300 "$bin" 2>&1)
    STATUS=$?
    set -e

    if [ "$STATUS" -ne 0 ] || echo "$OUT" | grep -qE \
        "FAIL|ASSERTION FAILED|Aborted|AddressSanitizer|LeakSanitizer|ThreadSanitizer|DATA RACE|heap-use-after-free|heap-buffer-overflow"; then
        echo "FAIL ($label): $test (exit=$STATUS)"
        [ "$STATUS" -eq 124 ] && echo "  (killed by the 300 s timeout; the test after the last line below did not finish)"
        print_failure "$OUT"
        rm -f "$bin"
        return 1
    fi

    rm -f "$bin"
    # What a passing suite measured or skipped: its lines starting "NOTE: ".
    echo "$OUT" | sed -n "s/^NOTE: /NOTE ($label): /p"
    classify_tests "$test" "$label" "$cflags" "$OUT"
}

# ── Tools integration suite (CAND-50): the C fork/kill real-queue test for
# the mmapq-ids CLI. Lives in tools/mmapq-ids/tests/, so it needs -I test
# for unity.h and the freshly built CLI path via MMAPQ_IDS_BIN. ────────────
run_ids_integration() {
    local label="$1"
    local cflags="$2"
    local bin="/tmp/mmapq_test_ids_integration_${label}"

    if ! gcc $cflags -DUNITY_USE_FLUSH_STDOUT -I test -Wno-missing-prototypes -Wno-strict-prototypes \
         $(lib_objs) tools/mmapq-ids/tests/test_ids_integration.c "$OBJDIR/test_unity.c.o" \
         -o "$bin" $LDFLAGS 2>&1; then
        echo "FAIL ($label): test_ids_integration (compile error)"
        return 1
    fi

    set +e
    OUT=$(MMAPQ_IDS_BIN="$IDS_BIN" timeout 300 "$bin" 2>&1)
    STATUS=$?
    set -e

    if [ "$STATUS" -ne 0 ] || echo "$OUT" | grep -qE \
        "FAIL|ASSERTION FAILED|Aborted|AddressSanitizer|LeakSanitizer|ThreadSanitizer|DATA RACE|heap-use-after-free|heap-buffer-overflow"; then
        echo "FAIL ($label): test_ids_integration (exit=$STATUS)"
        print_failure "$OUT"
        rm -f "$bin"
        return 1
    fi

    rm -f "$bin"
    classify_tests test_ids_integration "$label" "$cflags" "$OUT"
}

# ── Parallel suite runs (TEST-SPEED-01 part 2) ─────────────────────────────
# Suites run MMAPQ_TEST_JOBS at a time, each into its own log and exit-code
# file under $OBJ_ROOT/runs/<label>; the loops below report them in TESTS
# order, as before. Different suites never share a path under /tmp
# (check_tmp_paths), but a suite uses the SAME
# paths in both loops, so a suite's normal and release runs must not
# overlap. The exception is test_crash_composition, which uses a
# per-process directory: both of its runs start first,
# in pool 1 with the other normal-loop suites; pool 2 then runs the other
# release-loop suites. test_region_ring runs last, by itself: it counts page
# faults, and other suites' disk and processor load would raise the count.
# default_jobs [CGROUP_ROOT] — the CPUs this process may use: nproc (which
# honours the CPU affinity mask), capped by a cgroup CPU quota when one is
# set (v2 cpu.max, or v1 cpu.cfs_quota_us / cpu.cfs_period_us), since a
# container limited to 2 CPUs on a 16-CPU host still reports 16 from nproc.
default_jobs() {
    local cg="${1:-/sys/fs/cgroup}" n q p lim=""
    n=$(nproc)
    if [ -r "$cg/cpu.max" ]; then
        read -r q p < "$cg/cpu.max" || true
        [ "${q:-max}" != max ] && [ "${p:-0}" -gt 0 ] 2>/dev/null && lim=$(( (q + p - 1) / p ))
    elif [ -r "$cg/cpu/cpu.cfs_quota_us" ] && [ -r "$cg/cpu/cpu.cfs_period_us" ]; then
        q=$(cat "$cg/cpu/cpu.cfs_quota_us"); p=$(cat "$cg/cpu/cpu.cfs_period_us")
        [ "${q:--1}" -gt 0 ] 2>/dev/null && [ "${p:-0}" -gt 0 ] && lim=$(( (q + p - 1) / p ))
    fi
    if [ -n "$lim" ] && [ "$lim" -lt "$n" ]; then n=$lim; fi
    [ "$n" -ge 1 ] || n=1
    echo "$n"
}
JOBS="${MMAPQ_TEST_JOBS:-$(default_jobs)}"
case "$JOBS" in ''|*[!0-9]*|0) echo "MMAPQ_TEST_JOBS must be a positive integer (got '$JOBS')"; exit 1 ;; esac
RUNNING=0
spawn() {   # spawn LABEL CFLAGS TEST — run one suite in the background
    mkdir -p "$OBJ_ROOT/runs/$1"
    (
        OBJDIR="$OBJ_ROOT/$1"
        rc=0
        run_test "$3" "$1" "$2" > "$OBJ_ROOT/runs/$1/$3.log" 2>&1 || rc=$?
        echo "$rc" > "$OBJ_ROOT/runs/$1/$3.rc"
    ) &
    RUNNING=$((RUNNING + 1))
    if [ "$RUNNING" -ge "$JOBS" ]; then
        wait -n || true
        RUNNING=$((RUNNING - 1))
    fi
}
drain() { wait || true; RUNNING=0; }

# suite_result LABEL TEST — print the suite's captured output; return its run_test code
suite_result() {
    local d="$OBJ_ROOT/runs/$1" rc
    cat "$d/$2.log"
    rc=$(cat "$d/$2.rc" 2>/dev/null || echo 1)
    return "$rc"
}

build_objs "$MODE" "$CFLAGS" || exit 1
CFLAGS_RELEASE="$(make -s print-cflags-release)"
build_objs release "$CFLAGS_RELEASE" || exit 1
spawn "$MODE" "$CFLAGS" test_crash_composition
spawn release "$CFLAGS_RELEASE" test_crash_composition
for TEST in "${TESTS[@]}"; do
    case "$TEST" in test_crash_composition|test_region_ring) continue ;; esac
    spawn "$MODE" "$CFLAGS" "$TEST"
done
drain
for TEST in "${TESTS[@]}"; do
    case "$TEST" in test_crash_composition|test_region_ring) continue ;; esac
    spawn release "$CFLAGS_RELEASE" "$TEST"
done
drain
spawn "$MODE" "$CFLAGS" test_region_ring; drain
spawn release "$CFLAGS_RELEASE" test_region_ring; drain

# ── Normal mode ────────────────────────────────────────────────────────────
OBJDIR="$OBJ_ROOT/$MODE"
for TEST in "${TESTS[@]}"; do
    rc=0
    suite_result "$MODE" "$TEST" || rc=$?
    case "$rc" in
        0) echo "PASS ($MODE): $TEST"; PASS=$((PASS+1)) ;;
        2) SKIP=$((SKIP+1)) ;;
        *) FAIL=$((FAIL+1)) ;;
    esac
done

if [ -n "$IDS_BIN" ]; then
    rc=0
    run_ids_integration "$MODE" "$CFLAGS" || rc=$?
    case "$rc" in
        0) echo "PASS ($MODE): test_ids_integration"; PASS=$((PASS+1)) ;;
        2) SKIP=$((SKIP+1)) ;;
        *) FAIL=$((FAIL+1)) ;;
    esac
fi

# ── Release-flags validation (every suite in TESTS + gates under exact release flags) ──
echo ""
echo "=== release-flags validation ==="
REL_PASS=0
REL_FAIL=0
REL_SKIP=0

# Gate A under release flags (no -I src — must resolve everything from include/)
GATE_CFLAGS_RELEASE="-std=gnu11 -O3 -DNDEBUG -D_GNU_SOURCE -I include"
echo "--- Gate A (release): mmapq.h umbrella ---"
echo '#include "mmapq.h"' | gcc $GATE_CFLAGS_RELEASE -x c - -c -o /dev/null 2>&1 && \
    echo "PASS (release): mmapq.h umbrella" || \
    { echo "FAIL (release): mmapq.h umbrella header did not compile"; ((REL_FAIL++)); }

OBJDIR="$OBJ_ROOT/release"
for TEST in "${TESTS[@]}"; do
    rc=0
    suite_result release "$TEST" || rc=$?
    case "$rc" in
        0) echo "PASS (release): $TEST"; REL_PASS=$((REL_PASS+1)) ;;
        2) REL_SKIP=$((REL_SKIP+1)) ;;
        *) echo "FAIL (release): $TEST"; REL_FAIL=$((REL_FAIL+1)) ;;
    esac
done

if [ -n "$IDS_BIN" ]; then
    rc=0
    run_ids_integration "release" "$CFLAGS_RELEASE" || rc=$?
    case "$rc" in
        0) echo "PASS (release): test_ids_integration"; REL_PASS=$((REL_PASS+1)) ;;
        2) REL_SKIP=$((REL_SKIP+1)) ;;
        *) echo "FAIL (release): test_ids_integration"; REL_FAIL=$((REL_FAIL+1)) ;;
    esac
fi

# ── Per-suite counts agree across the loops ────────────────────────────────
# A release build that silently lost some (not all) of a suite's tests would
# pass both loops above. The only allowed differences come from the symbols
# this loop defines on purpose and the release loop does not: MMAPQ_TEST_HOOKS
# and, under a sanitizer, the compiler's __SANITIZE_*__ macro (suites leave
# out tests that cannot run under TSan). The compiler's preprocessor reads
# each suite's source to work out the expected difference. Hook-only suites
# run 0 tests without hooks by design and are left out. See
# scripts/compare_suite_counts.sh.
COUNT_FAIL=0
COUNTED=()
for TEST in "${TESTS[@]}"; do is_hook_only "$TEST" || COUNTED+=("$TEST"); done
echo ""
echo "=== per-suite test counts: $MODE vs release ==="
SANCTIONED="-DMMAPQ_TEST_HOOKS"
# shellcheck disable=SC2086
for m in $(echo | gcc $CFLAGS -dM -E -x c - 2>/dev/null | awk '$2 ~ /^__SANITIZE_[A-Z]+__$/ {print $2}'); do
    SANCTIONED="$SANCTIONED -D$m"
done
if CC=gcc bash scripts/compare_suite_counts.sh "$OBJ_ROOT/runs/$MODE" "$OBJ_ROOT/runs/release" test \
        "$CFLAGS_RELEASE" "$SANCTIONED" "${COUNTED[@]}"; then
    echo "PASS: ${#COUNTED[@]} suites: every count difference from release is one their sources gate on the loop's own symbols"
else
    COUNT_FAIL=1
fi

echo ""
echo "=== Results ($MODE): $PASS passed, $FAIL failed, $SKIP skipped ==="
echo "=== Results (release): $REL_PASS passed, $REL_FAIL failed, $REL_SKIP skipped ==="
[ "$FAIL" -eq 0 ] && [ "$REL_FAIL" -eq 0 ] && [ "$COUNT_FAIL" -eq 0 ]
