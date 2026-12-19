#!/usr/bin/env bash
# check_gates_fail_closed.sh — verify every check_* gate exits non-zero when
# its inputs are absent.  Exits 0 if all gates pass the meta-test.
# Usage: bash scripts/check_gates_fail_closed.sh [--list-registry]
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"

TMPDIR=$(mktemp -d)
trap 'rm -rf "$TMPDIR"' EXIT

# ── Registry: every gate script and its declared inputs ─────────────────────
# Format: path|args|input1 input2 ...
#   path   — relative to the workspace root; invoked as "bash $path $args"
#   args   — arguments passed to the gate
#   inputs — files/dirs whose ABSENCE must make the gate exit non-zero. One
#            meta-test per declared input. Granularity principle: declare the
#            input whose absence makes the gate's answer meaningless, not merely
#            narrower. Directories for total-zero gates, specific files for
#            cross-repo mirrors.
# Scope is derived from the inputs: any path under mmapq-rs/ or mmapq-py/ makes
# the gate cross-repo (needs sibling repos); otherwise local (runs from a bare
# mmapq clone).
declare -a REGISTRY
REGISTRY+=("mmapq/scripts/check_strdup_guards.sh||mmapq/src")
REGISTRY+=("mmapq/scripts/check_cmake_sources.sh||mmapq/src")
REGISTRY+=("mmapq/scripts/audit_asserts.sh|--verify|mmapq/src mmapq/src/internal")
REGISTRY+=("mmapq/scripts/check_doc_citations.sh||mmapq/doc")
REGISTRY+=("mmapq/scripts/check_doc_links.sh||mmapq/doc mmapq-rs/README.md mmapq-py/README.md")
REGISTRY+=("mmapq/scripts/check_error_codes.sh||mmapq/include/mmap_platform.h mmapq-rs/src/error.rs mmapq-py/src/mmapq/_errors.py mmapq/doc/reference/error-codes.md")
REGISTRY+=("mmapq/scripts/check_binding_symbols.sh||mmapq/include mmapq-rs/src/ffi.rs mmapq-py/setup.py")
REGISTRY+=("mmapq/scripts/check_readme_examples.sh|mmapq/README.md mmapq-rs/README.md mmapq-py/README.md|mmapq/README.md mmapq-rs/Cargo.toml mmapq-py/src/mmapq/__init__.py")
REGISTRY+=("mmapq-py/scripts/check_enum_sync.sh||mmapq/include mmapq-py/src/mmapq/types.py")
REGISTRY+=("mmapq-py/scripts/check_no_layout_mirrors.sh||mmapq/include mmapq-py/setup.py")
REGISTRY+=("mmapq/scripts/check_published_urls.sh||mmapq-rs/.gitmodules mmapq-py/.gitmodules mmapq-rs/Cargo.toml mmapq-py/pyproject.toml mmapq-py/setup.py mmapq-rs/README.md mmapq-py/README.md mmapq-py/src/mmapq/_version.py mmapq/include/mmap_platform.h mmapq/CMakeLists.txt")
REGISTRY+=("mmapq/scripts/check_bench_dirs.sh||mmapq/scripts/bench.sh mmapq/scripts/batch_bench.sh mmapq-rs/scripts/bench.sh mmapq-rs/scripts/batch_bench.sh")
REGISTRY+=("mmapq/scripts/check_mirrors.sh||mmapq-rs/c/src mmapq-py/c/src")
REGISTRY+=("mmapq/scripts/check_api_coverage.sh||mmapq/libmmapq.a mmapq/test mmapq/include")
# Binding-coverage gate, registered with the --rust arm only. The --python
# arm is deliberately not meta-tested here: its pristine-input control
# would need the cffi extension built inside the WORK copy (this harness
# builds C archives, not Python extensions), and with an input removed the
# arm fails before import anyway — its fail-closed behavior is pinned by
# the --self-test canaries (Pe–Ph: import failure, missing src/mmapq,
# missing tests, failing traced suite) instead. check_sync.sh invokes both
# modes plus --self-test via run_cross.
REGISTRY+=("mmapq/scripts/check_binding_coverage.sh|--rust mmapq-rs|mmapq-rs/src mmapq-rs/tests")

# ── --list-registry: print gates with their derived scope and inputs ─────────
# --list-registry=csv emits machine-readable `scope\tpath\targs` lines so
# callers (check_sync.sh 17d) can derive the cross-scope set mechanically
# instead of hand-maintaining a second copy of the classification.
if [ "${1:-}" = "--list-registry=csv" ]; then
    for entry in "${REGISTRY[@]}"; do
        path="${entry%%|*}"
        rest="${entry#*|}"
        args="${rest%|*}"
        inputs="${rest##*|}"
        if echo "$inputs" | grep -q 'mmapq-rs/\|mmapq-py/'; then
            scope="cross"
        else
            scope="local"
        fi
        printf '%s\t%s\t%s\n' "$scope" "$path" "$args"
    done
    exit 0
fi

if [ "${1:-}" = "--list-registry" ]; then
    echo "Registered gates (local = runs from a bare mmapq clone; cross = needs sibling repos):"
    for entry in "${REGISTRY[@]}"; do
        path="${entry%%|*}"
        rest="${entry#*|}"
        args="${rest%|*}"
        inputs="${rest##*|}"
        if echo "$inputs" | grep -q 'mmapq-rs/\|mmapq-py/'; then
            scope="cross"
        else
            scope="local"
        fi
        echo "  [$scope] $path${args:+ $args}"
        for input in $inputs; do
            echo "             input: $input"
        done
    done
    exit 0
fi

# ── Discover unregistered gates ─────────────────────────────────────────────
errors=0

check_registered() {
    local script="$1"
    local rel="${script#$ROOT/}"
    for entry in "${REGISTRY[@]}"; do
        path="${entry%%|*}"
        if [ "$path" = "$rel" ]; then
            return 0
        fi
    done
    echo "ERROR: unregistered gate: $rel" >&2
    return 1
}

while IFS= read -r script; do
    case "$script" in
        */check_sync.sh|*/check_gates_fail_closed.sh) continue ;;
    esac
    check_registered "$script" || errors=1
done < <(find "$ROOT/mmapq/scripts" "$ROOT/mmapq-py/scripts" -name 'check_*.sh' 2>/dev/null)
check_registered "$ROOT/mmapq/scripts/audit_asserts.sh" || errors=1

if [ "$errors" -gt 0 ]; then
    echo "FAIL: unregistered gates found — add them to the registry or remove them" >&2
    exit 1
fi

echo "PASS: all check_ scripts are registered"

# ── Working copy of the three repos (minimal subsets) ───────────────────────
# Copied FRESH per test. Never git-checkout-restored: cp -a does not carry .git,
# so `git checkout` fails (exit 128, swallowed) — the old harness never restored
# between tests and its results were order-dependent and cumulative.
# The mmapq-rs subset includes c/src and c/include because build.rs compiles the
# vendored C mirror; check_readme_examples compiles the crate against it. It
# also carries the two files of the appender-ID administration module
# (c/tools/mmapq-ids src + include), which build.rs compiles for mmapq::admin.
WORK="$TMPDIR/mmapq-gate-work"

copy_subsets() {
    rm -rf "$WORK"
    mkdir -p "$WORK/mmapq/src" "$WORK/mmapq/include" "$WORK/mmapq/scripts" "$WORK/mmapq/doc" "$WORK/mmapq/test"
    cp -a "$ROOT/mmapq/src/." "$WORK/mmapq/src/"
    cp -a "$ROOT/mmapq/include/." "$WORK/mmapq/include/"
    cp -a "$ROOT/mmapq/scripts/." "$WORK/mmapq/scripts/"
    cp -a "$ROOT/mmapq/doc/." "$WORK/mmapq/doc/"
    # mmapq/test: check_api_coverage.sh scans the C tests for call sites.
    # Inert for the other gates — nothing outside test/ scans test/.
    cp -a "$ROOT/mmapq/test/." "$WORK/mmapq/test/"
    cp "$ROOT/mmapq/README.md" "$WORK/mmapq/README.md"
    # DOC-02 (check_doc_links.sh): the subset must carry every relative-link
    # target the scanned Markdown points at, or the link gate's pristine
    # control fails on subset incompleteness rather than on a real defect.
    cp "$ROOT/mmapq/LICENSE" "$WORK/mmapq/LICENSE"
    # check_published_urls.sh arm 4 reads the CMake project version
    cp "$ROOT/mmapq/CMakeLists.txt" "$WORK/mmapq/CMakeLists.txt"
    mkdir -p "$WORK/mmapq/tools"
    cp -a "$ROOT/mmapq/tools/." "$WORK/mmapq/tools/"

    mkdir -p "$WORK/mmapq-py/src/mmapq" "$WORK/mmapq-py/scripts"
    cp -a "$ROOT/mmapq-py/src/mmapq/." "$WORK/mmapq-py/src/mmapq/"
    cp "$ROOT/mmapq-py/setup.py" "$WORK/mmapq-py/setup.py"
    cp -a "$ROOT/mmapq-py/scripts/." "$WORK/mmapq-py/scripts/"
    cp "$ROOT/mmapq-py/README.md" "$WORK/mmapq-py/README.md"

    mkdir -p "$WORK/mmapq-rs/src" "$WORK/mmapq-rs/c/src" "$WORK/mmapq-rs/c/include" "$WORK/mmapq-rs/tests"
    cp -a "$ROOT/mmapq-rs/src/." "$WORK/mmapq-rs/src/"
    # mmapq-rs/tests: check_binding_coverage.sh --rust scans the Rust tests
    # for covers tags; the subset must carry them (tag files only — the
    # support/ directory rides along, inert for the other gates).
    cp -a "$ROOT/mmapq-rs/tests/." "$WORK/mmapq-rs/tests/"
    cp -a "$ROOT/mmapq-rs/c/src/." "$WORK/mmapq-rs/c/src/"
    cp -a "$ROOT/mmapq-rs/c/include/." "$WORK/mmapq-rs/c/include/"
    mkdir -p "$WORK/mmapq-rs/c/tools/mmapq-ids/src" "$WORK/mmapq-rs/c/tools/mmapq-ids/include"
    cp "$ROOT/mmapq-rs/c/tools/mmapq-ids/src/mmapq_appender_id_admin.c" "$WORK/mmapq-rs/c/tools/mmapq-ids/src/"
    cp "$ROOT/mmapq-rs/c/tools/mmapq-ids/include/mmapq_appender_id_admin.h" "$WORK/mmapq-rs/c/tools/mmapq-ids/include/"
    cp "$ROOT/mmapq-rs/Cargo.toml" "$WORK/mmapq-rs/Cargo.toml"
    cp "$ROOT/mmapq-rs/README.md" "$WORK/mmapq-rs/README.md"
    cp "$ROOT/mmapq-rs/RELEASE-NOTES-0.2.0.md" "$WORK/mmapq-rs/RELEASE-NOTES-0.2.0.md"
    cp "$ROOT/mmapq-rs/LICENSE" "$WORK/mmapq-rs/LICENSE"
    mkdir -p "$WORK/mmapq-rs/doc"
    cp -a "$ROOT/mmapq-rs/doc/." "$WORK/mmapq-rs/doc/"
    cp "$ROOT/mmapq-py/LICENSE" "$WORK/mmapq-py/LICENSE"
    cp "$ROOT/mmapq-rs/build.rs" "$WORK/mmapq-rs/build.rs"
    # check_bench_dirs.sh reads the Rust latency scripts.
    mkdir -p "$WORK/mmapq-rs/scripts"
    cp -a "$ROOT/mmapq-rs/scripts/." "$WORK/mmapq-rs/scripts/"
    cp "$ROOT/mmapq-rs/.gitmodules" "$WORK/mmapq-rs/.gitmodules"
    cp "$ROOT/mmapq-py/.gitmodules" "$WORK/mmapq-py/.gitmodules"
    cp "$ROOT/mmapq-py/pyproject.toml" "$WORK/mmapq-py/pyproject.toml"
}

# Compile the subset's mmapq/src into $WORK/mmapq/libmmapq.a for
# check_api_coverage.sh. The gate reads nm exports of a BUILT archive and
# must itself fail when the archive is absent, so the subset cannot rely
# on the gate building one — the harness provides it instead (same
# precedent as check_readme_examples needing the crate's build inputs).
# Symbols are optimization-independent, so -O0 keeps the per-test cost
# low; .o files go to a scratch dir, never src/ — binary artifacts in
# src/ would pollute the grep-based gates that scan it.
build_subset_archive() {
    (
        cd "$WORK/mmapq" || return 1
        mkdir -p .gate-obj || return 1
        for f in src/*.c; do
            gcc -std=gnu11 -O0 -D_GNU_SOURCE -I include -I src \
                -c "$f" -o ".gate-obj/$(basename "$f" .c).o" || return 1
        done
        ar rcs libmmapq.a .gate-obj/*.o || return 1
        rm -rf .gate-obj
    )
}

run_gate() {
    local path="$1" args="$2"
    ( cd "$WORK" && if [ -n "$args" ]; then bash "$path" $args; else bash "$path"; fi ) \
        >/dev/null 2>&1
}

# ── Meta-test: baseline control, then one test per declared input ───────────
# Baseline control first: each gate must PASS on pristine input. If it does not,
# the subset is incomplete for that gate — report it and skip its input tests
# rather than record a string of vacuous PASSes. This is the pass-case that
# makes the fail-closed assertions meaningful (cf. check_error_codes.sh --self-test).
control_fails=0
tested_gates=0

for entry in "${REGISTRY[@]}"; do
    path="${entry%%|*}"
    rest="${entry#*|}"
    args="${rest%|*}"
    inputs="${rest##*|}"
    name="$path${args:+ $args}"

    # check_mirrors.sh is a whole-tree comparison, not a remove-one-input gate
    # (its subset baseline would need the vendored c/ trees present, which would
    # shadow mmapq/include for the header-reading gates). Tested separately below.
    case "$path" in
        */check_mirrors.sh) continue ;;
    esac

    # Baseline control: pristine copy must exit 0.
    copy_subsets
    # check_api_coverage.sh needs a built archive in the subset; targeted
    # at this gate only so other gates' iterations stay cheap. Built right
    # after copy_subsets and BEFORE any input removal (rebuilding after the
    # removal would mask a removed libmmapq.a; skipping the build would make
    # the test/ and include/ input tests fail vacuously on the missing
    # archive instead of the removed input). A build failure is not fatal
    # here — the control below reports it through the standard CONTROL-FAIL
    # path.
    case "$path" in
        */check_api_coverage.sh) build_subset_archive || true ;;
    esac
    if run_gate "$path" "$args"; then
        echo "  CONTROL-PASS: $name"
    else
        echo "  CONTROL-FAIL: $name exited non-zero on pristine input" >&2
        echo "                Possible causes: (a) subset incomplete for this gate," >&2
        echo "                (b) gate requires a toolchain the environment lacks" >&2
        echo "                (c) gate is genuinely broken. Its input tests are skipped." >&2
        control_fails=$((control_fails + 1))
        continue
    fi
    tested_gates=$((tested_gates + 1))

    # One test per declared input: that input absent must exit non-zero.
    for input in $inputs; do
        copy_subsets
        # Same placement rule as the control above: build before removal.
        case "$path" in
            */check_api_coverage.sh) build_subset_archive || true ;;
        esac
        if [ -d "$WORK/$input" ]; then
            rm -rf "$WORK/$input"
        else
            rm -f "$WORK/$input"
        fi
        if run_gate "$path" "$args"; then
            echo "  FAIL: $name exited 0 when input '$input' was absent" >&2
            errors=1
        else
            echo "  PASS: $name (input '$input' absent)"
        fi
    done
done

# ── check_mirrors.sh (whole-tree, dedicated) ────────────────────────────────
MR="$TMPDIR/mmapq-mirror-work"
mirror_copy() {
    rm -rf "$MR"
    for t in src include test scripts; do
        [ -d "$ROOT/mmapq/$t" ]      && { mkdir -p "$MR/mmapq/$t";      cp -a "$ROOT/mmapq/$t/." "$MR/mmapq/$t/"; }
        [ -d "$ROOT/mmapq-rs/c/$t" ] && { mkdir -p "$MR/mmapq-rs/c/$t"; cp -a "$ROOT/mmapq-rs/c/$t/." "$MR/mmapq-rs/c/$t/"; }
        [ -d "$ROOT/mmapq-py/c/$t" ] && { mkdir -p "$MR/mmapq-py/c/$t"; cp -a "$ROOT/mmapq-py/c/$t/." "$MR/mmapq-py/c/$t/"; }
    done
}
mirror_copy
if ( cd "$MR" && bash mmapq/scripts/check_mirrors.sh ) >/dev/null 2>&1; then
    echo "  CONTROL-PASS: mmapq/scripts/check_mirrors.sh"
    tested_gates=$((tested_gates + 1))
else
    echo "  CONTROL-FAIL: mmapq/scripts/check_mirrors.sh exited non-zero on pristine mirror copy" >&2
    echo "                (working-tree mirrors not in sync — run bash mmapq/scripts/check_mirrors.sh)" >&2
    control_fails=$((control_fails + 1))
fi
for target in mmapq-rs/c/src mmapq-py/c/src; do
    mirror_copy
    rm -rf "$MR/$target"
    if ( cd "$MR" && bash mmapq/scripts/check_mirrors.sh ) >/dev/null 2>&1; then
        echo "  FAIL: mmapq/scripts/check_mirrors.sh exited 0 when mirror '$target' was absent" >&2
        errors=1
    else
        echo "  PASS: mmapq/scripts/check_mirrors.sh (mirror '$target' absent)"
    fi
done

if [ "$control_fails" -gt 0 ]; then
    echo "FAIL: $control_fails gate(s) failed the pristine-input control" >&2
    echo "      (incomplete subset, missing toolchain, or broken gate). Input tests skipped." >&2
    echo "      Fix the subset/gate/toolchain, not the registry." >&2
    errors=1
fi

if [ "$errors" -gt 0 ]; then
    exit 1
fi

echo "PASS: all $tested_gates gates fail closed on their declared inputs"
