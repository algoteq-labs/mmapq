#!/usr/bin/env bash
# check_error_codes.sh — assert every MMAPQ_* error code appears, under the
# right name, in every mirror:
#   C:      mmapq_strerror.c and doc/reference/error-codes.md name every code;
#   table:  each error-codes.md row's value matches mmap_platform.h, and the
#           row names one Rust variant and one Python exception (the first
#           backticked name in each cell);
#   Rust:   map_rc maps each value to exactly the table's variant, and
#           test_map_rc_all_codes pairs the value with the same variant;
#   Python: _RC_ERRORS maps each value to exactly the table's exception.
# So a mirror that has the right value under the wrong name fails, and so
# does a table row that names a different class than the binding raises.
#
# Usage:
#   bash scripts/check_error_codes.sh                  # sibling layout:
#        ../mmapq-rs and ../mmapq-py next to this mmapq checkout (both required)
#   bash scripts/check_error_codes.sh --rust DIR       # check only the Rust
#   bash scripts/check_error_codes.sh --python DIR     # check only the Python
#   bash scripts/check_error_codes.sh --rust D1 --python D2
#   bash scripts/check_error_codes.sh --self-test
# A wrapper repository runs it from its vendored c/ with --rust . or
# --python . (the default sibling paths would be wrong there).
#
# Exit: 0 all mirrors match; 1 a mismatch or a missing input.
# Portable: bash + awk (mawk-compatible) + grep.

set -u
export LC_ALL=C

REPO="$(cd "$(dirname "$0")/.." && pwd)"
HEADER="$REPO/include/mmap_platform.h"
STRERROR="$REPO/src/mmapq_strerror.c"
TABLE="$REPO/doc/reference/error-codes.md"

# ── (name, value) pairs from mmap_platform.h ────────────────────────────────

extract_pairs() {
    awk '
    /^#define MMAPQ_/ {
        name = $2
        val = $3
        gsub(/[()]/, "", val)
        if (val + 0 < 0) print name, val
    }' "$1"
}

# ── Table rows: name value rust_variant python_exception ────────────────────
# Rows look like: | `MMAPQ_EIO` | -10 | ... | `MmapError::Eio` | `MmapqError` |
# The last two cells give the binding names: the first backticked token.

extract_table() {
    awk -F'|' '
    function first_tick(cell,   s) {
        if (match(cell, /`[^`]+`/) == 0) return ""
        return substr(cell, RSTART + 1, RLENGTH - 2)
    }
    /^\| `MMAPQ_[A-Z_]+` \|/ {
        n = NF - 1                   # last real cell (line ends with "|")
        name = first_tick($2); val = $3; gsub(/ /, "", val)
        rs = first_tick($(n - 1)); py = first_tick($n)
        sub(/^MmapError::/, "", rs)
        print name, val, rs, py
    }' "$1"
}

check_names() {
    local label="$1" file="$2" total=0 found=0 name val
    [ -f "$file" ] || { echo "MISMATCH: $label missing ($file)"; return 1; }
    while read -r name val; do
        total=$((total + 1))
        grep -qwe "$name" "$file" && found=$((found + 1))
    done < <(extract_pairs "$HEADER")
    if [ "$found" -ne "$total" ]; then
        echo "MISMATCH: $label has $found/$total codes"
        return 1
    fi
}

# Every header code has one table row with the same value and both names.
check_table() {
    local errors=0 name val row tval rs py
    [ -f "$TABLE" ] || { echo "MISMATCH: error-codes.md missing ($TABLE)"; return 1; }
    while read -r name val; do
        row=$(extract_table "$TABLE" | awk -v n="$name" '$1 == n')
        if [ -z "$row" ] || [ "$(printf '%s\n' "$row" | wc -l)" -ne 1 ]; then
            echo "MISMATCH: error-codes.md has no single row for $name"; errors=1; continue
        fi
        read -r _ tval rs py <<< "$row"
        if [ "$tval" != "$val" ]; then
            echo "MISMATCH: error-codes.md gives $name = $tval, header says $val"; errors=1
        fi
        if [ -z "$rs" ] || [ -z "$py" ]; then
            echo "MISMATCH: error-codes.md row $name lacks a Rust or Python name"; errors=1
        fi
    done < <(extract_pairs "$HEADER")
    return $errors
}

# Rust: inside map_rc, "<val> => MmapError::<Variant>"; inside
# test_map_rc_all_codes, "(<val>, MmapError::<Variant>".
check_rust() {
    local file="$1/src/error.rs" errors=0 name val rs py got
    [ -f "$file" ] || { echo "MISMATCH: Rust error.rs missing ($file)"; return 1; }
    while read -r name val rs py; do
        got=$(awk '/^pub\(crate\) fn map_rc/,/^}/' "$file" |
              sed -n "s/^[[:space:]]*$val[[:space:]]*=>[[:space:]]*MmapError::\([A-Za-z]*\).*/\1/p")
        if [ "$got" != "$rs" ]; then
            echo "MISMATCH: map_rc maps $val to '${got:-nothing}', error-codes.md says $rs ($name)"; errors=1
        fi
        got=$(awk '/fn test_map_rc_all_codes/,/^[[:space:]]*\];/' "$file" |
              sed -n "s/^[[:space:]]*($val,[[:space:]]*MmapError::\([A-Za-z]*\).*/\1/p")
        if [ "$got" != "$rs" ]; then
            echo "MISMATCH: test_map_rc_all_codes pairs $val with '${got:-nothing}', error-codes.md says $rs ($name)"; errors=1
        fi
    done < <(extract_table "$TABLE")
    return $errors
}

# Python: inside "_RC_ERRORS = {" ... "}", "<val>: <Exception>,".
check_python() {
    local file="$1/src/mmapq/_errors.py" errors=0 name val rs py got
    [ -f "$file" ] || { echo "MISMATCH: Python _errors.py missing ($file)"; return 1; }
    while read -r name val rs py; do
        got=$(awk '/^_RC_ERRORS = \{/,/^\}/' "$file" |
              sed -n "s/^[[:space:]]*$val:[[:space:]]*\([A-Za-z_]*\),.*/\1/p")
        if [ "$got" != "$py" ]; then
            echo "MISMATCH: _RC_ERRORS maps $val to '${got:-nothing}', error-codes.md says $py ($name)"; errors=1
        fi
    done < <(extract_table "$TABLE")
    return $errors
}

check_all() {
    local rust="$1" python="$2" errors=0 total
    [ -f "$HEADER" ] || { echo "MISMATCH: mmap_platform.h missing ($HEADER)"; return 1; }
    total=$(extract_pairs "$HEADER" | wc -l)
    if [ "$total" -eq 0 ]; then
        echo "ERROR: no MMAPQ_* error codes found — wrong working directory?" >&2
        return 1
    fi
    check_names "mmapq_strerror.c" "$STRERROR" || errors=1
    # DOC-02: the user-facing error reference must name every code.
    check_names "error-codes.md" "$TABLE" || errors=1
    check_table || errors=1
    if [ -n "$rust" ]; then check_rust "$rust" || errors=1; fi
    if [ -n "$python" ]; then check_python "$python" || errors=1; fi
    if [ "$errors" -eq 0 ]; then
        echo "OK: all $total MMAPQ_* error codes present, by name, in${rust:+ Rust ($rust)}${python:+ Python ($python)} and the C mirrors"
    fi
    return $errors
}

# ── Self-test: each check must pass its good fixture and fail its bad ones ──

self_test() {
    local errors=0 td
    td=$(mktemp -d) || return 1
    mkdir -p "$td/c/include" "$td/c/src" "$td/c/doc/reference" "$td/rs/src" "$td/py/src/mmapq"
    cat > "$td/c/include/mmap_platform.h" <<'EOF'
#define MMAPQ_EIO        (-10)
#define MMAPQ_ENOTREADY  (-11)
EOF
    printf 'case MMAPQ_EIO: case MMAPQ_ENOTREADY:\n' > "$td/c/src/mmapq_strerror.c"
    cat > "$td/c/doc/reference/error-codes.md" <<'EOF'
| Code | Value | Meaning | Retryable | Rust | Python |
|---|---|---|---|---|---|
| `MMAPQ_EIO` | -10 | io | no | `MmapError::Eio` | `MmapqError` |
| `MMAPQ_ENOTREADY` | -11 | nr | yes | `MmapError::NotReady` | `QueueNotReadyError` (subclass of `MmapqError`) |
EOF
    cat > "$td/rs/src/error.rs" <<'EOF'
pub(crate) fn map_rc(rc: i32) -> MmapError {
    match rc {
        -11 => MmapError::NotReady,
        -10 => MmapError::Eio,
        _  => MmapError::UnexpectedCode(rc),
    }
}
    fn test_map_rc_all_codes() {
        let cases = [
            (-10, MmapError::Eio),
            (-11, MmapError::NotReady),
        ];
EOF
    cat > "$td/py/src/mmapq/_errors.py" <<'EOF'
_RC_ERRORS = {
    -11: QueueNotReadyError,
    -10: MmapqError,
}
EOF
    run() { (HEADER="$td/c/include/mmap_platform.h"; STRERROR="$td/c/src/mmapq_strerror.c"
             TABLE="$td/c/doc/reference/error-codes.md"; check_all "$td/rs" "$td/py") >/dev/null 2>&1; }
    expect() {   # expect <0|1> <label>
        local rc=0; run || rc=1
        if [ "$rc" -eq "$1" ]; then echo "  self-test $2: OK"
        else echo "  self-test $2: FAIL (exit $rc, want $1)"; errors=1; fi
    }
    expect 0 "pass case"
    sed -i 's/-11: QueueNotReadyError/-11: MmapqError/' "$td/py/src/mmapq/_errors.py"
    expect 1 "Python right value, wrong exception"
    sed -i 's/-11: MmapqError/-11: QueueNotReadyError/' "$td/py/src/mmapq/_errors.py"
    sed -i 's/-11 => MmapError::NotReady/-11 => MmapError::Eio/' "$td/rs/src/error.rs"
    expect 1 "Rust map_rc right value, wrong variant"
    sed -i 's/-11 => MmapError::Eio/-11 => MmapError::NotReady/' "$td/rs/src/error.rs"
    sed -i 's/(-11, MmapError::NotReady)/(-11, MmapError::Eio)/' "$td/rs/src/error.rs"
    expect 1 "Rust test pairs a value with the wrong variant"
    sed -i 's/(-11, MmapError::Eio)/(-11, MmapError::NotReady)/' "$td/rs/src/error.rs"
    sed -i 's/`QueueNotReadyError` (subclass/`MmapqError` (subclass/' "$td/c/doc/reference/error-codes.md"
    expect 1 "table names a different Python class"
    sed -i 's/`MmapqError` (subclass/`QueueNotReadyError` (subclass/' "$td/c/doc/reference/error-codes.md"
    sed -i 's/| -11 |/| -12 |/' "$td/c/doc/reference/error-codes.md"
    expect 1 "table value differs from the header"
    sed -i 's/| -12 |/| -11 |/' "$td/c/doc/reference/error-codes.md"
    sed -i 's/case MMAPQ_ENOTREADY://' "$td/c/src/mmapq_strerror.c"
    expect 1 "strerror lacks a code"
    printf 'case MMAPQ_EIO: case MMAPQ_ENOTREADY:\n' > "$td/c/src/mmapq_strerror.c"
    expect 0 "pass case restored"
    rm -rf "$td"
    if [ "$errors" -eq 0 ]; then echo "self-test: PASS"; else echo "self-test: FAIL"; fi
    return $errors
}

# ── Main ─────────────────────────────────────────────────────────────────────

main() {
    local rust="" python="" explicit=0
    while [ $# -gt 0 ]; do
        case "$1" in
            --self-test) self_test; return $? ;;
            --rust)   [ $# -ge 2 ] || { echo "usage: --rust DIR" >&2; return 1; }
                      rust="$(cd "$2" 2>/dev/null && pwd)" || { echo "MISMATCH: no directory $2" >&2; return 1; }
                      explicit=1; shift 2 ;;
            --python) [ $# -ge 2 ] || { echo "usage: --python DIR" >&2; return 1; }
                      python="$(cd "$2" 2>/dev/null && pwd)" || { echo "MISMATCH: no directory $2" >&2; return 1; }
                      explicit=1; shift 2 ;;
            *) echo "unknown argument: $1" >&2; return 1 ;;
        esac
    done
    if [ "$explicit" -eq 0 ]; then
        rust="$REPO/../mmapq-rs"
        python="$REPO/../mmapq-py"
    fi
    check_all "$rust" "$python"
}

main "$@"
