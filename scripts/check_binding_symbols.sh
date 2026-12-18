#!/usr/bin/env bash
# check_binding_symbols.sh — verify bindings only reference public symbols.
#
# Extracts every function name from mmapq-rs/src/ffi.rs and
# mmapq-py/setup.py cdef, and confirms each is declared in a public
# header: include/*.h, or the appender-ID administration module's header
# (tools/mmapq-ids/include/*.h, exposed by both bindings as their admin
# API). A function declared in bindings but not in any public header is a
# regression — it means the binding depends on an internal symbol.
#
# Usage:
#   bash scripts/check_binding_symbols.sh
#   bash scripts/check_binding_symbols.sh --self-test
#
# Exit code: 0 = all binding symbols found in public headers
#            1 = one or more symbols not found in public headers
#            2 = self-test failed
#
# Portable: bash + awk + a GNU C11 compiler (syntax check only).

set -euo pipefail

HERE="$(cd "$(dirname "$0")/.." && pwd)"
INCLUDE_DIR="$HERE/include"
TOOLS_INCLUDE_DIR="${TOOLS_INCLUDE_DIR:-$HERE/tools/mmapq-ids/include}"
FFI_RS="$HERE/../mmapq-rs/src/ffi.rs"
SETUP_PY="$HERE/../mmapq-py/setup.py"

TMP_FFI=$(mktemp)
TMP_CDEF=$(mktemp)
SELF_DIR=$(mktemp -d)
cleanup() { rm -f "$TMP_FFI" "$TMP_CDEF"; rm -rf "$SELF_DIR"; }
trap cleanup EXIT

# Extract function names from ffi.rs 'extern "C"' blocks
extract_ffi_fns() {
    awk '
    /^[[:space:]]*pub fn [a-zA-Z_][a-zA-Z0-9_]*\(/ {
        n = $3
        sub(/\(.*/, "", n)
        print n
    }
    ' "$1"
}

# Extract function names from setup.py cdef
extract_cdef_fns() {
    awk '
    /^[[:space:]]*(int|void|int32_t|int64_t|uint8_t|uint16_t|uint32_t|uint64_t|char|unsigned|NextMove|PollResult|BatchPollResult|BatchEntryStatus|EntryStatus|ssize_t|size_t|uintptr_t|const|int32_t|int64_t)[ *]+[a-zA-Z_][a-zA-Z0-9_]*\(/ {
        line = $0
        sub(/^[[:space:]]*/, "", line)
        idx = index(line, "(")
        if (idx > 0) {
            before = substr(line, 1, idx - 1)
            split(before, words, /[ *]+/)
            name = words[1]
            for (i = 2; i <= length(words); i++) {
                if (words[i] != "") name = words[i]
            }
            gsub(/[^a-zA-Z0-9_]/, "", name)
            if (name != "" && name !~ /^(if|while|for|return|typedef|struct|union|enum)$/)
                print name
        }
    }
    ' "$1"
}

# Have the compiler resolve declarations, including multiline prototypes.
# In a conditional expression a function decays to its address. An object
# (including a function pointer variable) has a different address type.
main() {
    local src="$SELF_DIR/declarations.c" hdr fn
    extract_ffi_fns "$FFI_RS" | sort -u > "$TMP_FFI" || return 1
    extract_cdef_fns "$SETUP_PY" | sort -u > "$TMP_CDEF" || return 1
    [ -s "$TMP_FFI" ] || { echo "ERROR: no Rust declarations" >&2; return 1; }
    : > "$src"
    for hdr in "$INCLUDE_DIR"/*.h "$TOOLS_INCLUDE_DIR"/*.h; do
        [ -f "$hdr" ] || continue
        printf '#include "%s"\n' "$hdr" >> "$src"
    done
    [ -s "$src" ] || return 1
    while IFS= read -r fn; do
        printf '_Static_assert(__builtin_types_compatible_p(__typeof__(&%s), __typeof__(1 ? %s : %s)), "%s");\n' "$fn" "$fn" "$fn" "$fn" >> "$src"
    done < "$TMP_FFI"

    # Check setup.py symbols (skip stdlib functions not part of mmapq API)
    while IFS= read -r fn; do
        [ -z "$fn" ] && continue
        case "$fn" in
            fopen|fclose|fread|fwrite|printf|fprintf|sprintf|snprintf|memcpy|memmove|memset|calloc|malloc|realloc|free|exit|abort|abs|close|open|read|write|pwrite|pread|ftruncate|lseek|stat|fstat|lstat|mmap|munmap|mprotect|msync|pipe|dup2|fcntl|ioctl|mkdir|rmdir|unlink|remove|rename|opendir|readdir|closedir|system|getenv|setenv|realpath|strlen|strcmp|strncmp|strcpy|strncpy|strdup|strndup|strcat|strncat|strchr|strrchr|strstr|strtok|strtol|strtoll|strtoul|strtoull|atoi|atol|atoll|qsort|bsearch|time|clock_gettime|gettimeofday|nanosleep|sleep|usleep|sched_yield|pthread_create|pthread_join|pthread_detach|pthread_self|pthread_mutex_lock|pthread_mutex_unlock|pthread_mutex_init|pthread_mutex_destroy|assert|signal|sigaction|kill)
                continue
                ;;
        esac
        printf '_Static_assert(__builtin_types_compatible_p(__typeof__(&%s), __typeof__(1 ? %s : %s)), "%s");\n' "$fn" "$fn" "$fn" "$fn" >> "$src"
    done < "$TMP_CDEF"
    "${CC:-cc}" -std=gnu11 -D_GNU_SOURCE -I"$INCLUDE_DIR" -I"$TOOLS_INCLUDE_DIR" -fsyntax-only "$src" || return 1
    echo "OK: all binding symbols found in public headers"
}

self_test() {
    local td="$SELF_DIR"
    mkdir -p "$td/include" "$td/ffi"

    # Create a public header declaring one function
    cat > "$td/include/public.h" << 'EOF'
int indexed_queue_create(void *a, void *b);
EOF

    # Pass case: ffi.rs declares a function that IS in a public header
    cat > "$td/ffi/pass.rs" << 'EOF'
extern "C" {
    pub fn indexed_queue_create(a: *mut std::ffi::c_void, b: *mut std::ffi::c_void) -> i32;
}
EOF

    # Fail case: ffi.rs declares a function NOT in any public header
    cat > "$td/ffi/fail.rs" << 'EOF'
extern "C" {
    pub fn indexed_queue_create(a: *mut std::ffi::c_void, b: *mut std::ffi::c_void) -> i32;
    pub fn internal_only_function();
}
EOF

    # Tools case: a function declared only in the admin module's header
    mkdir -p "$td/tools"
    cat > "$td/tools/admin.h" << 'EOF'
int tool_admin_release(const char *d);
EOF
    cat > "$td/ffi/tools.rs" << 'EOF'
extern "C" {
    pub fn tool_admin_release(d: *const i8) -> i32;
}
EOF

    local pass_exit=0 fail_exit=0 tools_exit=0 notools_exit=0

    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/none" FFI_RS="$td/ffi/pass.rs" SETUP_PY=/dev/null main && pass_exit=0 || pass_exit=1
    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/none" FFI_RS="$td/ffi/fail.rs" SETUP_PY=/dev/null main && fail_exit=0 || fail_exit=1
    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/tools" FFI_RS="$td/ffi/tools.rs" SETUP_PY=/dev/null main && tools_exit=0 || tools_exit=1
    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/none" FFI_RS="$td/ffi/tools.rs" SETUP_PY=/dev/null main 2>/dev/null && notools_exit=0 || notools_exit=1

    echo "  self-test pass case: $([ "$pass_exit" -eq 0 ] && echo 'OK' || echo 'FAIL')"
    echo "  self-test fail case: $([ "$fail_exit" -eq 1 ] && echo 'OK' || echo 'FAIL')"
    echo "  self-test tools-header case: $([ "$tools_exit" -eq 0 ] && echo 'OK' || echo 'FAIL')"
    echo "  self-test tools-header absent case: $([ "$notools_exit" -eq 1 ] && echo 'OK' || echo 'FAIL')"

    if [ "$pass_exit" -eq 0 ] && [ "$fail_exit" -eq 1 ] && [ "$tools_exit" -eq 0 ] && [ "$notools_exit" -eq 1 ]; then
        echo "self-test: PASS"
        return 0
    else
        echo "self-test: FAIL" >&2
        return 2
    fi
}

case "${1:-}" in
    --self-test) self_test ;;
    *) main ;;
esac
