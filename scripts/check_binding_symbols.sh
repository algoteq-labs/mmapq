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

# Extract function names from setup.py's ffi.cdef("""...""") block: every
# top-level declaration statement (outside braces, not a typedef, struct,
# enum, union or extern "Python" callback) that has a parameter list; the
# name is the identifier right before its first "(". No return-type list:
# any return type (MmapqPollResult, MmapqReadingContext *, const void *, …)
# is extracted, so no declaration escapes the check.
extract_cdef_fns() {
    awk '
    /ffi\.cdef\("""/ { inb = 1; sub(/.*ffi\.cdef\("""/, ""); }
    inb && /"""\)/   { sub(/""".*/, ""); text = text $0 "\n"; inb = 0; next }
    inb               { text = text $0 "\n" }
    END {
        # strip comments
        out = ""; n = length(text); i = 1
        while (i <= n) {
            c = substr(text, i, 2)
            if (c == "/*") { j = index(substr(text, i + 2), "*/"); i = (j ? i + j + 3 : n + 1); out = out " "; continue }
            if (c == "//") { j = index(substr(text, i), "\n"); i = (j ? i + j - 1 : n + 1); continue }
            out = out substr(text, i, 1); i++
        }
        # split top-level statements on ";" (braces nest)
        depth = 0; st = ""; braced = 0; n = length(out)
        for (i = 1; i <= n; i++) {
            ch = substr(out, i, 1)
            if (ch == "{") { depth++; braced = 1; continue }
            if (ch == "}") { if (depth > 0) depth--; continue }
            if (depth > 0) continue
            if (ch == ";") { emit(st, braced); st = ""; braced = 0; continue }
            st = st (ch == "\n" || ch == "\t" ? " " : ch)
        }
    }
    function emit(s, braced,   p, pre) {
        gsub(/^ +| +$/, "", s)
        if (s == "" || braced) return
        if (s ~ /^(typedef|struct|enum|union|#)/ || s ~ /^extern +"Python"/) return
        p = index(s, "(")
        if (p == 0) return
        pre = substr(s, 1, p - 1)
        sub(/ +$/, "", pre)
        if (match(pre, /[A-Za-z_][A-Za-z0-9_]*$/) == 0) return
        print substr(pre, RSTART, RLENGTH)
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
    # An empty extraction from a real setup.py means its cdef block moved or
    # changed shape: refuse rather than check nothing. (/dev/null = no
    # Python side, used by the self-test.)
    if [ "$SETUP_PY" != /dev/null ] && [ ! -s "$TMP_CDEF" ]; then
        echo "ERROR: no ffi.cdef declarations found in $SETUP_PY" >&2; return 1
    fi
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

    # cdef cases: a public function with a struct-pointer return type
    # passes; a non-public one with a return type outside any list fails.
    cat > "$td/include/public.h" << 'HDR'
int indexed_queue_create(void *a, void *b);
typedef struct Ctx Ctx;
Ctx *ctx_read(int i);
HDR
    cat > "$td/ffi/cdef_pass.py" << 'PY'
ffi.cdef("""
    /* a comment with a call() in it */
    typedef struct Ctx Ctx;
    typedef struct { int a; void (*cb)(int); } Holder;
    Ctx *ctx_read(
        int i);
""")
PY
    cat > "$td/ffi/cdef_fail.py" << 'PY'
ffi.cdef("""
    Ctx *ctx_read(int i);
    MmapqPollResult hidden_internal(int);
""")
PY

    local pass_exit=0 fail_exit=0 tools_exit=0 notools_exit=0 cpass_exit=0 cfail_exit=0

    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/none" FFI_RS="$td/ffi/pass.rs" SETUP_PY=/dev/null main && pass_exit=0 || pass_exit=1
    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/none" FFI_RS="$td/ffi/fail.rs" SETUP_PY=/dev/null main && fail_exit=0 || fail_exit=1
    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/tools" FFI_RS="$td/ffi/tools.rs" SETUP_PY=/dev/null main && tools_exit=0 || tools_exit=1
    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/none" FFI_RS="$td/ffi/tools.rs" SETUP_PY=/dev/null main 2>/dev/null && notools_exit=0 || notools_exit=1
    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/none" FFI_RS="$td/ffi/pass.rs" SETUP_PY="$td/ffi/cdef_pass.py" main && cpass_exit=0 || cpass_exit=1
    INCLUDE_DIR="$td/include" TOOLS_INCLUDE_DIR="$td/none" FFI_RS="$td/ffi/pass.rs" SETUP_PY="$td/ffi/cdef_fail.py" main 2>/dev/null && cfail_exit=0 || cfail_exit=1

    echo "  self-test pass case: $([ "$pass_exit" -eq 0 ] && echo 'OK' || echo 'FAIL')"
    echo "  self-test fail case: $([ "$fail_exit" -eq 1 ] && echo 'OK' || echo 'FAIL')"
    echo "  self-test tools-header case: $([ "$tools_exit" -eq 0 ] && echo 'OK' || echo 'FAIL')"
    echo "  self-test tools-header absent case: $([ "$notools_exit" -eq 1 ] && echo 'OK' || echo 'FAIL')"
    echo "  self-test cdef public, pointer return: $([ "$cpass_exit" -eq 0 ] && echo 'OK' || echo 'FAIL')"
    echo "  self-test cdef non-public, unlisted return type: $([ "$cfail_exit" -eq 1 ] && echo 'OK' || echo 'FAIL')"

    if [ "$pass_exit" -eq 0 ] && [ "$fail_exit" -eq 1 ] && [ "$tools_exit" -eq 0 ] && [ "$notools_exit" -eq 1 ] \
       && [ "$cpass_exit" -eq 0 ] && [ "$cfail_exit" -eq 1 ]; then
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
