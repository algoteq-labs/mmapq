#!/usr/bin/env bash
# check_published_urls.sh — two properties over the URL surface that ships to
# consumers, both fail-closed (P5):
#
#   1. Every submodule URL is RELATIVE (url = ../<name>.git). An absolute URL
#      in .gitmodules breaks the day the repo moves or gets forked, regardless
#      of which host it names. This is the property: relative, always.
#   2. No internal hostname appears in any file that is
#      published to consumers (PyPI / crates.io metadata, submodule config).
#      A bare hostname in src/ or README prose is not a violation; a hostname
#      shipped in package metadata is.
#   3. The package READMEs' links into the three public repositories
#      (github.com/algoteq-labs/{mmapq,mmapq-rs,mmapq-py}/{blob,tree}/<ref>/)
#      match the packages' version: a dev version (`X.Y.Z-dev` in Cargo.toml
#      and MMAPQ_VERSION_STR, `X.Y.Z.dev0` in mmapq-py) requires `main`; a
#      release version requires exactly `vX.Y.Z`. The three versions must
#      agree. The registries render these READMEs, so a released package must
#      not link to a moving `main`. Links are rewritten only by
#      scripts/pin_readme_links.sh (freeze: the tag; dev bump: main).
#
# FAILS-CLOSED: if any declared input file is absent, this exits non-zero.
# The two arms share one registry entry so both get the same absent-input
# coverage from check_gates_fail_closed.sh (the fail-open shape — "grep over
# an absent file finds nothing and reports clean" — is exactly what P5 exists
# to catch, and is why a missing file is fatal for BOTH arms).
#
# NOTE (P1): the published-file list below is hand-maintained, not derived.
# It will be wrong the first time metadata moves — a [package.metadata] block,
# a new homepage field, an added manifest — so extend it when that happens;
# do not assume it is generated.
#
# NOTE (hostname sweeps): a detector necessarily contains its own target
# pattern. This file's regex is composed from adjacent string literals
# (INTERNAL_HOST_PATTERNS, below) so the internal hostname never appears as a
# contiguous literal in this public repo. Exclude detector scripts from
# hostname sweeps — they scan only the PUBLISHED files and never their own
# source.
#
# Usage: bash scripts/check_published_urls.sh            # all three arms
#        bash scripts/check_published_urls.sh --self-test  # arm 3 on fixtures
set -uo pipefail
export LC_ALL=C

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"

# ── Arm 3 (as a function, so --self-test can run it on fixtures) ───────────
# check_readme_pins ROOT — 0 if both READMEs pin to the ref the versions
# require; prints every violation; 1 otherwise. Fail-closed on any missing
# input or unreadable version.
check_readme_pins() {
    local r="$1" bad=0 rs py c base kind want f refs n wrong
    local cargo="$r/mmapq-rs/Cargo.toml" pyv="$r/mmapq-py/src/mmapq/_version.py"
    local hdr="$r/mmapq/include/mmap_platform.h"
    for f in "$cargo" "$pyv" "$hdr" "$r/mmapq-rs/README.md" "$r/mmapq-py/README.md"; do
        if [ ! -f "$f" ]; then
            echo "ERROR: missing $f (cannot verify the README link pins)" >&2
            bad=1
        fi
    done
    [ "$bad" -eq 0 ] || return 1
    rs=$(grep -m1 -E '^version[[:space:]]*=' "$cargo" | sed -E 's/^[^"]*"([^"]*)".*/\1/')
    py=$(grep -m1 -E '^__version__[[:space:]]*=' "$pyv" | sed -E 's/^[^"]*"([^"]*)".*/\1/')
    c=$(grep -m1 -E '^#define[[:space:]]+MMAPQ_VERSION_STR[[:space:]]' "$hdr" | sed -E 's/^[^"]*"([^"]*)".*/\1/')
    if echo "$rs" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+-dev$' \
       && echo "$py" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+\.dev0$' \
       && echo "$c" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+-dev$'; then
        kind=dev; base=${rs%-dev}
        if [ "${py%.dev0}" != "$base" ] || [ "${c%-dev}" != "$base" ]; then kind=mismatch; fi
        want=main
    elif echo "$rs" | grep -qE '^[0-9]+\.[0-9]+\.[0-9]+$' && [ "$py" = "$rs" ] && [ "$c" = "$rs" ]; then
        kind=release; base=$rs; want="v$rs"
    else
        kind=mismatch
    fi
    if [ "$kind" = mismatch ]; then
        echo "ERROR: package versions disagree or are malformed: mmapq-rs '$rs', mmapq-py '$py', MMAPQ_VERSION_STR '$c'" >&2
        return 1
    fi
    for f in "$r/mmapq-rs/README.md" "$r/mmapq-py/README.md"; do
        refs=$(grep -noE 'github\.com/algoteq-labs/(mmapq|mmapq-rs|mmapq-py)/(blob|tree)/[^/)#?<>[:space:]]+' "$f" || true)
        n=$(printf '%s' "$refs" | grep -c . || true)
        if [ "$n" -eq 0 ]; then
            echo "ERROR: $f has no repository link (the pin pattern no longer matches the README)" >&2
            bad=1; continue
        fi
        wrong=$(printf '%s\n' "$refs" | awk -F/ -v ref="$want" '$NF != ref')
        if [ -n "$wrong" ]; then
            echo "ERROR: $f: links must point at '$want' ($kind version $base); run scripts/pin_readme_links.sh $want:" >&2
            printf '%s\n' "$wrong" | sed 's/^/  line /' >&2
            bad=1
        fi
    done
    return "$bad"
}

# ── --self-test: arm 3 on fixtures, every outcome pinned ───────────────────
self_test() {
    local T fails=0 cases=0
    T=$(mktemp -d)
    trap 'rm -rf "$T"' RETURN
    mk() {   # mk DIR RS PY C REF_RS REF_PY
        rm -rf "$1"; mkdir -p "$1/mmapq-rs" "$1/mmapq-py/src/mmapq" "$1/mmapq/include"
        printf '[package]\nname = "mmapq"\nversion = "%s"\n' "$2" > "$1/mmapq-rs/Cargo.toml"
        printf '__version__ = "%s"\n' "$3" > "$1/mmapq-py/src/mmapq/_version.py"
        printf '#define MMAPQ_VERSION_STR "%s"\n' "$4" > "$1/mmapq/include/mmap_platform.h"
        printf 'See [guide](https://github.com/algoteq-labs/mmapq/blob/%s/doc/guide/05-crash-and-restart.md#x).\n' "$5" > "$1/mmapq-rs/README.md"
        printf '[A](https://github.com/algoteq-labs/mmapq/blob/%s/doc/reference/wire-format.md) [L](https://github.com/algoteq-labs/mmapq-py/blob/%s/LICENSE)\n' "$6" "$6" > "$1/mmapq-py/README.md"
    }
    expect() {   # expect NAME 0|1
        cases=$((cases + 1))
        local got=0
        check_readme_pins "$T/w" >/dev/null 2>&1 || got=1
        if [ "$got" -eq "$2" ]; then echo "  ok   $1"; else echo "  FAIL $1 (exit $got, expected $2)"; fails=$((fails + 1)); fi
    }
    mk "$T/w" 0.2.2-dev 0.2.2.dev0 0.2.2-dev main main;        expect "dev version, links at main: pass" 0
    mk "$T/w" 0.2.2-dev 0.2.2.dev0 0.2.2-dev v0.2.1 main;      expect "dev version, a link at a tag: refused" 1
    mk "$T/w" 0.2.2 0.2.2 0.2.2 main v0.2.2;                   expect "release version, a link at main: refused" 1
    mk "$T/w" 0.2.2 0.2.2 0.2.2 v0.2.2 v0.2.1;                 expect "release version, a link at another tag: refused" 1
    mk "$T/w" 0.2.2 0.2.2 0.2.2 v0.2.2 v0.2.2;                 expect "release version, links at its tag: pass" 0
    mk "$T/w" 0.2.2 0.2.2.dev0 0.2.2 v0.2.2 v0.2.2;            expect "versions disagree (dev and release): refused" 1
    mk "$T/w" 0.2.2-dev 0.2.3.dev0 0.2.2-dev main main;        expect "dev versions disagree: refused" 1
    mk "$T/w" 0.2.2 0.2.2 0.2.2 v0.2.2 v0.2.2; printf 'no links\n' > "$T/w/mmapq-rs/README.md"
                                                               expect "README with no repository link: refused" 1
    mk "$T/w" 0.2.2 0.2.2 0.2.2 v0.2.2 v0.2.2; rm "$T/w/mmapq-py/README.md"
                                                               expect "missing README: refused" 1
    mk "$T/w" 0.2.2 0.2.2 0.2.2 v0.2.2 v0.2.2; rm "$T/w/mmapq-py/src/mmapq/_version.py"
                                                               expect "missing version file: refused" 1
    # the rewrite script and the gate agree: pin a dev tree to main, then a
    # release tree to its tag, and both pass
    mk "$T/w" 0.2.2-dev 0.2.2.dev0 0.2.2-dev v0.2.1 v0.2.1
    bash "$(dirname "$0")/pin_readme_links.sh" --root "$T/w" main >/dev/null; expect "pin_readme_links.sh main on a dev tree: pass" 0
    mk "$T/w" 0.2.2 0.2.2 0.2.2 main main
    bash "$(dirname "$0")/pin_readme_links.sh" --root "$T/w" v0.2.2 >/dev/null; expect "pin_readme_links.sh v0.2.2 on a release tree: pass" 0
    local target wrong suffix file="$T/w/mmapq-rs/README.md"
    for target in main v0.2.2; do
        if [ "$target" = main ]; then
            mk "$T/w" 0.2.2-dev 0.2.2.dev0 0.2.2-dev main main
            wrong=v0.2.2
        else
            mk "$T/w" 0.2.2 0.2.2 0.2.2 v0.2.2 v0.2.2
            wrong=main
        fi
        for suffix in '' '#section' '?plain=1'; do
            echo "[root](https://github.com/algoteq-labs/mmapq/tree/$wrong$suffix)" >> "$file"
            expect "refuse $wrong$suffix for $target" 1
            bash "$(dirname "$0")/pin_readme_links.sh" --root "$T/w" "$target" >/dev/null || return 1
            grep -Fxq "[root](https://github.com/algoteq-labs/mmapq/tree/$target$suffix)" "$file" || return 1
            expect "accept $target$suffix" 0
        done
    done
    if [ "$fails" -eq 0 ]; then
        echo "PASS: README link-pin self-test ($cases cases)"
        return 0
    fi
    echo "FAIL: README link-pin self-test: $fails of $cases cases wrong" >&2
    return 1
}

if [ "${1:-}" = "--self-test" ]; then
    self_test
    exit $?
fi

# Published files that must not carry an internal hostname.
PUBLISHED=(
    "$ROOT/mmapq-rs/.gitmodules"
    "$ROOT/mmapq-rs/Cargo.toml"
    "$ROOT/mmapq-py/.gitmodules"
    "$ROOT/mmapq-py/pyproject.toml"
    "$ROOT/mmapq-py/setup.py"
)

bad=0

# ── Arm 1: every submodule URL must be relative ────────────────────────────
# The .gitmodules files are explicit inputs (fail-closed if missing).
for gm in "$ROOT/mmapq-rs/.gitmodules" "$ROOT/mmapq-py/.gitmodules"; do
    if [ ! -f "$gm" ]; then
        echo "ERROR: missing .gitmodules at $gm (cannot verify submodule URLs)" >&2
        bad=1
        continue
    fi
    # Git normalizes key case and parses quoting. Compare the complete
    # set so missing, duplicate and additional URLs cannot pass silently.
    if ! urls=$(git config --no-includes -f "$gm" --get-regexp '^submodule\..*\.url$') ||
       [ "$urls" != 'submodule.c.url ../mmapq.git' ]; then
        echo "ERROR: expected exactly one relative c URL (../mmapq.git) in $gm" >&2
        bad=1
    fi
done

# ── Arm 2: no internal hostname in published files ─────────────────────────
# Each input must exist (fail-closed); grep over an absent file would find
# nothing and report clean, which is the fail-open shape this arm rejects.
#
# Internal host tokens that must never appear in published files. Assembled
# from adjacent string literals so the internal hostname is not present as a
# contiguous literal in this repo (see NOTE above).
INTERNAL_HOST_PATTERNS='echi''dna|algoteq''.com'

for f in "${PUBLISHED[@]}"; do
    if [ ! -f "$f" ]; then
        echo "ERROR: missing published file $f (cannot verify it has no internal hostname)" >&2
        bad=1
        continue
    fi
    hit=$(grep -nE "$INTERNAL_HOST_PATTERNS" "$f" || true)
    if [ -n "$hit" ]; then
        echo "ERROR: internal hostname in published file $f:" >&2
        echo "$hit" >&2
        bad=1
    fi
done

# ── Arm 3: README links pinned to the packages' version ────────────────────
if ! check_readme_pins "$ROOT"; then
    bad=1
fi

if [ "$bad" -eq 0 ]; then
    echo "PASS: all submodule URLs are relative; no internal hostname in published files; README links match the package version"
    exit 0
fi
exit 1
