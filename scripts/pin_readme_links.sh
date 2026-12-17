#!/usr/bin/env bash
# pin_readme_links.sh — point the package READMEs' links into the three public
# repositories at one ref: `main` between releases, `vX.Y.Z` in a freeze
# commit. The freeze runs this with the release tag; the first dev bump after
# a release runs it with `main`. Nobody edits these links by hand:
# check_published_urls.sh refuses any README whose links do not match the
# packages' version (dev version -> main, release version -> v<version>).
#
# Rewrites every github.com/algoteq-labs/{mmapq,mmapq-rs,mmapq-py}/{blob,tree}/<ref>/
# in mmapq-rs/README.md and mmapq-py/README.md (the files the registries
# render: crates.io / docs.rs and PyPI). Other URLs are untouched.
#
# Usage (from anywhere; the workspace root holds mmapq/, mmapq-rs/, mmapq-py/):
#   bash mmapq/scripts/pin_readme_links.sh [--root DIR] main
#   bash mmapq/scripts/pin_readme_links.sh [--root DIR] v0.2.2
# Prints, per README, how many links it rewrote. Idempotent. Fails on a
# missing README, a ref that is neither `main` nor vX.Y.Z, or a README with
# no such link (a vacuous pin means the pattern no longer matches the files).
set -euo pipefail
export LC_ALL=C

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
if [ "${1:-}" = "--root" ]; then ROOT=$2; shift 2; fi
REF=${1:-}
case "$REF" in
    main) ;;
    v[0-9]*.[0-9]*.[0-9]*)
        echo "$REF" | grep -qE '^v[0-9]+\.[0-9]+\.[0-9]+$' || { echo "ERROR: ref '$REF' is not vX.Y.Z" >&2; exit 2; } ;;
    *) echo "usage: $0 [--root DIR] main|vX.Y.Z" >&2; exit 2 ;;
esac

LINK_RE='(https://github\.com/algoteq-labs/(mmapq|mmapq-rs|mmapq-py)/(blob|tree)/)[^/)#?<>[:space:]]+'
rc=0
for f in "$ROOT/mmapq-rs/README.md" "$ROOT/mmapq-py/README.md"; do
    if [ ! -f "$f" ]; then
        echo "ERROR: missing $f" >&2; rc=1; continue
    fi
    total=$(grep -oE "$LINK_RE" "$f" | wc -l)
    if [ "$total" -eq 0 ]; then
        echo "ERROR: $f has no repository link to pin" >&2; rc=1; continue
    fi
    changed=$(grep -oE "$LINK_RE" "$f" | awk -F/ -v ref="$REF" '$NF != ref {n++} END {print n+0}')
    sed -E -i "s~$LINK_RE~\\1$REF~g" "$f"
    echo "OK   ${f#$ROOT/}: $total links at $REF ($changed rewritten)"
done
exit "$rc"
