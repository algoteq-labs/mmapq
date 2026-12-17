#!/usr/bin/env bash
set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
for variant in SINGLE BATCH; do
    gcc -std=gnu11 -O0 -D_GNU_SOURCE -DMMAPQ_TEST_HOOKS -D"$variant" -Iinclude -Isrc \
        src/*.c test/archive_failure_probe.c test/unity.c -pthread -lm \
        -Wl,--wrap=flock,--wrap=readdir,--wrap=mmapqi_header_search_last_index_checked -o "$work/probe"
    (cd "$work" && timeout 90 ./probe)
done
