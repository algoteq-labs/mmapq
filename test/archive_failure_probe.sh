#!/usr/bin/env bash
set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
for variant in SINGLE BATCH; do
  for flags in "-O0 -g" "$(make -s print-cflags-release)"; do
    gcc -std=gnu11 $flags -Wno-missing-prototypes -D_GNU_SOURCE -DMMAPQ_TEST_HOOKS -D"$variant" -Iinclude -Isrc \
        src/*.c test/archive_failure_probe.c test/unity.c -pthread -lm \
        -Wl,--wrap=mmapqi_queue_meta_open_ro,--wrap=mmapqi_appender_meta_open_rw \
        -Wl,--wrap=flock,--wrap=readdir,--wrap=unlink,--wrap=mmapqi_header_search_last_index_checked -o "$work/probe"
    (cd "$work" && timeout 90 ./probe)
  done
done
