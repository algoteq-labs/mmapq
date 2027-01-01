# ASSERT_AUDIT.md — MMAP_ASSERT Inventory

**74 asserts across 21 files** (17 src/*.c, 4 src/internal/*.h). Generated from source.
(CAND-59: three new asserts — two in file_mapper_rolled.c's explicit
frontier-create entry point and one in region_ring_accessor.c's floor-check
setter; several sites shifted below the CAND-59 source insertions.)
(CAND-49: the overlap assert in mmapqi_uncommitted_iterator_advance became a
runtime MMAPQ_ECORRUPT return (spec §3.2); the ranges_insert assert moved to
committed_ranges.c with the extracted helpers.)
(CAND-17: mmapqi_header_read_sequential became `static inline` in
internal/header_reader.h so the call disappears into both pollers; its
WRAP_UNWRAPPED fatal assert moved with it — header_reader.c 2→1,
header_reader.h 0→1, total unchanged.)
Last verified: 2026-12-30 (an executable can be unregistered until the runtime's
shutdown drain is over — the site of runtime.c shifted; re-pinned, count and
dispositions unchanged.
Previously: 2026-12-30 (the drain closes an executable registered while it
runs — the same site shifted.
Previously: 2026-12-27 (the runtime thread creates the next header file,
and one call wraps and says where the caller is — sites of three files
shifted; re-pinned, count and dispositions unchanged.
Previously: 2026-12-26 (regions_to_map_ahead: the setting reaches the
participants, the mapper serves the nearest region first, an old failure is
tried again, a writer that steps back prepares nothing — sites of six files
shifted; re-pinned, count and dispositions
unchanged.
Previously: 2026-12-25 (last-index search in the mapped header regions —
the peek functions shifted sites in four files; re-pinned, count and
dispositions unchanged. Previously: 2026-12-24 (full disk without fallocate — the check in rw_map
shifted the sites of file_mapper_single_rw.c; re-pinned, dispositions
unchanged. Previously: 2026-12-22 (0.3.0 mapper re-touch — the map-time populate
and re-touch code shifted sites in five files; re-pinned, count and
dispositions unchanged. Previously: 2026-11-07 (APPEND-HOTPATH-01 — the corrupt-flag fold and
cold-frontier-loop split in indexed_appender.c shifted the one site below
them; re-pinned, dispositions unchanged. Previously: 2026-10-30 (CAND-59 —
the existing-only header mapper and
explicit frontier create added three asserts (file_mapper_rolled.c ×2,
region_ring_accessor.c ×1) and shifted the sites below them; re-pinned,
dispositions unchanged. Previously: 2026-10-15 (CAND-32 — the header_encode
56-bit field check (:113) is now guarded by MMAPQ_ECORRUPT runtime checks
at both append commit paths and the appender_meta open-time start_offset
validation, and is reclassified I; the pending-V table has no pending rows.
Previously: D6/CAND-18 — the gate was extended to `src/internal/*.h`, adding
8 header sites, and the scope and counting rules below were recorded; D6 v2
had reclassified :113 as V pending CAND-32 and corrected the queue_meta.h
rationale — the setter is called by both archivers).

## Legend

| Symbol | Meaning |
|---|---|
| **I** | Internal invariant — stays as assert |
| **V** | Validation — should be runtime check |

## Scope and counting rules

- Scanned scope: `src/*.c` and `src/internal/*.h`. The gate fails closed
  if either scope is absent.
- A site is a line whose first non-whitespace token is `MMAP_ASSERT(`.
  Comment mentions — including block-comment continuation lines — are not
  sites, and neither are `mmap_assert.h`'s own `#ifndef`/`#define` lines.
- Wrapper macros: a macro whose body is an MMAP_ASSERT is inventoried at
  its definition site only; invocation sites are not counted (an
  invocation does not contain the `MMAP_ASSERT` token).
  `ASSERT_HEADER_ALIGNED` in header_codec.h is the current instance; its
  invocation in indexed_appender.c is not a separate site.

## Summary

| Disposition | Count |
|---|---|
| I (stays, re-verified) | 74 |
| V (pending conversion) | 0 |
| (converted from V in Phase 16e) | 2 |
| **Total** | **74** |

## Per-file inventory

### appender_id_pool.c — 1 (1 I)

| Line | Disposition | Verified |
|---|---|---|
| 143 pool NULL (release) | I | Internal: pool param from private struct, not caller |

### batch_payload_iterator.c — 1 (0 V)

| Line | Disposition | Verified |
|---|---|---|
| 83 padding mismatch (capacity == padded) | (converted, Phase 16e) | Now a runtime check: sets exhausted=1 and returns 0 instead of asserting. Note: the int-returning function has no `last_error` channel, so a corrupt padding record is indistinguishable from clean end-of-stream to a caller — intentional; adding an error field would be a struct/ABI change out of scope. |

### file_mapper_rolled.c — 12 (all I)

Lines 95, 167-168, 172, 202-204, 212, 218, 248, 285, 287.
(ALLOC-FAIL-01: the last nine moved by the NULL cache-entry check in
`rolled_map`, sites unchanged. E12: every site moved down one by the `internal/test_reach.h` include, sites unchanged.
CAND-41: moved by the `platform_internal.h` include and the shorter
success test in `rolled_map`, sites unchanged.)
Internal: null checks on self/entry, invariant checks on
oldest_idx/ref_count/length coherence. No caller-controlled values.

The two CAND-59 additions are both in `mmapqi_file_mapper_rolled_create_file`
(the explicit frontier-create entry point):
- **:285 `self != NULL`** — the dispatch null check every `FileMapper` entry
  point carries; `self` is the accessor's retained header-mapper handle,
  never caller input.
- **:287 `impl->mode == MAP_MODE_READ_WRITE`** — explicit frontier creation
  is a write-path operation, wired only to the header's read-write mapper.
  An RO or walk mapper reaching it is an internal wiring error (creating a
  file through a read-only mapper would break the read-only contract), not
  caller input.

### file_mapper_single_ro.c — 6 (all I)

Lines 96-97, 136-138, 151. Internal dispatch null checks. (READ-PERM-EOS-01:
shifted by the errno-classifying ro_fail and the out-parameter ro_init, sites
unchanged.)

### file_mapper_single_rw.c — 7 (all I)

Lines 87, 292-293, 390-392, 404. Internal dispatch null checks. (CAND-59:
shifted by the no_create field and the rw_init/rw_map rework; CAND-41:
shifted by the errno-classifying rw_fail, the block reservation
rw_reserve and its test hook, sites unchanged; WPE-ASYNC-ARM-RACE-01:
shifted by that hook's kind-and-position form, sites unchanged; 0.2.2
grow-only extension: shifted by the extension's test hook and its lock,
sites unchanged; 0.3.0 map-time populate: shifted by the populate helper
and the one-pass branch in rw_map, sites unchanged; 0.3.0 full disk
without fallocate: shifted by check_blocks, its hook and the error return,
and again by the refusal of a region that could not be checked, sites
unchanged.)

### fixed_size_region.c — 3 (all I)

Lines 30-31, 54. Internal dispatch null checks. (READONLY-OPEN-01: lines
moved by two added includes, sites unchanged.)

### header_reader.c — 1 (all I)

Lines 85. Internal dispatch fatal check (WRAP_UNWRAPPED in mmapqi_header_read). (POLL-ARCH-01: line moved by the test-hook block above it, site unchanged. READ-PERM-EOS-01: moved by WRAP_IO_ERROR joining the "treat as unwritten" set, site unchanged — WRAP_IO_ERROR no longer reaches it. Moved by an added include, site unchanged. 0.3.0: moved by a comment above it, site unchanged.)

### header_reader.h — 1 (all I)

| Line | Disposition | Verified |
|---|---|---|
| 161 | I | WRAP_UNWRAPPED fatal in the static-inline mmapqi_header_read_sequential — internal accessor-state invariant (region corruption), unreachable from caller input. Release builds report MMAPQ_ECORRUPT via the err out-param instead of the pre-CAND-17 silent HEADER_NULL. (POLL-ARCH-01: line moved by the MMAPQI_HEADER_FILE_MISSING block and doc updates above it, site unchanged. READ-PERM-EOS-01: moved by the WRAP_IO_ERROR → MMAPQ_EIO branch above it, which a read-only accessor now produces and which before this card would have reached the assert, site unchanged.) |

### header_codec.h — 5 (all I)

| Line | Disposition | Verified |
|---|---|---|
| 138 | I | ASSERT_HEADER_ALIGNED macro definition — counted per the wrapper-macro rule; its invocation is not a separate site. Platform/mapping alignment invariant. |
| 149 | I | header_encode NULL_HEADER check — a non-positive on-disk start_offset is refused at appender_meta open (CAND-32 C1) before header_encode is reached. |
| 151 | I | header_encode 56-bit field check — guarded by MMAPQ_ECORRUPT runtime checks at both append commit paths (indexed_appender.c commit_header, indexed_batch_appender.c commit_batch) and the appender_meta open-time start_offset validation (CAND-32). |
| 229 | I | header_position: non-negativity of internally computed index. |
| 252 | I | header_index: non-negativity of internally computed position. |

### indexed_appender.c — 1 (V→I, Phase 6a)

| Line | Disposition | Verified |
|---|---|---|
| 219 length + 4 > region_size | I | Phase 6a converted. Guarded by the EMSGSIZE checks at the public entry points. (CAND-49: line moved, site unchanged; CAND-54: moved again by the archivable-field struct addition, site unchanged; CAND-50: moved by the torn-tail leading fence, then back by the item-5 payload_iter field removal, site unchanged; CAND-58: moved by the walk-accessor struct fields, site unchanged; APPEND-HOTPATH-01: moved by the cold-frontier-loop split, site unchanged; moved again by the framing-only crash-contract comment on the leading fence, site unchanged; 0.3.0 re-touch: moved by the two includes and the atomic positions, site unchanged; moved by the queue_files.h include, site unchanged.) |

### indexed_poller.c — 1 (1 I)

| Line | Disposition | Verified |
|---|---|---|
| 265 unknown handler directive | I | Internal: MMAP_ASSERT(0) guards unreachable default in switch. (INIT-LATCH-EIO-01: moved by the meta-init latch line, site unchanged. ALLOC-FAIL-01: moved by the meta-init latch line, site unchanged. CAND-17: line moved, site unchanged. DOC-01: moved by the X6 comment rewrite above it, site unchanged. POLL-ARCH-01: moved by the failure-path re-check blocks above it, site unchanged. PERMANENT-NOT-TRANSIENT: moved by the payload-miss classification above it, site unchanged. 0.3.0: moved by the rule for a position taken before the queue exists, site unchanged.) |

### indexed_reader.c — 1 (0 V)

| Line | Disposition | Verified |
|---|---|---|
| 163 length > 0 (on-disk) | (converted, Phase 16e) | Now a runtime check: sets MMAPQ_ENTRY_ERROR with last_error=MMAPQ_ECORRUPT. |

### payload_iterator.c — 4 (all I)

Lines 97, 110, 149-150. Internal dispatch null checks. (CAND-58: moved one line by the map-miss comment in advance, sites unchanged. A5/CAND-22: init
and rewind gained `int` return channels; their NULL/not-initialised checks
became MMAPQ_EINVAL returns. D8: advance gained the three-way error
propagation — comment lines only above the catalogued sites.)

### queue_meta.h — 1 (all I)

Lines 156. (DOC-01: line moved by the schema-2 contract comment above the
constants and again by the comment corrections, site unchanged.)
Archivable contract on the start_index setter; called by both archivers
(`queue_meta_set_start_index` in `indexed_archiver.c` and
`indexed_batch_archiver.c`, two sites each), guarded by the
`queue_meta_archivable` EINVAL check in `archive_up_to_index_locked`.
(The in-code comment claiming the setter was unused was corrected under
CAND-32.)

### queue_region_accessor.h — 2 (all I)

Lines 212-213. (CAND-58: moved by the payload_checked field + the walk-accessor factory comment; CAND-59: moved by the header_mapper field + the frontier-create declaration, sites unchanged.)
Internal dispatch NULL checks.

### region_async.c — 8 (all I)

Lines 240, 348-349, 379, 424, 448, 472, 535. Internal dispatch null checks. (CAND-59: shifted by the map-process test hook; CAND-41: shifted by the error_position field and the IO-error branch, sites unchanged; 0.3.0 re-touch: shifted by the include, the mapped_ns field, retouch_pages and mmapqi_region_async_retouch, sites unchanged; shifted by async_peek, sites unchanged.)

### region_ring.c — 2 (all I)

Lines 21, 284. Internal dispatch null checks. (CAND-24: shifted — the
stdio include and AsyncRingImpl's timeout_ns field. ASAN-01: shifted —
the close-wait floor constant above async_ring_close. 0.3.0 re-touch:
shifted by the re-touch state and async_retouch, sites unchanged.)

### region_ring_accessor.c — 6 (all I)

Lines 94-95, 168, 207-208, 231. Internal dispatch null checks. (CAND-59:
the floor-check setter's `acc` NULL check is new at :158 — `acc` is the
accessor passed by the appender at create, not caller input; the wrap and
close sites shifted below it. 0.3.0 re-touch: shifted by the two
forwarding functions, sites unchanged. Then by
mmapqi_region_ring_accessor_peek, sites unchanged.)

### region_sync.c — 7 (all I)

Lines 44, 79, 186-187, 193-194, 200. Internal dispatch null checks.
(CAND-41: shifted by the IO-error branch in the wrap loop, sites unchanged.
Then by sync_peek, sites unchanged.)

### runtime.c — 1 (all I)

Lines 615. Internal threading-contract check. (CAND-26: the
unregister_and_wait helper-registration assert became a retry loop —
allocation failure is transient and the function's contract leaves no
room for giving up.)

### uncommitted_payload_iterator.c — 3 (all I)

Lines 530, 695, 711. Internal dispatch null checks. (ALLOC-FAIL-01: moved by
the range-append return checks, sites unchanged. READ-PERM-EOS-01: the
last two moved by the WRAP_IO_ERROR → MMAPQ_EIO line, sites unchanged. CAND-58: moved by the classification/restart logic, sites unchanged. CAND-51e: the
gap-end padding-skip check shifted the last two from 434/450. A5/CAND-22:
init and rewind NULL checks became MMAPQ_EINVAL returns. D8: scan floor,
checked header read, and three-way advance propagation shifted the
catalogued sites. CAND-49: the gap-overlap MMAP_ASSERT(0) became a runtime
MMAPQ_ECORRUPT return (spec §3.2 — the exact-gap-end contract); the
ranges_insert start < end assert moved to committed_ranges.c. Comment-only
edits above the sites shifted the numbers; sites unchanged.)

### uncommitted_batch_iterator.c — 1 (1 I)

| Line | Disposition | Verified |
|---|---|---|
| 347 next: it NULL check | I | Internal dispatch null check. (ALLOC-FAIL-01: moved by the range-append return check, site unchanged. CAND-49 §3.6 unit. CAND-50: line moved by the zero-line wording fix, site unchanged; CAND-58: moved by the classification/restart logic, site unchanged.) |

### committed_ranges.c — 1 (1 I)

| Line | Disposition | Verified |
|---|---|---|
| 34 start < end | I | Internal: raw-span append precondition; callers build spans from walked messages. (Moved from uncommitted_payload_iterator.c by CAND-49 §3.1. ALLOC-FAIL-01: moved by the `mmap_platform.h` include and the realloc two-step, site unchanged.) |

## Pending V-class conversions

| File | Line | Assert | Action |
|---|---|---|---|
| `batch_payload_iterator.c` | 83 | capacity == padded | (converted Phase 16e — runtime check) |
| `header_codec.h` | 113 | payload_position exceeds 56-bit field | (resolved CAND-32 — guarded invariant: ECORRUPT runtime checks at both append commit paths + appender_meta open-time start_offset validation) |
| `indexed_reader.c` | 163 | length > 0 | (converted Phase 16e — runtime check) |

## Files with zero asserts (all V-class already converted)

`indexed_batch_queue.c`, `indexed_batch_appender.c`,
`indexed_batch_poller.c`, `indexed_batch_reader.c`,
`indexed_batch_archiver.c`, `indexed_archiver.c`,
`indexed_queue.c`, `queue_meta.c`, `appender_meta.c`,
`payload_walk.c`, `queue_region_accessor.c`, `file_initialiser.c`,
`queue_latency_probe.c`, `batch_queue_latency_probe.c`,
`queue_transfer.c`, `batch_queue_transfer.c`, `queue_files.c`

The `src/internal` headers not listed above have only comment mentions of
MMAP_ASSERT, which the site rule excludes.
