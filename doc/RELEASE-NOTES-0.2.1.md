# mmapq 0.2.1 release notes

0.2.1 is a compatible release, written here against 0.2.0. The queue
format is unchanged (`schema_version` 2): 0.2.0 and 0.2.1 open each
other's queues, and no migration is needed. No public function was
removed or changed its signature, and no struct layout in `include/`
changed. The Rust and Python bindings ship short per-repository notes
(`RELEASE-NOTES-0.2.1.md` in mmapq-rs and mmapq-py) with their
binding-specific entries.

Most of this release corrects error codes that 0.2.0 misreported. Code
that compares return values against specific `MMAPQ_*` codes should read
"Error codes" below; code that only checks for a negative result is not
affected.

## Error codes

- **Permanent file errors are no longer `MMAPQ_ETIMEDOUT`.** Opening,
  creating or mapping a queue file or directory turned every failure into
  `MMAPQ_ETIMEDOUT` ("transient, retry"), so a retry loop spun forever on
  a permission error, a missing base directory or a path through a
  regular file. The errno is now mapped: `ENOENT` is `MMAPQ_ENOENT` (a
  missing base directory included), `ENOMEM` is `MMAPQ_ENOMEM`, an
  interrupted call or a descriptor or lock limit stays `MMAPQ_ETIMEDOUT`,
  and anything else is `MMAPQ_EIO`.
- **Write path.** An appender that cannot create, open, extend or map
  the next header or payload file (lost write permission, a read-only or
  full filesystem) gets `MMAPQ_EIO` at once from the append, commit or
  batch call, instead of `MMAPQ_ETIMEDOUT` after the mapping timeout. The
  appender is unchanged by the failure, so the same call succeeds once
  the cause is fixed.
- **Read path.** A poller or reader that reaches a header or payload
  file it cannot read gets `MMAPQ_EIO` at once (`POLL_ERROR`,
  `ENTRY_ERROR` / `BATCH_ENTRY_ERROR`; `last_index` returns -1 when it
  cannot read a header file). In 0.2.0 an unreadable header file read as
  end of stream — a poller stopped mid-stream as if caught up — and an
  unreadable payload file as `MMAPQ_ECORRUPT`. Only a file that does not
  exist and a zero-length file (created, not yet extended by the writer)
  are "not written yet". A transient errno is retried until the timeout
  (`MMAPQ_ETIMEDOUT`). The same poller or reader carries on once the
  file is readable again.
- **A payload file missing under a committed header** on the
  single-message lane (and not reclaimed by archiving) is now
  `POLL_CORRUPT` / `ENTRY_ERROR` with `MMAPQ_ECORRUPT`, as on the batch
  lane; it was `MMAPQ_ETIMEDOUT`. A mapping timeout stays
  `MMAPQ_ETIMEDOUT`.
- **Appender join.** When the join's walk meets a payload file it cannot
  read, the error is `MMAPQ_EIO`, as at every other read site, not
  `MMAPQ_ECORRUPT`. An allocation failure while the appender is created
  is `MMAPQ_ENOMEM` (`MMAPQ_EIO` inside a file mapping), not
  `MMAPQ_ETIMEDOUT`.
- **Archivers.** `mmapq_indexed_archiver_archive_up_to_index` and the
  batch archiver's returned `MMAPQ_EINVAL` when they could not open the
  queue; they now return the open's code, as the `archivable_checked`
  calls do: `MMAPQ_ENOENT` before the queue exists (no queue directory or
  no meta file), `MMAPQ_ENOTREADY`, `MMAPQ_ETIMEDOUT` or `MMAPQ_ENOMEM`
  (retry on the same archiver), or a terminal code. `MMAPQ_EINVAL` stays
  for an index out of range and for a queue that is not archivable. A
  header file the archiver cannot read is the read's code (`MMAPQ_EIO`,
  `MMAPQ_ETIMEDOUT`), not `MMAPQ_EINVAL`; an appender meta it cannot open
  is the open's code, not `MMAPQ_ECORRUPT` (a missing one is still
  `MMAPQ_ECORRUPT`).

`doc/reference/error-codes.md` states the rule: permanent failures are
never `MMAPQ_ETIMEDOUT`.

## Fixed

- **Reopening a queue with a larger `start_index` appended past the
  end.** `start_index` is used only when a queue is created; an existing
  queue keeps its stored value. The appender's join nevertheless searched
  from the argument, so a reopen with a `start_index` above the last entry
  committed past empty header slots: pollers stopped at the first empty
  slot, `last_index` did not count the entry, and a later reopen with a
  lower `start_index` filled the gap and the entry was delivered out of
  order. The join now uses the stored value, in both appenders.
- **A full filesystem killed the process.** Files were extended sparsely
  and the first write to an unallocated page raised `SIGBUS`. The
  read-write mapper now reserves a region's blocks with `fallocate`
  before it writes the mapping, so running out of space is `MMAPQ_EIO`
  and the same call succeeds once space is freed. It uses no more disk
  than before. A filesystem without `fallocate` keeps the old behaviour.
- **A failed `flock` or `fstat` while creating a queue file** (the queue
  meta, an appender meta or the appender ID pool) skipped the file's
  initialiser and mapped it anyway; a new, zero-length file then crashed
  the first access with `SIGBUS`. An interrupted `flock` is retried; any
  other failure is returned: `MMAPQ_ETIMEDOUT` for `ENOLCK`, otherwise
  `MMAPQ_EIO`. On a filesystem where `flock` always fails, opening an
  already-initialised queue as a writer now fails too (readers already
  did in 0.2.0).
- **Allocation failures crashed pollers, readers and archivers.** When an
  allocation failed while one of them set up the payload mapping for a
  new appender id, the caller dereferenced NULL. The poll or read now
  returns `ERROR` with `MMAPQ_EIO` (`MMAPQ_ETIMEDOUT` when the read
  runtime has been closed) and a later call tries again; the same holds
  for the mapper of the next payload file and for the batch poller and
  archivers. `MMAPQ_ENOMEM` while one of them opens the queue meta no
  longer disables the object; the next call retries.
- **Appender create kept its ID after an early allocation failure**, so
  the next create with that ID returned `MMAPQ_EIDCONFLICT`. The ID is
  released.
- The uncommitted-message iterators no longer write through a failed
  `realloc`; they return `MMAPQ_ENOMEM`. The single-file mappers no
  longer leak the file path when an allocation fails.
- **The batch poller's cursor calls crashed on a NULL poller**
  (`move_to_index`, `move_to_end`, `move_to_last_existing_batch`,
  `move_to_start`, `exists`, `start_index`, `current_batch_index`); they
  now return 0, as the single-message poller's do.

## Documentation

- **The crash contract is framing only.** After a crash every record
  keeps its full declared length and every batch a complete count, so a
  lane is never misframed or wedged. The body of an uncommitted record is
  not promised: a partly written body cannot be told from a complete one.
  0.2.0's rule "only the highest-offset uncommitted record can be torn;
  earlier records are byte-intact" is withdrawn. Validate uncommitted
  records (a sequence number or checksum in the payload) before
  committing them.
- **A rejoin never commits.** What a crashed writer appended but never
  committed stays invisible, reappears in every uncommitted walk, and the
  application decides what to commit; the open batch a rejoin completes
  is staged, not committed. The README, guides 4 and 5 and the
  event-sourcing guide said or implied otherwise. Guide 4 adds a labelled
  example of one way a strictly ordered writer restarts.
- **Cursor moves.** A mapping timeout inside a move does not abort (the
  0.2.0 headers said it did): the move treats the slot as unwritten, so
  `move_to_index` returns 0. Any call on a closed poller is a
  use-after-free; the headers say so.
- **Filesystem requirement.** The queue needs shared memory-mapped files
  with normal writeback; on an unsupported filesystem the symptom is
  `MMAPQ_EIO` on the first commit (guide 9, `guarantees.md`).
- `guarantees.md` describes a window in which a stalled writer can
  re-create an empty header file below `start_index` after it was
  archived and reclaimed; the writer then commits at or above the floor,
  and the next `archivable_files()` / `reclaim_files()` removes the file.
- The payload alignment design (`doc/design/payload_alignment_design.md`)
  is rewritten to match the code and covers batch lanes. Guide 6 shows
  the mark-then-reclaim two-liner and moves the cursor before loading a
  snapshot.

## Platforms

- **Linux ARM64 is tested in CI.** The C suite, both sanitizers, the
  torture test and the Rust and Python suites and packages run on
  `ubuntu-24.04-arm` as well as x86-64, and the 0.2.1 release passed the
  76-run soak on both.

## Performance

Measured against 0.2.0 on the same machine in one session (2026-12-02),
with the 0.2.1 code.

**Round-trip latency** (`scripts/bench.sh`, `scripts/batch_bench.sh`;
isolated cores 5/7/9; 20 M iterations of 64 B; p50 in ns, the median of
6 runs; 0.2.0 → 0.2.1):

| | internal | external, async | external, sync |
|:--|--:|--:|--:|
| single-message | 276 → 272 | 288 → 284 | 260 → 256 |
| batch | 283 → 282 | 282 → 281 | 276 → 276 |

A second session alternating the two versions gave the same picture.

**Instruction counts** (callgrind; public API, synchronous mapping, 4 MB
region, 64 B messages, release flags; instructions per operation,
0.2.0 → 0.2.1):

- append: 121 → 121
- batch append, per message: 82.7 → 82.7
- poll, message available: 139 → 118
- poll, end of stream: 67 → 67
- batch poll and iteration: unchanged

The single-message poll and read are 21 instructions shorter: the payload
lookup's cached path no longer sets up the stack frame of its rarely
taken creation path, which now runs out of line. That is the
single-message latency gain above.

## Bindings

Binding-specific entries live in the per-repository notes:
`RELEASE-NOTES-0.2.1.md` in **mmapq-rs** (Rust) and **mmapq-py**
(Python).

## Known limitations

- The archive lock file is created with mode 0644, so run all archivers
  of a queue as one user.
- `MMAPQ_EIO` while a poller, reader or archiver initialises the queue
  meta is kept by that object: later calls return it again although the
  code's documentation says to fix the cause and retry. Create a new
  poller, reader or archiver after fixing the cause.
- `archivable_files()` (both archivers) and the archiver's `print_summary`
  check every file index from 0 on each call. On a queue created with a
  very large `start_index` (2^40, say) they run for a very long time.
- `archive_up_to_index` reads the live part of the stream until it
  meets an unwritten slot, so while a writer appends faster than the
  archiver reads, the call can keep running.
- 0.2.0's other known limitations are resolved: ARM64 is in CI,
  permanent lookup failures are no longer `MMAPQ_ETIMEDOUT`, and a
  payload file deleted under a committed message is `MMAPQ_ECORRUPT` on
  both lanes.

Details: [error codes](reference/error-codes.md) and
[trade-offs and limits](guide/09-trade-offs-and-limits.md).

## Java interop

Unchanged from 0.2.0: see the "Java interop" section of the
[0.2.0 release notes](RELEASE-NOTES-0.2.0.md).
