# Error codes

Every fallible C API returns `0` (or a non-negative value) on success and a
negative `MMAPQ_*` code on failure. The codes are ABI: values never change
and new failure modes append new codes. Message text has a single source of
truth — `src/mmapq_strerror.c`; both bindings render the C text, so messages
cannot drift.

**Retryable** means the call may succeed if retried as-is (after a backoff
where noted). Anything not marked retryable is a programming error, a state
error, or on-disk corruption — retrying the identical call fails again.

| Code | Value | Meaning | Retryable | Rust variant (`mmapq-rs`) | Python exception (`mmapq-py`) |
|---|---|---|---|---|---|
| `MMAPQ_ETIMEDOUT` | -1 | Mapping timeout (a region was not mapped in time), or a transient OS condition (interrupted call, file-descriptor limit, lock contention) | **Yes** — transient | `MmapError::MapTimedOut` | `QueueTimeoutError` (`ArchiveOpenTimeoutError` from an archive open) |
| `MMAPQ_EINVAL` | -2 | Invalid argument (NULL, zero length, index out of range) | No — caller bug | `MmapError::InvalidArgument` | `ValueError` |
| `MMAPQ_ECLOSED` | -3 | Operation on a closed handle | No | `MmapError::QueueClosed` | `QueueClosedError` |
| `MMAPQ_ECORRUPT` | -4 | On-disk corruption detected; also a malformed export stream. Note: a version-1 stream that fails to parse may be a legacy big-endian Java export — re-export it with a fixed Java (version 2) | No — recreate the queue (restore history via export/import) | `MmapError::Corrupt` | `QueueCorruptError` |
| `MMAPQ_ESCHEMA` | -5 | Schema version or queue-type mismatch, on-disk geometry not supported by this build/host (a queue is portable only to hosts whose page size divides its region size), or an export-stream version mismatch (1 and 2 accepted) | No — the file is refused, never misread | `MmapError::SchemaMismatch` | `SchemaMismatchError` |
| `MMAPQ_EEXIST` | -6 | Destination queue already exists (transfer without append mode) | No | `MmapError::Exists` | `QueueExistsError` |
| `MMAPQ_ENOENT` | -7 | File or queue does not exist (including a missing base directory) | No | `MmapError::FileNotFound` | `QueueFileNotFoundError` (subclass of both `MmapqError` and `FileNotFoundError`) |
| `MMAPQ_EIDCONFLICT` | -8 | Requested appender ID already in use (a killed writer's lane stays taken until it is released for the dead process: `mmapq-ids --unset`, or the bindings' `release_dead_appender_id`) | No — release the ID first | `MmapError::IdConflict` | `AppenderIdConflictError` |
| `MMAPQ_ENOMEM` | -9 | Internal allocation failure | Back off; do not retry in a hot loop | `MmapError::OutOfMemory` | `MmapOutOfMemoryError` |
| `MMAPQ_EIO` | -10 | I/O error on a queue file or directory: a write failed, or it cannot be created or opened (permission denied, a path component that is not a directory, a read-only or full filesystem, a filesystem without shared `mmap`) | After fixing the cause | `MmapError::Eio` | `QueueIOError` (`ArchiveOpenIOError` from an archive open) |
| `MMAPQ_ENOTREADY` | -11 | Meta file exists but is not yet fully initialised (a concurrent creator is still writing it) | **Yes** — transient | `MmapError::NotReady` | `QueueNotReadyError` (`ArchiveOpenNotReadyError` from an archive open; both subclasses of `MmapqError`) |
| `MMAPQ_ECALLBACK` | -12 | The appender-ID mapper callback aborted a transfer; cleanup completed | No — the transfer stopped cleanly | `MmapError::CallbackAborted` | `MmapqError` |
| `MMAPQ_EMSGSIZE` | -13 | The message is longer than a region allows: `region_size - 4` bytes | No — split it, or create the queue with larger regions | `MmapError::MessageTooLong` | `MessageTooLongError` (a `ValueError`) |
| `MMAPQ_ENOTARCHIVABLE` | -14 | The queue was created without archiving | No | `MmapError::NotArchivable` | `NotArchivableError` (a `ValueError`) |
| `MMAPQ_EOVERTAKEN` | -15 | An uncommitted message was committed too late: archiving has passed it | No — final for that message; append it again from your own copy | `MmapError::Overtaken` | `OvertakenError` (a `ValueError`) |

## What to do after an error

The code says why a call stopped. What may be repeated depends on the call:

| Call | After an error |
|---|---|
| Poll, read | Nothing was skipped. Repeat the call, after a timeout at once, otherwise after fixing the cause. |
| Append (`append`, batch `append_and_commit`) | Nothing was committed. Repeat the call as above. The failed attempt can leave an uncommitted copy of the message, which the uncommitted iterator returns later, also after a restart. Do not commit that copy as well. |
| Move of a poller | The cursor is where it was. **Do not poll as if it had moved**: old messages can be delivered again. Repeat the move first. |
| `start_index`, `last_index` (-1), `exists`, `has_entry` (0) | There is no answer. Do not take it for an empty or a new queue. Repeat the call. |
| Publishing a batch (`mmapq_mutable_batch_complete`) | The batch handle is either still open, or the batch is staged: written, but not visible. Publish a staged batch with `commit_batch` and its offset, which the uncommitted-batches iterator finds. Writing the batch again as well would publish it twice. |
| Committing a message or a batch | Repeat it. After `MMAPQ_EOVERTAKEN` the library no longer knows the offset, and a second commit returns `MMAPQ_EINVAL`. |
| Import or copy | **Do not simply repeat it.** The messages before the error are committed in the destination, and an append-mode repeat duplicates them. If this call created the destination, delete that queue and start over. Otherwise continue after the last message that arrived. |
| Export | Throw away the output and export again. |
| Archiving (`archive_up_to_index`) | **The start index may have moved already, so keep the snapshot.** Read `start_index` again. If it moved, repeating the call returns 0 and does nothing; the next archive further on makes the files reclaimable. If it did not, repeat the call. |

Notes:

- Poll paths do not return these codes directly: a poll returns
  `MMAPQ_POLL_ERROR` and the code is available via
  `mmapq_indexed_poller_last_error()`. A header-read mapping timeout is
  always `POLL_ERROR` + `MMAPQ_ETIMEDOUT`, never end-of-stream.
- A move of a poller, and `start_index`, `exists` and `last_index`, return
  0 or -1 on an error and keep the code in `last_error`; in Rust and Python
  they return or raise it. An archiver has no `last_error`:
  `archivable_checked()` returns the code. A queue that does not exist yet, or
  that is being created, is empty for these calls, not an error.
- An unknown negative code maps to `MmapError::UnexpectedCode` (Rust) or
  the base `MmapqError` (Python) — forward-compatible with codes added
  after the binding was built.
- The three-way iterators return `1` message / `0` exhausted / negative
  `MMAPQ_*` code. A negative is truthy in C — compare explicitly, never
  `while (mmapq_uncommitted_iterator_next(...))`.
- **A permanent failure is never `MMAPQ_ETIMEDOUT`.** Opening, creating
  or mapping a queue file or directory reports by cause: it does not exist
  → `MMAPQ_ENOENT`; out of memory → `MMAPQ_ENOMEM`; a transient OS
  condition → `MMAPQ_ETIMEDOUT`; anything else (permission denied, a path
  component that is not a directory, a read-only or full filesystem) →
  `MMAPQ_EIO`. See the access each participant needs in
  [chapter 9 of the guide](../guide/09-trade-offs-and-limits.md).
- The same holds for an appender crossing into a new header or payload
  file: if the file cannot be created, opened, extended or mapped — the
  queue directory lost write permission, the filesystem is read-only or
  full — the append, commit or batch call returns `MMAPQ_EIO` at once.
  A mapping timeout, or a transient condition (a descriptor limit, an
  interrupted call), is still retried until the appender's timeout and
  returned as `MMAPQ_ETIMEDOUT`. The appender is unchanged by the failure:
  once the cause is fixed, the same call succeeds at the same index.
  A full filesystem is detected because the appender reserves a region's
  disk blocks (`fallocate`) before it writes to them. On a filesystem
  without `fallocate`, it has the kernel prepare every page of the region
  instead, which needs Linux 5.14 and a filesystem that allocates a block
  when its page is first written to, as ext2 does under the ext4 driver. A
  filesystem that allocates only when it writes the page out cannot report
  a full disk this way: the calls succeed and the messages can be lost
  without an error. A FUSE filesystem without `fallocate` did this in a
  test. Without `fallocate` on an older kernel, or on a copy-on-write
  filesystem that allocates again on overwrite, running out of space can
  still end the process with `SIGBUS` on a write to the mapping.
- On the read side, a header or payload file that exists but cannot be
  opened or mapped (permission denied, a symlink loop, a path component
  that is not a directory) is `MMAPQ_EIO` at once: `POLL_ERROR` for a
  poller, `ENTRY_ERROR` / `BATCH_ENTRY_ERROR` for a reader, and
  `last_index` returns −1 with `last_error` `MMAPQ_EIO` when it cannot read
  a header file. A transient condition (a descriptor limit) is retried
  until the timeout and returned as `MMAPQ_ETIMEDOUT`. Only a file that
  does not exist (not written yet, or archived) or is still empty — a
  writer creates a file before it extends it — reads as end-of-stream.
  Once the file is readable again, the same poller or reader carries on.
  Before 0.2.1 an unreadable header file read as end-of-stream (silently
  stopping a poller as if caught up) and an unreadable payload file as
  `POLL_CORRUPT` / `MMAPQ_ECORRUPT`.
- A base directory that does not exist is `MMAPQ_ENOENT`: the library
  creates only the queue's own directory inside the base directory —
  create the base directory first. A reader or poller treats a queue that
  does not exist yet as end-of-stream (it may be created later).
- A payload file that a committed message points to and that is missing or
  too short — deleted by hand or damaged, outside the persistence contract
  — is `MMAPQ_ECORRUPT` on both lanes (single: `ENTRY_ERROR` /
  `POLL_CORRUPT`; batch: `BATCH_ENTRY_ERROR` / `POLL_CORRUPT`); it never
  recovers on retry: recreate the queue. A payload file that exists but
  cannot be read is `MMAPQ_EIO` (above), not corruption. A file reclaimed by archiving is
  reported as archived, not as corruption.

This table is pinned by `scripts/check_error_codes.sh`: every `MMAPQ_*`
code defined in `include/mmap_platform.h` must appear here (and in the C
strerror table, the Rust `map_rc`, and the Python `_RC_ERRORS`).
