# 9. Trade-offs and limits

Stated plainly. Each of these is a design position; the site's Trade-offs
page uses the same text.

- **One machine.** mmapq is same-host inter-process messaging. The wire
  path belongs to a network messaging system.
- **Linux only, x86-64/ARM64.** Requires naturally aligned lock-free
  atomics over `MAP_SHARED` mmap — asserted at build. Tested in CI on
  x86-64 and ARM64 (the C suite with ASan and TSan, the torture run, and
  the Rust and Python suites). To check your own machine, run
  `bash scripts/test.sh`.
- **File permissions.** Appenders and archivers need read-write access to
  the queue directory and its files: they create files, and the queue
  directory is created when the first appender is created. Readers and
  pollers need read permission on the files, read and search (`r-x`) on
  the queue directory and search (`x`) on its parents; they create and
  modify nothing, so a consumer can run as a user with read-only access.
  Queue files are created 0664 and directories 0775, filtered by the
  umask: writers running as different users need a shared group and
  umask 002. Archivers and listers open the archive lock file read-only,
  so they can run as different users too: each needs only read access to
  it (a lock file an older release created 0644 works as it is). Anyone
  who can read the queue directory can therefore also take the lock and
  hold archiving up; the queue directory's own permissions are the
  boundary. A missing permission is reported as `MMAPQ_EIO`, a missing
  base directory as `MMAPQ_ENOENT` — neither is retried. That includes a
  writer that loses access while it runs: the append that needs the next
  file returns `MMAPQ_EIO` at once, and succeeds once access is restored.
  The same holds for a consumer that cannot read a header or payload file
  it reaches: the poll returns `MMAPQ_POLL_ERROR` and the read
  `ENTRY_ERROR`, with `MMAPQ_EIO`, and the same poller or reader carries
  on once the file is readable. Only a file that does not exist (not
  written yet, or archived) or is still empty is end-of-stream.
- **Durability across process restarts, not power loss.** No commit path
  calls `fsync`/`fdatasync`; writes reach the page cache and the OS
  persists them eventually. Long-term data belongs in the
  [export format](07-export-import-migration.md) or a database.
- **Consumers own their checkpoints.** The library persists no consumer
  position. A checkpoint that precedes the archived start index is
  reported, not repaired: pollers return ARCHIVED and hold their cursor,
  reads report the entry as archived, and the application chooses to skip
  the gap (`move_to_start()`) or recover from a newer snapshot
  (`move_to_index()`) — [chapter 6](06-archiving-and-reclamation.md#snapshots-plus-archiving).
- **A SIGKILLed writer's lane needs `mmapq-ids --unset`** (or the
  bindings' `release_dead_appender_id`) — valid on a dead process only (the
  [restart procedure](05-crash-and-restart.md)).
- **256 writer IDs per queue** across its lifetime unless IDs are released.
  A clean close makes the ID available again. A crash leaves it taken.
  Each ID identifies a lane, so a new owner must check for earlier work.
- **Maximum message size is `region_size − 4`.**
- **Archiving and deletion are driven by the application.** The library
  provides the listing, the mark and the safe reclaim; scheduling and
  policy are yours ([chapter 6](06-archiving-and-reclamation.md)).
- **Mixed C/Java queues are not supported in 0.2.x** — Java-written queues
  are refused at open; Java support is planned at schema 2 under the
  [protocol contract](../reference/wire-format.md).
- **0.1.0 queues are refused at open** (schema 2). Migrate via
  export/import ([chapter 7](07-export-import-migration.md)) or recreate.

## When to use it — and when not to

**Use mmapq when** you need same-host inter-process messaging where the
history matters: event-sourced services, sequenced order/command flow,
market-data capture, sensor/telemetry logs that a second process analyses,
replay-based testing and debugging.

**Use something else when:**

- **You need network transport.**
- **You want pub/sub with many dynamic topics** and no interest in history
  — mmapq queues are named, persistent streams, not a topic fabric.
- **You want a full application framework** rather than a storage layer —
  see the references in the [event-sourcing guide](event-sourcing.md).
- **You need guaranteed durability through power loss.**
- **You need Windows or macOS.**
- **Your queue directory is on a network filesystem**, or on any
  filesystem without shared writable memory mappings backed by the page
  cache (some FUSE and sandbox filesystems). mmapq writes through
  `MAP_SHARED` mappings; where they are not supported, a typical symptom
  is `MMAPQ_EIO` (Rust `Eio`, Python `QueueIOError`) on the first write.
  Even with such mappings, a filesystem without `fallocate` can lose
  messages without an error when it is full (see
  [error codes](../reference/error-codes.md)).
  CI tests on ext4.

What you give up relative to the alternatives is scope. What you gain is a
system small enough to audit end-to-end: ~10k lines of dependency-free C11,
a frozen on-disk format specified in one document, and a test suite that
runs under the exact release flags that ship.
