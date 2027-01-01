# 6. Archiving and reclamation

Archiving lets a long-running queue drop old entries without rewriting
data. [Interactive visual · The Trail](https://mmapq.com/)
is external and follows the current project site. This chapter stands on
its own and stays with the version you are reading.

Keep only library-created queue files in the queue directory. Listing
recognises names. A dangling symlink with a canonical filename can appear
in the results. A directory read or lock failure returns `MMAPQ_EIO`
(`MmapError::Eio` in Rust, `QueueIOError` in Python). Correct the cause and
retry. A failed re-list prevents deletion. If an unlink fails partway
through reclamation, earlier deletions stand and a retry skips them.

Archiving is two separate things:

1. **Logical archiving** moves the queue's `start_index`. Entries below it
   are *archived*: readers and pollers report them as unavailable.
2. **Physical reclamation** deletes the files the archived entries lived
   in. The library path is **mark → `reclaim_files()`**, always safe;
   hand deletion is safe under the rule below.

Only a queue created archivable can be archived: on any other,
`archive_up_to_index` returns `MMAPQ_ENOTARCHIVABLE`. A queue's files are written
when its first appender is created, from the settings of the queue handle
that appender came from. The settings stored then — `archivable`,
`region_size`, `max_file_size` and `start_index` — are fixed: every later
open uses the stored values and ignores its own. Create the queue and its
first appender in one place with the intended settings, and have the
archiving process check the archiver's `archivable` at startup (C
`mmapq_indexed_archiver_archivable_checked`, Rust and Python
`archivable()`). Until the queue's first appender has written its files
the check fails with a retryable `MMAPQ_ENOENT`, `MMAPQ_ENOTREADY` or
`MMAPQ_ETIMEDOUT`: retry it on the same archiver. `MMAPQ_ENOMEM` (back
off first) and `MMAPQ_EIO` (the meta file cannot be opened, for example
permission denied — fix the cause first) are retryable on the same
archiver too. Only `MMAPQ_ESCHEMA` and `MMAPQ_ECORRUPT` are final: the
archiver reports them on every later call.

## The three boundaries

| Boundary | Where | Meaning |
|---|---|---|
| `start_index` | `meta` | The first index that is not archived. Header files wholly below it may be listed. |
| `start_offset` | `appender_meta_<id>` | The lane's readability floor: the lowest payload position a live entry may still need. May move both ways (forward archive raises it by CAS, the live pass or an undo can lower it). |
| archive line (`archive_offset`) | `appender_meta_<id>` | How far archiving has gone on this lane. Raised only by a forward archive; **never lowered**. The uncommitted iterator starts here. |

The two per-appender values answer different questions and are not
interchangeable; [archive-boundaries](../design/archive-boundaries.md) is
the design record.

## Forward archiving: `archive_up_to_index(N)`

Under the exclusive `archive.lock` (one archive operation at a time per
queue):

1. The archiver reads and validates every header in `[start_index, N)`;
   if any does not reference a complete message, archiving fails with
   `MMAPQ_ECORRUPT` and changes nothing.
2. Each lane's candidate boundary is the end of its archived entry with
   the highest **payload position** (commit order is not write order).
3. The boundary is published by a CAS from the snapshot value, so a racing
   commit's lowering survives; then `start_index = N`.
4. One live pass over `[N, tail)` lowers each lane's boundary below any
   live payload that sits under it. `tail` is read once, just after the
   boundary is published; commits that land later are covered by their
   own check, so the pass always ends even while producers keep writing.
5. If a header read in that pass fails (timeout, corruption), every
   boundary rolls back to its pre-call value and the call returns the
   error. `start_index = N` stands — the entries are archived — but no
   payload file becomes reclaimable from this call. Retrying
   `archive_up_to_index(N)` after such a failure is a no-op returning 0;
   a 0 from that retry does not mean the boundary advanced.

**Undo** — `archive_up_to_index(N)` with `N < start_index` — restores
access to previously archived entries after checking that every file they
need still exists, and only ever lowers lanes' boundaries. Undo is
possible only while the files it needs still exist.

A reclaimed file must not be put back while any process has the queue open:
a writer or a reader can still have the deleted file open, or an empty one a
stalled writer created again under its name, and commits made through it are
lost without an error. Close every appender, poller, reader and archiver, put
back complete copies of all the files the entries need, open the queue again,
then undo.

## Reclamation: mark → `reclaim_files()`

`archivable_files()` (holding `archive.lock` shared, so it never observes
an archive in progress) lists the files no live entry can need **at the
time of the call**:

- header files wholly below `start_index`;
- payload files of each lane wholly below the lane's deletion bound
  `min(start_offset, live_floor, intent)` — the lane's floor, capped at
  the lowest payload the live-header scan can see, and capped at a
  commit's recorded intent while one is set, so a file a stalled or
  stopped commit is about to publish into is never listed.

The production loop:

1. Call `archivable_files()`; mark the listed files.
2. Copy the marked files aside (object storage, an archive directory) if
   you keep long-term history. **Never replace an existing archived copy:**
   `rename(2)` silently overwrites, so land the copy with `link(2)`
   (`EEXIST` → skip and log) or `renameat2(…, RENAME_NOREPLACE)`, never a
   plain `rename(2)`. A file that reappears in a listing after being
   archived — a rare empty header file (see The commit floor in
   [guarantees](../reference/guarantees.md)) — is skipped loudly;
   `reclaim_files()` then deletes it from the live directory.
3. Delete the local copies with `reclaim_files()`, passing the marks
   from step 1.

In Python and Rust the two calls are:

```python
marked = archiver.archivable_files()
# ... copy the marked files aside (step 2) ...
deleted_count = archiver.reclaim_files(marked)
```

```rust
let marked = archiver.archivable_files()?;
// ... copy the marked files aside (step 2) ...
let deleted_count = archiver.reclaim_files(&marked)?;
```

`reclaim_files()` re-lists — completely — and unlinks the overlap in one
shared hold of `archive.lock`, so an undo cannot slip between the re-list
and the unlink. Marks that dropped out of the re-list are skipped: they
are live again (an undo ran before the hold) or already gone. **A mark is
a snapshot, not permission** — that is why the re-list exists.

Files are reclaimed whole: a payload file only when it is wholly below
its lane's bound, a header file only when it is wholly below
`start_index`. Freed space therefore comes in file-sized steps. A file
grows region by region up to `max_file_size` and then rolls: with the
defaults (4 MiB regions, 1 GiB files) a lane frees nothing until it has
written more than 1 GiB, and a header file holds `max_file_size` / 8
indices (134,217,728 with the defaults). Size `max_file_size` to the
retention you want: disk use stays up to about one file per lane, plus
one header file, above what archiving has released.

## Hand deletion (the X5 rule)

If you delete, move or compress the listed files yourself instead of
calling `reclaim_files()`: they are safe provided **no undo** runs between
your `archivable_files()` call and your last unlink of the files it
returned. An undo that ran *before* the call is harmless — the listing
already reflects it.

Never truncate or rewrite a mapped file (the
[persistence contract](../reference/persistence-contract.md)). Unlinking
archived files is not permission to touch live ones.

## Snapshots plus archiving

An archivable queue can carry a consumer's whole state, not only its
updates. Every poll answers with either the next entry — a delta to apply —
or ARCHIVED, which means the consumer's next position can no longer be
reached by deltas; `start_index` then names the snapshot to rebase on. A
consumer learns where to start, what changed and when to rebase from the
queue alone, with no side channel, and the check is cheap: one acquire load
of `start_index` per poll on an archivable queue, and one more to read
`start_index()` after ARCHIVED. The queue does not build snapshots — they
are the application's (the [event-sourcing guide](event-sourcing.md)) — it
provides what makes this work, under three rules:

1. **A snapshot is identified by N, the index of the next entry to apply**
   once it is loaded: it holds every entry below N. Store it where
   consumers can find it by N.
   Between polls, a poller's `current_index()` is the N of what it has
   applied; inside the poll handler it is still the index being delivered,
   so a snapshot taken there after applying that entry is that index + 1.
   At the `start_index` of a queue never archived (0 by default) the
   snapshot is the empty state.
2. **Snapshot first, then archive.** Make snapshot N durable, then call
   `archive_up_to_index(N)`, then reclaim. Let the snapshotter be the only
   process that archives: then `start_index` is always the N of a durable
   snapshot. (An undo, if you use one, goes back only to an earlier
   snapshot's N.) Keep the previous snapshot until no consumer can still be
   loading it.
3. **Position, then load.** On start and on ARCHIVED — the snapshotter
   too, when it restarts: read `start_index()` as S, call
   `move_to_index(S)`; if it returns false, another archive moved
   `start_index` past S — read it again. Then load snapshot S and poll.
   Moving first means a snapshot is loaded only once the cursor is known
   to stand at its N. Do not rely on the first poll to position the
   cursor: an unpositioned poller starts at whatever `start_index` is at
   its first poll, which is later than S if an archive ran in between —
   the entries from S to there would be skipped without an ARCHIVED.
   **Check both calls for an error before you load anything.** In C,
   `start_index()` returns -1 and the move returns 0 with
   `mmapq_indexed_poller_last_error()` set; in Rust and Python the error is
   returned or raised. A queue that cannot be read for a moment is not a new
   queue: to go on with the empty state would skip everything archived.
   Rule 3 also holds for a consumer that starts before the queue exists: S is
   0, the move succeeds, and if entries are written and archived before the
   first poll, that poll returns ARCHIVED.

A snapshot whose N is below the current `start_index` is useless after
reclamation unless you kept the copies (step 2 of the production loop).
Consumers own their checkpoints: the library persists no consumer
position, so the recovery policy is the application's. The library tells
the application when a checkpoint has fallen behind:

- **A poller whose cursor is below `start_index` returns ARCHIVED**
  (`MMAPQ_POLL_ARCHIVED`; Rust `PollResult::Archived`, Python
  `PollResult.ARCHIVED`) **and holds its cursor.** It never skips ahead on
  its own and the handler is not called; every later poll returns ARCHIVED
  until the application moves the cursor. Because nothing was skipped, an
  undo (`archive_up_to_index()` below `start_index`, possible only while
  the files still exist) lets the same poller resume at the entry it was
  waiting for — nothing is lost.
- **Random-access reads report it too:** `MMAPQ_ENTRY_ARCHIVED` (batch:
  `MMAPQ_BATCH_ENTRY_ARCHIVED`) in C, `ReadResult::Archived` in Rust,
  `ArchivedError` (carrying `.index`) in Python. An index that is merely
  not written yet is a different answer: END_OF_STREAM, `EndOfStream`,
  `None`.
- **To skip the gap**, call `move_to_start()`: the cursor moves to
  `start_index`, the first entry that is not archived, and the archived
  entries are not delivered.
- **To recover**, follow rule 3: read `start_index()` as S, call
  `move_to_index(S)`, then load snapshot S. `move_to_index()` refuses an
  archived index (it returns false — 0 in C, without an error — and leaves
  the cursor where it was): if another archive moved `start_index` past S in the meantime,
  start again from reading `start_index()`. The retry ends because every
  archive point is a durable snapshot (rule 2).
- **`start_index` is one ID for the whole queue.** Every consumer state that
  recovers this way must have a snapshot at each N the snapshotter
  archives to. A consumer with a state of its own and no snapshot at N
  either accepts the gap with `move_to_start()`, or the snapshotter
  archives only up to that consumer's position.

A poller that has never been positioned starts at `start_index` on its
first poll, so only a positioned cursor can fall behind — but after loading
a snapshot, position explicitly (rule 3).

The three rules written out in Python, with the snapshot store left to the
application (`save_snapshot`, `load_snapshot` and `apply` are yours; the
consumer's state is a running total here):

```python
from mmapq import NextMove, PollResult


def position_and_load(poller, load_snapshot):
    # Rule 3: position, then load.
    while True:
        s = poller.start_index()
        if poller.move_to_index(s):
            return load_snapshot(s)   # snapshot N == s; the empty state at 0
        # another archive moved start_index past s: read it again


def consume(poller, load_snapshot, apply, running):
    state = position_and_load(poller, load_snapshot)

    def handler(index, appender_id, data):
        nonlocal state
        state = apply(state, data)
        return NextMove.ADVANCE

    while running():
        r = poller.poll(handler)
        if r == PollResult.ARCHIVED:          # fell behind: rebase
            state = position_and_load(poller, load_snapshot)
        elif r == PollResult.END_OF_STREAM:   # nothing new yet
            pass                              # wait or back off here
    return state


def snapshot_and_archive(poller, state, save_snapshot, archiver):
    # Rules 1 and 2, in the one process that archives. Between polls,
    # current_index() is the N of what this poller has applied.
    n = poller.current_index()
    save_snapshot(n, state)                   # durable before archiving
    archiver.archive_up_to_index(n)
    archiver.reclaim_files(archiver.archivable_files())
```

## Interactions with the rest of this guide

- A SIGKILLed writer's lane holds its appender ID until the operator
  releases it; reclaiming IDs follows the `--unset` procedure in
  [chapter 5](05-crash-and-restart.md), dead-process precondition
  included. ID reclamation and file reclamation are independent:
  archiving works regardless of dead lanes.
- Dead payloads left by a crash are referenced by no header, so they never
  hold a boundary back.
- An uncommitted payload below the archive line can never become live;
  committing it returns `MMAPQ_EOVERTAKEN` — append it again instead. This is
  what makes reclamation safe under resequenced commits
  ([chapter 4](04-resequenced-commits.md)).

## Evidence

The safety property — no live entry's bytes are lost to reclaim — is model
checked, and the listing's per-lane cap is pinned by test; every claim in
this chapter maps to a row in [guarantees](../reference/guarantees.md).
The protocol's design record, including the invariants and the commit
windows, is [archiving-design](../design/archiving-design.md).
