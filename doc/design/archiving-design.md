# Archiving: start index, start offsets, and what may be deleted

> Introduced by CAND-30 (0.2.0). Design: Anton Anufriev, 2026-10-14.

Archiving lets a long-running queue drop old entries without rewriting
data. It is two separate things:

1. **Logical archiving** moves the queue's `start_index`. Entries below it
   are *archived*: readers and pollers report them as unavailable.
2. **Physical reclamation** is offered by the library: `reclaim_files()`
   (both archivers) deletes the caller's marked files that a fresh,
   complete listing still reports, re-listing and unlinking in one shared
   hold of `archive.lock` so an undo cannot slip between the two steps.
   Callers may still delete, move or compress listed files themselves under
   the "Deleting files" protocol below.

This document defines when a file may be listed, and how a caller must
delete, because that is the step that can lose data if it is wrong.

A TLA+ model of this protocol (archive, commit, join, undo, deletion) lives
in `doc/model/`; its README maps the model steps to the code. The model
found three reclamation defects (CAND-35/36/37), all now fixed; see
`doc/model/README.md`.

## The persistent fields

| File | Field | Meaning |
|---|---|---|
| `meta` | `start_index` (int64, atomic) | First index that is not archived. Header files wholly below it may be listed. |
| `appender_meta_<id>` | `start_offset` (int64, atomic) | Payload files of this appender wholly below it may be listed. |
| `appender_meta_<id>` | `archive_offset` (int64, atomic) | The archive line: how far archiving has gone, never lowered. A joining appender with no entry left in the live range walks forward from the join anchor `max(start_offset, archive_offset)` — the line under the protocol's `start_offset ≤ archive_offset` invariant (CAND-54 L(ii); the `start_offset` side preserves the CAND-32 corrupt-state refusal for states outside the invariant). |
| `appender_meta_<id>` | `commit_intent` (int64, atomic) | CAND-54: a slow-path commit's payload offset, stored before its overtaken pre-check and cleared after the boundary repair (or on refusal/publish failure); cleared at join. The listing's deletion bound per lane is `min(start_offset, live_floor, commit_intent)`. Empty = 0. |
| `archive.lock` | (no content) | `flock` target: one archive operation at a time per queue. Created with the first appender of an archivable queue, so that a full disk cannot keep the queue from being archived, or by the archiver if it is missing. Created 0664, opened read-only (`flock` needs no write access), so any user who can read it can take the lock. |

`start_offset` exists because a joining appender must find the end of its
payload stream without reading headers below `start_index` — those header
files may have been deleted. If the appender has an entry in the live range,
it walks forward from that entry's payload. If it has none, it walks forward
from the archive line — exactly `max(start_offset, archive_offset)`
(CAND-54 L(ii): a commit re-check can lower `start_offset` into reclaimed
territory; the line never moves back). It never *writes* at the anchor.

## Payload states

| State | Definition | Protected from reclamation? |
|---|---|---|
| **Archived** | Referenced by a header with index < `start_index` | No |
| **Live** | Referenced by a header with index ≥ `start_index` | **Yes** |
| **Uncommitted** | Referenced by no header — pending (current appender incarnation) or orphaned (a previous incarnation; recoverable by the rejoining lane owner via the uncommitted iterator until archiving passes it*) | No — and once below the archive line it can no longer be committed (CAND-54 L(i)) |

\* Iteration starts at `appender_meta.archive_offset` (the archive line —
see `doc/design/archive-boundaries.md`), never below it; archiving may chop
uncommitted payloads, even after an undo. The iterator is a tool for
application recovery, not the queue's own recovery.

Commit order is not write order. `append_uncommitted` + `commit` lets an
application commit payloads in any order (UDP resequencing: append packets
as they arrive, commit when the sequence is gapless). So a live payload can
sit at a lower position than an archived one, and the boundary has to be
computed with that in mind.

## Invariants

- **I1** Once `archive_up_to_index` returns, `start_offset` ≤ every live
  payload of that appender — except for a commit between its header CAS
  and its re-check. That exception can last any length of time, and it is
  permanent if the writer dies there (CAND-35). Deletion never relies on
  I1 in that state: the listing bounds each lane by `min(start_offset,
  live_floor, intent)`, and the published header is visible to the
  live-floor scan.
- **I2** An uncommitted payload below the archive line can never become
  live (CAND-54 L(i)): committing it returns `MMAPQ_EOVERTAKEN` — the commit
  pre-check floors at `max(start_offset, archive_offset)`. Append it again
  instead.
- **I3** Forward archiving never sets `start_offset` above the lowest live
  payload; undo never raises it.
- **I4** Every archived header must reference a complete message (or
  batch); otherwise archiving fails with `MMAPQ_ECORRUPT` and changes
  nothing.
- **I5** A joining appender never reads headers below `start_index`, and
  never writes below the archive line or over existing bytes.
- **I6** One archive operation at a time per queue; `archivable_files`
  waits for it.

## Forward archiving: `archive_up_to_index(N)`

Under the exclusive `archive.lock`:

1. Read the headers `[start_index, N)` and validate each one (I4).
2. For each appender, take the archived entry with the **highest payload
   position** (not the highest index). The candidate is the end of that
   message, or of that batch.
3. Raise each appender's `start_offset` to the candidate by a CAS from the
   snapshot value — a racing commit's lowering between snapshot and publish
   must survive — then `start_index = N`.
4. Make one pass over the live headers, from `N` to the tail read just
   after the fence (the last committed index + 1 at that moment). For every
   live entry whose payload lies below its appender's `start_offset`, lower
   `start_offset` to it. A commit that lands after the tail was read is
   covered by its own re-check against the published boundary, so the
   pass need not chase it — and a producer that commits as fast as the
   archiver reads can no longer keep the pass running (model checks
   `cand31_bounded` and `cand31_chase`).
5. If a header read in that pass fails (mapping timeout, corruption),
   lower every `start_offset` back to its value before this call and return
   the error. `start_index = N` stands — the entries are archived — but no
   payload file becomes reclaimable from this call. A timeout is never
   mistaken for the end of the stream.
   Retrying `archive_up_to_index(N)` after such a failure is a no-op that
   returns 0, because `start_index` is already `N`. That is safe — the
   boundary simply stays where it was — and reclamation catches up when a
   later archive moves past it. A 0 from that retry does not mean the
   boundary advanced.

With commits in write order, step 4 never lowers anything and the result is
exactly the pre-0.2.0 value.

Example (one appender, 4 KiB files; B was committed before A):

```
payload stream:  [A @64] [pad] [B @4096] [C @8192]
headers:         idx0 -> B    idx1 -> A    idx2 -> C

archive_up_to_index(1):  archived {B}; candidate = end of B
  publish start_offset = end of B
  live pass: idx1 -> A @64 is below it -> start_offset = 64
  payload file 0 (holding A) is not listed

archive_up_to_index(2):  archived {B, A}; candidate = end of B
  live pass: idx2 -> C @8192, not below -> start_offset = end of B
  payload file 0 may be listed
```

Dead payloads (left by a crash) are referenced by no header, so they never
hold the boundary back: reclamation after a crash works as before.

## Commit

`commit(offset)` has two paths:

- **Fast path** — `offset` is the payload this appender appended most
  recently (the normal in-sequence case). Nothing changes: no shared loads.
  It must be keyed on the last *appended* offset. "Greater than the last
  committed offset" is not safe under resequencing.
- **Slow path** — any other offset (filling a gap). On archivable queues
  (CAND-54):
  1. Store the commit intent = `offset` (seq_cst) — the listing bounds this
     lane at the intent while it is set, so the file can never be listed
     under a stalled commit.
  2. Load `start_offset` and `archive_offset` (both seq_cst). If `offset`
     is below `max` of the two, clear the intent and return
     `MMAPQ_EOVERTAKEN`: the payload has been overtaken by archiving and may
     already be listed. (The line floors the check — L(i): a commit
     re-check can lower `start_offset` below the line, so `start_offset`
     alone is not the floor.)
  3. Publish the header (CAS), as today. On a publish failure nothing was
     published and the intent is cleared; the retry stores it again.
  4. Fence, load `start_offset` again. If `offset` is now below it — an
     archive published a higher value between steps 2 and 3 — lower
     `start_offset` to `offset` (L(iv): unchanged — it may go below the
     line; the line is the floor).
  5. Clear the intent (release), last.

  On non-archivable queues nothing can raise the boundary or delete files:
  the slow path keeps the pre-CAND-54 shape (pre-check against
  `start_offset`, CAS — no intent, fence, re-check or min).

Why this is enough: the archiver *stores* `start_offset` and then *reads*
the live headers; the appender *stores* its header and then *reads*
`start_offset`. With sequentially consistent ordering, at least one of them
sees the other, so one of them lowers the boundary. The archiver needs no
stability loop. `start_offset` changes only when archiving runs, so both
loads hit a shared cache line.

Batch queues play the same protocol at batch granularity. The one-call
publish (`complete`) is the tail case: the completed batch is the lane's
most recently started and every committed batch sits below it, so the
boundary can never reach it and no check is needed — the fast path's batch
form. The deferred commit (`commit_batch`, for staged batches) is
membership-gated, then runs the CAND-54 sequence above (intent, pre-check
against `max(start_offset, archive_offset)`, publish CAS, fence, re-check,
min, clear last) — an overtaken batch returns `MMAPQ_EOVERTAKEN` (final — it
can never become live).
A running batch commit that raced an archive therefore never stays live
below the boundary; one killed between its CAS and its re-check can (see
Deleting files: the listing cap protects its file).

## Undo: `archive_up_to_index(N)` with N < `start_index`

Under the exclusive lock, undo checks that every header and payload file
the restored entries need still exists, then lowers each appender's
`start_offset` to the lowest restored payload position if that is lower.
It never raises it. The archiver closes its files and opens them again before
it reads: a reclaimed file it still had open would otherwise be read as if it
were there.

## Appender join

1. Search for the appender's own latest entry **only** in the live range
   (indices ≥ `start_index`).
2. If found, walk forward from that payload to the end of the stream.
3. If not found (or the queue is empty), walk forward from the archive
   line — `max(start_offset, archive_offset)` (CAND-54 L(ii)) — to the
   end of the stream.
4. Start writing there.

A position with no file yet, or beyond the end of a file, is the end of
the stream. CAND-58: the join walk (like every writer walk/scan) maps
read-only and size-checked through the walk accessor — it never creates,
extends, or re-creates a file, by construction. A probe that misses
classifies against the re-read archive line: below it (the walk's snapshot
was overtaken) the join recomputes from fresh state at or above the
classifying floor; at/above it the position is the end of the stream, or
MMAPQ_ECORRUPT at a position known written. The walk starts at or above
the readability floor `max(start_offset, archive_offset)` (CAND-54 L(ii))
— files below the floor are never probed.
Walking (rather than writing at `start_offset`) matters: bytes at
`start_offset` may belong to a dead payload, and writing a shorter message
over a longer one leaves stale bytes that a later recovery would misread.

## Deleting files

`archivable_files()` (taking `archive.lock` shared) lists:

- header files wholly below `start_index`;
- payload files of each appender wholly below its per-lane deletion bound
  `min(start_offset, live_floor, intent)` (CAND-54): the lane's
  `start_offset`, capped at the lowest live payload visible in the headers
  (`live_floor` — a slow-path commit, or a deferred batch commit, killed
  between its header CAS and its boundary re-check leaves `start_offset`
  raised above a live payload forever; the listing's live-header scan
  never lists below what it can see is live), and capped at the lane's
  commit intent while one is set (a file a stalled commit is about to
  publish into is never listed).

The live-header scan runs from `start_index` to the tail read after the
intent loads, the same bound as the archiver's live pass. A header
committed after that read is covered the way one committed after the scan
passed its slot always was — by the intent term — so the scan need not
chase it, and a producer that commits as fast as the listing reads can no
longer keep the call running (model checks `cand35_bounded_listing*`; the
tail read before the `start_offset` loads loses live data,
`cand35_bounded_listing_before_so`).

`reclaim_files()` re-lists through this same listing, so its re-check
carries the cap too.

The library path is **mark → `reclaim_files(marks)`** — always safe. Mark
the listed files, then call `reclaim_files()`: it re-lists — completely,
growing its scratch listing until nothing is truncated — and unlinks the
overlap in a single shared hold of `archive.lock`, so an undo (which takes
the lock exclusively) cannot slip between the re-list and the unlink and
lose its restored files. Marks that dropped out of the re-list are
skipped: they are live again (an undo ran before the hold) or already
gone. A mark is a snapshot, not permission.

If you delete files yourself instead of calling `reclaim_files()`: the
listed files are safe provided **no undo** (`archive_up_to_index` to an
index below `start_index`) runs between your `archivable_files()` call and
your last `unlink()` of the files it returned. An undo that ran *before*
the call is harmless — the listing already reflects it.

**There is no wait any more** (CAND-54, retiring the mark-wait-re-list
protocol). Before CAND-54 the listing could name a file whose lane had a
commit stalled between its overtaken pre-check and its header CAS, so
callers had to wait out that window — minutes, because the window contains
a header-region wrap bounded by the mapping timeout — and even then a
writer *stopped* in the window (SIGSTOP, a debugger) was uncovered. The
commit-intent protocol closes the window structurally: a slow-path commit
stores its intent before the pre-check and clears it only after the header
is published and the boundary repaired, and the listing bounds each lane
at `min(start_offset, live_floor, intent)` — a file a stalled (or stopped)
commit is about to publish into is never listed, with no timing
assumption. The listing cap (CAND-35) additionally covers a writer that
dies after publishing its header (single-message and deferred batch
commits alike).

Never truncate or rewrite a mapped file (see `../reference/persistence-contract.md`).
Undo is possible only while the files it needs still exist. Reclaimed files are
put back only while nothing has the queue open (persistence contract).

## Concurrency summary

| Actor | Writes | Then reads |
|---|---|---|
| Archiver | `archive_offset` (seq_cst, **first** — CAND-54 L(iii)), then `start_offset` (CAS from the snapshot, seq_cst), `start_index` | live headers (acquire, after a seq_cst fence) |
| Appender, slow-path commit | intent (seq_cst) → header (CAS) → min (if racing) → intent clear (release, last) | `start_offset` + `archive_offset` (seq_cst, pre-check); `start_offset` (acquire, after a seq_cst fence) |
| Batch appender, deferred commit | same as the appender row | same as the appender row |
| `archivable_files` | — | `start_index`; per lane `start_offset` then `commit_intent` (seq_cst); live headers (checked reads) — under the shared lock |
| `reclaim_files` | unlinks marked ∩ re-listed files | via the re-list (same order) — under the shared lock, held across the unlink |

The two seq_cst fences carry the CAND-30 argument; CAND-54's commit-intent
protocol adds its own order (the intent store, the pre-check loads, the
archiver's line store and raise, and the lister's `start_offset`/intent
loads are seq_cst — they participate in one total order; the litmus suite
in `doc/model/litmus/` pins the orders that are load-bearing). Lowering is
always an atomic-min loop; nothing stores a higher value except the
archiver's publish in step 3, which is followed by the live pass.

`archive.lock` is locked by inode. Deleting or recreating the queue
directory while archivers or listers are open breaks exclusivity; recreate
a queue only with all clients closed.

## Cost

- **`append()` and in-sequence commits:** unchanged.
- **Gap-fill commits:** two loads of a rarely-written shared field, a fence,
  and in the rare racing case one CAS.
- **Join:** one forward walk when the appender has no live entry.
- **Archiver:** one validation read per archived message, plus one pass
  over all live headers per call. It runs off the hot path.
- **Reclaim:** one complete listing plus at most |marked| `unlink()` calls,
  under the shared lock; blocks archivers for the hold. Off the hot path.
- **Listing:** directory scans for lane IDs and canonical file names, plus one
  checked read per live header for the boundary cap (CAND-35) — memory
  reads through the already-mapped read-only accessor, no per-header
  syscalls. Reclaim pays the scan once per re-list pass. Off the hot path.

## Conditions Java would have to meet (schema-2 contract)

Mixed C/Java access is not supported in 0.2.x: 0.2.x refuses Java-written
queues at open (schema_version 1), and Java does not yet follow this
protocol. It becomes possible when Java implements the schema-2 contract
(`doc/reference/wire-format.md`); mixed queues would be safe only when Java follows
the same rules:

1. Exclusive archive lock; listing takes it shared and caps each appender
   at the lowest live payload visible in the headers.
2. Forward: candidate = end of the archived message with the highest
   position; publish; one pass over the live headers lowering it.
3. Every archived header must reference a complete message.
4. Undo: lower to the lowest restored position; never raise.
5. Commit: fast path for the last appended offset; otherwise (archivable
   queues) store the commit intent, reject below `max(start_offset,
   archive_offset)` (CAND-54 L(i)), CAS, fence, re-check, lower if needed,
   clear the intent last. Non-archivable queues keep the pre-CAND-54 shape
   (reject below `start_offset`, CAS). Batch queues: the same at batch
   granularity — the one-call complete is the tail (no check); the
   deferred batch commit is membership-gated, then the same protocol.
   (Java
   does not yet read batch queues, so no mixed C/Java batch queue can
   exist.)
6. Join: never read headers below `start_index`; with no own live entry,
   walk from the archive line — `max(start_offset, archive_offset)`
   (CAND-54 L(ii)) — to the end of the stream; never write at it.
7. Deletion: mark, then the library reclaim call (no wait — CAND-54);
   hand-deletion is safe provided no undo runs between the listing and
   the last unlink.

## History

Before 0.2.0, forward archiving set `start_offset` just past the payload of
the highest-index archived entry, undo used the first-index restored
payload, a joining appender wrote at `start_offset`, and its header scan
could reach below `start_index`. All of that assumed an appender's payload
positions rise with its indices. Resequenced commits break that, and the
0.2.0 review reproduced:

- a live entry's payload file listed as deletable (read fails after
  cleanup), for resequenced commits and for an uncommitted payload
  committed after archiving overtook it;
- 442 live or pending payloads below `start_offset` in a 479-archive race
  run;
- an appender that could not restart (`MMAPQ_ECORRUPT`) after crash,
  archive and one restart;
- an appender that could not restart because its join scan read an
  archived header whose payload file had been legitimately deleted.

Tracked as CAND-30 in the hardening plan.
