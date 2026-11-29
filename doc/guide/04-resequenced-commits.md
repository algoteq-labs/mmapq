# 4. Re-sequenced commits and the uncommitted iterator

## The pattern

Commit order is index order — but write order need not be. A writer can
append payloads without committing them (`mmapq_indexed_appender_append_uncommitted`)
and commit later (`mmapq_indexed_appender_commit`), in any order. This is
how UDP resequencing and pipelined writes work on mmapq: packets are
appended as they arrive and committed when their sequence gap closes, so
readers see a strictly ordered history even though arrivals were
reordered.

Semantics:

- An uncommitted payload is invisible to consumers until its commit CAS.
- Committing assigns the next index at that moment and points it at the
  payload where it was written in the lane. Commit in sequence order and
  index order is sequence order, whatever order the payloads arrived in.
- An uncommitted payload **overtaken by archiving** can never become live:
  committing it returns `MMAPQ_EINVAL`; append it again instead. This is
  what keeps reclamation safe under resequenced commits.
- The per-lane state that makes this auditable is the archive line and the
  committed-range set, both in `appender_meta` — see
  [archive-boundaries](../design/archive-boundaries.md) for the design.

## The restart walk

After a crash, the uncommitted iterator shows the rejoining lane owner what
it appended but never committed. The queue only provides the walk: the
rejoin commits nothing, and what to commit, skip or append again is the
application's decision.

```c
int rc;
MmapqUncommittedPayloadIterator *it = NULL;
rc = mmapq_indexed_appender_uncommitted_iterator_checked(
    a, MMAPQ_PAYLOAD_ITERATOR_NOT_SET, MMAPQ_PAYLOAD_ITERATOR_NOT_SET,
    &it);
assert(rc == 0);

const void *data; int32_t len; int64_t off;
while ((rc = mmapq_uncommitted_iterator_next(it, &data, &len, &off)) == 1) {
    /* Application code: validate the record (chapter 5), then decide —
     * commit it, skip it, or note its offset. This example commits every
     * record that passes, in walk order; valid_record() is yours. */
    if (valid_record(data, len)) {
        int64_t idx = mmapq_indexed_appender_commit(a, off);
        assert(idx >= 0);
    }
}
/* Three-way: 1 message / 0 exhausted / negative MMAPQ_E*. A negative is
 * truthy in C — compare explicitly, never
 * while (mmapq_uncommitted_iterator_next(...)) */
assert(rc == 0);
```

The iterator snapshots at the factory call; the appending context must not
be active while iterating. Commit found offsets in any subset, any order —
skipping is fine. Archiving may remove messages the walk has not yielded,
even after an undo. Walk order is payload order, not your sequence order:
a writer whose commit order matters uses the example at the end of this
chapter.

In the bindings: Rust `IndexedAppender::append_uncommitted`, `commit` and
`uncommitted_iter`; Python `append_uncommitted()`, `commit()` and
`uncommitted()` on the appender.

Batch lanes: `mmapq_indexed_batch_appender_uncommitted_batches_checked()`
yields staged-but-uncommitted batches (offset + message iterator);
`mmapq_indexed_batch_appender_commit_batch()` publishes a found offset;
discarded batches reappear in recovery after a restart — recovery code
decides. `mmapq_indexed_batch_appender_join_completed_open_batch()`
reports a crash-interrupted open batch the rejoin completed to staged —
staged, not committed: a rejoin never commits.

## The committed prefix under archiving

A re-sequencing writer that commits strictly in sequence order — message
*n* only after messages 0 to *n*−1 — knows after a restart that what it
committed is a prefix 0..C of its sequence numbers. This needs each
message to carry its sequence number (and, if other writers share the
queue, something that identifies the writer). Finding C:

- **If any of its messages is still live** (at or above `start_index`), C
  is the highest sequence number among them: scan the live range.
- **If archiving has passed all of them**, C has to come from outside the
  live queue: the writer's own commit log, corrected by the archived copies
  of the queue's files if you keep them.

The correction is needed because a commit and its log line are not one
atomic step. With up to *k* commits in flight, a crash can leave the log
up to *k* entries short of what was committed, and those messages may have
been archived since. Where the log and the archived copies disagree, the
copies are the queue's content and win.

Without archived copies — reclamation deletes the files and keeps nothing —
a commit that never reached the log and whose message is gone cannot be
told apart from one that never happened. Resolve it as **at-least-once**:
re-append from the logged C + 1, and have readers deduplicate by sequence
number. For exactly-once across a restart, either keep the archived copies
or never archive past the writer's last logged commit, so that every
message the log may be missing is still live.

## After a crash: validate before you commit

The queue keeps every record's framing through a crash, not its body: a
record being written when the crash happened can come back with a
complete length and partly written data, which the library cannot tell
from a complete record. A record that is not committed is never removed,
so it reappears in every later walk. Validate each record before you
commit it — a sequence number or checksum carried in the payload; the
contract is in [chapter 5](05-crash-and-restart.md).

## Example: restarting a strictly ordered writer

This is application code, one way to use the walk — the queue requires none
of it. The writer commits strictly in sequence order, carries its sequence
number in every payload and owns a fixed lane (`my_id`). `seq_of()` and
`valid_record()` read the application's own payload format; `r` is a reader
on the same queue.

```c
/* 1. The committed prefix: commits were in order, so this lane's newest
 *    live message carries the highest committed sequence number. (If
 *    archiving has passed all of them, take it from the writer's log —
 *    see the committed prefix above.) */
int64_t next_seq = 0;
MmapqReadingContext ctx;
for (int64_t i = mmapq_indexed_reader_last_index(r);
     i >= mmapq_indexed_reader_start_index(r); i--) {
    mmapq_indexed_reader_read(r, i, &ctx);
    if (ctx.status != MMAPQ_ENTRY_AVAILABLE) break;   /* archived meanwhile */
    if (ctx.appender_id == my_id) {
        next_seq = seq_of(ctx.data, ctx.length) + 1;
        break;
    }
}

/* 2. Keep the leftovers above the prefix that pass the check. Ones at or
 *    below it, or that fail it, are skipped: they stay in the lane and come
 *    back in later walks, where this same check skips them again. */
struct { int64_t seq, off; } kept[MAX_LEFTOVERS];
int n = 0;
MmapqUncommittedPayloadIterator *it = NULL;
int rc = mmapq_indexed_appender_uncommitted_iterator_checked(
    a, MMAPQ_PAYLOAD_ITERATOR_NOT_SET, MMAPQ_PAYLOAD_ITERATOR_NOT_SET, &it);
assert(rc == 0);
const void *data; int32_t len; int64_t off;
while ((rc = mmapq_uncommitted_iterator_next(it, &data, &len, &off)) == 1) {
    if (valid_record(data, len) && seq_of(data, len) >= next_seq && n < MAX_LEFTOVERS) {
        kept[n].seq = seq_of(data, len);
        kept[n].off = off;
        n++;
    }
}
assert(rc == 0);

/* 3. Commit in sequence order while there is no gap. A record past a gap
 *    waits for the missing number (re-request or re-append it), as in
 *    normal running. */
sort_by_seq(kept, n);
for (int k = 0; k < n && kept[k].seq == next_seq; k++, next_seq++) {
    int64_t idx = mmapq_indexed_appender_commit(a, kept[k].off);
    assert(idx >= 0);
}
/* 4. Carry on appending from next_seq. */
```

**Consumers deduplicate.** When the prefix came from a log that can be
short, the writer re-appends from the logged C + 1 and readers may see a
sequence number twice (at-least-once, above). A reader keeps, per writer,
the highest sequence number it has applied and skips a message whose number
is not above it.

**Batch lanes** follow the same shape. The queue does not know your group
ids, so the resume point is the application's to find: read the last
committed batch (`mmapq_indexed_batch_reader_last_index()` and a read of
that batch) and take the group id its messages carry — or make the group id
the batch index. Then call `join_completed_open_batch()`, walk
`uncommitted_batches_checked()`, validate, commit the groups that follow on
in order, and re-emit the rest whole ([chapter 5](05-crash-and-restart.md#batch-lanes)).
