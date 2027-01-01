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
if (rc != 0) return RECOVERY_FAILED;  /* application error code */

const void *data; int32_t len; int64_t off;
while ((rc = mmapq_uncommitted_iterator_next(it, &data, &len, &off)) == 1) {
    /* Application code: validate the record (chapter 5), then decide —
     * commit it, skip it, or note its offset. This example commits every
     * record that passes, in walk order; valid_record() is yours. */
    if (valid_record(data, len)) {
        int64_t idx = mmapq_indexed_appender_commit(a, off);
        if (idx < 0) return RECOVERY_FAILED;
    }
}
/* Three-way: 1 message / 0 exhausted / negative MMAPQ_E*. A negative is
 * truthy in C — compare explicitly, never
 * while (mmapq_uncommitted_iterator_next(...)) */
if (rc != 0) return RECOVERY_FAILED;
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

Run the [Rust example](https://github.com/algoteq-labs/mmapq-rs/blob/main/examples/restart.rs)
with `cargo run --example restart` from mmapq-rs, or the
[Python example](https://github.com/algoteq-labs/mmapq-py/blob/main/examples/restart.py)
with `python examples/restart.py` from mmapq-py after installing the package.
Both use temporary queues. The parent waits for its own writer to die
before releasing ID 7. Never release an ID based on inactivity alone.

The examples stage sequence 2 before 1, then recover 1 before 2 by matching
the original input bytes. They use one lane, no archiving and a known
committed prefix. The C sketch below also handles an archived prefix.

This is application code, one way to use the walk — the queue requires none
of it. The writer commits strictly in sequence order, carries its sequence
number in every payload and owns a fixed lane (`my_id`). `seq_of()` and
`valid_record()` read the application's own payload format; `r` is a reader
on the same queue. The application supplies `RECOVERY_FAILED` and
`load_next_seq_from_log`, which must refuse an unknown prefix. This sketch
assumes a queue created at zero. A nonzero initial index is also possible.

On a fresh reader, `last_index()` can return −1 on an empty queue, after
all committed entries have been archived, or on discovery failure. A
reused reader can retain a cached tail below `start_index()`. Neither
case alone tells you where to restart. In C, `last_error` tells a failure
from an empty queue; Rust returns an error and Python raises it. Validate the
prefix against a trusted source.

```c
/* 1. Pause archiving and use a fresh reader. Check discovery before
 *    another reader call can replace last_error. A fully archived queue
 *    can return -1 with start_index > 0. */
int64_t tail = mmapq_indexed_reader_last_index(r);
if (mmapq_indexed_reader_last_error(r) != 0) return RECOVERY_FAILED;
int64_t start = mmapq_indexed_reader_start_index(r);
if (start < 0) return RECOVERY_FAILED;
int64_t next_seq = 0;
bool found = false;
MmapqReadingContext ctx;
for (int64_t i = tail; i >= start; --i) {
    mmapq_indexed_reader_read(r, i, &ctx);
    if (ctx.status != MMAPQ_ENTRY_AVAILABLE) return RECOVERY_FAILED;
    if (ctx.appender_id == my_id) {
        if (!valid_record(ctx.data, ctx.length)) return RECOVERY_FAILED;
        next_seq = seq_of(ctx.data, ctx.length) + 1;
        found = true;
        break;
    }
}
/* Other lanes may still have live entries. Never assume this lane
 * starts at zero just because its prefix is no longer visible. */
if (!found && start > 0 && !load_next_seq_from_log(my_id, &next_seq))
    return RECOVERY_FAILED;

/* 2. Keep the leftovers above the prefix that pass the check. Ones at or
 *    below it, or that fail it, are skipped: they stay in the lane and come
 *    back in later walks, where this same check skips them again. */
struct { int64_t seq, off; } kept[MAX_LEFTOVERS];
int n = 0;
MmapqUncommittedPayloadIterator *it = NULL;
int rc = mmapq_indexed_appender_uncommitted_iterator_checked(
    a, MMAPQ_PAYLOAD_ITERATOR_NOT_SET, MMAPQ_PAYLOAD_ITERATOR_NOT_SET, &it);
if (rc != 0) return RECOVERY_FAILED;
const void *data; int32_t len; int64_t off;
while ((rc = mmapq_uncommitted_iterator_next(it, &data, &len, &off)) == 1) {
    if (valid_record(data, len) && seq_of(data, len) >= next_seq) {
        if (n == MAX_LEFTOVERS) return RECOVERY_FAILED;
        kept[n].seq = seq_of(data, len);
        kept[n].off = off;
        n++;
    }
}
if (rc != 0) return RECOVERY_FAILED;

/* 3. Commit in sequence order while there is no gap. A record past a gap
 *    waits for the missing number (re-request or re-append it), as in
 *    normal running. */
sort_by_seq(kept, n);
for (int k = 0; k < n && kept[k].seq == next_seq; k++, next_seq++) {
    int64_t idx = mmapq_indexed_appender_commit(a, kept[k].off);
    if (idx < 0) return RECOVERY_FAILED;
}
/* 4. Resume at next_seq from the authoritative input. */
```

**Consumers deduplicate.** When the prefix came from a log that can be
short, the writer re-appends from the logged C + 1 and readers may see a
sequence number twice (at-least-once, above). A reader keeps, per writer,
the highest sequence number it has applied and skips a message whose number
is not above it.

**Batch lanes** need the last committed group for the recovering lane.
With a fresh reader, check `mmapq_indexed_batch_reader_last_index()` and
its error before walking back to that lane. Validate the group ID. If
archiving has passed all its batches, use the external log even when
other lanes are still live. A tail of −1 is never enough reason to
restart at group zero. Then call `join_completed_open_batch()`, walk
`uncommitted_batches_checked()`, validate, commit the groups that follow on
in order, and re-emit the rest whole ([chapter 5](05-crash-and-restart.md#batch-lanes)).
