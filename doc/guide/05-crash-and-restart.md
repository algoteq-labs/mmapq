# 5. Crash and restart

## What survives a SIGKILL

Process termination with the OS still running is distinct from kernel
failure or power loss. After a SIGKILL:

- every committed, acknowledged message survives intact, on both queue
  types;
- uncommitted tails stay invisible to consumers;
- the queue keeps accepting appends;
- a writer can rejoin its lane and walk what it appended but never
  committed (the restart walk, [chapter 4](04-resequenced-commits.md)).
  **A rejoin never commits:** nothing appended before the crash becomes
  visible to readers until the application commits it.

Durability is across **process restarts, not power loss**: no commit path
calls `msync`/`fsync`/`fdatasync`. The one synchronous writeback in the
library is on appender-ID release. Use an explicitly chosen file-backed
directory for retained history; `/dev/shm` is volatile tmpfs. The full
contract is the [persistence contract](../reference/persistence-contract.md).

## What a crash can leave: framing, not bodies

The queue guarantees the **framing** of every lane after a crash, and makes
no promise about the **bodies** of uncommitted records:

- **Guaranteed:** every record keeps its full declared length, and every
  batch a complete message count (the rejoin sets an open batch's count
  from the messages it finds). A crash never misframes a lane or wedges
  it: the restart walk steps from record to record by those lengths, and
  the writer rejoins and appends after them.
- **Not guaranteed:** the bytes of an uncommitted record after a crash.
  Writers store a record's length before its data, so a crash in between
  leaves a record whose length is complete and whose data may be partly
  written. Unwritten bytes read as zeros, and zeros are valid payload, so
  the library cannot tell a partly written record from a complete one.
- **A hint, not a promise:** a crash leaves at most one record partly
  written — the one being written, the lane's last at that crash. Do not
  rely on position: a record that is not committed is never removed, so a
  record from an earlier crash reappears in every later walk, below the
  records appended since, and looks no different from the rest. (On a
  batch lane the hint also needs each `append_reserved` buffer filled
  before the next is reserved.)

What the application does with the walk (the queue only provides it):

1. Walk the lane's uncommitted iterator.
2. **Validate each record before committing it**, with a check carried in
   the payload — the application's own sequence number, or a checksum.
   Commit a record only if it passes; re-request or re-append one that
   fails.
3. Commit or skip the records that pass by your application policy. A
   record you skip, or one that failed the check, stays in the lane and
   reappears in every later walk until archiving passes it — the check
   handles it again each time. (Alternatively, record the offsets you
   discarded durably before the writer appends again, and pass over them in
   later walks.)

## Batch lanes

A batch lane has the same contract, and the library reports the batch a
crash left open:

- A crash while a batch is open — started but neither staged nor
  committed — leaves it to the rejoin, which completes it to staged: it
  writes the batch's message count from the messages it finds by their
  lengths, so the lane is framed again. It does not commit it.
  `mmapq_indexed_batch_appender_join_completed_open_batch()` reports its
  offset once: the call clears the report, and a later rejoin does not
  repeat it. The queue completed this batch to staged, not the
  application: it may lack messages the application meant to add.
- Bodies are not guaranteed in any batch after a crash, including batches
  the application staged: a crash while a message is being written can
  leave its data partly written, and the store of a batch's message count
  is not ordered after its last message's data, so a batch staged just
  before the crash can carry a partly written last message. Its count and
  every message length are complete.
- No staged or discarded batch is ever removed. The uncommitted-batches
  walk yields each of them — the batch the rejoin completed to staged, and
  every batch you staged, skipped or discarded — at every restart, until
  archiving passes them. A discarded batch comes back committable.

Run the [Rust example](https://github.com/algoteq-labs/mmapq-rs/blob/main/examples/restart.rs)
with `cargo run --example restart` from mmapq-rs, or the
[Python example](https://github.com/algoteq-labs/mmapq-py/blob/main/examples/restart.py)
with `python examples/restart.py` from mmapq-py after installing the package.
Both use temporary queues. The parent waits for its own writer to die
before releasing ID 7. Never release an ID based on inactivity alone.

In the batch example only the debit was written when the writer died.
The rejoin stages that fragment. Recovery compares the whole group with
the input log and publishes a replacement containing both debit and credit.
The example demonstrates process recovery in a disposable directory.
A persistent service must retain the journal across restarts.

What the application does at a batch restart:

1. Call `join_completed_open_batch()` first. If it reports an offset,
   record it durably as completed to staged by the queue before the
   writer appends again.
2. Walk `mmapq_indexed_batch_appender_uncommitted_batches_checked()`.
3. Validate every batch's messages before committing the batch (for
   example a message count and checksum, or the application's own group id
   and sequence numbers). Do not commit a batch the queue completed to
   staged — at this restart or an earlier one — unless that check proves it
   is the batch you meant to write.
4. Commit the batches that pass with
   `mmapq_indexed_batch_appender_commit_batch()` in your order, or skip
   them; a skipped batch reappears. Where the producer resumes — which
   group comes next — is the application's to find from what is committed
   (an example is at the end of [chapter 4](04-resequenced-commits.md)).

## The `--unset` restart procedure

A SIGKILLed writer never releases its appender ID: the lane's bit stays set
in `appender_id_pool`, and re-acquisition is refused with
`MMAPQ_EIDCONFLICT`. The supported recovery is the operator tool
**mmapq-ids** ([`tools/mmapq-ids/`](../../tools/mmapq-ids/) — the tool
README is its contract). Its module is also part of both bindings, so a
crates.io or PyPI install has it too:

| | List IDs | Release ID 7 of a dead writer |
|---|---|---|
| C (this repository) | `tools/mmapq-ids/build/release/mmapq-ids /data orders` | `… /data orders --unset 7` (after `make mmapq-ids`) |
| Python (`pip install mmapq`) | `mmapq-ids /data orders` | `mmapq-ids /data orders --unset 7`, or `mmapq.admin.release_dead_appender_id("/data", "orders", 7)` |
| Rust (`mmapq` crate) | `mmapq::admin::inspect_appender_ids("/data", "orders")` | `mmapq::admin::release_dead_appender_id("/data", "orders", 7)` |

The Python command takes the same arguments and gives the same output and
exit codes as the C tool. All of them are the same C code, and none of them
checks whether the holder is alive — the steps below apply to each.

The restart procedure:

1. **Establish that the process holding the ID is dead.** `--unset` is
   valid only then: a SIGSTOPped live process plus `--unset` means two
   writers on one lane, and the single-writer guarantee the whole commit
   protocol rests on is void. Reaping the process (or a supervisor's
   equivalent knowledge) is what establishes the precondition — the tool
   verifies nothing about ownership or liveness.
2. Work in a maintenance window: producers stopped, automatic restarts
   disabled. Clearing an active ID can let two writers into the same
   payload lane and corrupt the queue.
3. Run `--unset <id>` (or the binding call). Exit codes: 0 success, 1
   already free, 2 error. A successful release changes exactly one bit of
   exactly one file, with checked synchronous writeback — not a power-loss
   guarantee. If a release reports an error, check whether the bit was
   cleared (the tool says so; Rust `ReleaseError::bit_cleared`, Python
   `AppenderIdReleaseError.bit_cleared`) before doing anything else.
4. Restart the writer with `mmapq_indexed_queue_create_appender_with_id()`
   on its lane. The join finds the end of the lane (on a batch lane it also
   completes an open batch to staged) and commits nothing; the restart walk
   then shows what the dead process appended but never committed. What to
   do with it is the application's choice (above).

The tool is a separate build that does not link libmmapq and never opens
queue metadata — a damaged meta file does not prevent releasing a known ID.

## Corruption: detected, never repaired

On open, the recovery scan validates the committed stream and refuses with
`MMAPQ_ECORRUPT` (or `MMAPQ_ESCHEMA` for a version or geometry mismatch)
rather than risk a silent misread. A refused start never recovers to a
position inside or past the committed stream.

Recovery detects; it does not repair. The remediation is always the same:
recreate the queue, restoring any needed history from the export format
([chapter 7](07-export-import-migration.md)). Queues are transport plus
recent history; long-term data belongs in exports or a database.

### Meta files cut short by a kill, up to 0.2.x

Up to 0.2.x a queue or an appender wrote its new meta file in several steps. A
process killed in between left a file that later versions still refuse. Since
0.3.0 the file is written in one step. The library does not repair such a file,
but it can be removed by hand if nothing was written behind it.

**Stop every process that uses the queue first**, and check before you delete.

**One appender.** The killed process still holds the ID, so the first error is
`MMAPQ_EIDCONFLICT`. Release the ID with the
[`--unset` procedure](#the---unset-restart-procedure) above. If the meta file is
damaged, the ID is then refused with `MMAPQ_ECORRUPT`, or its appender opens but
listing its uncommitted messages is refused with `MMAPQ_ECORRUPT`. Other
appenders and all readers work. For ID 7 of the queue `/data/orders`:

```
cd /data/orders
ls payload_7_*
cat payload_7_* | tr -d '\0' | wc -c
```

- There are no such files, or `payload_7_0` is there and the count is 0: the
  queue holds no message of this appender, or none any more. Delete
  `appender_meta_7` and nothing else. The next appender with this ID creates it
  again.
- Anything else: messages of it may still be there. Do not delete the file. Committed messages can
  still be read, so export them and recreate the queue as above.

**The whole queue.** Every open is refused with `MMAPQ_ESCHEMA` or
`MMAPQ_ECORRUPT`, or the queue works but archiving returns
`MMAPQ_ENOTARCHIVABLE` although it was created as archivable:

```
cd /data/orders
ls header_*
cat header_* payload_* | tr -d '\0' | wc -c
```

- There are no such files, or `header_0` is there and the count is 0: the queue
  holds no message. Delete the directory and create the queue again.
- Anything else: do not delete it. If the queue still opens, export it and import
  it into a new one. If it does not, recreate it from an earlier export.
