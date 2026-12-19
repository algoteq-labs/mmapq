# mmapq 0.2.2 release notes

## Upgrade all processes together

**Do not run an older mmapq and 0.2.2 against the same live queue.**
Stop every process using the queue, update the C library and any Rust or
Python applications that embed it, then restart. A stopped 0.2.1 queue
needs no migration. The queue format remains at schema version 2 and the
public C signatures and structure layouts are unchanged.

## Concurrent file growth could lose committed messages

- **Fix, with disclosure:** with two or more appenders on one queue, growing a queue file could cut it
  back (`fstat` + `ftruncate` raced between mappers). Symptoms: an appender or its mapper thread killed
  by SIGBUS, or — with no error — committed messages lost, their indices reused by later appends, so the
  queue ends early with no gap. Every earlier release is affected. It needs two appenders growing the
  same file in parallel; how often it fires depends on machine and storage (in testing: always on a
  2-CPU VM with a virtual disk, now and then on 4-CPU ARM CI runners, not in 5 runs on a 13-CPU laptop
  with NVMe). Files now grow under `flock` with the length read again under the lock, in every process.
  Do not run an older mmapq and 0.2.2 against the same live queue.

The observations above describe the original reproducer. A successful
test on one machine does not rule out the race. An older process can
still truncate a file because it does not take the growth lock.
A mapper that finds enough space already skips the lock.

Upgrading prevents this race from recurring. It cannot restore lost data.
If you ran concurrent appenders, compare each writer's application
sequence numbers with an independent record where available. Consecutive
queue indices alone cannot establish that every message survived.

## Archiving and error handling

- Forward archiving now reads the tail once for its live-header pass.
  A stream of new commits cannot keep extending that pass. The same
  bound applies to the live-header scan used by `archivable_files` and
  `reclaim_files`. File discovery scans the queue directory for file
  names instead of probing every historical file index. It matches the
  names the queue writes and does not check each target, so a dangling
  symbolic link with a queue file name is listed, and reclamation removes
  the link. Keep only library-created files in the queue directory.
  Variable-size single-message queues and batch queues also scan for
  writer IDs.
  Reclamation can repeat the listing as its output buffer grows.
  Work depends on the live headers and the files present.
- A directory read failure now returns `MMAPQ_EIO` (−10) instead of a
  partial listing. A missing queue directory still yields zero. Listing
  and reclamation also report `MMAPQ_ENOMEM` for allocation failure.
  This includes failures opening queue or writer metadata before
  the listing starts. Treat a failure separately from a successful empty result.
  A directory and queue name whose path exceeds 4095 bytes returns
  `MMAPQ_EIO` (as the system's `ENAMETOOLONG` would). Previously the
  truncated path could read as a missing queue and yield zero.
- Archivers and listers open `archive.lock` read-only. They request mode
  `0664` on creation, subject to the umask. Different users can share the
  lock if permissions allow. Restrict access to the queue directory.
  Anyone able to open the lock file for reading can hold up archiving.
- An I/O error (`MMAPQ_EIO`) during metadata initialisation no longer
  permanently disables the handle. Fix the underlying problem and retry.
  Schema mismatch and corruption still stop initialisation.

## Recovering a writer after a crash

Each queue has 256 writer IDs. A clean close frees an ID. A crash leaves
it claimed. **Confirm the owner has died and prevent a concurrent restart**
before releasing an ID. Releasing a live writer's ID can corrupt its lane.

Build the operator tool with `make mmapq-ids`. The same inspection and
release functions are available in
`tools/mmapq-ids/include/mmapq_appender_id_admin.h`. If a release fails,
check the `released` output before retrying. The bit may already be clear.

The Rust crate exposes `mmapq::admin`. Python exposes `mmapq.admin` and
installs the `mmapq-ids` command. Both repositories include a restart
example that checks staged payloads before publishing a replacement
group. See [Crash and restart](guide/05-crash-and-restart.md).

## Performance against 0.2.1

On 18 December 2026 we measured the C (`8e5736c`) and Rust (`7664465`)
release candidates on an Intel Core i7-11800H running Linux 6.8.0-155.
The client waited for each reply. Each cell shows the median of six
per-run round-trip P50 values in nanoseconds for 64-byte messages.
We alternated version order and used 100,000 warm-ups and 20 million
measured iterations per run on `/tmp`.

| Queue | Mapping | 0.2.1 (ns) | 0.2.2 candidate (ns) |
|---|---|---:|---:|
| C single | Internal | 270 | 270 |
| C single | External async | 270 | 269.5 |
| C single | External sync | 254 | 253 |
| C batch | Internal | 280 | 280 |
| C batch | External async | 280 | 279 |
| C batch | External sync | 271 | 270 |
| Rust single | Internal | 270 | 269 |
| Rust single | External async | 271 | 271 |
| Rust single | External sync | 256 | 256 |
| Rust batch | Internal | 283 | 282 |
| Rust batch | External async | 272 | 273 |
| Rust batch | External sync | 259 | 260.5 |

The largest increase was 1.5 ns for Rust batch with external synchronous
mapping. All seven C hot loops (append, busy and idle poll, read, batch
append, batch poll, batch read) executed the same number of instructions
per call as in 0.2.1, counted with Callgrind on the release candidate. The
harness is the reviewers' release check and is not shipped in the
repository. File growth takes a lock only when extending a file,
so steady-state measurements do not describe the cost of growth.

In a separate C append test without a concurrent reader, one writer
published 31.771 million messages/s on tmpfs and 26.137 million on ext4
(medians of five runs, 64-byte messages). Each run ended with a full
read-back. The ext4 figure measures publication through the page cache.
It does not measure durable writes. See [Performance and tuning](guide/08-performance-and-tuning.md)
for percentiles, multi-writer results, CPU placement and reproduction steps.

## Build, tools and documentation

- Make tracks header changes. The Python build recompiles the extension.
  Set `MMAPQ_TEST_JOBS` to control parallelism in the C test suites.
- C and Rust latency scripts pass `BENCH_DIR` to the client as well as
  the server. `scripts/multi_writer_bench.sh` adds rate-controlled loads
  and full-speed append with sequence and payload checks. Use `--region`
  to vary region size and `--full-payload` to vary the middle bytes by
  sequence number inside the timed loop when looking for corruption.
  The driver supervises its children and stops the run if one dies.
- `mktsim` reports the file and offset for fatal SIGBUS or SIGSEGV.
  Its gateway rejects malformed gap records such as negative offsets or
  a lane ID of 256. It rejects records before a lane marker and append
  sequences beyond the possible arrival window. Failure to open a gap log for a reason other than
  a missing file now exits with status 2.
- See [copying a stopped queue](reference/guarantees.md)
  and [system tuning](guide/10-system-tuning.md). The guide revises the huge-page
  advice and the explanation of header layout using measurements.
  Release builds check that package README links point to the release tag.
