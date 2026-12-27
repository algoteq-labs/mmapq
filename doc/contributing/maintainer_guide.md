# mmapq Maintainer's Guide

This document preserves the critical architectural insights and hard-won optimizations developed for this library.

---

## 1. The "Vertical Walk" (Header Layout)

The header layout is the "secret sauce" for low-latency concurrency. It is designed to physically separate sequential writes to eliminate CPU cache-line bouncing (false sharing).

### Logical vs. Physical Transposition
A conventional memory walk is **horizontal**: fill all words in Cache Line 0, then move to Cache Line 1. This causes immediate false sharing.

This library implements a **Vertical Walk**:
*   **Sector Index** (`index % 64`): This is the **Fast Term**. It changes on every index increment and is multiplied by the sector size in the formula to create a **512-byte (8 cache line) stride**.
*   **Word Index** (`index / 64`): This is the **Slow Term**. It shifts the 8-byte position within the line only after all 64 sectors in the block have been touched.

**The Invariant:** Sequential indices (0, 1, 2...) are physically separated by 512 bytes. They land on the same cache line only after 64 other indices have been written, at which point they are shifted by 8 bytes.

*Verification Trace (`sectorSize=64`):*
*   `index 0` -> `byte offset 0` (Line 0, Word 0)
*   `index 1` -> `byte offset 512` (Line 8, Word 0)
*   `index 64` -> `byte offset 8` (Line 0, Word 1)

---

## 2. The Alignment Contract

The payload framing uses a dense `[int32 length][payload bytes...]` format.

**The region-tail rule is one rule for every item (CAND-51e):** with ≤ 4
bytes left in a region, skip to the next region. A message keeps its length
and payload in one region; a batch count slot could fit in exactly 4 bytes
but deliberately does not use them — four zero bytes at a region end must
mean only padding, because an open batch's count slot is also zero and
recovery could not tell them apart (the rejoin wedge found by the
crash-composition suite). Wire-format details: `../reference/wire-format.md`.

**Schema version rule (0.2.0):** schema 2 is a protocol contract, not just
a layout — the wire format plus the geometry rule, the unified tail rule,
the archive-line/intent write rules, the commit slow path, the
archiver/lister rules, the join anchor, and the ID-lease precondition
(contract C0–C7 in `../reference/wire-format.md`). An implementation may write
schema 2 only if it implements the whole contract. Any later change to
the contract is a schema bump — never a silent semantic change under the
same version.

### Rationale
We deliberately avoided 8-byte message alignment (which would require a `[length][reserved]` 8-byte header and trailing padding).
1.  **Binary Compatibility**: the file format derives from Algoteq's evolved Java implementation, not upstream `tools4j/mmap`. Not supported in 0.2.0: Java-written queues are refused at open (schema_version 1); planned at schema 2. See README.
2.  **Memory Density**: No wasted padding bytes between small messages.

### The "C Rule" for Payloads
Because of the 4-byte length prefix, a message body starting at an 8-byte aligned offset (like the initial offset 64) will land at offset 68, which is **not 8-byte aligned**.
*   **Never** cast the payload pointer directly to a struct with `int64_t` or `double` fields. This will trigger UBSan "misaligned address" errors.
*   **Always** use `memcpy` to copy data into a local struct, or use an offset-based flyweight/codec.
*   Modern compilers (GCC/Clang) optimize these `memcpy` calls into unaligned-load instructions. There is **zero performance penalty** for this safety.

**Correct Implementation Pattern:**
```c
static MmapqNextMove my_handler(int64_t index, uint8_t id, const void *data, int32_t length, void *ctx) {
    MyStruct m; // Stack-aligned
    memcpy(&m, data, sizeof(MyStruct)); // Optimized to unaligned-load by compiler
    printf("Seq: %ld\n", m.sequence);
    return MMAPQ_NEXT_ADVANCE;
}
```

---

## 3. Tuning the High-Performance Baseline

To reproduce the **~280ns median round-trip** latencies, the following optimizations must be maintained:

### Static Inlining Protocol
The `region_accessor_wrap` fast-path (address range check) and `header_read` logic are implemented as `static inline` in their respective headers. This eliminates the stack-frame and branching overhead of 3+ function calls per message, saving ~40ns per round trip.

### Atomic Background Pre-Touch
A page must be present, writable and dirty before the hot thread stores to it, or the store takes a page fault. The mapping thread sees to that before a region is published (`rw_map` in `file_mapper_single_rw.c`):
*   **A region the call found the file too short for** is prepared in one pass with `MADV_POPULATE_WRITE` (Linux 5.14). If the kernel answers `EFAULT` (a store there would raise `SIGBUS`: a full disk) or `EHWPOISON`, the map fails with `MMAPQ_EIO`; the fallback would die of it. On any other failure, an older kernel included, it falls back to `MAP_POPULATE` followed by `rw_pretouch`, an atomic CAS (`0 -> 0`) on every new page, which reaches the same page state in two passes. The one-pass call holds the process's memory-map lock while it waits for the filesystem (see "Not `MADV_POPULATE_WRITE`" below). It is kept here for its throughput, because it runs once per region instead of every 4 ms: over six runs with a busy journal, no unrelated `mmap()` or synchronous append took more than 1 ms (2026-12-22).
*   **A region already long enough** gets `MAP_POPULATE` alone, except where the reservation cannot vouch for its blocks (`check_blocks`: no `fallocate`, or an earlier `EFAULT`). There it is prepared as well, because a failed map leaves the file extended and the next one would hand out the unwritable region. This finds a full disk only if the filesystem allocates in the page fault. One that allocates at writeback passes the check and loses the data without an error: with a pass-through FUSE filesystem on a full disk, 20,000 appends succeeded and none could be read after a remount (2026-12-25). Do not extend the one-pass path to these: with every region prepared, three writers on ext4 appended 17 % slower, in two sessions (2026-12-21). The likely reason, not isolated: the faults of the writers that did not extend the file spread them out, so they collide less on commits.

Measured (2026-12), round trip: removing the pre-touch raised P99 by about 300–470 ns in every mode, synchronous included; moving the CAS to the page's last word changed nothing, so its value is the page marking (accessed/dirty bits), not owning the page's first line. Measured (2026-12-22), before against after this change and the re-touch below: one writer appended 28 % faster on tmpfs (31.33 to 40.25 million messages/s) and 21 % on ext4 (24.97 to 30.20 million).

### The Order of the Runtime Thread's Work
`async_mapping_execute` serves the caller's region first, then the regions in its direction, nearest first, and looks again from the start after each one. Every wrap that leaves the fast path tells it where the caller is and which way it goes (`mmapqi_region_ring_wrap`); a writer always goes forwards, also when it steps back to store the count of a batch. Do not go back to slot order: the writer asks for region 1 just after the thread has passed its slot, and region 1 then waits for every other region asked for. With 14 ahead that was 39 ms (traced 2026-12-25). Serving at most `ring_size` requests per call keeps the re-touch and the other rings of the runtime alive.

`regions_to_map_ahead` is limited to `ring_size - 2` (`mmapqi_max_regions_ahead`): with `ring_size - 1` the region just left would be replaced as soon as the next one is entered, and a batch that crosses regions stores its count there. A ring of 2 keeps its 1.

### Header Files Are Created Ahead Too
The header mapper of a writer opens existing files only, so that a stalled writer never brings back a header file that was archived and reclaimed. Up to 0.2.2 only the commit that needed the next file created it, and the writer waited while the file was created, extended and mapped: 6 to 20 ms on ext4 (2026-12-27), every 134 million entries with the default sizes. Now the runtime thread creates it when it is asked for a region in it (`rolled_map`), under the same rule: not below `start_index`, and never over an existing file. The commit path keeps its own create, for synchronous queues and as the fallback. Because the runtime thread now reads `start_index`, the queue's meta file is closed after the rings, and leaked when that thread could not be stopped (`mmapqi_queue_region_accessor_close_writer`).

### Re-Touch Ahead of the Producer
The preparation above does not last. Writeback write-protects a page again when it writes it out, and background writeback can reach a queue file within a second of its creation. The producer's next store to that page faults, and on ext4 the fault can wait 8–9 ms for a journal commit (traced 2026-12-21: `do_wp_page`, `ext4_page_mkwrite`, `jbd2_journal_get_write_access`). So the runtime thread repeats the preparation just ahead of the producer (`async_retouch` in `region_ring.c`):
*   **`MAPPED` does not mean finished.** The runtime thread works on regions the producer is writing. It touches one word per page with a CAS (`0 -> 0`, `retouch_pages` in `region_async.c`), which writes back what it read or writes nothing, so no byte the producer stores can be lost. In C11 terms that races with the producer's `memcpy`, so that one function is excluded from ThreadSanitizer; keep it that small. Do not replace the CAS by an atomic OR or ADD of 0: Clang 18 removes a relaxed one whose result is unused, and the page stays read-only.
*   **Not `MADV_POPULATE_WRITE`**: it does the same job without touching the bytes, but it holds the process's memory-map lock while it waits for the filesystem. With ext4 frozen for 200 ms, an unrelated `mmap()` in the process waited about 180 ms behind it, and at most 3 ms behind a store or a CAS (Linux 6.8 and 6.18, 2026-12-22). Synchronous queues map on the calling thread, so they stall most. Older kernels may hold the same lock for a store's fault too; there the wait is no worse than the producer's own fault was.
*   **When**: at most every 4 ms, over the pages needed in the next 20 ms (at least 64 KB each of headers and payload, or two pages where that is more; at most 4 MB per ring), only if the producer has moved, and only in regions mapped at least 50 ms ago. The age limit keeps the cost away from the round trip: a version without it, sweeping a fixed 1 MB every millisecond, raised async P99 by 28 ns.
*   **Where it starts**: at the append position, or for the batch appender at the latest batch's first byte, because completing a batch writes its count back there.
*   **64 KB pages**: a sweep must reach the page after the producer's, so its least window is two pages (`mmapqi_retouch_min_window` in `region_ring_accessor.h`): 64 KB on 4 and 16 KB pages, 128 KB on 64 KB ones. Tested by calculation (`test_header_codec`); not yet run on a 64 KB-page kernel.
*   **Lifetime**: the ring reads the position from inside the appender. If a ring's close times out, the runtime thread may still read it, so the close leaks the appender struct together with the mapping state. The leak is deliberate; freeing it is a use-after-free.
*   **The wait moves, it does not vanish**: the runtime thread takes it inside `execute()`, and other rings on the same runtime wait with it. Accepted by owner decision, 2026-12-22. That decision covers this runtime only, not the rest of the process.
*   **Not covered**: sync mode; the first messages after a pause; commits of messages or batches well behind the latest one; a batch held open for more than about 4 ms. Both batch positions stand still while a batch is open, so the idle rule stops the sweeps until the next batch starts. Pages written out in that time fault again, for the remaining appends and for the completing write.

Measured (2026-12-22, ext4, 100,000 messages/s, writeback of the queue files forced every 250 ms), runs with a stall over 1 ms: single-message queue 5 of 6 before, 2 of 6 after; batch queue, batches of 10, 6 of 6 before, 0 of 6 after. The two single-message stalls were 6.3 and 4.9 ms and were not traced. In 12 further runs, traced, the only stall was 6 ms with the core frozen by firmware interrupts (SMIs), so the 4.9 ms one remains unexplained. With two producers and nothing forced: 5 of 6 before, 0 of 6 after.

Those runs used `MADV_POPULATE_WRITE`. The CAS replaced it after a second comparison the same day (Linux 6.8, six rounds each): appends within 1.2 % of it, round-trip P50 and P99 within 2 %, and as many runs with a stall over 1 ms (single-message 1 of 6 each, batches 0 of 6 each).

**Known cost, cause open**: in that run the async round trip against a server in another process had a slower P99.99: median 6.7 µs before this work (6.4 to 8.2), 8.7 µs with the map-time pass alone (6.5 to 9.6), 8.5 µs with the CAS as well (8.3 to 8.9). P50 and P99 did not move, nor did P99.99 with the server in the same process or with sync mapping. The map-time pass is the main suspect, not proven.

### Hardware Prefetch Stride
The `MmapqIndexedPoller` uses `__builtin_prefetch` to warm the next logical header. Because of the Vertical Walk, the stride must be **512 bytes**, not 64. Prefetching 512 bytes ahead ensures the L1/L2 cache is ready before the index increments.

### Measurement Memory Warmup
Always `memset` any large results/timestamp arrays (e.g. 160MB for 20M iterations) before measurement. This ensures the benchmark process has fully paged-in its own memory, preventing recording jitter during the clock run.

### System Configuration Requirements
To achieve deterministic sub-300ns performance on Linux:
*   **Core Isolation**: Use the `5, 7, 9` pattern. Pin the client loop to core 5, the server loop to core 7, and the background `MmapqRuntime` mapper to core 9.
*   **External Process Rule**: When running client and server in separate processes, **never** pin multiple mappers to the same isolated core. If cores are scarce, it is better to let the mappers float on the OS housekeeping cores than to oversubscribe an isolated core, which triggers disruptive Inter-Processor Interrupt (IPI) noise.
*   **Async core requirement**: the async `MmapqRuntime` mapper needs a core it can occupy. On a 1-vCPU or oversubscribed host the caller must `sched_yield()` in any wait-for-mapper loop, or the waiter busy-spins the mapper thread out of its scheduler timeslice and the mapping appears to hang (see 13a in `region_async.c` and the region-ring deregistration path). This is why `async` is not a free default (the sync-vs-async mapping shape decision, 2026-08-12 — git history).
*   **Huge Pages**: on a default system queue files get 4 KB pages. `huge_pages_hint` (MADV_HUGEPAGE) is issued after the mapping has already been populated, and tmpfs follows its own `huge=` mount option (default `never`), so the hint has no effect today. A tmpfs mounted `huge=always` does give 2 MB pages today; [chapter 10 of the guide](../guide/10-system-tuning.md) has what that measured. Moving the hint before population is not enough on its own. On a tmpfs mounted `huge=advise`, `rw_reserve()` reserves each RW region with `fallocate` before it is mapped (so a full filesystem reports ENOSPC instead of SIGBUS), and tmpfs allocates those pages there and then as 4 KB pages, whatever the hint order. On a disk filesystem whose page cache supports large folios (ext4 from Linux 6.16), hinting before populating does give 2 MB pages; that has not been measured for performance. Any change here must keep population on the mapper thread, before the region is published (Anti-Pattern C), and must keep the ENOSPC reservation.
*   **Frequency, idle and tick settings**: turbo, the uncore clock, idle states and `nohz_full` change the tail far more than the settings above; see [chapter 10 of the guide](../guide/10-system-tuning.md) for measured effects and costs.
*   **VDSO Timing**: Use `CLOCK_MONOTONIC`. Bypassing the VDSO path can add ~50-100ns of overhead per clock read.

---

## 4. The Anti-Pattern Ledger (What *Not* to Optimize)

During development, several aggressive optimizations were attempted and subsequently rolled back because they increased complexity without improving tail stability in multi-process environments.

### Anti-Pattern A: `mlockall(MCL_FUTURE)`
*   **Theory**: Use `mlockall` to guarantee zero page faults.
*   **Reality**: In multi-process IPC on non-RT kernels, this forces the kernel to track every page as "pinned," making every `mmap` call and growth event significantly heavier due to kernel-level synchronization.
*   **Why it is unnecessary**: stability is reached **without** `mlockall` by staying "quiet" and relying on user-space pre-touch.
*   **Current code status**: `mlockall` is absent from the codebase. ✓

### Anti-Pattern B: Synchronous Eager Unmapping
*   **Theory**: Call `munmap` and `close` the instant a rolled file is finished to keep the address space lean.
*   **Reality**: Triggers synchronous kernel Inter-Processor Interrupts (IPIs) to all cores. This "Stop-the-World" event (TLB Shootdown) creates 2ms+ spikes.
*   **The lazy alternative**: unmapping can be deferred; if it never happens during a benchmark, this kernel noise is never triggered.
*   **Current code status**: The `munmap` call inside `map_req_process` (`region_async.c`) is **not** an instance of this anti-pattern. It is a deliberate fused "unmap old region, map new region" single processing step for a slot transitioning directly from one valid mapping to the next. The anti-pattern is standalone eager unmapping of a region with nothing immediately following it. The dedicated `UNMAP_REQUESTED` state handles that case (triggered only at `close()` time), keeping standalone unmaps off the hot path. Do not conflate the two.

### Anti-Pattern C: Aggressive `MAP_POPULATE` — Removing It
*   **Theory**: Remove `MAP_POPULATE` from `mmap` calls to let the kernel map lazily and avoid heavy locks during mapping.
*   **Reality**: Removing `MAP_POPULATE` was tried and **made latency worse**. Without it, the kernel only allocates virtual address space during `mmap` — when the hot reader thread enters a new region for the first time it takes ~1,000 page faults synchronously on the critical path (one per 4KB page in a 4MB region).
*   **The approach**: the mapping thread populates every page before the region is published. The writer uses `MADV_POPULATE_WRITE` for regions it extends, with `MAP_POPULATE` plus the `rw_pretouch` CAS loop as the fallback; readers use `MAP_POPULATE`. See "Atomic Background Pre-Touch" in section 3.
*   **Current code status**: `MAP_POPULATE` is **present and intentional** in `file_mapper_single_rw.c`, `file_mapper_single_ro.c` and `fixed_size_region.c`. The one `mmap` without it, in `file_mapper_single_rw.c`, is followed at once by `MADV_POPULATE_WRITE` over the whole region, so it is not an instance of this anti-pattern. The background `MmapqRuntime` mapper thread absorbs all page-fault cost asynchronously, keeping the hot poll/append loop clean. Do not remove it.

### Anti-Pattern D: Early Parent Pinning (Affinity Inheritance)
*   **Theory**: Pin the main thread to its isolated core as early as possible in `main()` to ensure the process starts correctly.
*   **Reality**: On Linux, `pthread_create` inherits the parent's CPU affinity mask. If `main()` pins itself to Core 7 *before* spawning the `MmapqRuntime` mapper thread, the mapper is born hard-locked to `{7}`. If the mapper is then left "floating" (`-1`), it remains stuck on Core 7, directly preempting the hot IPC loop on every scheduler quantum (1–4ms on a non-RT kernel). The symptom is distinctive: p50–p99.99 identical to single-process results, only p99.999 exploding to 2–3ms.
*   **The Fix**: Always spawn child threads (MmapqRuntime, Echo Server, etc.) **before** pinning the main thread to a single isolated core. This ensures children inherit the full system affinity mask and can either float on housekeeping cores or be independently pinned without conflict. This ordering is already correct in `latency_bench.c` and has been applied to `echo_server.c`.

### Anti-Pattern E: File-Size Checks on the Payload Read Path
*   **Theory**: Verify `position < file size` before mapping a payload region (`check_file_size = 1` on RO payload accessors), so a corrupt header pointing past EOF returns a clean error instead of SIGBUSing the reader.
*   **Reality**: A committed header already implies readability — the writer's commit order is file extension → payload write → acq_rel header CAS, so once the header is visible the payload is written. On coherent local filesystems the check therefore only ever fires on genuine corruption. Worse, file-size visibility is **not synchronous with the data** on metadata-lagging filesystems (NFS-class attribute caching): a committed, readable message can fail `BEYOND_FILE_SIZE` against a stale size, and the region rings give up after `REGION_MAX_BEYOND_FILE_SIZE_ERRORS` spin attempts (`region_sync.c`, `region_async.c`), turning "await sync" into an immediate `POLL_ERROR`/`ETIMEDOUT` for valid data. The check also costs an `fstat` per frontier region map when tailing the writer. Tried as the C-07 fix in the 2026-10-09 audit cycle (fail-firsted, verified, then rolled back by owner decision).
*   **Rationale**: this is why the payload path deliberately skips the file-size check.
*   **Current code status**: `queue_region_accessor.c` passes `check_file_size = acc->read_only ? 0 : 1` for payload accessors — the `0` for RO is intentional. Header accessors keep the check (literal `1` in `create_ro`), where `BEYOND_FILE_SIZE` bounds re-wrap attempts on out-of-range seeks (`move_to_index`). A corrupt header pointing past payload EOF is accepted risk (SIGBUS): queues are transient — recreate. Do not add the check.

---

## 5. Metadata & Protocol Authority

The `meta` file is the sole source of the configuration contract.

### Binary Layout (64-byte Meta File)
| Offset | Type | Field | Description |
| :--- | :--- | :--- | :--- |
| 0 | int32 | schema_version | Currently version 1 |
| 4 | int32 | region_size | Power of two, typically 4MB or 64MB |
| 8 | int64 | start_index | Current logical start (atomic access) |
| 16 | int64 | max_file_size | Maximum size of a single rolled file |
| 24 | uint8 | archivable | Flag for archiving support |
| 25 | uint8 | queue_type | 0: single-message; 1: Java fixed-8 (refused by C); 2: batch |

### Engagement Rules
*   **Appender (Authoritative)**: The only component permitted to create or initialize the `meta` file. If the file exists, the appender **must** adopt the on-disk parameters and ignore its own constructor arguments.
*   **Poller/Reader (Follower)**: Pure consumers. They must open the `meta` file Read-Only and discover configuration lazily from disk.
*   **Parity**: All control files (`meta`, `appender_meta`, `id_pool`) are standardized to **64 bytes** (matching Java).
*   **Lazy Growth**: Files grow region-by-region (e.g. 4MB) only when a writer enters a new region. This eliminates the massive filesystem journaling noise caused by eager 1GB truncation.
*   **Growth only ever raises the length (invariant)**: while a queue file is in use, its length only grows; no extension may cut it back below a region that any mapper, in any process, has mapped. Queue files start at length 0 and a header file is grown by every appender of the queue, each through its own mapper and descriptor, so extensions of one file race. Until 0.2.2 `rw_extend_file_length` (`file_mapper_single_rw.c`) did `fstat` then `ftruncate(min_length)` without a lock: two mappers that read the same old length could extend in either order, and a shorter `ftruncate` landing last cut the file back. A write into the cut range then raised SIGBUS; if the range was grown again first it came back as zeros — free header slots — so the entries committed there were lost without an error and their indices were taken again by later appends (the queue ends early but shows no gap). The growth is now: an unlocked `fstat` (a file already long enough costs no lock), then `flock(LOCK_EX)`, `fstat` again under the lock, `ftruncate` only if still short, unlock. Every mapper opens its own descriptor, so the lock excludes every other mapper growing the file — whatever system calls each process may use (a first version used `fallocate` with a locked fallback; a process whose `fallocate` failed with `ENOSYS`, e.g. under a seccomp filter, could still cut back a file another had grown with `fallocate`). Growth stays sparse; `rw_reserve` allocates only the mapped range and reports `ENOSPC`, as before. Acquisition retries `EINTR`. An acquisition failure prevents growth. An unlock failure reports an error after the attempted growth. A forked child that inherited a mapper's descriptor shares its lock and is not excluded. A process running an older mmapq on the same live queue can still cut a file back: do not mix versions on a queue that is being written. Pinned by `test_rw_concurrent_growth_never_shrinks` (`test_file_mapper_single_rw.c`, hook `rw_extend_pre`): mapper A is held after its unlocked check while B grows the file further and writes a sentinel; the length and the sentinel must survive A's extension. Both an unlocked `ftruncate` and a locked one that trusts the length read before the lock fail it; keep it.
*   **Growth lock lifetime**. Each independent open has its own lock owner. Under exclusive access the second length check sees all completed cooperating extensions, so a successful truncate can only increase the length. This argument covers safety, not progress after a failed unlock. If the failure leaves the lock held, a sufficient-length retry can succeed while a peer still waits for growth. Quiesce users and tear down the affected mapper through normal shutdown. Close all inherited copies as well. Do not resume inherited mappers after fork or close a descriptor underneath an active mapper. The two-mapper growth test does not establish automatic recovery from an unlock failure.
*   **Permissions**: Standardized to **`0664`** (files) and **`0775`** (directories) for seamless cross-process and cross-language access.

### Confirmed Shutdown Handshake
To ensure clean exits in separate processes or languages, the following handshake must be implemented in all peers:
1.  **Client**: Sends a message with `sequence = 0` (SHUTDOWN_SEQ).
2.  **Server**: Receives `0`, sets internal shutdown flag, and **echoes the message back** to the response queue.
3.  **Client**: Spin-waits for the echoed `0` response (with a 1-2s safety timeout).
4.  **Result**: Confirms the server has processed the command and started its own cleanup. This prevents unmapping files while a peer is still touching them.

---

## 6. Build & Verification

### Running the suites
`scripts/test.sh` runs the C suites in parallel, as many at a time as there
are CPUs (those the process may use, capped by a cgroup CPU quota such as a
container's `--cpus`); `MMAPQ_TEST_JOBS=N` sets the number, and
`MMAPQ_TEST_JOBS=1` runs them one after another. Output is printed
in suite order either way. Suites use fixed paths under `/tmp`: every suite
must use its own names (no path may be shared between two suites), and only
one `test.sh` may run at a time on a machine. A suite that runs in the
normal and the release loop uses the same paths in both, so those two runs
never overlap; `test_crash_composition`, the longest suite, uses a
per-process directory (`/tmp/mmapq_cc_<pid>`) so that its two runs can. A
run killed before it cleans up leaves that directory behind; the suite's next
run removes the directories of processes that no longer exist.

### ThreadSanitizer (TSAN) Workaround
TSAN has a known conflict with `mmap` on some kernels (`unexpected memory mapping`). To verify logic races without mapping failures, run with ASLR disabled:
```bash
setarch $(uname -m) -R ./scripts/test.sh --tsan
```

### Regression Benchmarking
The sub-300ns baseline was verified using:
```bash
./latency_bench 20000000 100000 64 5 7 9
```
Always use at least 20M iterations to ensure all regions are mapped and the system has reached steady-state thermal/power levels.

## 7. Cross-Repo Gates and Toolchain Requirements

The gate scripts live in `mmapq/scripts/` and `mmapq-py/scripts/`. Whether a
gate is **local** (runs from a bare `mmapq` clone) or **cross-repo** (needs the
sibling `mmapq-rs` / `mmapq-py` trees) is derived from its declared inputs, not
hand-maintained:

```bash
bash mmapq/scripts/check_gates_fail_closed.sh --list-registry
```

**Deliberate decision:** `check_readme_examples.sh` compiles the Rust README
against the real crate, so `check_sync.sh` — the everyday pre-commit command for
a zero-dependency C library — requires **gcc, python3, and a Rust toolchain
(`cargo`)**. This was a deliberate choice over the alternative (skipping the
Rust arm, which would let the README's Rust examples rot unverified). If a
host lacks `cargo`, the gate reports a hard `FAIL` naming the cause; the
`MMAPQ_SKIP_RUST_GATE=1` and `MMAPQ_SKIP_PYTHON_GATE=1` opt-outs are counted
(`GATE_SKIP`) and must be zero in CI. The correct escape valve if this ever
bites is to split `check_sync.sh` into a fast local subset and a full
cross-repo suite — not to weaken or silently skip an arm.

The opt-out cannot silently reduce coverage: the meta-gate detects it
structurally. When the Rust arm is skipped, the `mmapq-rs/Cargo.toml` input
test stops testing anything and the meta-gate immediately reports
`FAIL: exited 0 when input 'mmapq-rs/Cargo.toml' was absent`. That is the
expected, correct behaviour — not a regression. The `GATE_SKIP == 0` CI
assertion is belt-and-braces on top of this, not the primary defence.

Run cross-repository checks from the workspace root so the sibling paths
resolve. Both wrappers run `c/scripts/check_binding_coverage.sh` from the
wrapper root with an explicit repository argument (`--rust .` or
`--python .`). That check supports a standalone wrapper checkout.

## 8. Borrowed Mapping Lifetime and Capacity

Each reader and poller owns its payload accessors. A yielded pointer remains
valid until its accessor advances, repositions, or closes; callers must not
retain it across those operations. Background premap requests exclude the
current ring slot, and a mapped slot is not replaced without a new request.
The Rust wrapper enforces this boundary through exclusive reader and lending
cursor borrows, not runtime pins or reference counts.

`RegionAccessor.fast_path_end` is the exclusive absolute fast-path boundary,
which may be a premap trigger rather than the end of the mapping.
`mapped_capacity` is the available mapped length from `active_base`. Never use
the premap trigger as `Buffer.capacity`: valid payloads can cross that trigger
without crossing a mapping boundary. The immutable 32-bit `region_size` and
32-bit `mapped_capacity` replace the size callback slot, retaining a 64-bit
`fast_path_end` and the 64-byte accessor layout on supported 64-bit targets.
No mapping state transitions or atomic orderings change for this correction.

## 9. Releasing

A release is three tags, pushed in order and all named `vX.Y.Z`: tag this
repo first, on the commit that both wrapper gitlinks point at, then
`mmapq-rs`, then `mmapq-py`. Tag rulesets restrict updates, deletions and
force pushes on `v*` in all three repos.

Each wrapper's `Release` workflow (`.github/workflows/release.yml`) runs on
a `v*` tag push or a manual dispatch. It runs the packaging gate first
(`scripts/check_package.sh`, the sdist and wheel checks); on a tag it additionally
verifies that the package version, `MMAPQ_VERSION_STR` in
`c/include/mmap_platform.h`, the `c/` gitlink and main-branch ancestry all
agree with the tag before anything is published. A tag push waits for a
required reviewer's approval in the `release` environment; that approval is
the only manual gate. Publishing uses trusted publishing (OIDC) — no
registry token is stored in any repo, environment or secret.

Before the first real release through a workflow, rehearse it from `main`
(Actions → Release → Run workflow). The Rust rehearsal is a
`cargo publish --dry-run`: the token exchange rehearses the
trusted-publisher configuration and the token is never used. The Python
rehearsal uploads to TestPyPI under a fresh `.dev<run id>` version and
smoke-tests installing that version from the registry.

Dispatch the rehearsal from a branch, never from a tag: a dispatch runs the
workflow file of the ref it was started on, and on a tag ref the publish
conditions hold. The first step of both workflows
(`.github/release_ref_guard.sh`) refuses a dispatch on any tag before
anything is built; only a pushed `v*` tag publishes. Its self-test runs in
each wrapper's package CI job.

A release bump changes every version location together, in the same commit
per repo:

- `include/mmap_platform.h`: `MMAPQ_VERSION_STR` (and the
  `MMAPQ_VERSION_MAJOR/MINOR/PATCH` defines above it).
- `mmapq-rs/Cargo.toml`: `version`; then edit the one `version` line of
  the `mmapq` package in `mmapq-rs/Cargo.lock` by hand and prove it with
  `cargo metadata --locked --offline`. Do not use `cargo update -p mmapq`:
  with cargo 1.97 or later it also rewrites the lock file from format v3
  to v4 (if that move is wanted, make it deliberately, in its own commit).
  The `Package (crate)` CI job runs `--locked`, so a stale lock fails CI on
  the bump commit itself.
- `mmapq-py/src/mmapq/_version.py`: `__version__` — the single source; the
  Python manifest reads it statically.

`CMakeLists.txt` `VERSION` has no suffix and follows the same triple.

The package READMEs are what crates.io, docs.rs and PyPI render, so their
links into the three repositories must not move after a release. The same
bump commit runs `scripts/pin_readme_links.sh` from the workspace root:
`bash mmapq/scripts/pin_readme_links.sh vX.Y.Z` in the release (freeze)
commit, and `bash mmapq/scripts/pin_readme_links.sh main` in the first dev
bump after it. Never edit those links by hand. `check_published_urls.sh`
refuses a README whose links do not match the versions: a dev version
(`-dev`, `.dev0`) requires `main`, a release version requires exactly its
own tag, and the three version strings must agree.
