# 10. System tuning

mmapq's hot path is a few hundred nanoseconds of cache-line traffic between
cores. At that scale the operating system and the CPU's power management
decide most of the tail: a timer interrupt, a page fault or a clock change
costs more than the queue operation itself. This chapter lists the settings
that were measured to matter, what each one costs, and how to check that it
took effect.

Every setting here is machine-wide and has a price — power, heat, a slower
median, a reboot. Measure on your own machine before and after; the numbers
below are from one machine and are not a promise for yours.

**Reference machine:** Intel Core i7-11800H (8 cores, 16 threads), Linux 6.8,
`isolcpus=5,7,9`, client on core 5, server on core 7, region mapper on core 9,
64-byte messages, queue directory on the root filesystem (`/tmp`).
Figures are medians of repeated runs of `scripts/bench.sh` unless a sentence
says otherwise. Some effects were measured only with an instrumented
ping-pong benchmark used in a longer investigation of the queue's tail; the
text says so where that is the source.

## Quick reference

| Setting | Effect on the reference machine | Cost | Use when |
|---|---|---|---|
| [Core isolation and pinning](#1-cores-and-threads) | baseline for every figure in this guide | cores taken from the OS | always |
| [Async writer](#2-runtime-mode-async-sync-mixed) | keeps region changes off the hot thread | one core for the mapper | a writer's tail matters |
| [Governor `performance`](#3-cpu-frequency-intel) | small with turbo on | power | always on the queue cores |
| [Turbo off + uncore pinned](#3-cpu-frequency-intel) | P99.9 and above drop sharply (P99.99 about halves) | P50 +47 %, P99 +~100 ns, throughput −30 % | the far tail matters more than the median and P99 |
| [`nohz_full`](#4-timer-tick-nohz_full) | no consistent benefit; worse with default settings | reboot | not recommended on this evidence; measure your own case |
| [Deep idle states off](#5-idle-states) | fewer rare multi-µs stalls | power, heat | after the lines above, if still needed |
| [Larger regions](#6-region-size) | fewer TLB-shootdown interrupts, lower far tail | memory per mapped region | far tail matters, memory is plentiful |
| [2 MB pages](#7-page-size-and-the-queue-directory) | faster synchronous mode; mixed elsewhere | volatile directory | transient queues only; measure first |

## Measured effect (`scripts/bench.sh`)

Medians of 3 runs per row, configurations rotated within each set; governor
`performance` on cores 5, 7 and 9 in every row. *Default* = turbo and uncore as
the OS leaves them; *quiet* = turbo off and uncore pinned at its top speed
(section 3). The `nohz_full` rows are from a boot with `nohz_full=5,7,9`. A
second set of three runs per configuration on the same boot as the rows
without `nohz_full` agreed closely (for example internal P99.99 5.3 vs 6.1 µs
default, 2.9 vs 3.1 µs quiet). Round trip, ns.

Internal server:

| Configuration | P50 | P99 | P99.9 | P99.99 | P99.999 | round trips/s |
|---|---|---|---|---|---|---|
| default | 271 | 366 | 1,661 | 6,097 | 14,897 | 3.35 M |
| quiet | 397 | 470 | 1,315 | 3,082 | 5,794 | 2.37 M |
| default + `nohz_full` | 268 | 364 | 4,146 | 9,327 | 15,256 | 3.36 M |
| quiet + `nohz_full` | 398 | 471 | 721 | 4,322 | 8,990 | 2.35 M |

External server, async:

| Configuration | P50 | P99 | P99.9 | P99.99 | P99.999 | round trips/s |
|---|---|---|---|---|---|---|
| default | 270 | 371 | 1,540 | 8,262 | 15,220 | 3.36 M |
| quiet | 398 | 470 | 805 | 3,173 | 4,526 | 2.35 M |
| default + `nohz_full` | 271 | 366 | 1,341 | 7,453 | 15,017 | 3.34 M |
| quiet + `nohz_full` | 398 | 470 | 780 | 4,439 | 14,825 | 2.35 M |

External server, sync:

| Configuration | P50 | P99 | P99.9 | P99.99 | P99.999 | round trips/s |
|---|---|---|---|---|---|---|
| default | 255 | 354 | 664 | 5,062 | 4,391,581 | 2.79 M |
| quiet | 397 | 466 | 714 | 2,824 | 7,442,773 | 1.79 M |
| default + `nohz_full` | 256 | 370 | 896 | 8,566 | 4,541,244 | 2.71 M |
| quiet + `nohz_full` | 398 | 467 | 680 | 930 | 7,568,977 | 1.78 M |

Reading the tables: the quiet configuration trades the median and P99 (both
worse) for everything from P99.9 up (better, P99.99 roughly halved). In
synchronous mode it also makes the rare region-change stalls longer
(P99.999 4.4 → 7.4 ms). `nohz_full` shows no consistent benefit.

## 1. Cores and threads

- **Isolate the queue cores** with the kernel parameter `isolcpus=` (for
  example `isolcpus=5,7,9`) and pin the writer, the reader and the region
  mapper to them, one thread per core.
- **One mapper per isolated core.** Never pin several mapper threads (for
  example one per process) to the same isolated core: the oversubscribed core
  generates inter-processor interrupt noise. If cores are scarce, let mappers
  float on the housekeeping cores rather than share an isolated one.
- **Create threads before pinning.** A thread inherits its creator's CPU
  affinity. Start the `MmapqRuntime` mapper (and any other helper threads)
  first, then pin the calling thread; otherwise the mapper is born on the hot
  core and preempts it every few milliseconds — visible as a P99.999 of
  2–3 ms with everything below it unchanged.
- **The async mapper needs a core it can occupy.** On a one-vCPU or
  oversubscribed host, any loop that waits for the mapper must
  `sched_yield()`.

## 2. Runtime mode: async, sync, mixed

[Chapter 8](08-performance-and-tuning.md#the-runtime-async-sync-mixed)
describes the modes. The tuning-relevant difference is where a region change
is paid:

- **Async:** the mapper thread extends the file, maps the next region with
  `MAP_POPULATE` and pre-touches its pages ahead of time. The hot thread only
  switches pointers.
- **Sync:** the calling thread does that work itself when it crosses into a
  new region (4 MB by default): it unmaps the old region and maps and
  populates the new one; a writer also extends the file and pre-touches every
  page. In the bundled
  benchmark's synchronous mode (both sides synchronous) this shows as
  P99.999 of about 4.4 ms (7.4 ms with turbo off), while P99 and below stay
  close to async.

Use an async runtime for any writer whose tail matters. A synchronous reader
is a reasonable choice when it should run without background interference
(the *mixed* setup in chapter 8).

## 3. CPU frequency (Intel)

Three settings interact: the **governor** (how the OS asks for core speed),
**turbo** (speeds above the base clock) and the **uncore clock** (the shared
cache and the ring that carries cache lines between cores — every mmapq
message crosses it).

What was measured:

- With turbo on, the uncore clock does not stay at a pinned speed. On the
  reference machine it averaged about 9 % below any pinned level, even far
  below its maximum, and pinning it changed nothing in the latencies.
- With turbo off and the uncore pinned at its top speed, the uncore held that
  speed and the rare stalls of a few microseconds that make up the far tail
  almost disappeared (about 40× fewer than with default settings, in the
  instrumented benchmark). With `scripts/bench.sh`, P99.99 roughly halved in
  every mode; the median rose by about 47 % and P99 by about 100 ns, because
  the cores no longer run above base clock (see the tables).
- Turbo off with the uncore left free is worse: the uncore then drops to a low
  average speed, the median more than doubles and the stalls become about
  three times more frequent.
- The governor made little difference while turbo was on.

How to set it (as root; none of it survives a reboot):

```bash
# governor on the queue cores
for c in 5 7 9; do echo performance > /sys/devices/system/cpu/cpu$c/cpufreq/scaling_governor; done

# turbo off (intel_pstate; with acpi-cpufreq use /sys/devices/system/cpu/cpufreq/boost = 0)
echo 1 > /sys/devices/system/cpu/intel_pstate/no_turbo

# uncore pinned at its top speed (needs the intel_uncore_frequency driver)
d=/sys/devices/system/cpu/intel_uncore_frequency/package_00_die_00
cat $d/initial_max_freq_khz > $d/max_freq_khz
cat $d/initial_max_freq_khz > $d/min_freq_khz
```

Check that the uncore pin holds while the queue is busy — reading the limits
back is not enough. Where the kernel exposes the uncore clock counter (event
names differ between CPU generations; run as root):

```bash
perf stat -a -e uncore_clock/clockticks/ -- sleep 1   # count / 1e6 = average MHz over the second
```

To undo: write back the values you found (`no_turbo` 0, the uncore
`min_freq_khz`/`max_freq_khz` from `initial_min_freq_khz`/`initial_max_freq_khz`,
the previous governor).

## 4. Timer tick: `nohz_full`

With `nohz_full=5,7,9` on the kernel command line, a core that runs a single
thread stops taking the periodic timer interrupt (a residual tick of about
once a second remains). In the instrumented benchmark, combined with the
quiet configuration of section 3, this removed roughly one slow round trip
per tick and gave its lowest far tail.

The shipped benchmark does not confirm that (see the tables): with default
settings `nohz_full` made P99.9 and P99.99 worse in internal and sync mode;
with the quiet configuration it helped the synchronous mode's P99.99 but made
P99.99 and P99.999 worse in internal and async mode. Why the two benchmarks
differ is not known, and these rows come from a single boot. On this
evidence `nohz_full` is not a recommendation; if you try it, measure your
own workload with and without it.

```bash
# /etc/default/grub: add nohz_full=5,7,9 next to isolcpus=5,7,9 in GRUB_CMDLINE_LINUX_DEFAULT
sudo update-grub && sudo reboot
cat /sys/devices/system/cpu/nohz_full        # expect 5,7,9
grep LOC /proc/interrupts                    # the queue cores' count should barely move while running
```

The kernel needs `CONFIG_NO_HZ_FULL` (the standard Ubuntu kernel has it). A
core with more than one runnable thread (for example two mappers) keeps its
tick.

## 5. Idle states

Disabling idle states deeper than C1 on all cores roughly halved the number
of slow round trips in the instrumented benchmark (turbo on, uncore free). It
barely changed the median and did not remove the stalls that section 3
removes. Why idle states on other cores affect the queue cores is not known.

```bash
for f in /sys/devices/system/cpu/cpu*/cpuidle/state*/; do
  case "$(cat $f/name)" in POLL|C1|C1_ACPI) ;; *) echo 1 > $f/disable ;; esac
done
```

Costs power and heat on every core. Not persistent; write 0 to undo.

## 6. Region size

`region_size` is fixed when the queue is created; 4 MB is the default and is
right for almost everything (see [chapter 2](02-single-message-queue.md)).
Each region change unmaps a region, which interrupts the other cores of the
process (a TLB shootdown). In the instrumented benchmark, 16 MB regions
halved those interrupts on the client and server cores and lowered P99.99 by
roughly 15–20 %; the rare multi-µs stalls of section 3 did not change. The
cost is memory: every mapped region in a ring is four times larger, and a
synchronous region change (section 2) takes correspondingly longer.

## 7. Page size and the queue directory

- **Pick the directory for durability first.** `/dev/shm` is volatile, and
  `/tmp` may be cleared at reboot; see the
  [persistence contract](../reference/persistence-contract.md).
- **Huge pages.** The library asks for transparent huge pages on its mappings,
  but on a default system queue files still get 4 KB pages: tmpfs follows its
  own `huge=` mount option (default `never`), and the hint currently arrives
  after the pages are already populated. A tmpfs mounted `huge=advise` and a
  disk filesystem give 4 KB pages too. A queue directory on a tmpfs mounted
  with `huge=always` does get 2 MB pages. Measured with `scripts/bench.sh`
  (`BENCH_DIR` on that tmpfs, against the same tmpfs mounted `huge=never`;
  medians of 3 runs, turbo on, uncore free):

  | Mode | `huge=never` | `huge=always` |
  |---|---|---|
  | Synchronous, round trips/s | 2.85 M | 3.37 M (+18 %) |
  | Synchronous, P99 | 375 ns | 353 ns |
  | Synchronous, P99.999 | 3.75 ms | 0.79 ms |
  | Async and internal, round trips/s | — | within 2 % |
  | Internal, P99.9 | 1,658 ns | 2,047 ns (worse) |

  The synchronous writer maps each new region on its own thread, and 2 MB
  pages make that much cheaper. Only for transient queues, and measure your
  own workload first.

## 8. Not measured

These are common low-latency recommendations that have not been measured with
mmapq; treat them as untested here:

- keeping the queue cores' SMT siblings idle or offline;
- steering device interrupts away from the queue cores (`irqbalance` bans,
  `/proc/irq/*/smp_affinity`);
- real-time kernels and scheduling classes;
- AMD processors, server parts with several dies, ARM64 — their turbo and
  uncore behaviour differs, and section 3 may not carry over.

`mlockall` is known to make things worse, not better; see the maintainer
guide's anti-pattern ledger.

## How this interacts with the header layout

The header layout's measured advantage over simpler layouts shows in the
tail and depends on these settings: in the instrumented benchmark, with
turbo off and the uncore pinned, the layouts measured nearly the same. See
[the header layout design](../design/header_layout_design.md).
