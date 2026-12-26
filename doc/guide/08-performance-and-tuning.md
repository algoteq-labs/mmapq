# 8. Performance and tuning

## The runtime: async, sync, mixed

An `MmapqRuntime` is a background thread that maps and unmaps file regions
ahead of the hot loop, absorbing `ftruncate`, page-zeroing and
`MAP_POPULATE` costs. A header- or payload-region wrap can still block the
caller up to the queue's mapping timeout — the runtime keeps ahead
normally; it is not a guarantee of zero stalls.

- **Async** (write side): the writer offloads file extension and pre-touch
  to the mapper. Writers trigger premap at the start of each region;
  readers at the halfway point. The mapper also keeps the pages just ahead
  of a steady writer writable, so that the kernel writing the queue files to
  disk does not stall the writer (on ext4 such a stall was 8–9 ms). It does
  not cover the first messages after a pause, or a batch held open for more
  than a few milliseconds.
- **Sync**: no background thread; mapping happens on the calling thread.
  Simplest, and the right choice for the read side when latency matters
  more than throughput.
- **Mixed**: separate runtimes per direction — async for the writer, sync
  for the reader — so the reader never waits for a mapping thread. It still
  maps on its own thread, and that can wait (see below).

Queues can share a runtime, but then they also share its waits: while the
mapper waits for a slow disk, usually milliseconds, it maps nothing for the
others. Mapping ahead absorbs that at ordinary rates. Give a queue its own
runtime when its tail must not depend on another queue's.

`regions_to_map_ahead` says how many regions the runtime prepares ahead of
each writer, poller and reader (default 2; C and Rust can set it). The disk can
hold the mapper for 5 to 15 ms while it extends a file, and a writer that
reaches a region that is not ready waits. At 4 million 128-byte messages a
second a 4 MB region lasts 8 ms, so one region ahead is not always enough and
two give 16 ms. Every further region keeps 8 MB more mapped and allocated per
writer (4 MB of headers, 4 MB of payload), and the largest value is
`ring_size - 2`, so more than two also needs a larger ring. With three writers
appending flat out, any value above 1 was 4 to 5 % slower on our machine. Up to
0.2.2 the setting had no effect: every queue used 1.

A long batch pays for the distance. Completing a batch stores its count in the
region where the batch began, and if that region has given up its place in the
ring, the writer waits until it is mapped again. That happens when a batch
touches `ring_size - regions_to_map_ahead + 1` regions or more: three with the
defaults, so with batches of more than 4 MB. Give such a queue a ring of 8.

A separate runtime does not isolate everything. While one queue prepares a
newly extended region, other threads of the process that map or unmap memory
can wait with it: for as long as the disk makes it wait, and with very large
regions (64 MB, say) for tens of milliseconds even on tmpfs. Synchronous
queues feel that most, because they map on the calling thread. It did not show
in our runs with 4 MB regions and a busy disk, but only a separate process
rules it out.

The async mapper needs a core it can occupy: on a 1-vCPU or oversubscribed
host, wait-for-mapper loops must `sched_yield()` or the waiter starves the
mapper thread. (Why: the Anti-Pattern Ledger in the
[maintainer guide](../contributing/maintainer_guide.md).)

## Benchmarks

We measured the C and Rust 0.2.2 release candidates (`8e5736c` and `7664465`) on 18 December 2026 on an Intel Core i7-11800H running Linux 6.8.0-155. Each column shows round trips between two processes using asynchronous mapping. Each figure is the median of six per-run results. Each run used 100,000 warm-up iterations followed by 20 million measured round trips with 64-byte messages.

| Metric | C single | C batch | Rust single | Rust batch |
|---|---:|---:|---:|---:|
| Minimum | 179.5 ns | 224.5 ns | 179 ns | 220.5 ns |
| P50 | 269.5 ns | 279 ns | 271 ns | 273 ns |
| P90 | 315 ns | 341.5 ns | 317.5 ns | 331.5 ns |
| P95 | 327 ns | 365 ns | 329 ns | 356.5 ns |
| P99 | 377 ns | 421.5 ns | 372.5 ns | 424.5 ns |
| P99.9 | 1,577.5 ns | 1,422.5 ns | 1,551 ns | 1,645.5 ns |
| P99.99 | 8,228.5 ns | 5,601 ns | 7,643.5 ns | 8,116.5 ns |
| P99.999 | 15,024.5 ns | 14,729 ns | 14,949 ns | 15,004.5 ns |
| Closed-loop round trips/s | 3.36 million | 3.13 million | 3.34 million | 3.23 million |

The client waits for each reply before sending the next request. The rate measures completed round trips per second of elapsed time, including loop overhead. Use the append benchmark to measure how quickly writers can feed a queue without waiting for replies.

To reproduce the setup, run the full benchmark scripts with their defaults. The client, server and client mapper ran on isolated logical CPUs 5, 7 and 9 respectively, with the performance governor and turbo enabled. The server mapper used the default setting of `-1`. The queue directory was `/tmp`. We paused for 10 seconds before each script run without waiting for a temperature threshold.

With synchronous mapping the C single-message median fell to 253 ns,
but P99.999 rose from 15.02 µs to 4.38 ms. For workloads sensitive to
rare stalls, compare the tail as well as the median.

## The benchmark method

```bash
# Full benchmark suite: single-message + batch, all modes
./scripts/bench.sh
./scripts/batch_bench.sh

# Or via make (runs the scripts above):
make bench-suite
make batch-bench-suite
```

Or run individual configurations manually:

```bash
# Single-message, internal server
rm -rf /tmp/request /tmp/response
sleep 3
./latency_bench 20000000 100000 64 5 7 9

# Single-message, external server
rm -rf /tmp/request /tmp/response
sleep 3
./echo_server /tmp request response 7 -1 &
./latency_bench 20000000 100000 64 5 7 9 --external

# Batch queue, internal server
rm -rf /tmp/request /tmp/response
sleep 3
./batch_latency_bench 20000000 100000 64 5 7 9

# Batch queue, external server
rm -rf /tmp/request /tmp/response
sleep 3
./batch_echo_server /tmp request response 7 -1 &
./batch_latency_bench 20000000 100000 64 5 7 9 --external
```

Arguments: `<iterations> <warmup> <msg_size> <client_cpu> <server_cpu> <mapper_cpu>`

Override defaults via environment variables:

```bash
BENCH_ITER=5000000 BENCH_MAPPER=11 ./scripts/bench.sh
```

`BENCH_DIR` sets the queue directory (default `/tmp`); point it at a tmpfs or
another filesystem to compare them.

### Several writers on one queue

The benchmarks above have one writer per queue. `scripts/multi_writer_bench.sh`
measures several writer processes appending to the same queue. In the default mode, each writer
appends a message carrying its id and sequence number, then polls the queue
until its own message comes back, reading the other writers' messages on the
way. One writer is the uncontended baseline; two or more add the race for the
next index and the cross-core reads of each other's entries. Every run checks
itself (each writer finds its own message at the index the append returned,
and sees every other writer's messages in order with no gaps) and fails
otherwise.

```bash
make multi_writer_bench
# writers on cores 5, 7, 9 (distinct physical cores), their mappers on core 0
bash scripts/multi_writer_bench.sh --cpus 5,7,9 --mapper-cpu 0 --ns "1 2 3"
# compare directories: one matrix column per directory
bash scripts/multi_writer_bench.sh --cpus 5,7,9 --mapper-cpu 0 --dirs "/dev/shm/mwb /var/tmp/mwb"
```

It reports, per writer count, the append time, the time until the writer's own
message is seen, how many other writers' entries a writer read per message,
and the total throughput, as medians across repeats (`--repeats`, default 3).
Every writer process has its own mapper thread, so give `--mapper-cpu` a
housekeeping core rather than an isolated one. Identical closed loops can fall
into step, which changes how often writers collide from run to run;
`--jitter` (default `"0 200"`) adds a random pause of up to that many
nanoseconds before each message to break the pattern, and the summary lists
each run so two modes are visible. `bash scripts/multi_writer_bench.sh --help`
lists every option.

`--mode rate` measures the other common shape: several producers appending at
a set rate and one consumer reading everything. Each producer follows a send
schedule given as a profile; the consumer measures every message's latency
from the time it was *scheduled* to be sent, so a producer that cannot keep up
shows as higher latency rather than as a quieter run. The report also gives
each producer's send lag (how late it actually sent), which tells a saturated
run from a slow queue.

```bash
# two producers on cores 5 and 7, the consumer on 9, the mappers on core 0
bash scripts/multi_writer_bench.sh --mode rate --ns 2 --cpus 5,7,9 --mapper-cpu 0 \
    --profile constant:rate=1M --profile poisson:rate=1M \
    --profile burst:rate=1M,size=32 --profile ramp:from=100k,to=4M,over=20s
```

| Profile | Send times (per producer) |
|---|---|
| `constant:rate=R` | evenly spaced, `1/R` apart |
| `poisson:rate=R[,seed=S]` | random gaps averaging `1/R` |
| `burst:rate=R,size=K` | `K` messages back to back, then a gap that keeps the average at `R` |
| `ramp:from=R1,to=R2,over=T[,steps=K]` | `K` equal steps (default 10) from `R1` to `R2` over `T`, reported per step |

Rates are messages per second per producer and take `k`, `M` or `G`;
durations take `ns`, `us`, `ms` or `s`. A producer waits for each scheduled
time by spinning, never by sleeping, so give every producer and the consumer
a core of its own: with fewer cores than busy processes the results measure
the scheduler, and the script warns about it.

#### Running a constant-rate sweep

Use this command to compare one and two producers at the same rate per
producer. With `--cpus 5,7,9`, one producer runs on CPU 5 and the consumer
on CPU 7. With two producers, they run on CPUs 5 and 7 and the consumer
runs on CPU 9. The example pins all background mappers to CPU 0.
Choose CPU numbers for your host. Check which logical CPUs share a
physical core with `lscpu -e=CPU,CORE,SOCKET`.

```bash
make multi_writer_bench && \
bash scripts/multi_writer_bench.sh --mode rate --ns "1 2" \
    --cpus 5,7,9 --mapper-cpu 0 --dirs "/dev/shm /tmp" \
    --size 64 --iters 5000000 --warmup 100000 --repeats 5 \
    --profile constant:rate=100k --profile constant:rate=500k \
    --profile constant:rate=1M --profile constant:rate=2M \
    --profile constant:rate=3M --profile constant:rate=4M \
    --profile constant:rate=5M
```

Read the `all` row in `summary.txt` for each profile and directory.
Multiply the requested rate per producer by the number of producers
to get the aggregate target. The achieved rate uses the first and last
actual send timestamps. A producer can fall behind and catch up within
a run, so check `lag_p99` and `late` alongside `lat_p99`. The `late` column
counts messages sent more than one microsecond behind schedule.
Latency includes that delay. Subtracting two percentiles does not
give a queue latency percentile.

To test mapper placement, repeat the same workload with only
`--mapper-cpu` changed. Keep producer and consumer placement fixed
and use a separate physical core for the comparison. Record the CPU
topology, isolation settings and filesystem for each run.

#### Append throughput

`--mode append` measures how fast several writers can publish together: each
writer appends as fast as it can, with no reader, no schedule and no clock
read per message, and the run reports messages/s and MB/s per writer and in
all. Afterwards the queue is opened again as a new instance and read back in
full: the indices must run from 0 with no gap, each writer's sequence numbers
must be complete and in order, and every payload byte must match. The last
check matters more than it looks: a defect that loses messages can leave the
indices contiguous (later appends taking the lost entries' places), and only
the per-writer sequences show it.

Each message carries a header (writer, sequence), a middle and a trailer tag
computed from writer and sequence. By default the middle is a fixed pattern
per writer, built before the timed loop, so the figures measure the queue,
not the payload generator. `--full-payload` makes the middle depend on the
sequence as well, generated inside the timed loop: slower, but it also
catches stale bytes left from an earlier message of the same writer. Use it
to hunt corruption, not to quote throughput.

On 18 December 2026, a single writer published **31.77 million messages/s**
on tmpfs and **26.14 million messages/s** on ext4. The three-writer runs
had higher aggregate throughput on ext4 in both test orders.

| Writers | tmpfs (`/dev/shm`) Mmsg/s | ext4 (`/tmp`) Mmsg/s |
|---:|---:|---:|
| 1 | 31.771 | 26.137 |
| 2 | 26.473 | 23.497 |
| 3 | 18.392 | 21.839 |

Each cell is the median of five runs in millions of messages per second
across all writers. Divide the total measured messages by the time from
the first writer's measured start to the last writer's finish. Each writer
warmed up with 100,000 messages and then appended 10 million 64-byte
messages with the default fixed middle pattern. All 30 runs passed
read-back, including the warm-up messages. Read-back time is excluded.
The ext4 rate measures publication through the page cache. It does not
measure durable writes to storage.

For a separate three-writer check, change the command below to
`--cpus 9,7,5 --ns "3" --repeats 10 --dirs "/tmp /dev/shm"` while
keeping all other options. All 20 read-backs passed. The medians were
18.349 Mmsg/s on tmpfs and 21.910 Mmsg/s on ext4. Reversing both orders
preserved the ranking on this host. The experiment does not isolate
the reason for the difference.

Both experiments used the same executable built from a clean checkout
of `8e5736c` on an Intel Core i7-11800H running Linux 6.8.0-155 with
asynchronous mapping. Writers ran on isolated logical CPUs on separate
physical cores. Their background mappers shared CPU 0. The build used
GCC 13.3.0 (Ubuntu `13.3.0-6ubuntu2~24.04.2`), `LC_ALL=C`, `NATIVE=0`
and `LTO=0`. A separate build from a Git archive produced an identical
executable. We closed the browser and let the machine settle for a minute
before testing. These rates describe this session on this host.

Run from a fresh checkout with no prior build products. Adjust the
path and CPU numbers for your machine. Choose separate physical cores
for the writers and a different core for the mapper threads. Check the
actual filesystems with `df -T /dev/shm /tmp` because both paths may use
tmpfs.

```bash
cd ~/algoteq/cqueue/mmapq

out=$(mktemp -d "$HOME/mwb-out-XXXXXXXX") && \
LC_ALL=C make CC=gcc NATIVE=0 LTO=0 multi_writer_bench && \
LC_ALL=C bash scripts/multi_writer_bench.sh \
    --mode append \
    --cpus 5,7,9 \
    --mapper-cpu 0 \
    --ns "1 2 3" \
    --size 64 \
    --region 4194304 \
    --warmup 100000 \
    --iters 10000000 \
    --repeats 5 \
    --dirs "/dev/shm /tmp" \
    --out "$out"
```

Read the `Mmsg/s all` column in `$out/summary.txt`. The same directory
contains `env.txt`, `results.txt` and individual logs under `runs/`.
The command writes outside the checkout so the output files do not
affect the Git status recorded in `env.txt`.

```bash
# File-growth stress with 64 KB regions grow the files every few thousand messages
bash scripts/multi_writer_bench.sh --mode append --region 65536 --ns 4 --repeats 10 --sync
```

`--region` sets the queue's region size (a multiple of 32 KB; the default is
4 MB). With small regions the header file, which every writer grows, is
extended far more often, which is what the stress run is for; it is not a
tuning recommendation.

## System configuration for best results

Core isolation and thread placement are the baseline for the figures above.
CPU frequency settings change the tail a great deal, at a price in median
latency; [chapter 10](10-system-tuning.md) covers each setting with its
measured effect and its cost.

1. **Core isolation** — kernel boot parameter `isolcpus=5,7,9` (or
   equivalent) to reserve cores for the client loop, server loop, and
   region mapper.
2. **VDSO clock** — use `CLOCK_MONOTONIC` (the library default) to bypass
   the syscall overhead on timing.
3. **Thread affinity** — always spawn background threads *before* pinning
   the calling thread; see Anti-Pattern D in the
   [maintainer guide](../contributing/maintainer_guide.md).
