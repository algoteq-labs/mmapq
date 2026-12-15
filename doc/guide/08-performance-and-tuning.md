# 8. Performance and tuning

## The runtime: async, sync, mixed

An `MmapqRuntime` is a background thread that maps and unmaps file regions
ahead of the hot loop, absorbing `ftruncate`, page-zeroing and
`MAP_POPULATE` costs. A header- or payload-region wrap can still block the
caller up to the queue's mapping timeout — the runtime keeps ahead
normally; it is not a guarantee of zero stalls.

- **Async** (write side): the writer offloads file extension and pre-touch
  to the mapper. Writers trigger premap at the start of each region;
  readers at the halfway point.
- **Sync**: no background thread; mapping happens on the calling thread.
  Simplest, and the right choice for the read side when latency matters
  more than throughput.
- **Mixed**: separate runtimes per direction — async for the writer, sync
  for the reader — so the reader runs without background interference.

The async mapper needs a core it can occupy: on a 1-vCPU or oversubscribed
host, wait-for-mapper loops must `sched_yield()` or the waiter starves the
mapper thread. (Why: the Anti-Pattern Ledger in the
[maintainer guide](../contributing/maintainer_guide.md).)

## Benchmarks

*Measured 2026-12-02 (0.2.1, commit `3e976c3` — code-identical to the
release apart from the version string), Intel i7-11800H,
isolcpus 5,7,9, configured as below. Each figure is the median of 6 runs.*

Single-message queue — roundtrip to echo server in external process,
async mapping, 20M iterations:

| Percentile | C (this library) |
|:-----------|------------------:|
| min (p0)   |        **184 ns** |
| p50        |        **284 ns** |
| p90        |        **332 ns** |
| p99        |        **389 ns** |
| p99.9      |       **1705 ns** |
| p99.99     |       **8461 ns** |
| p99.999    |      **15454 ns** |
| round trips/sec (closed loop) | **3.2 M** |

Batch queue — roundtrip to echo server in external process, async
mapping, 20M iterations:

| Percentile |  C (this library) |
|:-----------|------------------:|
| min (p0)   |        **225 ns** |
| p50        |        **281 ns** |
| p90        |        **344 ns** |
| p95        |        **367 ns** |
| p99        |        **425 ns** |
| p99.9      |       **1629 ns** |
| p99.99     |       **6477 ns** |
| p99.999    |      **14847 ns** |
| round trips/sec (closed loop) | **3.1 M** |

The round-trips row is iterations divided by the wall-clock time of the
measured loop, which has one round trip in flight at a time — roughly
1 / mean round-trip latency (the loop's own per-iteration cost is
included). It is not the queue's capacity: a writer that does not wait
for a reply is not bounded by it.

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
./latency_bench 20000000 1000 64 5 7 9

# Single-message, external server
rm -rf /tmp/request /tmp/response
sleep 3
./echo_server /tmp request response 7 9 &
./latency_bench 20000000 1000 64 5 7 9 --external

# Batch queue, internal server
rm -rf /tmp/request /tmp/response
sleep 3
./batch_latency_bench 20000000 1000 64 5 7 9

# Batch queue, external server
rm -rf /tmp/request /tmp/response
sleep 3
./batch_echo_server /tmp request response 7 9 &
./batch_latency_bench 20000000 1000 64 5 7 9 --external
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
measures several writer processes appending to the same queue. Each writer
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
