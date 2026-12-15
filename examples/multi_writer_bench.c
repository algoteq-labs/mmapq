/*
 * multi_writer_bench.c — multi-writer self-loop benchmark.
 *
 * N writer processes share ONE indexed queue. Each writer, in a tight loop:
 *   1. appends a message carrying its writer id and sequence number (timed: "append");
 *   2. polls the same queue until its own message appears, skipping (and checking)
 *      the other writers' messages on the way;
 *   3. starts the next message. Step 1 to the end of step 2 is "iter".
 *
 * N = 1 is the zero point (append + poll on one core, no contention). N >= 2 adds
 * the race for the next header index and the cross-core reads of the other
 * writers' entries. Every writer checks that its own messages come back complete,
 * in order and at the index append returned, and that each other writer's messages
 * arrive gap-free and in order; any violation is an error and the run exits 1.
 *
 *   multi_writer_bench --n N --dir D [--iters I] [--warmup W] [--size S]
 *                      [--cpus c0,c1,..] [--mapper-cpu M] [--sync] [--label L] [--jitter-ns J]
 *
 * Every writer is its own process with its own mapper thread (async mode). Put
 * the writers on distinct physical cores and give --mapper-cpu a housekeeping
 * core, not an isolated one: N mappers share it.
 *
 * --jitter-ns J: before each iteration, spin a uniformly random 0..J ns (per-writer xorshift,
 * seeded from the writer id). It breaks the phase-locking of identical closed loops, so the
 * collision rate stops depending on luck and builds can be compared. The spin is outside
 * both timings; throughput includes it.
 *
 * On x86-64, times are TSC cycles converted with a frequency calibrated at start
 * (the TSC must be invariant: constant_tsc + nonstop_tsc). Elsewhere they come
 * from the monotonic clock (mmapq_monotonic_nanos), which adds its own read cost
 * to every sample. Each writer only subtracts its own timestamps, so no
 * cross-core clock comparison is involved.
 *
 * Self-check canary: build with -DMW_CANARY_SKIP_SEQ; the run must report errors and exit 1.
 *
 * Output: human-readable table plus one machine-readable "RESULT" line per writer
 * and a "TOTAL" line (consumed by scripts/multi_writer_bench.sh).
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "runtime.h"
#include "mmap_platform.h"
#include "indexed_queue.h"
#include "indexed_appender.h"
#include "indexed_poller.h"
#include <errno.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#if defined(__x86_64__)
#include <x86intrin.h>
#endif

#define MAX_WRITERS  16
#define MSG_MAGIC    0x4D57424Du   /* "MWBM" */
#define SKIP_BUCKETS 5             /* 0, 1, 2, 3, 4+ foreign entries per iteration */

typedef struct {
    uint32_t writer;
    uint32_t magic;
    uint64_t seq;
} MsgHdr;                          /* first 16 bytes of every message; read with memcpy */

typedef struct {
    int      cpu;
    int64_t  iters;
    double   app_ns[6];            /* p50 p90 p99 p99.9 p99.99 max */
    double   it_ns[6];
    int64_t  skip[SKIP_BUCKETS];
    double   skipped_per_iter;
    double   elapsed_ns;
    int64_t  errors;
    char     first_error[160];
} WriterResult;

typedef struct {
    atomic_int   created;
    atomic_int   ready;
    atomic_int   go;
    atomic_int   failed;
    WriterResult res[MAX_WRITERS];
} Shared;

typedef struct {
    uint32_t me;
    int      n;
    uint64_t expect_seq;
    int64_t  expect_index;
    uint64_t last_seq[MAX_WRITERS];
    int64_t  skipped;
    int      found;
    int64_t  errors;
    char    *first_error;
} PollCtx;

static double g_cycles_per_ns;

static inline uint64_t xorshift64(uint64_t *s)
{
    uint64_t x = *s;
    x ^= x << 13; x ^= x >> 7; x ^= x << 17;
    return *s = x;
}

/* tsc() — the sample clock: TSC cycles on x86-64, nanoseconds elsewhere. */
static inline uint64_t tsc(void)
{
#if defined(__x86_64__)
    unsigned aux;
    return __rdtscp(&aux);
#else
    return mmapq_monotonic_nanos();
#endif
}

/* calibrate_tsc — sample-clock ticks per nanosecond (1.0 off x86-64). */
static double calibrate_tsc(void)
{
#if !defined(__x86_64__)
    return 1.0;
#endif
    struct timespec a, b;
    clock_gettime(CLOCK_MONOTONIC_RAW, &a);
    uint64_t t0 = tsc();
    struct timespec req = { 0, 200 * 1000 * 1000 };
    nanosleep(&req, NULL);
    clock_gettime(CLOCK_MONOTONIC_RAW, &b);
    uint64_t t1 = tsc();
    double ns = (double)(b.tv_sec - a.tv_sec) * 1e9 + (double)(b.tv_nsec - a.tv_nsec);
    return (double)(t1 - t0) / ns;
}

static void note_error(PollCtx *c, const char *fmt, uint64_t a, uint64_t b, uint64_t d)
{
    if (c->errors++ == 0)
        snprintf(c->first_error, 160, fmt, (unsigned long long)a, (unsigned long long)b,
                 (unsigned long long)d);
}

static MmapqNextMove on_msg(int64_t index, uint8_t appender_id, const void *data,
                            int32_t length, void *ctx)
{
    (void)appender_id;
    PollCtx *c = (PollCtx *)ctx;
    MsgHdr h;
    if (length < (int32_t)sizeof h) {
        note_error(c, "short message: length %llu at index %llu%llu", (uint64_t)length,
                   (uint64_t)index, 0);
        return MMAPQ_NEXT_ADVANCE;
    }
    memcpy(&h, data, sizeof h);
    if (h.magic != MSG_MAGIC || h.writer >= (uint32_t)c->n) {
        note_error(c, "foreign message at index %llu (writer %llu, magic %llx)",
                   (uint64_t)index, h.writer, h.magic);
        return MMAPQ_NEXT_ADVANCE;
    }
    if (h.writer == c->me) {
        if (h.seq != c->expect_seq || index != c->expect_index)
            note_error(c, "own message: seq %llu (expected %llu) at index %llu", h.seq,
                       c->expect_seq, (uint64_t)index);
        c->found = 1;
    } else {
        if (h.seq != c->last_seq[h.writer] + 1)
            note_error(c, "writer %llu: seq %llu after %llu", h.writer, h.seq,
                       c->last_seq[h.writer]);
        c->last_seq[h.writer] = h.seq;
        c->skipped++;
    }
    return MMAPQ_NEXT_ADVANCE;
}

static int cmp_u32(const void *a, const void *b)
{
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return (x > y) - (x < y);
}

static void percentiles(uint32_t *v, int64_t n, double out[6])
{
    static const double q[5] = { 0.50, 0.90, 0.99, 0.999, 0.9999 };
    qsort(v, (size_t)n, sizeof *v, cmp_u32);
    for (int i = 0; i < 5; i++) {
        int64_t k = (int64_t)(q[i] * (double)n);
        if (k >= n) k = n - 1;
        out[i] = (double)v[k] / g_cycles_per_ns;
    }
    out[5] = (double)v[n - 1] / g_cycles_per_ns;
}

static void fail(Shared *sh, int w, const char *what, int rc)
{
    fprintf(stderr, "writer %d: %s failed (%d)\n", w, what, rc);
    atomic_store(&sh->failed, 1);
    _exit(2);
}

static void writer_main(Shared *sh, int w, int n, int cpu, int mapper_cpu, int use_sync,
                        const char *dir, int64_t warmup, int64_t iters, int size, int64_t jitter_ns)
{
    /* The mapper thread first, then the writer's own pin: a thread inherits its
     * creator's affinity, so pinning first would put the mapper on the writer's
     * core whenever --mapper-cpu is not given. */
    MmapqRuntime *rt = NULL;
    if (!use_sync) {
        int rc = mmapq_runtime_region_mapper(&rt);
        if (rc != 0) fail(sh, w, "runtime_region_mapper", rc);
        if (mapper_cpu >= 0 && (rc = mmapq_runtime_set_affinity(rt, mapper_cpu)) != 0)
            fail(sh, w, "runtime_set_affinity", rc);
    }
    if (cpu >= 0 && mmapq_thread_set_affinity(cpu) != 0) fail(sh, w, "set_affinity", errno);

    /* Writer 0 creates the queue; the others open it afterwards. */
    if (w != 0)
        while (!atomic_load(&sh->created))
            if (atomic_load(&sh->failed)) _exit(2);
    MmapqIndexedQueue *q = NULL;
    int rc = mmapq_indexed_queue_create_default(dir, "mwq", rt, rt, &q);
    if (rc != 0) fail(sh, w, "queue_create_default", rc);
    if (w == 0) atomic_store(&sh->created, 1);

    MmapqIndexedAppender *ap = NULL;
    MmapqIndexedPoller *po = NULL;
    if ((rc = mmapq_indexed_queue_create_appender(q, &ap)) != 0) fail(sh, w, "create_appender", rc);
    if ((rc = mmapq_indexed_queue_create_poller(q, &po)) != 0) fail(sh, w, "create_poller", rc);
    mmapq_indexed_poller_move_to_end(po);

    uint32_t *app = malloc(sizeof(uint32_t) * (size_t)iters);
    uint32_t *itt = malloc(sizeof(uint32_t) * (size_t)iters);
    uint8_t *msg = calloc(1, (size_t)size);
    if (!app || !itt || !msg) fail(sh, w, "malloc", ENOMEM);

    WriterResult *r = &sh->res[w];
    PollCtx c = { .me = (uint32_t)w, .n = n, .first_error = r->first_error };
    MsgHdr h = { .writer = (uint32_t)w, .magic = MSG_MAGIC, .seq = 0 };

    atomic_fetch_add(&sh->ready, 1);
    while (!atomic_load(&sh->go))
        if (atomic_load(&sh->failed)) _exit(2);

    uint64_t rng = 0x9E3779B97F4A7C15ull ^ ((uint64_t)(w + 1) * 0xBF58476D1CE4E5B9ull);
    const uint64_t jitter_cycles = (uint64_t)((double)jitter_ns * g_cycles_per_ns);
    uint64_t t_start = 0;
    const int64_t total = warmup + iters;
    for (int64_t j = 0; j < total; j++) {
        if (j == warmup) {
            t_start = tsc();
            c.skipped = 0;
        }
        h.seq = (uint64_t)j + 1;
#ifdef MW_CANARY_SKIP_SEQ
        /* Canary build only: writer 1 skips one sequence number mid-run. Every other
         * writer's gap check must report it, and the run must exit 1. */
        if (w == 1 && j >= warmup + 1000) h.seq++;
#endif
        memcpy(msg, &h, sizeof h);
        c.expect_seq = h.seq;
        c.found = 0;
        int64_t s0 = c.skipped;

        if (jitter_cycles) {
            uint64_t until = tsc() + xorshift64(&rng) % (jitter_cycles + 1);
            while (tsc() < until) mmapq_spin_hint();
        }
        uint64_t t0 = tsc();
        int64_t idx = mmapq_indexed_appender_append(ap, msg, size);
        uint64_t t1 = tsc();
        if (idx < 0) fail(sh, w, "append", (int)idx);
        c.expect_index = idx;

        while (!c.found) {
            MmapqPollResult pr = mmapq_indexed_poller_poll(po, on_msg, &c);
            if (pr != MMAPQ_POLL_ADVANCED && pr != MMAPQ_POLL_END_OF_STREAM)
                fail(sh, w, "poll", (int)pr);
        }
        uint64_t t2 = tsc();

        if (j >= warmup) {
            int64_t k = j - warmup;
            uint64_t a = t1 - t0, it = t2 - t0;
            app[k] = a > UINT32_MAX ? UINT32_MAX : (uint32_t)a;
            itt[k] = it > UINT32_MAX ? UINT32_MAX : (uint32_t)it;
            int64_t s = c.skipped - s0;
            r->skip[s >= SKIP_BUCKETS - 1 ? SKIP_BUCKETS - 1 : s]++;
        }
    }
    uint64_t t_end = tsc();

    r->cpu = cpu;
    r->iters = iters;
    r->elapsed_ns = (double)(t_end - t_start) / g_cycles_per_ns;
    r->skipped_per_iter = (double)c.skipped / (double)iters;
    r->errors = c.errors;
    percentiles(app, iters, r->app_ns);
    percentiles(itt, iters, r->it_ns);

    mmapq_indexed_appender_close(ap);
    mmapq_indexed_poller_close(po);
    mmapq_indexed_queue_close(q);
    if (rt) { mmapq_runtime_close(rt); mmapq_runtime_destroy(rt); }
    _exit(c.errors ? 1 : 0);
}

static int parse_cpus(const char *s, int *out, int max)
{
    int k = 0;
    while (*s && k < max) {
        char *end;
        long v = strtol(s, &end, 10);
        if (end == s) return -1;
        out[k++] = (int)v;
        s = (*end == ',') ? end + 1 : end;
    }
    return k;
}

int main(int argc, char **argv)
{
    int n = 1, size = 64, mapper_cpu = -1, use_sync = 0, ncpus = 0;
    int64_t iters = 10000000, warmup = 100000, jitter_ns = 0;
    const char *dir = NULL, *label = "-";
    int cpus[MAX_WRITERS];
    for (int i = 0; i < MAX_WRITERS; i++) cpus[i] = -1;

    for (int i = 1; i < argc; i++) {
        const char *a = argv[i], *v = (i + 1 < argc) ? argv[i + 1] : NULL;
        if (!strcmp(a, "--n") && v) { n = atoi(v); i++; }
        else if (!strcmp(a, "--iters") && v) { iters = atoll(v); i++; }
        else if (!strcmp(a, "--warmup") && v) { warmup = atoll(v); i++; }
        else if (!strcmp(a, "--size") && v) { size = atoi(v); i++; }
        else if (!strcmp(a, "--dir") && v) { dir = v; i++; }
        else if (!strcmp(a, "--cpus") && v) { ncpus = parse_cpus(v, cpus, MAX_WRITERS); i++; }
        else if (!strcmp(a, "--mapper-cpu") && v) { mapper_cpu = atoi(v); i++; }
        else if (!strcmp(a, "--label") && v) { label = v; i++; }
        else if (!strcmp(a, "--jitter-ns") && v) { jitter_ns = atoll(v); i++; }
        else if (!strcmp(a, "--sync")) use_sync = 1;
        else { fprintf(stderr, "unknown or incomplete argument: %s\n", a); return 2; }
    }
    if (n < 1 || n > MAX_WRITERS || iters < 1 || warmup < 0 || size < (int)sizeof(MsgHdr) || !dir || jitter_ns < 0) {
        fprintf(stderr, "usage: multi_writer_bench --n 1..%d --dir D [--iters I] [--warmup W] [--size >=16]"
                        " [--cpus c0,c1,..] [--mapper-cpu M] [--sync] [--label L] [--jitter-ns J]\n", MAX_WRITERS);
        return 2;
    }
    if (ncpus < 0 || (ncpus > 0 && ncpus < n)) {
        fprintf(stderr, "--cpus must list at least --n cores\n");
        return 2;
    }
    for (int i = 0; i < n; i++)
        if (cpus[i] >= 0 && cpus[i] == mapper_cpu) {
            fprintf(stderr, "--mapper-cpu %d is also a writer core\n", mapper_cpu);
            return 2;
        }

    g_cycles_per_ns = calibrate_tsc();
    Shared *sh = mmap(NULL, sizeof(Shared), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (sh == MAP_FAILED) { perror("mmap"); return 2; }
    memset(sh, 0, sizeof *sh);

    printf("multi_writer_bench: n=%d iters=%lld warmup=%lld size=%d dir=%s runtime=%s mapper_cpu=%d jitter_ns=%lld clock=%.3f ticks/ns label=%s\n",
           n, (long long)iters, (long long)warmup, size, dir, use_sync ? "sync" : "region_mapper",
           mapper_cpu, (long long)jitter_ns, g_cycles_per_ns, label);
#if !defined(__x86_64__)
    printf("note: times from the monotonic clock (no invariant TSC on this architecture)\n");
#endif
    fflush(stdout);

    pid_t pids[MAX_WRITERS];
    for (int w = 0; w < n; w++) {
        pid_t p = fork();
        if (p < 0) { perror("fork"); atomic_store(&sh->failed, 1); return 2; }
        if (p == 0) writer_main(sh, w, n, cpus[w], mapper_cpu, use_sync, dir, warmup, iters, size, jitter_ns);
        pids[w] = p;
    }
    while (atomic_load(&sh->ready) < n && !atomic_load(&sh->failed)) sched_yield();
    if (!atomic_load(&sh->failed)) atomic_store(&sh->go, 1);

    int bad = 0;
    for (int w = 0; w < n; w++) {
        int st = 0;
        waitpid(pids[w], &st, 0);
        if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) bad = 1;
    }
    if (atomic_load(&sh->failed)) { fprintf(stderr, "a writer failed to start or run\n"); return 2; }

    printf("%-6s %-4s %10s %10s %10s %10s %10s %10s | %10s %10s %10s %10s %10s %10s | %6s %s\n",
           "writer", "cpu", "app p50", "p90", "p99", "p99.9", "p99.99", "max",
           "iter p50", "p90", "p99", "p99.9", "p99.99", "max", "skip", "errors");
    double total_tput = 0;
    int64_t total_err = 0;
    for (int w = 0; w < n; w++) {
        WriterResult *r = &sh->res[w];
        double tput = (double)r->iters / (r->elapsed_ns / 1e9);
        total_tput += tput;
        total_err += r->errors;
        printf("%-6d %-4d %10.1f %10.1f %10.1f %10.1f %10.1f %10.1f | %10.1f %10.1f %10.1f %10.1f %10.1f %10.1f | %6.2f %lld\n",
               w, r->cpu, r->app_ns[0], r->app_ns[1], r->app_ns[2], r->app_ns[3], r->app_ns[4], r->app_ns[5],
               r->it_ns[0], r->it_ns[1], r->it_ns[2], r->it_ns[3], r->it_ns[4], r->it_ns[5],
               r->skipped_per_iter, (long long)r->errors);
        if (r->errors) printf("       first error: %s\n", r->first_error);
    }
    for (int w = 0; w < n; w++) {
        WriterResult *r = &sh->res[w];
        printf("RESULT label=%s jitter=%lld n=%d writer=%d cpu=%d iters=%lld"
               " app_p50=%.1f app_p90=%.1f app_p99=%.1f app_p999=%.1f app_p9999=%.1f app_max=%.1f"
               " it_p50=%.1f it_p90=%.1f it_p99=%.1f it_p999=%.1f it_p9999=%.1f it_max=%.1f"
               " skip0=%lld skip1=%lld skip2=%lld skip3=%lld skip4p=%lld skipped_per_iter=%.3f"
               " tput=%.0f errors=%lld\n",
               label, (long long)jitter_ns, n, w, r->cpu, (long long)r->iters,
               r->app_ns[0], r->app_ns[1], r->app_ns[2], r->app_ns[3], r->app_ns[4], r->app_ns[5],
               r->it_ns[0], r->it_ns[1], r->it_ns[2], r->it_ns[3], r->it_ns[4], r->it_ns[5],
               (long long)r->skip[0], (long long)r->skip[1], (long long)r->skip[2],
               (long long)r->skip[3], (long long)r->skip[4], r->skipped_per_iter,
               (double)r->iters / (r->elapsed_ns / 1e9), (long long)r->errors);
    }
    printf("TOTAL label=%s jitter=%lld n=%d tput=%.0f errors=%lld status=%s\n", label, (long long)jitter_ns, n, total_tput,
           (long long)total_err, (bad || total_err) ? "FAIL" : "OK");
    return (bad || total_err) ? 1 : 0;
}
