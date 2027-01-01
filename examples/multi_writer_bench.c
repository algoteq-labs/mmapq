/*
 * multi_writer_bench.c — multi-writer benchmark: three modes.
 *
 *   --mode selfloop (default): the self-loop below.
 *   --mode rate: N producers on a schedule, one consumer; see "Rate mode" further down.
 *   --mode append: N writers at full speed, no reader, then a full read-back;
 *                  see "Append mode" further down.
 *
 * Self-loop mode.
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
#include <math.h>
#include <stdarg.h>
#include <sched.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <signal.h>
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
    if (!mmapq_indexed_poller_move_to_end(po)) fail(sh, w, "move_to_end", mmapq_indexed_poller_last_error(po));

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

/* ── Supervising the child processes (every mode) ───────────────────────────
 *
 * The parent forks the benchmark's processes, waits until they are all ready,
 * releases them, and reaps them. A child can die before it reports ready (a
 * SIGBUS while it maps the queue, say) or while others wait for it; a plain
 * "wait for ready" or a blocking waitpid on each child in turn would then wait
 * for ever. So: the ready wait also watches for a child that has ended, and
 * gives up after start_s seconds; the reaping takes whichever child ends
 * next, and once one has failed it sets *failed (the children check it and
 * leave) and, after GRACE_S seconds, kills those still running. waitpid is
 * retried on EINTR. A child FAILS if it is killed by a signal or exits 2 or
 * more (a setup or run failure). Exit 1 is a child that finished and found
 * verification errors: its results are in shared memory and the parent
 * reports them, so exit 1 is not a failure here. */
#define SUPERVISE_GRACE_S 5.0

static double sup_now(void) { return (double)mmapq_monotonic_nanos() / 1e9; }
static int sup_crashed(int st) { return WIFSIGNALED(st) || (WIFEXITED(st) && WEXITSTATUS(st) >= 2); }

static void sup_note(pid_t pid, int st, const char *const *names, const pid_t *pids, int np)
{
    const char *who = "a process";
    for (int i = 0; i < np; i++) if (pids[i] == pid) who = names[i];
    if (WIFSIGNALED(st)) fprintf(stderr, "%s (pid %d) killed by signal %d\n", who, (int)pid, WTERMSIG(st));
    else if (WIFEXITED(st) && WEXITSTATUS(st) >= 2) fprintf(stderr, "%s (pid %d) exited %d\n", who, (int)pid, WEXITSTATUS(st));
}

/* Returns 0 when *ready reached need; 1 if a child ended first or start_s passed
 * (then *failed is set). done[i] marks children already reaped. */
static int sup_wait_ready(atomic_int *ready, int need, atomic_int *failed, const pid_t *pids, int np,
                          const char *const *names, int *done, int *bad, double start_s)
{
    double deadline = sup_now() + start_s;
    while (atomic_load(ready) < need) {
        if (atomic_load(failed)) return 1;
        for (int i = 0; i < np; i++) {
            if (done[i]) continue;
            int st = 0;
            pid_t r = waitpid(pids[i], &st, WNOHANG);
            if (r == pids[i]) {
                done[i] = 1;
                sup_note(r, st, names, pids, np);
                *bad = 1;
                fprintf(stderr, "%s ended before every process was ready\n", names[i]);
                atomic_store(failed, 1);
                return 1;
            }
        }
        if (sup_now() > deadline) {
            fprintf(stderr, "not every process was ready within %.0f s\n", start_s);
            atomic_store(failed, 1);
            return 1;
        }
        struct timespec ts = {0, 1000000};
        nanosleep(&ts, NULL);
    }
    return 0;
}

/* Reaps every child. Returns 1 if any crashed (or had to be killed) or bad was
 * already set, else 0. */
static int sup_reap(atomic_int *failed, const pid_t *pids, int np, const char *const *names, int *done, int bad)
{
    int left = 0;
    for (int i = 0; i < np; i++) left += !done[i];
    double kill_at = atomic_load(failed) ? sup_now() + SUPERVISE_GRACE_S : 0;
    while (left > 0) {
        int st = 0;
        pid_t r = waitpid(-1, &st, kill_at > 0 ? WNOHANG : 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            if (errno == ECHILD) break;
            perror("waitpid");
            break;
        }
        if (r > 0) {
            int idx = -1;
            for (int i = 0; i < np; i++) if (pids[i] == r && !done[i]) idx = i;
            if (idx < 0) continue;
            done[idx] = 1;
            left--;
            if (sup_crashed(st)) {
                bad = 1;
                sup_note(r, st, names, pids, np);
                atomic_store(failed, 1);
                if (kill_at == 0) kill_at = sup_now() + SUPERVISE_GRACE_S;
            }
            continue;
        }
        if (kill_at > 0 && sup_now() > kill_at) {
            for (int i = 0; i < np; i++)
                if (!done[i]) { fprintf(stderr, "%s (pid %d) still running after a failure: killed\n", names[i], (int)pids[i]); kill(pids[i], SIGKILL); }
            kill_at = 0;                 /* now wait (blocking) for the killed ones */
            bad = 1;
            continue;
        }
        struct timespec ts = {0, 1000000};
        nanosleep(&ts, NULL);
    }
    return bad;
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

/* ══ Rate mode ═══════════════════════════════════════════════════════════════
 *
 *   multi_writer_bench --mode rate --n N --dir D --profile SPEC
 *                      [--iters I] [--warmup W] [--size S] [--cpus p0,..,pN-1,c]
 *                      [--mapper-cpu M] [--sync] [--label L]
 *   multi_writer_bench --self-test
 *   multi_writer_bench --check-profile SPEC      (parse SPEC, print it with every parameter filled in)
 *
 * N producer processes append to one queue on a schedule; one consumer process
 * polls it. Every message carries its producer, sequence number, scheduled send
 * time and actual send time. A producer busy-waits until each scheduled time
 * (it never sleeps: wake-up jitter is microseconds) and, when it is behind,
 * sends at once. The consumer measures latency from the SCHEDULED time, so a
 * producer that falls behind shows up as latency, not as a quieter run
 * (no coordinated omission). It also records each message's send lag (actual
 * minus scheduled) and checks that every producer's messages arrive complete,
 * gap-free and in order. One clock for all processes: mmapq_monotonic_nanos().
 *
 * SPEC is NAME[:param=value,...]; rates are per producer, messages per second,
 * with an optional k / M / G suffix; durations take ns / us / ms / s.
 *   constant:rate=R              evenly spaced, 1/R apart
 *   poisson:rate=R[,seed=S]      random (exponential) gaps averaging 1/R
 *   burst:rate=R,size=K          K messages back to back, then a gap that keeps
 *                                the average at R
 *   ramp:from=R1,to=R2,over=T[,steps=K]
 *                                K equal steps (default 10) from R1 to R2 over T;
 *                                results per step; --iters is not used
 * Producers start a fraction of a period apart (constant, burst, ramp) or with
 * different seeds (poisson), so identical schedules do not run in lockstep.
 * The first --warmup messages of each producer (at the first rate) are sent and
 * checked but not measured.
 *
 * Output: a table, one "RRESULT" line per producer and per ramp step, and a
 * "TOTAL" line (consumed by scripts/multi_writer_bench.sh).
 */

#define RMSG_MAGIC   0x4D575252u   /* "MWRR" */
#define RSTEP_WARM   0xFFFFu
#define RMAX_STEPS   64
#define RLATE_NS     1000          /* a message sent more than 1 µs late is "late" */

typedef struct {
    uint32_t producer;
    uint32_t magic;
    uint64_t seq;
    int64_t  sched_ns;
    int64_t  sent_ns;
    uint32_t step;
    uint32_t pad;
} RMsg;                            /* first 40 bytes of every message; read with memcpy */

enum { PK_CONSTANT = 1, PK_POISSON, PK_BURST, PK_RAMP };

typedef struct {
    int      kind;
    double   rate;                 /* constant, poisson, burst: per producer, msg/s */
    int64_t  size;                 /* burst */
    uint64_t seed;                 /* poisson */
    double   from, to;             /* ramp */
    int64_t  over_ns;              /* ramp */
    int      steps;                /* ramp */
    char     text[160];            /* the profile with every parameter filled in */
} Profile;

static int parse_num(const char *s, double *out)   /* number with optional k/M/G */
{
    char *end;
    double v = strtod(s, &end);
    if (end == s) return -1;
    if (*end == 'k') { v *= 1e3; end++; }
    else if (*end == 'M') { v *= 1e6; end++; }
    else if (*end == 'G') { v *= 1e9; end++; }
    if (*end != '\0' || !(v > 0) || v > 1e12) return -1;
    *out = v;
    return 0;
}

static int parse_dur(const char *s, int64_t *ns)    /* duration: ns, us, ms, s */
{
    char *end;
    double v = strtod(s, &end);
    if (end == s || !(v > 0)) return -1;
    double mul;
    if (!strcmp(end, "ns")) mul = 1;
    else if (!strcmp(end, "us")) mul = 1e3;
    else if (!strcmp(end, "ms")) mul = 1e6;
    else if (!strcmp(end, "s")) mul = 1e9;
    else return -1;
    if (v * mul < 1 || v * mul > 86400e9) return -1;
    *ns = (int64_t)(v * mul);
    return 0;
}

/* parse_profile — 0 on success; on failure, 1 with a reason in err. */
static int parse_profile(const char *spec, Profile *p, char *err, size_t errlen)
{
    memset(p, 0, sizeof *p);
    char buf[256];
    if (strlen(spec) >= sizeof buf) { snprintf(err, errlen, "profile too long"); return 1; }
    strcpy(buf, spec);
    char *params = strchr(buf, ':');
    if (params) *params++ = '\0';
    if (!strcmp(buf, "constant")) p->kind = PK_CONSTANT;
    else if (!strcmp(buf, "poisson")) { p->kind = PK_POISSON; p->seed = 1; }
    else if (!strcmp(buf, "burst")) p->kind = PK_BURST;
    else if (!strcmp(buf, "ramp")) { p->kind = PK_RAMP; p->steps = 10; }
    else { snprintf(err, errlen, "unknown profile '%s' (constant, poisson, burst, ramp)", buf); return 1; }
    int have_rate = 0, have_size = 0, have_from = 0, have_to = 0, have_over = 0;
    for (char *tok = params ? strtok(params, ",") : NULL; tok; tok = strtok(NULL, ",")) {
        char *eq = strchr(tok, '=');
        if (!eq) { snprintf(err, errlen, "'%s' is not param=value", tok); return 1; }
        *eq = '\0';
        const char *k = tok, *v = eq + 1;
        double d;
        int ok = 0;
        if (!strcmp(k, "rate") && p->kind != PK_RAMP) { ok = !parse_num(v, &p->rate); have_rate = ok; }
        else if (!strcmp(k, "size") && p->kind == PK_BURST) {
            ok = !parse_num(v, &d) && d == (double)(int64_t)d && d <= 1e6; if (ok) p->size = (int64_t)d; have_size = ok; }
        else if (!strcmp(k, "seed") && p->kind == PK_POISSON) {
            char *e; unsigned long long s = strtoull(v, &e, 10); ok = (e != v && *e == '\0'); if (ok) p->seed = s; }
        else if (!strcmp(k, "from") && p->kind == PK_RAMP) { ok = !parse_num(v, &p->from); have_from = ok; }
        else if (!strcmp(k, "to") && p->kind == PK_RAMP) { ok = !parse_num(v, &p->to); have_to = ok; }
        else if (!strcmp(k, "over") && p->kind == PK_RAMP) { ok = !parse_dur(v, &p->over_ns); have_over = ok; }
        else if (!strcmp(k, "steps") && p->kind == PK_RAMP) {
            ok = !parse_num(v, &d) && d == (double)(int)d && d >= 2 && d <= RMAX_STEPS; if (ok) p->steps = (int)d; }
        else { snprintf(err, errlen, "unknown parameter '%s' for %s", k, buf); return 1; }
        if (!ok) { snprintf(err, errlen, "bad value '%s' for %s", v, k); return 1; }
    }
    switch (p->kind) {
    case PK_CONSTANT:
        if (!have_rate) { snprintf(err, errlen, "constant needs rate"); return 1; }
        snprintf(p->text, sizeof p->text, "constant:rate=%.0f", p->rate); break;
    case PK_POISSON:
        if (!have_rate) { snprintf(err, errlen, "poisson needs rate"); return 1; }
        snprintf(p->text, sizeof p->text, "poisson:rate=%.0f,seed=%llu", p->rate, (unsigned long long)p->seed); break;
    case PK_BURST:
        if (!have_rate || !have_size) { snprintf(err, errlen, "burst needs rate and size"); return 1; }
        snprintf(p->text, sizeof p->text, "burst:rate=%.0f,size=%lld", p->rate, (long long)p->size); break;
    case PK_RAMP:
        if (!have_from || !have_to || !have_over) { snprintf(err, errlen, "ramp needs from, to and over"); return 1; }
    {
        char over[32];
        int64_t o = p->over_ns;
        if (o % 1000000000 == 0) snprintf(over, sizeof over, "%llds", (long long)(o / 1000000000));
        else if (o % 1000000 == 0) snprintf(over, sizeof over, "%lldms", (long long)(o / 1000000));
        else if (o % 1000 == 0) snprintf(over, sizeof over, "%lldus", (long long)(o / 1000));
        else snprintf(over, sizeof over, "%lldns", (long long)o);
        snprintf(p->text, sizeof p->text, "ramp:from=%.0f,to=%.0f,over=%s,steps=%d", p->from, p->to, over, p->steps);
        break;
    }
    }
    return 0;
}

static double ramp_rate(const Profile *p, int i)
{
    return p->from + (p->to - p->from) * (double)i / (double)(p->steps - 1);
}

static int64_t ramp_count(const Profile *p, int i)   /* messages per producer in step i */
{
    int64_t m = (int64_t)(ramp_rate(p, i) * ((double)p->over_ns / p->steps) / 1e9 + 0.5);
    return m < 1 ? 1 : m;
}

/* messages per producer after the warm-up */
static int64_t profile_count(const Profile *p, int64_t iters)
{
    if (p->kind != PK_RAMP) return iters;
    int64_t n = 0;
    for (int i = 0; i < p->steps; i++) n += ramp_count(p, i);
    return n;
}

static double first_rate(const Profile *p) { return p->kind == PK_RAMP ? p->from : p->rate; }

/* The schedule of one producer: message k's scheduled time and step. */
typedef struct {
    const Profile *p;
    int64_t  t0;          /* schedule start (ns, monotonic clock) */
    int64_t  warmup;
    double   phase;       /* this producer's offset, as a fraction of a period */
    int64_t  k;           /* next message index, warm-up included */
    double   pois_t;      /* poisson: next time, relative to the measured start */
    uint64_t rng;
    int      step;        /* ramp */
    int64_t  in_step;     /* ramp: messages already sent in the current step */
    double   step_start;  /* ramp: relative start of the current step (ns) */
} Sched;

static void sched_init(Sched *s, const Profile *p, int producer, int n, int64_t t0, int64_t warmup)
{
    memset(s, 0, sizeof *s);
    s->p = p; s->t0 = t0; s->warmup = warmup;
    s->phase = (double)producer / (double)n;
    s->rng = (p->seed * 0x9E3779B97F4A7C15ull) ^ ((uint64_t)(producer + 1) * 0xBF58476D1CE4E5B9ull);
    if (!s->rng) s->rng = 1;
}

/* sched_next — the scheduled time (ns) and step of the next message. */
static int64_t sched_next(Sched *s, uint32_t *step)
{
    const Profile *p = s->p;
    double warm_period = 1e9 / first_rate(p);
    double measured_t0 = (double)s->warmup * warm_period;    /* relative to t0 */
    int64_t k = s->k++;
    if (k < s->warmup) {
        *step = RSTEP_WARM;
        return s->t0 + (int64_t)((s->phase + (double)k) * warm_period);
    }
    int64_t j = k - s->warmup;
    double t;
    switch (p->kind) {
    case PK_CONSTANT:
        *step = 0;
        t = measured_t0 + (s->phase + (double)j) * (1e9 / p->rate);
        break;
    case PK_POISSON: {
        *step = 0;
        if (j == 0) s->pois_t = s->phase * (1e9 / p->rate);
        else {
            double u = (double)(xorshift64(&s->rng) >> 11) * (1.0 / 9007199254740992.0);   /* [0,1) */
            s->pois_t += -log(1.0 - u) * (1e9 / p->rate);
        }
        t = measured_t0 + s->pois_t;
        break;
    }
    case PK_BURST:
        *step = 0;
        t = measured_t0 + (s->phase + (double)(j / p->size)) * ((double)p->size * 1e9 / p->rate);
        break;
    default: {   /* PK_RAMP */
        if (j == 0) { s->step = 0; s->in_step = 0; s->step_start = 0; }
        while (s->in_step >= ramp_count(p, s->step)) {
            s->step_start += (double)p->over_ns / p->steps;
            s->step++; s->in_step = 0;
        }
        double period = 1e9 / ramp_rate(p, s->step);
        *step = (uint32_t)s->step;
        t = measured_t0 + s->step_start + (s->phase + (double)s->in_step) * period;
        s->in_step++;
        break;
    }
    }
    return s->t0 + (int64_t)t;
}

/* ── shared state between the processes ── */

typedef struct {
    int64_t  msgs;                  /* measured messages */
    double   lat[6];                /* p50 p90 p99 p99.9 p99.99 max, ns */
    double   lag_p99, lag_max;
    int64_t  late;                  /* sent more than RLATE_NS after schedule */
    double   req_rate, ach_rate;    /* msg/s (per producer; for a step: per producer, averaged) */
} RStat;

typedef struct {
    atomic_int created, ready, go, failed, consumer_done;
    int64_t    t0;
    int64_t    errors;
    char       first_error[200];
    RStat      prod[MAX_WRITERS];
    RStat      all;
    RStat      step[RMAX_STEPS];
} RShared;

static void rfail(RShared *sh, const char *who, const char *what, int rc)
{
    fprintf(stderr, "%s: %s failed (%d)\n", who, what, rc);
    atomic_store(&sh->failed, 1);
    _exit(2);
}

static void rpercentiles(uint32_t *v, int64_t n, double out[6])
{
    static const double q[5] = { 0.50, 0.90, 0.99, 0.999, 0.9999 };
    if (n == 0) { for (int i = 0; i < 6; i++) out[i] = 0; return; }
    qsort(v, (size_t)n, sizeof *v, cmp_u32);
    for (int i = 0; i < 5; i++) {
        int64_t k = (int64_t)(q[i] * (double)n);
        if (k >= n) k = n - 1;
        out[i] = (double)v[k];
    }
    out[5] = (double)v[n - 1];
}

static void rnote(RShared *sh, const char *fmt, ...) __attribute__((format(printf, 2, 3)));
static void rnote(RShared *sh, const char *fmt, ...)
{
    if (sh->errors++ == 0) {
        va_list ap;
        va_start(ap, fmt);
        vsnprintf(sh->first_error, sizeof sh->first_error, fmt, ap);
        va_end(ap);
    }
}

typedef struct {
    RShared  *sh;
    int       n;
    int64_t   per_producer;        /* measured messages per producer */
    int64_t   warmup;
    uint64_t  next_seq[MAX_WRITERS];
    int64_t   got;                 /* messages received, warm-up included */
    int64_t   m;                   /* measured messages stored */
    uint32_t *lat, *lag;
    uint8_t  *who;
    uint8_t  *stp;
    int64_t   first_sent[MAX_WRITERS], last_sent[MAX_WRITERS];
    int64_t   step_first[RMAX_STEPS], step_last[RMAX_STEPS];
} RCons;

static MmapqNextMove on_rate_msg(int64_t index, uint8_t appender_id, const void *data,
                                 int32_t length, void *ctx)
{
    (void)index; (void)appender_id;
    int64_t now = (int64_t)mmapq_monotonic_nanos();
    RCons *c = ctx;
    RMsg h;
    c->got++;
    if (length < (int32_t)sizeof h) { rnote(c->sh, "short message: length %d", (int)length); return MMAPQ_NEXT_ADVANCE; }
    memcpy(&h, data, sizeof h);
    if (h.magic != RMSG_MAGIC || h.producer >= (uint32_t)c->n) {
        rnote(c->sh, "foreign message (producer %u, magic %x)", h.producer, h.magic);
        return MMAPQ_NEXT_ADVANCE;
    }
    if (h.seq != c->next_seq[h.producer])
        rnote(c->sh, "producer %u: seq %llu, expected %llu", h.producer,
              (unsigned long long)h.seq, (unsigned long long)c->next_seq[h.producer]);
    c->next_seq[h.producer] = h.seq + 1;
    if (h.step == RSTEP_WARM) return MMAPQ_NEXT_ADVANCE;
    if (c->m >= (int64_t)c->n * c->per_producer) {
        rnote(c->sh, "more measured messages than scheduled (producer %u seq %llu)", h.producer,
              (unsigned long long)h.seq);
        return MMAPQ_NEXT_ADVANCE;
    }
    int64_t lat = now - h.sched_ns, lag = h.sent_ns - h.sched_ns;
    if (lat < 0) lat = 0;
    if (lag < 0) lag = 0;
    c->lat[c->m] = lat > UINT32_MAX ? UINT32_MAX : (uint32_t)lat;
    c->lag[c->m] = lag > UINT32_MAX ? UINT32_MAX : (uint32_t)lag;
    c->who[c->m] = (uint8_t)h.producer;
    c->stp[c->m] = (uint8_t)(h.step < RMAX_STEPS ? h.step : 0);
    c->m++;
    if (!c->first_sent[h.producer]) c->first_sent[h.producer] = h.sent_ns;
    c->last_sent[h.producer] = h.sent_ns;
    if (h.step < RMAX_STEPS) {
        if (!c->step_first[h.step]) c->step_first[h.step] = h.sent_ns;
        c->step_last[h.step] = h.sent_ns;
    }
    return MMAPQ_NEXT_ADVANCE;
}

/* rstat — percentiles over the measured messages selected by (producer, step); -1 = any */
static void rstat(RCons *c, int producer, int step, uint32_t *tmp_lat, uint32_t *tmp_lag, RStat *out)
{
    int64_t n = 0, late = 0;
    for (int64_t i = 0; i < c->m; i++) {
        if (producer >= 0 && c->who[i] != producer) continue;
        if (step >= 0 && c->stp[i] != step) continue;
        tmp_lat[n] = c->lat[i]; tmp_lag[n] = c->lag[i];
        if (c->lag[i] > RLATE_NS) late++;
        n++;
    }
    double lag[6];
    out->msgs = n;
    out->late = late;
    rpercentiles(tmp_lat, n, out->lat);
    rpercentiles(tmp_lag, n, lag);
    out->lag_p99 = lag[2]; out->lag_max = lag[5];
}

static void consumer_main(RShared *sh, int n, int cpu, int mapper_cpu, int use_sync, const char *dir,
                          int64_t per_producer, int64_t warmup, const Profile *pr, int64_t timeout_ns)
{
    MmapqRuntime *rt = NULL;
    int rc;
    if (!use_sync) {
        if ((rc = mmapq_runtime_region_mapper(&rt)) != 0) rfail(sh, "consumer", "runtime_region_mapper", rc);
        if (mapper_cpu >= 0 && (rc = mmapq_runtime_set_affinity(rt, mapper_cpu)) != 0)
            rfail(sh, "consumer", "runtime_set_affinity", rc);
    }
    if (cpu >= 0 && mmapq_thread_set_affinity(cpu) != 0) rfail(sh, "consumer", "set_affinity", errno);
    MmapqIndexedQueue *q = NULL;
    if ((rc = mmapq_indexed_queue_create_default(dir, "mwq", rt, rt, &q)) != 0) rfail(sh, "consumer", "queue_create_default", rc);
    atomic_store(&sh->created, 1);
    MmapqIndexedPoller *po = NULL;
    if ((rc = mmapq_indexed_queue_create_poller(q, &po)) != 0) rfail(sh, "consumer", "create_poller", rc);

    int64_t total_measured = (int64_t)n * per_producer;
    RCons c = { .sh = sh, .n = n, .per_producer = per_producer, .warmup = warmup };
    c.lat = malloc(sizeof(uint32_t) * (size_t)total_measured);
    c.lag = malloc(sizeof(uint32_t) * (size_t)total_measured);
    c.who = malloc((size_t)total_measured);
    c.stp = malloc((size_t)total_measured);
    uint32_t *t1 = malloc(sizeof(uint32_t) * (size_t)total_measured);
    uint32_t *t2 = malloc(sizeof(uint32_t) * (size_t)total_measured);
    if (!c.lat || !c.lag || !c.who || !c.stp || !t1 || !t2) rfail(sh, "consumer", "malloc", ENOMEM);
    /* Touch the arrays now. The first touch of new memory while measuring makes
     * the kernel hand out pages in batches of up to 2,016, and each of those
     * held the consumer up for 80 to 190 us: every 825,754 messages. With 1, not
     * 0: GCC may turn malloc and memset(0) into calloc, which touches nothing. */
    memset(c.lat, 1, sizeof(uint32_t) * (size_t)total_measured);
    memset(c.lag, 1, sizeof(uint32_t) * (size_t)total_measured);
    memset(c.who, 1, (size_t)total_measured);
    memset(c.stp, 1, (size_t)total_measured);

    atomic_fetch_add(&sh->ready, 1);
    while (!atomic_load(&sh->go))
        if (atomic_load(&sh->failed)) _exit(2);

    const int64_t expected = (int64_t)n * (warmup + per_producer);
    const int64_t deadline = sh->t0 + timeout_ns;
    int64_t spins = 0;
    while (c.got < expected) {
        MmapqPollResult pr_ = mmapq_indexed_poller_poll(po, on_rate_msg, &c);
        if (pr_ == MMAPQ_POLL_END_OF_STREAM) {
            if ((++spins & 0xFFF) == 0 && (int64_t)mmapq_monotonic_nanos() > deadline) {
                rnote(sh, "timed out: %lld of %lld messages received", (long long)c.got, (long long)expected);
                break;
            }
            if (atomic_load(&sh->failed)) _exit(2);
        } else if (pr_ != MMAPQ_POLL_ADVANCED) {
            rfail(sh, "consumer", "poll", (int)pr_);
        }
    }
    for (int p = 0; p < n; p++)
        if (c.next_seq[p] != (uint64_t)(warmup + per_producer))
            rnote(sh, "producer %d: %llu messages, expected %lld", p, (unsigned long long)c.next_seq[p],
                  (long long)(warmup + per_producer));

    /* statistics */
    double req = first_rate(pr);
    for (int p = 0; p < n; p++) {
        rstat(&c, p, -1, t1, t2, &sh->prod[p]);
        double span = (double)(c.last_sent[p] - c.first_sent[p]);
        sh->prod[p].req_rate = pr->kind == PK_RAMP ? 0 : req;
        sh->prod[p].ach_rate = span > 0 ? (double)(sh->prod[p].msgs - 1) * 1e9 / span : 0;
    }
    rstat(&c, -1, -1, t1, t2, &sh->all);
    sh->all.req_rate = pr->kind == PK_RAMP ? 0 : req * n;
    {
        int64_t f = 0, l = 0;
        for (int p = 0; p < n; p++) {
            if (!f || (c.first_sent[p] && c.first_sent[p] < f)) f = c.first_sent[p];
            if (c.last_sent[p] > l) l = c.last_sent[p];
        }
        sh->all.ach_rate = l > f ? (double)(sh->all.msgs - 1) * 1e9 / (double)(l - f) : 0;
    }
    if (pr->kind == PK_RAMP)
        for (int s = 0; s < pr->steps; s++) {
            rstat(&c, -1, s, t1, t2, &sh->step[s]);
            sh->step[s].req_rate = ramp_rate(pr, s) * n;
            double span = (double)(c.step_last[s] - c.step_first[s]);
            sh->step[s].ach_rate = span > 0 ? (double)(sh->step[s].msgs - 1) * 1e9 / span : 0;
        }
    mmapq_indexed_poller_close(po);
    mmapq_indexed_queue_close(q);
    if (rt) { mmapq_runtime_close(rt); mmapq_runtime_destroy(rt); }
    atomic_store(&sh->consumer_done, 1);
    _exit(sh->errors ? 1 : 0);
}

static void producer_main(RShared *sh, int w, int n, int cpu, int mapper_cpu, int use_sync, const char *dir,
                          int64_t per_producer, int64_t warmup, int size, const Profile *pr)
{
    char who[32];
    snprintf(who, sizeof who, "producer %d", w);
    MmapqRuntime *rt = NULL;
    int rc;
    if (!use_sync) {
        if ((rc = mmapq_runtime_region_mapper(&rt)) != 0) rfail(sh, who, "runtime_region_mapper", rc);
        if (mapper_cpu >= 0 && (rc = mmapq_runtime_set_affinity(rt, mapper_cpu)) != 0)
            rfail(sh, who, "runtime_set_affinity", rc);
    }
    if (cpu >= 0 && mmapq_thread_set_affinity(cpu) != 0) rfail(sh, who, "set_affinity", errno);
    while (!atomic_load(&sh->created))
        if (atomic_load(&sh->failed)) _exit(2);
    MmapqIndexedQueue *q = NULL;
    MmapqIndexedAppender *ap = NULL;
    if ((rc = mmapq_indexed_queue_create_default(dir, "mwq", rt, rt, &q)) != 0) rfail(sh, who, "queue_create_default", rc);
    if ((rc = mmapq_indexed_queue_create_appender(q, &ap)) != 0) rfail(sh, who, "create_appender", rc);
    uint8_t *msg = calloc(1, (size_t)size);
    if (!msg) rfail(sh, who, "malloc", ENOMEM);

    atomic_fetch_add(&sh->ready, 1);
    while (!atomic_load(&sh->go))
        if (atomic_load(&sh->failed)) _exit(2);

    Sched s;
    sched_init(&s, pr, w, n, sh->t0, warmup);
    RMsg h = { .producer = (uint32_t)w, .magic = RMSG_MAGIC };
    const int64_t total = warmup + per_producer;
    for (int64_t k = 0; k < total; k++) {
        uint32_t step;
        int64_t t = sched_next(&s, &step);
        int64_t now;
        while ((now = (int64_t)mmapq_monotonic_nanos()) < t) mmapq_spin_hint();
        h.seq = (uint64_t)k;
#ifdef MW_CANARY_SKIP_SEQ
        if (w == 1 && k == warmup + 1000) h.seq++;    /* canary build: a gap the consumer must report */
#endif
        h.sched_ns = t; h.sent_ns = now; h.step = step;
        memcpy(msg, &h, sizeof h);
        int64_t idx = mmapq_indexed_appender_append(ap, msg, size);
        if (idx < 0) rfail(sh, who, "append", (int)idx);
        if ((k & 0xFFFF) == 0 && atomic_load(&sh->failed)) _exit(2);
    }
    mmapq_indexed_appender_close(ap);
    mmapq_indexed_queue_close(q);
    if (rt) { mmapq_runtime_close(rt); mmapq_runtime_destroy(rt); }
    _exit(0);
}

static void rprint_line(const char *label, const Profile *pr, int n, const char *who, const RStat *st, int64_t errors)
{
    printf("RRESULT label=%s profile=%s n=%d who=%s msgs=%lld req_rate=%.0f ach_rate=%.0f"
           " lat_p50=%.0f lat_p90=%.0f lat_p99=%.0f lat_p999=%.0f lat_p9999=%.0f lat_max=%.0f"
           " lag_p99=%.0f lag_max=%.0f late=%lld errors=%lld\n",
           label, pr->text, n, who, (long long)st->msgs, st->req_rate, st->ach_rate,
           st->lat[0], st->lat[1], st->lat[2], st->lat[3], st->lat[4], st->lat[5],
           st->lag_p99, st->lag_max, (long long)st->late, (long long)errors);
}

static int rate_main(int argc, char **argv)
{
    int n = 1, size = 64, mapper_cpu = -1, use_sync = 0, ncpus = 0, iters_given = 0;
    int64_t iters = 1000000, warmup = 10000;
    const char *dir = NULL, *label = "-", *spec = NULL;
    int cpus[MAX_WRITERS + 1];
    for (int i = 0; i <= MAX_WRITERS; i++) cpus[i] = -1;
    for (int i = 1; i < argc; i++) {
        const char *a = argv[i], *v = (i + 1 < argc) ? argv[i + 1] : NULL;
        if (!strcmp(a, "--mode") && v) { i++; }
        else if (!strcmp(a, "--n") && v) { n = atoi(v); i++; }
        else if (!strcmp(a, "--iters") && v) { iters = atoll(v); iters_given = 1; i++; }
        else if (!strcmp(a, "--warmup") && v) { warmup = atoll(v); i++; }
        else if (!strcmp(a, "--size") && v) { size = atoi(v); i++; }
        else if (!strcmp(a, "--dir") && v) { dir = v; i++; }
        else if (!strcmp(a, "--cpus") && v) { ncpus = parse_cpus(v, cpus, MAX_WRITERS + 1); i++; }
        else if (!strcmp(a, "--mapper-cpu") && v) { mapper_cpu = atoi(v); i++; }
        else if (!strcmp(a, "--label") && v) { label = v; i++; }
        else if (!strcmp(a, "--profile") && v) { spec = v; i++; }
        else if (!strcmp(a, "--sync")) use_sync = 1;
        else { fprintf(stderr, "unknown or incomplete argument: %s\n", a); return 2; }
    }
    if (n < 1 || n > MAX_WRITERS || iters < 2 || warmup < 0 || size < (int)sizeof(RMsg) || !dir || !spec) {
        fprintf(stderr, "usage: multi_writer_bench --mode rate --n 1..%d --dir D --profile SPEC [--iters >=2]"
                        " [--warmup W] [--size >=%d] [--cpus p0,..,c] [--mapper-cpu M] [--sync] [--label L]\n",
                MAX_WRITERS, (int)sizeof(RMsg));
        return 2;
    }
    Profile pr;
    char err[200];
    if (parse_profile(spec, &pr, err, sizeof err)) { fprintf(stderr, "--profile: %s\n", err); return 2; }
    if (ncpus < 0 || (ncpus > 0 && ncpus < n + 1)) {
        fprintf(stderr, "--cpus must list %d producer cores and then the consumer core\n", n);
        return 2;
    }
    for (int i = 0; i <= n; i++)
        if (cpus[i] >= 0 && cpus[i] == mapper_cpu) {
            fprintf(stderr, "--mapper-cpu %d is also a producer or consumer core\n", mapper_cpu);
            return 2;
        }
    int64_t per_producer = profile_count(&pr, iters);
    if (pr.kind == PK_RAMP && iters_given)
        fprintf(stderr, "note: --iters is not used by ramp (%lld messages per producer from its steps)\n",
                (long long)per_producer);
    if (per_producer < 2 || (double)per_producer * n > 2e8) {
        fprintf(stderr, "%lld measured messages per producer: outside 2 .. %.0f in all\n", (long long)per_producer, 2e8);
        return 2;
    }

    /* the schedule's length decides the consumer's patience */
    Sched probe;
    uint32_t st;
    int64_t last = 0;
    sched_init(&probe, &pr, n - 1, n, 0, warmup);
    for (int64_t k = 0; k < warmup + per_producer; k++) last = sched_next(&probe, &st);
    int64_t timeout_ns = last + (int64_t)30e9;

    RShared *sh = mmap(NULL, sizeof(RShared), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (sh == MAP_FAILED) { perror("mmap"); return 2; }
    memset(sh, 0, sizeof *sh);
    printf("multi_writer_bench: mode=rate n=%d profile=%s per_producer=%lld warmup=%lld size=%d dir=%s runtime=%s"
           " mapper_cpu=%d schedule=%.3f s label=%s\n",
           n, pr.text, (long long)per_producer, (long long)warmup, size, dir, use_sync ? "sync" : "region_mapper",
           mapper_cpu, (double)last / 1e9, label);
    fflush(stdout);

    pid_t pids[MAX_WRITERS + 1];
    pid_t cp = fork();
    if (cp < 0) { perror("fork"); return 2; }
    if (cp == 0) consumer_main(sh, n, cpus[n], mapper_cpu, use_sync, dir, per_producer, warmup, &pr, timeout_ns);
    pids[n] = cp;
    for (int w = 0; w < n; w++) {
        pid_t p = fork();
        if (p < 0) { perror("fork"); atomic_store(&sh->failed, 1); return 2; }
        if (p == 0) producer_main(sh, w, n, cpus[w], mapper_cpu, use_sync, dir, per_producer, warmup, size, &pr);
        pids[w] = p;
    }
    char nbuf[MAX_WRITERS + 1][24];
    const char *names[MAX_WRITERS + 1];
    int done[MAX_WRITERS + 1] = {0}, bad = 0;
    for (int w = 0; w <= n; w++) {
        if (w < n) snprintf(nbuf[w], sizeof nbuf[w], "producer %d", w); else snprintf(nbuf[w], sizeof nbuf[w], "the consumer");
        names[w] = nbuf[w];
    }
    sup_wait_ready(&sh->ready, n + 1, &sh->failed, pids, n + 1, names, done, &bad, 60.0);
    sh->t0 = (int64_t)mmapq_monotonic_nanos() + 2000000;   /* everyone starts 2 ms from now */
    if (!atomic_load(&sh->failed)) atomic_store(&sh->go, 1);
    bad = sup_reap(&sh->failed, pids, n + 1, names, done, bad);
    if (atomic_load(&sh->failed) || bad) { fprintf(stderr, "a producer or the consumer failed to start or run\n"); return 2; }
    if (!atomic_load(&sh->consumer_done)) { fprintf(stderr, "the consumer did not finish\n"); return 2; }

    printf("%-9s %10s %10s | %9s %9s %9s %9s %9s %9s | %8s %8s %8s\n", "producer", "req/s", "sent/s",
           "lat p50", "p90", "p99", "p99.9", "p99.99", "max", "lag p99", "lag max", "late");
    for (int w = 0; w <= n; w++) {
        const RStat *s = w < n ? &sh->prod[w] : &sh->all;
        char name[16];
        if (w < n) snprintf(name, sizeof name, "%d", w); else snprintf(name, sizeof name, "all");
        printf("%-9s %10.0f %10.0f | %9.0f %9.0f %9.0f %9.0f %9.0f %9.0f | %8.0f %8.0f %8lld\n", name,
               s->req_rate, s->ach_rate, s->lat[0], s->lat[1], s->lat[2], s->lat[3], s->lat[4], s->lat[5],
               s->lag_p99, s->lag_max, (long long)s->late);
    }
    if (pr.kind == PK_RAMP) {
        printf("per step (all producers):\n");
        for (int s = 0; s < pr.steps; s++) {
            const RStat *x = &sh->step[s];
            printf("step %-4d %10.0f %10.0f | %9.0f %9.0f %9.0f %9.0f %9.0f %9.0f | %8.0f %8.0f %8lld\n", s,
                   x->req_rate, x->ach_rate, x->lat[0], x->lat[1], x->lat[2], x->lat[3], x->lat[4], x->lat[5],
                   x->lag_p99, x->lag_max, (long long)x->late);
        }
    }
    printf("times in ns: latency = consumer receipt - scheduled send time; lag = actual - scheduled send time;"
           " late = sent more than %d ns after schedule\n", RLATE_NS);
    if (sh->errors) printf("first error: %s\n", sh->first_error);
    for (int w = 0; w < n; w++) { char name[16]; snprintf(name, sizeof name, "%d", w); rprint_line(label, &pr, n, name, &sh->prod[w], sh->errors); }
    rprint_line(label, &pr, n, "all", &sh->all, sh->errors);
    if (pr.kind == PK_RAMP)
        for (int s = 0; s < pr.steps; s++) { char name[16]; snprintf(name, sizeof name, "step%d", s); rprint_line(label, &pr, n, name, &sh->step[s], sh->errors); }
    int fail = bad || sh->errors;
    printf("TOTAL label=%s mode=rate profile=%s n=%d msgs=%lld errors=%lld status=%s\n", label, pr.text, n,
           (long long)sh->all.msgs, (long long)sh->errors, fail ? "FAIL" : "OK");
    return fail ? 1 : 0;
}

/* ── Append mode ─────────────────────────────────────────────────────────────
 *
 * N writer processes append to one fresh queue as fast as they can: no reader,
 * no schedule, no clock read per message. It measures how many messages the
 * writers can publish together (per writer and in all), and it drives the
 * queue's files hardest: every writer's mapper grows the shared header file at
 * nearly the same moment.
 *
 *   multi_writer_bench --mode append --n N --dir D [--iters I] [--warmup W] [--size >=32]
 *                      [--region BYTES] [--full-payload] [--cpus c0,..] [--mapper-cpu M]
 *                      [--sync] [--label L]
 *
 * --region BYTES: the queue's region size (a multiple of 32768; the largest
 * file is 256 regions, as in the defaults). The default, 4 MB, grows the
 * header file once per 524,288 messages; a small region (65536: once per
 * 8,192) makes file growth, and so its races, frequent.
 *
 * Each writer appends W warm-up then I measured messages; the measured span is
 * timed (monotonic clock, two reads per writer). Throughput in all = all
 * measured messages / (last writer's end - first writer's start).
 *
 * A message: a 24-byte header (writer, magic, sequence, size), a middle, and
 * an 8-byte trailer tag computed from (writer, sequence). The middle is, by
 * default, a fixed pattern per writer, built once before the timed loop, so a
 * message costs a 24-byte header copy and an 8-byte store besides the append:
 * throughput is the queue's, not the payload generator's. --full-payload makes
 * the middle depend on the sequence too (a 64-bit generator seeded by writer
 * and sequence, refilled for every message, inside the timed loop): slower,
 * but it also catches stale middle bytes left from an earlier message of the
 * same writer, which the fixed middle cannot. Use it for corruption hunting,
 * not for throughput figures.
 *
 * After every writer has exited, this process opens the queue again as a new
 * instance (synchronous mapping, a new poller) and reads everything back. It
 * checks: indices 0, 1, 2, ... with no gap; every message's magic, writer id
 * and length; each writer's sequence numbers 0, 1, 2, ... in order, none
 * missing or repeated; every middle byte and the trailer tag; and the totals,
 * per writer and in all. Index continuity alone is not enough: a file cut back and grown again
 * reads as free header slots, later appends take those indices again, and the
 * queue ends early with no gap — only the per-writer sequences show the lost
 * messages. Any failure: the first one is printed and the run exits 1.
 *
 * Self-check canaries: build with -DMW_CANARY_SKIP_SEQ (writer 1 skips one
 * sequence number) or -DMW_CANARY_BAD_TAG (writer 1 writes one message with a
 * wrong trailer tag); the read-back must report each. */

#define AMSG_MAGIC 0x4D574141u   /* "MWAA" */

typedef struct {
    uint32_t writer;
    uint32_t magic;
    uint64_t seq;
    uint32_t size;
    uint32_t pad;
} AMsg;                            /* first 24 bytes of every message; read with memcpy */

typedef struct {
    int64_t t_start, t_end;        /* monotonic ns around the measured appends */
    int64_t msgs;                  /* measured messages appended */
} AWriter;

typedef struct {
    atomic_int created, ready, go, failed;
    char       first_error[200];
    AWriter    w[MAX_WRITERS];
} AShared;

#define ATAG_BYTES 8

static inline uint64_t asplitmix(uint64_t *x)
{
    uint64_t z = (*x += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

static inline uint64_t atag(uint32_t w, uint64_t seq)          /* the trailer */
{
    uint64_t x = ((uint64_t)w << 56) ^ seq ^ 0xA5A5000000000000ull;
    return asplitmix(&x);
}

/* The middle, bytes [24, size - 8): fixed per writer (full == 0) or per writer
 * and sequence (full == 1). */
static void amiddle(uint8_t *msg, int size, uint32_t w, uint64_t seq, int full)
{
    uint64_t x = full ? (((uint64_t)w << 56) ^ (seq * 0x100000001B3ull) ^ 0x5151000000000000ull)
                      : (((uint64_t)w << 56) ^ 0x3C3C000000000000ull);
    int32_t end = size - ATAG_BYTES;
    for (int32_t j = (int32_t)sizeof(AMsg); j < end; j += 8) {
        uint64_t v = asplitmix(&x);
        int32_t k = end - j < 8 ? end - j : 8;
        memcpy(msg + j, &v, (size_t)k);
    }
}

static void afail(AShared *sh, int w, const char *what, int rc)
{
    if (atomic_exchange(&sh->failed, 1) == 0)
        snprintf(sh->first_error, sizeof sh->first_error, "writer %d: %s failed (rc=%d)", w, what, rc);
    _exit(2);
}

static int append_open(const char *dir, int32_t region, MmapqRuntime *rt, MmapqIndexedQueue **q)
{
    return mmapq_indexed_queue_create(dir, "mwq", region, MMAPQ_INDEXED_QUEUE_DEFAULT_RING_SIZE,
                                      MMAPQ_INDEXED_QUEUE_DEFAULT_REGIONS_TO_MAP_AHEAD, (int64_t)region * 256, 0,
                                      MMAPQ_INDEXED_QUEUE_DEFAULT_TIMEOUT_NS, 0, rt, rt, q);
}

static void append_writer(AShared *sh, int w, int cpu, int mapper_cpu, int use_sync, const char *dir,
                          int64_t warmup, int64_t iters, int size, int32_t region, int full)
{
    MmapqRuntime *rt = NULL;
    int rc;
    if (!use_sync) {        /* the mapper thread first: it inherits the creator's affinity */
        if ((rc = mmapq_runtime_region_mapper(&rt)) != 0) afail(sh, w, "runtime_region_mapper", rc);
        if (mapper_cpu >= 0 && (rc = mmapq_runtime_set_affinity(rt, mapper_cpu)) != 0)
            afail(sh, w, "runtime_set_affinity", rc);
    }
    if (cpu >= 0 && mmapq_thread_set_affinity(cpu) != 0) afail(sh, w, "set_affinity", errno);
    if (w != 0)
        while (!atomic_load(&sh->created))
            if (atomic_load(&sh->failed)) _exit(2);
    MmapqIndexedQueue *q = NULL;
    MmapqIndexedAppender *ap = NULL;
    if ((rc = append_open(dir, region, rt, &q)) != 0) afail(sh, w, "queue_create", rc);
    if (w == 0) atomic_store(&sh->created, 1);
    if ((rc = mmapq_indexed_queue_create_appender(q, &ap)) != 0) afail(sh, w, "create_appender", rc);
    uint8_t *msg = calloc(1, (size_t)size);
    if (!msg) afail(sh, w, "malloc", ENOMEM);
    if (!full) amiddle(msg, size, (uint32_t)w, 0, 0);       /* built once, outside the timed loop */

    atomic_fetch_add(&sh->ready, 1);
    while (!atomic_load(&sh->go))
        if (atomic_load(&sh->failed)) _exit(2);

    AMsg h = { .writer = (uint32_t)w, .magic = AMSG_MAGIC, .size = (uint32_t)size };
    const int64_t total = warmup + iters;
    int64_t t0 = 0;
    for (int64_t k = 0; k < total; k++) {
        if (k == warmup) t0 = (int64_t)mmapq_monotonic_nanos();
        h.seq = (uint64_t)k;
#ifdef MW_CANARY_SKIP_SEQ
        if (w == 1 && k >= warmup + 1000) h.seq = (uint64_t)k + 1;   /* canary build: a gap the read-back must report */
#endif
        memcpy(msg, &h, sizeof h);
        if (full) amiddle(msg, size, (uint32_t)w, h.seq, 1);
        uint64_t tag = atag((uint32_t)w, h.seq);
#ifdef MW_CANARY_BAD_TAG
        if (w == 1 && k == warmup + 1000) tag ^= 1;      /* canary build: one bad tag the read-back must report */
#endif
        memcpy(msg + size - ATAG_BYTES, &tag, ATAG_BYTES);
        int64_t idx = mmapq_indexed_appender_append(ap, msg, size);
        if (idx < 0) afail(sh, w, "append", (int)idx);
        if ((k & 0xFFFF) == 0 && atomic_load(&sh->failed)) _exit(2);
    }
    sh->w[w].t_end = (int64_t)mmapq_monotonic_nanos();
    sh->w[w].t_start = t0;
    sh->w[w].msgs = iters;
    mmapq_indexed_appender_close(ap);
    mmapq_indexed_queue_close(q);
    if (rt) { mmapq_runtime_close(rt); mmapq_runtime_destroy(rt); }
    _exit(0);
}

typedef struct {
    int      n, size, full;
    uint8_t *expect;                     /* scratch: the expected middle */
    int64_t  next_index;
    uint64_t next_seq[MAX_WRITERS];
    int64_t  errors;
    char     first_error[200];
} AVerify;

static MmapqNextMove on_append_msg(int64_t index, uint8_t appender_id, const void *data, int32_t length, void *ctx)
{
    (void)appender_id;
    AVerify *v = (AVerify *)ctx;
    char e[200] = "";
    AMsg h;
    if (index != v->next_index)
        snprintf(e, sizeof e, "index %lld read where %lld was next", (long long)index, (long long)v->next_index);
    else if (length != v->size)
        snprintf(e, sizeof e, "index %lld: length %d, expected %d", (long long)index, length, v->size);
    else {
        memcpy(&h, data, sizeof h);
        if (h.magic != AMSG_MAGIC || h.writer >= (uint32_t)v->n || h.size != (uint32_t)length)
            snprintf(e, sizeof e, "index %lld: not a benchmark message (writer %u, magic %08x, size %u)",
                     (long long)index, h.writer, h.magic, h.size);
        else if (h.seq != v->next_seq[h.writer])
            snprintf(e, sizeof e, "index %lld: writer %u sequence %llu where %llu was next (%s)", (long long)index,
                     h.writer, (unsigned long long)h.seq, (unsigned long long)v->next_seq[h.writer],
                     h.seq > v->next_seq[h.writer] ? "messages missing" : "repeated or out of order");
        else {
            const uint8_t *b = (const uint8_t *)data;
            uint64_t tag;
            memcpy(&tag, b + length - ATAG_BYTES, ATAG_BYTES);
            amiddle(v->expect, length, h.writer, h.seq, v->full);
            if (tag != atag(h.writer, h.seq))
                snprintf(e, sizeof e, "index %lld: writer %u sequence %llu: trailer tag is wrong",
                         (long long)index, h.writer, (unsigned long long)h.seq);
            else
                for (int32_t j = (int32_t)sizeof h; j < length - ATAG_BYTES; j++)
                    if (b[j] != v->expect[j]) {
                        snprintf(e, sizeof e, "index %lld: writer %u sequence %llu: payload byte %d is wrong",
                                 (long long)index, h.writer, (unsigned long long)h.seq, j);
                        break;
                    }
        }
        if (h.magic == AMSG_MAGIC && h.writer < (uint32_t)v->n && h.seq >= v->next_seq[h.writer])
            v->next_seq[h.writer] = h.seq + 1;      /* resynchronise, so one fault is reported once */
    }
    if (e[0] && v->errors++ == 0) snprintf(v->first_error, sizeof v->first_error, "%s", e);
    v->next_index = index + 1;
    return MMAPQ_NEXT_ADVANCE;
}

static int append_main(int argc, char **argv)
{
    int n = 1, size = 64, mapper_cpu = -1, use_sync = 0, ncpus = 0, full = 0;
    int64_t iters = 10000000, warmup = 100000, region = MMAPQ_INDEXED_QUEUE_DEFAULT_REGION_SIZE;
    const char *dir = NULL, *label = "-";
    int cpus[MAX_WRITERS];
    for (int i = 0; i < MAX_WRITERS; i++) cpus[i] = -1;
    for (int i = 1; i < argc; i++) {
        const char *a = argv[i], *v = (i + 1 < argc) ? argv[i + 1] : NULL;
        if (!strcmp(a, "--mode") && v) { i++; }
        else if (!strcmp(a, "--n") && v) { n = atoi(v); i++; }
        else if (!strcmp(a, "--iters") && v) { iters = atoll(v); i++; }
        else if (!strcmp(a, "--warmup") && v) { warmup = atoll(v); i++; }
        else if (!strcmp(a, "--size") && v) { size = atoi(v); i++; }
        else if (!strcmp(a, "--region") && v) { region = atoll(v); i++; }
        else if (!strcmp(a, "--full-payload")) full = 1;
        else if (!strcmp(a, "--dir") && v) { dir = v; i++; }
        else if (!strcmp(a, "--cpus") && v) { ncpus = parse_cpus(v, cpus, MAX_WRITERS); i++; }
        else if (!strcmp(a, "--mapper-cpu") && v) { mapper_cpu = atoi(v); i++; }
        else if (!strcmp(a, "--label") && v) { label = v; i++; }
        else if (!strcmp(a, "--sync")) use_sync = 1;
        else { fprintf(stderr, "unknown or incomplete argument: %s\n", a); return 2; }
    }
    if (n < 1 || n > MAX_WRITERS || iters < 1 || warmup < 0 || size < (int)sizeof(AMsg) + ATAG_BYTES || !dir
        || region < 32768 || region > (1 << 30) || region % 32768 != 0
        || (double)n * (double)(warmup + iters) > 2e9) {
        fprintf(stderr, "usage: multi_writer_bench --mode append --n 1..%d --dir D [--iters I] [--warmup W]"
                        " [--size >=%d] [--region BYTES: a multiple of 32768] [--full-payload] [--cpus c0,c1,..]"
                        " [--mapper-cpu M] [--sync] [--label L] (at most 2e9 messages in all)\n", MAX_WRITERS,
                        (int)sizeof(AMsg) + ATAG_BYTES);
        return 2;
    }
    if (ncpus < 0 || (ncpus > 0 && ncpus < n)) { fprintf(stderr, "--cpus must list at least --n cores\n"); return 2; }
    for (int i = 0; i < n; i++)
        if (cpus[i] >= 0 && cpus[i] == mapper_cpu) {
            fprintf(stderr, "--mapper-cpu %d is also a writer core\n", mapper_cpu);
            return 2;
        }
    AShared *sh = mmap(NULL, sizeof(AShared), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (sh == MAP_FAILED) { perror("mmap"); return 2; }
    memset(sh, 0, sizeof *sh);
    printf("multi_writer_bench: mode=append n=%d iters=%lld warmup=%lld size=%d region=%lld payload=%s dir=%s runtime=%s"
           " mapper_cpu=%d label=%s\n", n, (long long)iters, (long long)warmup, size, (long long)region,
           full ? "full" : "fixed", dir, use_sync ? "sync" : "region_mapper", mapper_cpu, label);
    fflush(stdout);

    pid_t pids[MAX_WRITERS];
    for (int w = 0; w < n; w++) {
        pid_t p = fork();
        if (p < 0) { perror("fork"); atomic_store(&sh->failed, 1); return 2; }
        if (p == 0) append_writer(sh, w, cpus[w], mapper_cpu, use_sync, dir, warmup, iters, size, (int32_t)region, full);
        pids[w] = p;
    }
    char nbuf[MAX_WRITERS][24];
    const char *names[MAX_WRITERS];
    int done[MAX_WRITERS] = {0}, bad = 0;
    for (int w = 0; w < n; w++) { snprintf(nbuf[w], sizeof nbuf[w], "writer %d", w); names[w] = nbuf[w]; }
    sup_wait_ready(&sh->ready, n, &sh->failed, pids, n, names, done, &bad, 60.0);
    if (!atomic_load(&sh->failed)) atomic_store(&sh->go, 1);
    bad = sup_reap(&sh->failed, pids, n, names, done, bad);
    if (atomic_load(&sh->failed) || bad) {
        fprintf(stderr, "%s\n", sh->first_error[0] ? sh->first_error : "a writer did not finish");
        printf("TOTAL label=%s mode=append n=%d tput=0 errors=1 status=FAIL\n", label, n);
        return 1;
    }

    /* ── read-back, as a new queue instance ── */
    AVerify v = { .n = n, .size = size, .full = full, .expect = calloc(1, (size_t)size) };
    if (!v.expect) { perror("calloc"); return 2; }
    MmapqIndexedQueue *q = NULL;
    MmapqIndexedPoller *po = NULL;
    int rc = append_open(dir, (int32_t)region, NULL, &q);
    if (rc == 0) rc = mmapq_indexed_queue_create_poller(q, &po);
    if (rc != 0) { fprintf(stderr, "read-back: opening the queue failed (rc=%d)\n", rc); return 2; }
    const int64_t expected = (int64_t)n * (warmup + iters);
    for (;;) {
        MmapqPollResult r = mmapq_indexed_poller_poll(po, on_append_msg, &v);
        if (r == MMAPQ_POLL_ADVANCED) continue;
        if (r != MMAPQ_POLL_END_OF_STREAM && v.errors++ == 0)
            snprintf(v.first_error, sizeof v.first_error, "read-back: poll returned %d (last error %d) at index %lld",
                     (int)r, (int)mmapq_indexed_poller_last_error(po), (long long)v.next_index);
        break;
    }
    mmapq_indexed_poller_close(po);
    mmapq_indexed_queue_close(q);
    for (int w = 0; w < n; w++)
        if (v.next_seq[w] != (uint64_t)(warmup + iters) && v.errors++ == 0)
            snprintf(v.first_error, sizeof v.first_error, "writer %d: %llu messages read back, %lld appended",
                     w, (unsigned long long)v.next_seq[w], (long long)(warmup + iters));
    if (v.next_index != expected && v.errors++ == 0)
        snprintf(v.first_error, sizeof v.first_error, "%lld messages read back, %lld appended",
                 (long long)v.next_index, (long long)expected);

    int64_t t_first = INT64_MAX, t_last = 0, measured = 0;
    printf("%-6s %-4s %12s %10s %12s\n", "writer", "cpu", "msgs", "Mmsg/s", "MB/s");
    for (int w = 0; w < n; w++) {
        AWriter *a = &sh->w[w];
        double secs = (double)(a->t_end - a->t_start) / 1e9;
        if (a->t_start < t_first) t_first = a->t_start;
        if (a->t_end > t_last) t_last = a->t_end;
        measured += a->msgs;
        printf("%-6d %-4d %12lld %10.3f %12.1f\n", w, cpus[w], (long long)a->msgs, (double)a->msgs / secs / 1e6,
               (double)a->msgs * size / secs / 1e6);
    }
    double span = (double)(t_last - t_first) / 1e9;
    double tput = (double)measured / span;
    printf("%-6s %-4s %12lld %10.3f %12.1f\n", "all", "-", (long long)measured, tput / 1e6, tput * size / 1e6);
    printf("read-back: %lld messages, indices 0..%lld, %d writers: %s\n", (long long)v.next_index,
           (long long)v.next_index - 1, n, v.errors ? "FAILED" : "complete, in order, payload intact");
    if (v.errors) printf("first error: %s (%lld errors)\n", v.first_error, (long long)v.errors);
    for (int w = 0; w < n; w++) {
        AWriter *a = &sh->w[w];
        printf("ARESULT label=%s n=%d writer=%d cpu=%d size=%d region=%lld msgs=%lld tput=%.0f\n", label, n, w, cpus[w],
               size, (long long)region, (long long)a->msgs, (double)a->msgs / ((double)(a->t_end - a->t_start) / 1e9));
    }
    printf("TOTAL label=%s mode=append n=%d size=%d region=%lld payload=%s tput=%.0f mbps=%.1f readback=%lld errors=%lld status=%s\n",
           label, n, size, (long long)region, full ? "full" : "fixed", tput, tput * size / 1e6, (long long)v.next_index, (long long)v.errors, v.errors ? "FAIL" : "OK");
    return v.errors ? 1 : 0;
}

/* ── --self-test: the profile parser and the schedules ── */

static int rate_self_test(void)
{
    int cases = 0, fails = 0;
#define ST_CHECK(name, cond) do { cases++; if (cond) printf("  ok   %s\n", name); else { printf("  FAIL %s\n", name); fails++; } } while (0)
    Profile p;
    char err[200];
    static const char *bad[] = {
        "flat:rate=1", "constant", "constant:rate=0", "constant:rate=-5", "constant:rate=1x", "constant:size=3",
        "poisson:seed=3", "burst:rate=1M", "burst:rate=1M,size=1.5", "ramp:from=1k,to=2k", "ramp:from=1k,to=2k,over=1",
        "ramp:from=1k,to=2k,over=1s,steps=1", "constant:rate", "constant:rate=1k,rate", "ramp:rate=1k,from=1k,to=2k,over=1s",
    };
    int refused = 0;
    for (size_t i = 0; i < sizeof bad / sizeof bad[0]; i++) refused += parse_profile(bad[i], &p, err, sizeof err) != 0;
    ST_CHECK("15 malformed profiles refused", refused == 15);
    ST_CHECK("constant:rate=2.5M parses", parse_profile("constant:rate=2.5M", &p, err, sizeof err) == 0
             && p.rate == 2.5e6 && !strcmp(p.text, "constant:rate=2500000"));
    ST_CHECK("ramp defaults steps=10", parse_profile("ramp:from=100k,to=1M,over=500ms", &p, err, sizeof err) == 0
             && p.steps == 10 && p.over_ns == 500000000);

    Sched s;
    uint32_t step;
    int64_t prev, t;
    int ok;

    /* constant: exact 1 µs spacing after the warm-up; warm-up steps marked */
    parse_profile("constant:rate=1M", &p, err, sizeof err);
    sched_init(&s, &p, 0, 1, 1000, 5);
    ok = 1;
    for (int k = 0; k < 5; k++) { t = sched_next(&s, &step); ok &= step == RSTEP_WARM && t == 1000 + k * 1000; }
    prev = sched_next(&s, &step); ok &= step == 0 && prev == 1000 + 5000;
    for (int k = 0; k < 100000; k++) { t = sched_next(&s, &step); ok &= (t - prev == 1000) && step == 0; prev = t; }
    ST_CHECK("constant: warm-up then exact 1000 ns spacing", ok);

    /* producers are offset by a fraction of the period */
    Sched a, b;
    sched_init(&a, &p, 0, 4, 0, 0); sched_init(&b, &p, 1, 4, 0, 0);
    ST_CHECK("constant: producer 1 of 4 starts 250 ns after producer 0",
             sched_next(&b, &step) - sched_next(&a, &step) == 250);

    /* poisson: mean gap within 1 % over 1M gaps, never decreasing, reproducible */
    parse_profile("poisson:rate=1M,seed=7", &p, err, sizeof err);
    sched_init(&s, &p, 0, 1, 0, 0);
    int64_t first = sched_next(&s, &step), last = first;
    ok = 1;
    for (int k = 0; k < 1000000; k++) { t = sched_next(&s, &step); ok &= t >= last; last = t; }
    double mean = (double)(last - first) / 1e6;
    ST_CHECK("poisson: times never decrease, mean gap within 1 % of 1000 ns", ok && mean > 990 && mean < 1010);
    Sched s2;
    sched_init(&s2, &p, 0, 1, 0, 0);
    sched_init(&s, &p, 0, 1, 0, 0);
    ok = 1;
    for (int k = 0; k < 1000; k++) ok &= sched_next(&s, &step) == sched_next(&s2, &step);
    ST_CHECK("poisson: the same seed gives the same schedule", ok);

    /* burst: groups of 10 at one time, groups 10 µs apart (1M/s on average) */
    parse_profile("burst:rate=1M,size=10", &p, err, sizeof err);
    sched_init(&s, &p, 0, 1, 0, 0);
    ok = 1;
    for (int g = 0; g < 1000; g++)
        for (int i = 0; i < 10; i++) ok &= sched_next(&s, &step) == (int64_t)g * 10000;
    ST_CHECK("burst: 10 back to back, groups 10000 ns apart", ok);

    /* ramp: 10 steps 100k..1M over 1 s; counts, rates and step boundaries */
    parse_profile("ramp:from=100k,to=1M,over=1s", &p, err, sizeof err);
    int64_t want = 0;
    for (int i = 0; i < 10; i++) want += ramp_count(&p, i);
    ST_CHECK("ramp: 10 steps, 550000 messages (100k..1M per s for 0.1 s each)", want == 550000 && ramp_count(&p, 0) == 10000
             && ramp_count(&p, 9) == 100000 && ramp_rate(&p, 3) == 400000);
    sched_init(&s, &p, 0, 1, 0, 0);
    ok = 1; prev = -1;
    int64_t per_step[10] = { 0 };
    int64_t step_t0[10];
    for (int64_t k = 0; k < want; k++) {
        t = sched_next(&s, &step);
        ok &= t >= prev && step < 10;
        if (step < 10) { if (!per_step[step]) step_t0[step] = t; per_step[step]++; }
        prev = t;
    }
    for (int i = 0; i < 10; i++) ok &= per_step[i] == ramp_count(&p, i) && step_t0[i] == (int64_t)i * 100000000;
    ST_CHECK("ramp: times never decrease, each step at its start time with its count", ok);

    printf("self-test: %d/%d cases ok\n", cases - fails, cases);
#undef ST_CHECK
    return fails ? 1 : 0;
}

int main(int argc, char **argv)
{
    for (int i = 1; i < argc; i++) {
        if (!strcmp(argv[i], "--self-test")) return rate_self_test();
        if (!strcmp(argv[i], "--check-profile") && i + 1 < argc) {   /* parse one profile; print it filled in */
            Profile pr;
            char err[200];
            if (parse_profile(argv[i + 1], &pr, err, sizeof err)) { fprintf(stderr, "--profile: %s\n", err); return 2; }
            printf("%s\n", pr.text);
            return 0;
        }
        if (!strcmp(argv[i], "--mode") && i + 1 < argc) {
            if (!strcmp(argv[i + 1], "rate")) return rate_main(argc, argv);
            if (!strcmp(argv[i + 1], "append")) return append_main(argc, argv);
            if (strcmp(argv[i + 1], "selfloop")) { fprintf(stderr, "--mode is selfloop, rate or append\n"); return 2; }
        }
    }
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
        else if (!strcmp(a, "--mode") && v) { i++; }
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
    char nbuf[MAX_WRITERS][24];
    const char *names[MAX_WRITERS];
    int done[MAX_WRITERS] = {0}, bad = 0;
    for (int w = 0; w < n; w++) { snprintf(nbuf[w], sizeof nbuf[w], "writer %d", w); names[w] = nbuf[w]; }
    sup_wait_ready(&sh->ready, n, &sh->failed, pids, n, names, done, &bad, 60.0);
    if (!atomic_load(&sh->failed)) atomic_store(&sh->go, 1);
    bad = sup_reap(&sh->failed, pids, n, names, done, bad);
    if (atomic_load(&sh->failed) || bad) { fprintf(stderr, "a writer failed to start or run\n"); return 2; }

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
