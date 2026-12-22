#include "unity.h"
#include "mmap_platform.h"
#include "indexed_queue.h"
#include "indexed_appender.h"
#include "runtime.h"
#include "indexed_poller.h"
#include "indexed_batch_appender.h"
#include "indexed_batch_queue.h"
#include "indexed_batch_poller.h"
#include "batch_payload_iterator.h"
#include "internal/test_hooks.h"

#include <stdio.h>
#include <stdlib.h>
#include <signal.h>
#include <stdatomic.h>
#include <sched.h>
#include <pthread.h>
#include <string.h>
#include <time.h>
#include <sys/mman.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

static const char    *DIR       = "/tmp";
static const char    *QUEUE     = "mmap_test_rring";
static const int32_t  REGION_SZ = 4096 * 16;
static const int      RING_SZ   = 4;
static const int64_t  MAX_FILE  = (int64_t)4096 * 16 * 64;
static const uint64_t TIMEOUT   = 5000000000ULL;

static void cleanup(void)
{
    char cmd[512];
    snprintf(cmd, sizeof(cmd), "rm -rf %s/%s", DIR, QUEUE);
    int rc = system(cmd); (void)rc;
}

void setUp(void)    { cleanup(); }
void tearDown(void) { cleanup(); }

/* Parent watchdog: the pre-fix behaviors are a HANG or a child crash, so
 * an assertion in the child would never fire — kill the child after 10 s
 * instead and require a clean exit 0. */
static void assert_child_exits_zero(pid_t pid)
{
    int status = 0;
    int reaped = 0;
    for (int i = 0; i < 100; i++) {
        if (waitpid(pid, &status, WNOHANG) == pid) { reaped = 1; break; }
        usleep(100000);
    }
    if (!reaped) {
        kill(pid, SIGKILL);
        waitpid(pid, &status, 0);
        TEST_FAIL_MESSAGE("child hung or crashed: close sequence did not finish in 10 s");
    }
    TEST_ASSERT(WIFEXITED(status));
    TEST_ASSERT_EQUAL_INT(0, WEXITSTATUS(status));
}

/* Child body: close the runtime before the appender. Pre-fix (C-01),
 * async_ring_close registers the deregistration executable with the
 * already-closed runtime, never checks the 0 return, and spins forever
 * waiting for it to run. Exit codes: 0 = full close sequence completed;
 * 2 = a setup step failed. */
static void child_close_appender_after_runtime_close(void)
{
    MmapqRuntime *rt = NULL;
    if (mmapq_runtime_region_mapper(&rt) != 0 || rt == NULL) _exit(2);

    MmapqIndexedQueue *q = NULL;
    if (mmapq_indexed_queue_create(DIR, QUEUE, REGION_SZ, RING_SZ, 1,
                                   MAX_FILE, 0, TIMEOUT, 0, rt, rt, &q) != 0)
        _exit(2);

    MmapqIndexedAppender *a = NULL;
    if (mmapq_indexed_queue_create_appender(q, &a) != 0 || a == NULL) _exit(2);

    mmapq_runtime_close(rt);         /* joins the runtime thread */
    mmapq_indexed_appender_close(a); /* pre-fix: never returns */
    mmapq_indexed_queue_close(q);
    mmapq_runtime_destroy(rt);
    _exit(0);
}

void test_region_ring_close_after_runtime_close_returns(void)
{
    pid_t pid = fork();
    TEST_ASSERT(pid >= 0);
    if (pid == 0) child_close_appender_after_runtime_close();
    assert_child_exits_zero(pid);
}


/* Runs under TSan too, unlike the test_runtime.c forks: this binary's
 * parent process never creates threads, so the fork is single-threaded
 * and TSan's die_after_fork does not fire (verified by execution). */

typedef struct {
    atomic_int      entered;  /* set once the runtime thread is inside execute */
    atomic_int      release;  /* 0 = keep spinning */
    atomic_int      closed;   /* set by the drain's close() on the resumed thread */
    MmapqExecutable exec;
} SlowExec;

static int slow_mapper_execute(MmapqExecutable *self)
{
    SlowExec *se = (SlowExec *)self->ctx;
    atomic_store_explicit(&se->entered, 1, memory_order_release);
    while (!atomic_load_explicit(&se->release, memory_order_acquire))
        sched_yield();
    return 1;
}

static int wedged_mapper_execute(MmapqExecutable *self)
{
    SlowExec *se = (SlowExec *)self->ctx;
    atomic_store_explicit(&se->entered, 1, memory_order_release);
    for (;;) sched_yield();   /* never returns, never observes closed */
    /* unreachable; keeps -Wreturn-type quiet */
    return 0;
}

static void slow_mapper_close(MmapqExecutable *self)
{
    SlowExec *se = (SlowExec *)self->ctx;
    atomic_store_explicit(&se->closed, 1, memory_order_release);
}

/* Child body: a runtime with a 200 ms close timeout drives the queue's
 * async rings; a slow executable wedges the runtime thread so
 * mmapq_runtime_close detaches instead of joining (C-02). Closing the
 * appender afterwards must not free the mapping state the live thread
 * can still reach: pre-fix async_ring_close's register-failed branch
 * frees mapping_impl and ring destroy frees the regions and file mapper,
 * and the resumed thread walks straight into them (ASan:
 * heap-use-after-free in async_mapping_close). Exit codes: 0 = survived;
 * 2 = a setup step failed. */
static void child_ring_close_after_detached_runtime_close(void)
{
    MmapqIdleStrategy *idle = NULL;
    if (mmapq_idle_strategy_busy_spin_create(&idle) != 0) _exit(2);

    MmapqRuntime *rt = NULL;
    if (mmapq_runtime_create("slow-mapper-rt", idle, 200000000ULL,
                             NULL, NULL, &rt) != 0)
        _exit(2);

    MmapqIndexedQueue *q = NULL;
    if (mmapq_indexed_queue_create(DIR, QUEUE, REGION_SZ, RING_SZ, 1,
                                   MAX_FILE, 0, TIMEOUT, 0, rt, rt, &q) != 0)
        _exit(2);

    MmapqIndexedAppender *a = NULL;
    if (mmapq_indexed_queue_create_appender(q, &a) != 0 || a == NULL) _exit(2);

    static SlowExec slow;
    atomic_store(&slow.entered, 0);
    atomic_store(&slow.release, 0);
    atomic_store(&slow.closed,  0);
    slow.exec.execute = slow_mapper_execute;
    slow.exec.close   = slow_mapper_close;
    slow.exec.ctx     = &slow;
    if (mmapq_runtime_register(rt, &slow.exec) != 1) _exit(2);

    /* Wait until the runtime thread is observably inside execute() —
     * without the handshake close() could win the race and the test
     * would pass without exercising the detach. */
    int entered = 0;
    for (int i = 0; i < 5000; i++) {
        if (atomic_load_explicit(&slow.entered, memory_order_acquire)) { entered = 1; break; }
        usleep(1000);
    }
    if (!entered) _exit(2);

    mmapq_runtime_close(rt);          /* join budget exhausts → detach */
    mmapq_indexed_appender_close(a);  /* ring close + ring destroy */
    mmapq_indexed_queue_close(q);

    atomic_store_explicit(&slow.release, 1, memory_order_release);
    /* Wait for the resumed thread to reach the drain's close() — the
     * freed-state reads this pin targets (mapping_impl in
     * async_mapping_close, regions, file mapper) all happen before it —
     * and waiting (instead of a bare sleep + _exit) lets a sanitizer
     * report complete before the process dies. */
    for (int i = 0; i < 5000; i++) {
        if (atomic_load_explicit(&slow.closed, memory_order_acquire)) break;
        usleep(1000);
    }
    usleep(100000);                   /* drain tail */
    _exit(0);
}

void test_async_ring_close_after_detached_runtime_close_no_uaf(void)
{
    pid_t pid = fork();
    TEST_ASSERT(pid >= 0);
    if (pid == 0) child_ring_close_after_detached_runtime_close();
    assert_child_exits_zero(pid);
}

/* Child body (CAND-24 P1): the ring is closed while a never-returning
 * executable wedges the runtime thread (probe H1 — ring closed BEFORE the
 * wedged runtime, the opposite ordering of C-02). Pre-fix,
 * async_ring_close's deregister wait has no deadline and the appender
 * close never returns. Post-fix the wait times out at the ring's
 * timeout_ns (500 ms) and takes the B2 mapper_detached leak path.
 * Exit codes: 0 = full close sequence completed; 2 = a setup step
 * failed. */
static void child_ring_close_wedged_runtime(void)
{
    MmapqIdleStrategy *idle = NULL;
    if (mmapq_idle_strategy_busy_spin_create(&idle) != 0) _exit(2);

    MmapqRuntime *rt = NULL;
    if (mmapq_runtime_create("c24-wedged-rt", idle, 500000000ULL,
                             NULL, NULL, &rt) != 0)
        _exit(2);

    MmapqIndexedQueue *q = NULL;
    if (mmapq_indexed_queue_create(DIR, QUEUE, REGION_SZ, RING_SZ, 1,
                                   MAX_FILE, 0, 500000000ULL, 0, rt, rt, &q) != 0)
        _exit(2);

    MmapqIndexedAppender *a = NULL;
    if (mmapq_indexed_queue_create_appender(q, &a) != 0 || a == NULL) _exit(2);

    static SlowExec wedged;
    atomic_store(&wedged.entered, 0);
    atomic_store(&wedged.release, 0);
    atomic_store(&wedged.closed,  0);
    wedged.exec.execute = wedged_mapper_execute;
    wedged.exec.close   = slow_mapper_close;
    wedged.exec.ctx     = &wedged;
    if (mmapq_runtime_register(rt, &wedged.exec) != 1) _exit(2);

    /* Same entered-handshake as the C-02 child: without it the ring close
     * could win the race against the wedge and pass vacuously. */
    int entered = 0;
    for (int i = 0; i < 5000; i++) {
        if (atomic_load_explicit(&wedged.entered, memory_order_acquire)) { entered = 1; break; }
        usleep(1000);
    }
    if (!entered) _exit(2);

    mmapq_indexed_appender_close(a);  /* pre-fix: never returns */
    mmapq_indexed_queue_close(q);
    mmapq_runtime_close(rt);          /* budget exhausts → detach */
    mmapq_runtime_destroy(rt);        /* leaks the detached runtime */
    _exit(0);                         /* the wedged thread dies with the process */
}

void test_async_ring_close_wedged_runtime_returns_after_deadline(void)
{
    pid_t pid = fork();
    TEST_ASSERT(pid >= 0);
    if (pid == 0) child_ring_close_wedged_runtime();
    assert_child_exits_zero(pid);
}

/* Releaser for the H2 control: lift the wedge 500 ms into the close. */
static void *release_mapper_after_500ms(void *arg)
{
    usleep(500000);
    atomic_store_explicit(&((SlowExec *)arg)->release, 1, memory_order_release);
    return NULL;
}

/* Child body (CAND-24 P2, H2 control — passes pre AND post-fix): same
 * shape as P1 but the wedge lifts 500 ms into the close, well inside the
 * ring's 2 s timeout. The deregister wait must complete NORMALLY (no
 * deadline, no leak path): the ring's mapping state is freed by the
 * deregistration executable, the runtime close joins. Exit codes:
 * 0 = full close sequence completed; 2 = a setup step failed;
 * 3 = appender close returned in < 400 ms (deadline fired on a healthy
 * close — the leak path taken on the normal path). */
static void child_ring_close_slow_runtime(void)
{
    MmapqIdleStrategy *idle = NULL;
    if (mmapq_idle_strategy_busy_spin_create(&idle) != 0) _exit(2);

    MmapqRuntime *rt = NULL;
    if (mmapq_runtime_create("c24-slow-rt", idle, 2000000000ULL,
                             NULL, NULL, &rt) != 0)
        _exit(2);

    MmapqIndexedQueue *q = NULL;
    if (mmapq_indexed_queue_create(DIR, QUEUE, REGION_SZ, RING_SZ, 1,
                                   MAX_FILE, 0, 2000000000ULL, 0, rt, rt, &q) != 0)
        _exit(2);

    MmapqIndexedAppender *a = NULL;
    if (mmapq_indexed_queue_create_appender(q, &a) != 0 || a == NULL) _exit(2);

    static SlowExec slow;
    atomic_store(&slow.entered, 0);
    atomic_store(&slow.release, 0);
    atomic_store(&slow.closed,  0);
    slow.exec.execute = slow_mapper_execute;
    slow.exec.close   = slow_mapper_close;
    slow.exec.ctx     = &slow;
    if (mmapq_runtime_register(rt, &slow.exec) != 1) _exit(2);

    int entered = 0;
    for (int i = 0; i < 5000; i++) {
        if (atomic_load_explicit(&slow.entered, memory_order_acquire)) { entered = 1; break; }
        usleep(1000);
    }
    if (!entered) _exit(2);

    pthread_t rel;
    if (pthread_create(&rel, NULL, release_mapper_after_500ms, &slow) != 0) _exit(2);
    pthread_detach(rel);

    /* Rule-11 review: assert the close actually WAITED for the slow task
     * (the normal path), not merely that it returned — a deadline that
     * fires on every close (reviewer mutant MX-b) returns at once and
     * leaks; without this assertion only LSan caught that. */
    uint64_t t0 = mmapq_monotonic_nanos();
    mmapq_indexed_appender_close(a);  /* waits out the wedge (~500 ms) */
    uint64_t waited_ms = (mmapq_monotonic_nanos() - t0) / 1000000ULL;
    if (waited_ms < 400) _exit(3);    /* deadline fired early — leak path on a healthy close */

    mmapq_indexed_queue_close(q);
    mmapq_runtime_close(rt);          /* joins */
    mmapq_runtime_destroy(rt);
    _exit(0);
}

void test_async_ring_close_slow_runtime_completes_without_deadline(void)
{
    pid_t pid = fork();
    TEST_ASSERT(pid >= 0);
    if (pid == 0) child_ring_close_slow_runtime();
    assert_child_exits_zero(pid);
}

/* Child body: the ring closes give up on a held runtime thread, which then
 * resumes. The re-touch reads the append position inside the appender, so the
 * appender's close must leak the struct with the mapping state. Freeing it is a
 * heap-use-after-free in async_retouch (ASan). */
static void child_retouch_after_timed_out_close(int batch)
{
    MmapqIdleStrategy *idle = NULL;
    if (mmapq_idle_strategy_busy_spin_create(&idle) != 0) _exit(2);
    MmapqRuntime *rt = NULL;
    if (mmapq_runtime_create("held-rt", idle, 2000000000ULL, NULL, NULL, &rt) != 0) _exit(2);
    MmapqIndexedQueue *q = NULL;
    MmapqIndexedAppender *a = NULL;
    MmapqIndexedBatchQueue *bq = NULL;
    MmapqIndexedBatchAppender *ba = NULL;
    if (batch) {
        if (mmapq_indexed_batch_queue_create(DIR, QUEUE, REGION_SZ, RING_SZ, 1,
                                             MAX_FILE, 0, 200000000ULL, 0, rt, rt, &bq) != 0)
            _exit(2);
        if (mmapq_indexed_batch_queue_create_appender(bq, &ba) != 0) _exit(2);
        if (mmapq_indexed_batch_appender_append_and_commit(ba, "x", 1) < 0) _exit(2);
    } else {
        if (mmapq_indexed_queue_create(DIR, QUEUE, REGION_SZ, RING_SZ, 1,
                                       MAX_FILE, 0, 200000000ULL, 0, rt, rt, &q) != 0)
            _exit(2);
        if (mmapq_indexed_queue_create_appender(q, &a) != 0 || a == NULL) _exit(2);
        if (mmapq_indexed_appender_append(a, "x", 1) < 0) _exit(2);
    }

    static SlowExec held;
    held.exec.execute = slow_mapper_execute;
    held.exec.close   = slow_mapper_close;
    held.exec.ctx     = &held;
    if (mmapq_runtime_register(rt, &held.exec) != 1) _exit(2);
    int entered = 0;
    for (int i = 0; i < 5000 && !entered; i++) {
        entered = atomic_load_explicit(&held.entered, memory_order_acquire);
        usleep(1000);
    }
    if (!entered) _exit(2);

    if (batch) mmapq_indexed_batch_appender_close(ba);
    else       mmapq_indexed_appender_close(a);      /* every ring's wait expires */
    atomic_store_explicit(&held.release, 1, memory_order_release);
    usleep(100000);                       /* the resumed thread sweeps the rings */
    if (q != NULL)  mmapq_indexed_queue_close(q);
    if (bq != NULL) mmapq_indexed_batch_queue_close(bq);
    mmapq_runtime_close(rt);
    _exit(0);                             /* not exit(): the leak is deliberate */
}

void test_retouch_after_timed_out_close_no_uaf(void)
{
    pid_t pid = fork();
    TEST_ASSERT(pid >= 0);
    if (pid == 0) child_retouch_after_timed_out_close(0);
    assert_child_exits_zero(pid);
}

void test_batch_retouch_after_timed_out_close_no_uaf(void)
{
    cleanup();                            /* a single-message queue may be there */
    pid_t pid = fork();
    TEST_ASSERT(pid >= 0);
    if (pid == 0) child_retouch_after_timed_out_close(1);
    assert_child_exits_zero(pid);
}

#ifdef MMAPQ_TEST_HOOKS
static int     retouch_bad;
static int64_t retouch_read;
static MmapqNextMove retouch_check(int64_t index, uint8_t appender_id, const void *data, int32_t length, void *ctx)
{
    (void)index; (void)appender_id; (void)ctx;
    const unsigned char *p = data;
    if (length != 1 + (int32_t)(retouch_read % 200)) retouch_bad++;
    for (int32_t i = 0; i < length; i++) if (p[i] != (unsigned char)(retouch_read + i)) { retouch_bad++; break; }
    retouch_read++;
    return MMAPQ_NEXT_ADVANCE;
}

/* The runtime thread re-touches regions the producer is writing. With the
 * default age limit no short test gets there, so the limit is set to 0. */
void test_retouch_of_regions_in_use_keeps_every_byte(void)
{
    enum { MESSAGES = 20000 };
    mmapq_test_hook_set_retouch_min_age_ns(0);
    MmapqRuntime *rt = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_runtime_region_mapper(&rt));
    MmapqIndexedQueue *q = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create(DIR, QUEUE, REGION_SZ, RING_SZ, 1,
                                                        MAX_FILE, 0, TIMEOUT, 0, rt, rt, &q));
    MmapqIndexedAppender *a = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_appender(q, &a));
    unsigned char m[256];
    for (int64_t i = 0; i < MESSAGES; i++) {
        int32_t length = 1 + (int32_t)(i % 200);
        for (int32_t k = 0; k < length; k++) m[k] = (unsigned char)(i + k);
        TEST_ASSERT_EQUAL_INT64(i, mmapq_indexed_appender_append(a, m, length));
        if (i % 50 == 0) usleep(500);        /* ~200 ms in all: dozens of sweeps */
    }
    int64_t calls = mmapq_test_hook_retouch_calls();
    mmapq_indexed_appender_close(a);
    mmapq_test_hook_set_retouch_min_age_ns(UINT64_C(50000000));

    MmapqIndexedPoller *p = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_poller(q, &p));
    retouch_bad = 0; retouch_read = 0;
    while (mmapq_indexed_poller_poll(p, retouch_check, NULL) == MMAPQ_POLL_ADVANCED) {}
    mmapq_indexed_poller_close(p);
    mmapq_indexed_queue_close(q);
    mmapq_runtime_close(rt);
    mmapq_runtime_destroy(rt);
    TEST_ASSERT_GREATER_THAN_INT64_MESSAGE(10, calls, "the re-touch hardly ran: the test proves nothing");
    TEST_ASSERT_EQUAL_INT64(MESSAGES, retouch_read);
    TEST_ASSERT_EQUAL_INT(0, retouch_bad);
}

static MmapqNextMove batch_retouch_check(int64_t index, MmapqBatchReadingContext *context, void *ctx)
{
    const void *data = NULL;
    int32_t length = 0;
    int rc;
    while ((rc = mmapq_batch_iterator_next(context->iterator, &data, &length)) == 1)
        retouch_check(index, 0, data, length, ctx);
    if (rc != 0) retouch_bad++;
    return MMAPQ_NEXT_ADVANCE;
}

/* The batch twin. Batches of 1 to 40 messages; each count is written back at
 * the batch's start, inside the window being re-touched. */
void test_batch_retouch_of_regions_in_use_keeps_every_byte(void)
{
    enum { MESSAGES = 20000 };
    cleanup();
    mmapq_test_hook_set_retouch_min_age_ns(0);
    MmapqRuntime *rt = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_runtime_region_mapper(&rt));
    MmapqIndexedBatchAppender *a = NULL;
    MmapqIndexedBatchQueue *q = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create(DIR, QUEUE, REGION_SZ, RING_SZ, 1,
                                                              MAX_FILE, 0, TIMEOUT, 0, rt, rt, &q));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_appender(q, &a));
    unsigned char m[256];
    int64_t sent = 0;
    for (int64_t n = 0; sent < MESSAGES; n++) {
        MmapqMutableBatch *b = NULL;
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_appender_start_batch_checked(a, &b));
        for (int64_t k = 0; k <= n % 40 && sent < MESSAGES; k++, sent++) {
            int32_t length = 1 + (int32_t)(sent % 200);
            for (int32_t i = 0; i < length; i++) m[i] = (unsigned char)(sent + i);
            TEST_ASSERT_TRUE(mmapq_mutable_batch_append(b, m, length) >= 0);
        }
        TEST_ASSERT_EQUAL_INT64(n, mmapq_mutable_batch_complete(b));
        usleep(200);
    }
    int64_t calls = mmapq_test_hook_retouch_calls();
    mmapq_indexed_batch_appender_close(a);
    mmapq_test_hook_set_retouch_min_age_ns(UINT64_C(50000000));
    TEST_ASSERT_GREATER_THAN_INT64_MESSAGE(10, calls, "the re-touch hardly ran: the test proves nothing");
    retouch_bad = 0; retouch_read = 0;
    MmapqIndexedBatchPoller *p = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_poller(q, &p));
    while (mmapq_indexed_batch_poller_poll(p, batch_retouch_check, NULL) == MMAPQ_POLL_ADVANCED) {}
    mmapq_indexed_batch_poller_close(p);
    mmapq_indexed_batch_queue_close(q);
    mmapq_runtime_close(rt);
    mmapq_runtime_destroy(rt);
    TEST_ASSERT_EQUAL_INT64(MESSAGES, retouch_read);
    TEST_ASSERT_EQUAL_INT(0, retouch_bad);
    cleanup();
}

/* The re-touch writes to pages the producer is storing to, so its touch must
 * be one atomic step: a load and a store apart would put back an old value
 * over the producer's bytes. The runtime thread's sweeps seldom meet the
 * producer on the same word (a touch that was not atomic passed the two tests
 * above), so here a thread touches the very word being written, without a
 * pause, while plain memcpy fills it in pieces. */
#define TOUCH_WORDS 512
static unsigned char *touch_page;
static _Atomic int    touch_word, touch_stop;
static void *toucher(void *arg)
{
    int64_t n = 0;
    while (!atomic_load_explicit(&touch_stop, memory_order_relaxed)) {
        mmapq_test_hook_retouch_pages(touch_page + 8 * atomic_load_explicit(&touch_word, memory_order_relaxed), 1);
        n++;
    }
    *(int64_t *)arg = n;
    return NULL;
}

void test_retouch_of_the_word_being_written_keeps_every_byte(void)
{
    touch_page = mmap(NULL, TOUCH_WORDS * 8, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    TEST_ASSERT(touch_page != MAP_FAILED);
    atomic_store(&touch_stop, 0);
    int64_t touches = 0, words = 0, lost = 0;
    pthread_t th;
    TEST_ASSERT_EQUAL_INT(0, pthread_create(&th, NULL, toucher, &touches));
    struct timespec t0, t;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    do {
        memset(touch_page, 0, TOUCH_WORDS * 8);
        for (int w = 0; w < TOUCH_WORDS; w++) {
            unsigned char v[8];
            for (int i = 0; i < 8; i++) v[i] = (unsigned char)(1 + (words + i) % 255);
            size_t cut = (size_t)(words % 9);
            atomic_store_explicit(&touch_word, w, memory_order_relaxed);
            memcpy(touch_page + 8 * w, v, cut);
            memcpy(touch_page + 8 * w + cut, v + cut, 8 - cut);
            words++;
        }
        for (int w = 0; w < TOUCH_WORDS; w++)
            for (int i = 0; i < 8; i++)
                lost += touch_page[8 * w + i] != (unsigned char)(1 + (words - TOUCH_WORDS + w + i) % 255);
        clock_gettime(CLOCK_MONOTONIC, &t);
    } while ((t.tv_sec - t0.tv_sec) * 1000 + (t.tv_nsec - t0.tv_nsec) / 1000000 < 1000);
    atomic_store(&touch_stop, 1);
    pthread_join(th, NULL);
    munmap(touch_page, TOUCH_WORDS * 8);
    TEST_ASSERT_GREATER_THAN_INT64_MESSAGE(1000, touches, "the touch hardly ran: the test proves nothing");
    TEST_ASSERT_EQUAL_INT64_MESSAGE(0, lost, "the re-touch put old bytes back over the producer's");
}
#endif

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_region_ring_close_after_runtime_close_returns);
    RUN_TEST(test_async_ring_close_after_detached_runtime_close_no_uaf);
    RUN_TEST(test_async_ring_close_wedged_runtime_returns_after_deadline);
    RUN_TEST(test_async_ring_close_slow_runtime_completes_without_deadline);
    RUN_TEST(test_retouch_after_timed_out_close_no_uaf);
    RUN_TEST(test_batch_retouch_after_timed_out_close_no_uaf);
#ifdef MMAPQ_TEST_HOOKS
    RUN_TEST(test_retouch_of_regions_in_use_keeps_every_byte);
    RUN_TEST(test_batch_retouch_of_regions_in_use_keeps_every_byte);
    RUN_TEST(test_retouch_of_the_word_being_written_keeps_every_byte);
#endif
    return UNITY_END();
}
