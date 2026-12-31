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
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include <sys/vfs.h>
#include <linux/magic.h>

static const char    *DIR       = "/tmp/mmapq_region_ring";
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

/* The re-touch exists to keep the producer from taking page faults after the
 * kernel writes pages back and write-protects them. The tests above prove it
 * is safe; this one proves it works. A flusher thread calls syncfs() once a
 * second while the producer appends 100,000 messages a second for 3 s, and the
 * producer thread's own minor faults are counted. A plain shared mapping
 * written the same way is the control: it must fault on most pages, or this
 * filesystem cannot show the re-touch working and the test fails. tmpfs has no
 * writeback and is skipped, as are sanitizer builds, which fault on their own
 * shadow memory (the release run of the same suite still measures). test.sh
 * prints the NOTE lines, so a log shows the counts, or that nothing was
 * measured, and runs this suite with no other beside it: a busy disk or
 * processor can triple the queue's count. Measured on ext4: control and the
 * unpatched queue about one fault per page written, the queue with the
 * re-touch under 3%. The mutants this catches: no re-touch, a re-touch at the
 * wrong place or that only reads, an age limit too long, and a batch position
 * never published. */
#define FAULT_DIR      "/tmp/mmapq_region_ring/mmap_test_rring_faults"
#define FAULT_RATE     100000
#ifndef FAULT_RUN_NS
#define FAULT_RUN_NS   3000000000LL
#endif
#ifndef FAULT_FLUSH_MS
#define FAULT_FLUSH_MS 1000
#endif
#define FAULT_PAYLOAD  64
#define FAULT_RECORD   80            /* control stride: payload plus a header */

static const int32_t FAULT_REGION = 4096 * 2048;            /* 8 MB */
static const int64_t FAULT_MAX    = (int64_t)4096 * 2048 * 32;

static _Atomic int flusher_stop;
static void *flusher(void *arg)
{
    int fd = *(int *)arg;
    while (!atomic_load_explicit(&flusher_stop, memory_order_acquire)) {
        syncfs(fd);
        for (int k = 0; k < FAULT_FLUSH_MS && !atomic_load_explicit(&flusher_stop, memory_order_acquire); k++)
            usleep(1000);
    }
    return NULL;
}

static long thread_minflt(void)
{
    struct rusage ru;
    getrusage(RUSAGE_THREAD, &ru);
    return ru.ru_minflt;
}

static int64_t now_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

typedef int (*FaultWrite)(void *ctx, int64_t i);

/* The producer lost the processor for longer than this: it goes on at its rate
 * instead of catching up. The library keeps about 20 ms of writing ready, and a
 * burst goes past that and faults on every page: 250 ms held up made 400 faults
 * more, and the count then says how busy the machine was. */
#define FAULT_HELD_UP_NS 10000000LL
static int64_t held_up_ns;

/* The same for the runtime thread, which re-touches the pages. If it has not
 * run for this long, the producer waits for it: faults it takes meanwhile say
 * that the thread was off the processor, not that the re-touch does nothing.
 * A re-touch that does nothing in a thread that runs is still found. The
 * executable is registered before the queue's, so a slow round shows as well. */
static _Atomic int64_t runtime_ran_ns;     /* 0: no runtime thread to wait for */
static int64_t runtime_away_ns;
static int  heartbeat_execute(MmapqExecutable *self) { (void)self; atomic_store(&runtime_ran_ns, now_ns()); return 0; }
static void heartbeat_close(MmapqExecutable *self)   { (void)self; atomic_store(&runtime_ran_ns, 0); }
static MmapqExecutable heartbeat = { heartbeat_execute, heartbeat_close, NULL };

/* Paced writes under the flusher. Returns the producer's minor faults; *count
 * gets the number of messages written, held_up_ns the time it did not make up
 * for and runtime_away_ns the part of it spent waiting for the runtime thread
 * (both at most about one run's length, so that the test ends). */
static long paced_faults(FaultWrite write_one, void *ctx, int64_t *count)
{
    int dfd = open(FAULT_DIR, O_RDONLY | O_DIRECTORY);
    TEST_ASSERT(dfd >= 0);
    atomic_store(&flusher_stop, 0);
    pthread_t th;
    TEST_ASSERT_EQUAL_INT(0, pthread_create(&th, NULL, flusher, &dfd));
    long before = thread_minflt();
    int64_t start = now_ns(), i = 0, t;
    held_up_ns = runtime_away_ns = 0;
    while ((t = now_ns() - start) < FAULT_RUN_NS) {
        int64_t ran = atomic_load(&runtime_ran_ns), away = ran != 0 ? start + t - ran : 0;
        if (away > FAULT_HELD_UP_NS && runtime_away_ns < FAULT_RUN_NS) {
            usleep(100);
            int64_t waited = now_ns() - start - t;
            runtime_away_ns += waited;
            start += waited;
            continue;
        }
        int64_t late = t - i * (1000000000LL / FAULT_RATE);
        if (late > FAULT_HELD_UP_NS && held_up_ns < FAULT_RUN_NS) {
            held_up_ns += late;
            start += late;
            continue;
        }
        int64_t due = t * FAULT_RATE / 1000000000LL;
        if (i >= due) { usleep(100); continue; }
        while (i < due) { if (write_one(ctx, i) != 0) break; i++; }
    }
    long faults = thread_minflt() - before;
    atomic_store_explicit(&flusher_stop, 1, memory_order_release);
    pthread_join(th, NULL);
    close(dfd);
    *count = i;
    return faults;
}

static int control_write(void *ctx, int64_t i)
{
    unsigned char *base = ctx;
    memset(base + i * FAULT_RECORD, (int)(i & 0xff), FAULT_PAYLOAD);
    return 0;
}

static int single_write(void *ctx, int64_t i)
{
    unsigned char m[FAULT_PAYLOAD];
    memset(m, (int)(i & 0xff), sizeof(m));
    return mmapq_indexed_appender_append(ctx, m, FAULT_PAYLOAD) == i ? 0 : -1;
}

static int batch_write(void *ctx, int64_t i)
{
    unsigned char m[FAULT_PAYLOAD];
    memset(m, (int)(i & 0xff), sizeof(m));
    return mmapq_indexed_batch_appender_append_and_commit(ctx, m, FAULT_PAYLOAD) >= 0 ? 0 : -1;
}

static void fault_cleanup(void)
{
    int rc = system("rm -rf " FAULT_DIR); (void)rc;
}

/* 1 if the filesystem write-protects pages on writeback: the control faults on
 * at least half the pages it writes. */
static int control_faults_on_writeback(void)
{
    size_t len = (size_t)FAULT_RATE * (FAULT_RUN_NS / 1000000000LL + 1) * FAULT_RECORD;
    int fd = open(FAULT_DIR "/control", O_RDWR | O_CREAT | O_TRUNC, 0600);
    TEST_ASSERT(fd >= 0);
    TEST_ASSERT_EQUAL_INT(0, posix_fallocate(fd, 0, (off_t)len));
    unsigned char *base = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE, fd, 0);
    TEST_ASSERT(base != MAP_FAILED);
    for (size_t off = 0; off < len; off += 4096) base[off] = 1;   /* present, writable, dirty */
    int64_t n = 0;
    long faults = paced_faults(control_write, base, &n);
    munmap(base, len);
    close(fd);
    long pages = (long)(n * FAULT_RECORD / sysconf(_SC_PAGESIZE));
    printf("NOTE: re-touch faults: control %ld faults over %ld pages\n", faults, pages);
    return pages > 0 && faults * 2 >= pages;
}

static void check_retouch_prevents_faults(int batch)
{
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
    /* A sanitizer faults on its own shadow memory; the release run measures. */
    printf("NOTE: re-touch faults (%s): SKIPPED, sanitizer build\n", batch ? "batch" : "single");
    return;
#endif
    fault_cleanup();
    TEST_ASSERT_EQUAL_INT(0, mkdir(FAULT_DIR, 0700));
    struct statfs sf;
    TEST_ASSERT_EQUAL_INT(0, statfs(FAULT_DIR, &sf));
    if (sf.f_type == TMPFS_MAGIC || sf.f_type == RAMFS_MAGIC) {
        printf("NOTE: re-touch faults (%s): SKIPPED, /tmp is in memory, nothing is written back\n", batch ? "batch" : "single");
        fault_cleanup();
        return;
    }
    TEST_ASSERT_TRUE_MESSAGE(control_faults_on_writeback(),
                             "a plain mapping did not fault after writeback: this filesystem cannot show the re-touch working");
    MmapqIdleStrategy *idle = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_idle_strategy_backoff_create(100, 10, 1000000ULL, &idle));
    MmapqRuntime *rt = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_runtime_create("faults-rt", idle, TIMEOUT, NULL, NULL, &rt));
    TEST_ASSERT_EQUAL_INT(1, mmapq_runtime_register(rt, &heartbeat));
    MmapqIndexedQueue *q = NULL;
    MmapqIndexedAppender *a = NULL;
    MmapqIndexedBatchQueue *bq = NULL;
    MmapqIndexedBatchAppender *ba = NULL;
    void *ctx;
    if (batch) {
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create(FAULT_DIR, "q", FAULT_REGION, RING_SZ, 1,
                                                                  FAULT_MAX, 0, TIMEOUT, 0, rt, rt, &bq));
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_appender(bq, &ba));
        ctx = ba;
    } else {
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create(FAULT_DIR, "q", FAULT_REGION, RING_SZ, 1,
                                                            FAULT_MAX, 0, TIMEOUT, 0, rt, rt, &q));
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_appender(q, &a));
        ctx = a;
    }
    int64_t n = 0;
    long faults = paced_faults(batch ? batch_write : single_write, ctx, &n);
    if (batch) { mmapq_indexed_batch_appender_close(ba); mmapq_indexed_batch_queue_close(bq); }
    else       { mmapq_indexed_appender_close(a);        mmapq_indexed_queue_close(q); }
    mmapq_runtime_close(rt);
    mmapq_runtime_destroy(rt);
    fault_cleanup();
    long pages = (long)(n * FAULT_RECORD / sysconf(_SC_PAGESIZE));
    printf("NOTE: re-touch faults (%s): queue %ld faults over %ld pages, limit under %ld, held up %ld ms, runtime thread away %ld ms\n", batch ? "batch" : "single", faults, pages, (pages + 9) / 10, (long)(held_up_ns / 1000000), (long)(runtime_away_ns / 1000000));
    TEST_ASSERT_GREATER_THAN_INT64_MESSAGE(FAULT_RATE, n, "the producer fell far behind: the test proves nothing");
    TEST_ASSERT_TRUE_MESSAGE(faults * 10 < pages, "the producer faulted on a tenth or more of its pages: the re-touch is not keeping them writable");
}

void test_retouch_keeps_producer_pages_writable(void)       { check_retouch_prevents_faults(0); }
void test_batch_retouch_keeps_producer_pages_writable(void) { check_retouch_prevents_faults(1); }

int main(void)
{
    mkdir(DIR, 0775);   /* this suite's own; suites run in parallel */
    UNITY_BEGIN();
    RUN_TEST(test_region_ring_close_after_runtime_close_returns);
    RUN_TEST(test_async_ring_close_after_detached_runtime_close_no_uaf);
    RUN_TEST(test_async_ring_close_wedged_runtime_returns_after_deadline);
    RUN_TEST(test_async_ring_close_slow_runtime_completes_without_deadline);
    RUN_TEST(test_retouch_after_timed_out_close_no_uaf);
    RUN_TEST(test_batch_retouch_after_timed_out_close_no_uaf);
    /* Before the hooked tests: they leave the age limit set by hand. */
    RUN_TEST(test_retouch_keeps_producer_pages_writable);
    RUN_TEST(test_batch_retouch_keeps_producer_pages_writable);
#ifdef MMAPQ_TEST_HOOKS
    RUN_TEST(test_retouch_of_regions_in_use_keeps_every_byte);
    RUN_TEST(test_batch_retouch_of_regions_in_use_keeps_every_byte);
    RUN_TEST(test_retouch_of_the_word_being_written_keeps_every_byte);
#endif
    rmdir(DIR);
    return UNITY_END();
}
