/*
 * test_alloc_fail_paths.c — ALLOC-FAIL-01: allocation failures on the queue
 * paths report an error and leave the object usable; none crashes.
 *
 * Built with -Wl,--wrap=calloc -Wl,--wrap=realloc (see scripts/test.sh).
 * Public API only. Each case sweeps k = 1..kmax: a forked child sets the
 * queue up unarmed, fails the k-th calloc (or realloc) of ONE operation,
 * checks the outcome, retries the operation unarmed where it is retryable,
 * closes everything and exits — with exit(), so under `test.sh --asan`
 * LeakSanitizer checks the child for leaks on the failure path. The parent
 * fails the test on a signal or a wrong exit code, and requires that some
 * k reached the operation and that the last k ran past it (success).
 *
 * Before ALLOC-FAIL-01 (c708b56): the lazy payload accessor returned NULL
 * and pollers, readers and the batch archiver dereferenced it (SIGSEGV);
 * the rolled mapper dereferenced a NULL cache entry (SIGSEGV); appender
 * create reported an allocation failure as MMAPQ_ETIMEDOUT; a closed async
 * runtime crashed the next poll; the uncommitted iterators' range scan
 * wrote through realloc's NULL (SIGSEGV); the archivers reported a queue
 * they could not open as MMAPQ_EINVAL and a lane meta they could not open
 * as MMAPQ_ECORRUPT; one ENOMEM at meta init disabled a poller or reader
 * for good.
 */
#include "unity.h"
#include "indexed_queue.h"
#include "indexed_appender.h"
#include "indexed_poller.h"
#include "indexed_reader.h"
#include "indexed_archiver.h"
#include "indexed_batch_queue.h"
#include "indexed_batch_appender.h"
#include "indexed_batch_poller.h"
#include "indexed_batch_reader.h"
#include "indexed_batch_archiver.h"
#include "runtime.h"
#include "mmap_platform.h"

#include <ftw.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

/* ── Fault injection ─────────────────────────────────────────────────────── */

extern void *__real_calloc(size_t, size_t);
extern void *__real_realloc(void *, size_t);

static _Atomic int  armed_calloc, armed_realloc;
static _Atomic long call_count, fail_at;

void *__wrap_calloc(size_t n, size_t sz)
{
    if (atomic_load(&armed_calloc) &&
        atomic_fetch_add(&call_count, 1) + 1 == atomic_load(&fail_at))
        return NULL;
    return __real_calloc(n, sz);
}

void *__wrap_realloc(void *p, size_t n)
{
    if (atomic_load(&armed_realloc) &&
        atomic_fetch_add(&call_count, 1) + 1 == atomic_load(&fail_at))
        return NULL;
    return __real_realloc(p, n);
}

static void arm(long k)
{
    atomic_store(&call_count, 0);
    atomic_store(&fail_at, k);
    atomic_store(&armed_calloc, 1);
}

static void arm_realloc(long k)
{
    atomic_store(&call_count, 0);
    atomic_store(&fail_at, k);
    atomic_store(&armed_realloc, 1);
}

static void disarm(void)
{
    atomic_store(&armed_calloc, 0);
    atomic_store(&armed_realloc, 0);
}

/* ── Fork-per-k sweep ────────────────────────────────────────────────────── */

/* Child exit codes. Any other code is a failure: 10-14 name the failed
 * check in each case, 90-97 a failed setup step, and LeakSanitizer turns
 * the exit code of a leaking child into 1 (so neither code below is 0 or 1). */
#define AF_ERR 50  /* the fault gave the expected error; a retry succeeded */
#define AF_OK  51  /* the fault fell outside the operation; it succeeded */

#define REGION   65536
#define RING     4
#define TIMEOUT  200000000ull

static char dir[256];

static int rm_entry(const char *p, const struct stat *s, int f, struct FTW *w)
{
    (void)s; (void)f; (void)w;
    return remove(p);
}

static void rm_rf(const char *d) { (void)nftw(d, rm_entry, 16, FTW_DEPTH | FTW_PHYS); }

typedef int (*CaseFn)(long k);

static void sweep(const char *name, CaseFn fn, long kmax)
{
    long errs = 0;
    int last = -1;
    for (long k = 1; k <= kmax; k++) {
        snprintf(dir, sizeof dir, "/tmp/mmapq_test_afp_%s_%ld_%d", name, k, (int)getpid());
        rm_rf(dir);
        fflush(stdout);
        fflush(stderr);
        pid_t pid = fork();
        TEST_ASSERT_TRUE(pid >= 0);
        if (pid == 0) {
            mkdir(dir, 0755);
            exit(fn(k));   /* exit(), not _exit(): LeakSanitizer runs */
        }
        int st = 0;
        TEST_ASSERT_EQUAL_INT(pid, waitpid(pid, &st, 0));
        rm_rf(dir);
        char msg[160];
        if (WIFSIGNALED(st)) {
            snprintf(msg, sizeof msg, "%s k=%ld: killed by signal %d", name, k, WTERMSIG(st));
            TEST_FAIL_MESSAGE(msg);
        }
        int code = WEXITSTATUS(st);
        if (code != AF_ERR && code != AF_OK) {
            if (code == 1)
                snprintf(msg, sizeof msg, "%s k=%ld: exit code 1 (a LeakSanitizer report above)", name, k);
            else
                snprintf(msg, sizeof msg, "%s k=%ld: check %d failed", name, k, code);
            TEST_FAIL_MESSAGE(msg);
        }
        if (code == AF_ERR) errs++;
        last = code;
    }
    TEST_ASSERT_TRUE_MESSAGE(errs > 0, "no k reached the operation");
    TEST_ASSERT_EQUAL_INT_MESSAGE(AF_OK, last, "kmax does not reach past the operation");
}

void setUp(void)    {}
void tearDown(void) {}

/* ── Single lane ─────────────────────────────────────────────────────────── */

static MmapqNextMove advance(int64_t i, uint8_t a, const void *d, int32_t l, void *c)
{
    (void)i; (void)a; (void)d; (void)l; (void)c;
    return MMAPQ_NEXT_ADVANCE;
}

static MmapqIndexedQueue *new_queue(int64_t max_file, int archivable, MmapqRuntime *rt)
{
    MmapqIndexedQueue *q = NULL;
    if (mmapq_indexed_queue_create(dir, "q", REGION, RING, 1, max_file, 0, TIMEOUT,
                                   archivable, rt, rt, &q) != 0)
        exit(90);
    return q;
}

static MmapqIndexedAppender *new_appender(MmapqIndexedQueue *q, uint8_t id)
{
    MmapqIndexedAppender *a = NULL;
    if (mmapq_indexed_queue_create_appender_with_id(q, id, &a) != 0) exit(91);
    return a;
}

static void append1(MmapqIndexedAppender *a, char c)
{
    if (mmapq_indexed_appender_append(a, &c, 1) < 0) exit(92);
}

/* Lanes 0 and 1 hold one message each, at indexes 0 and 1. */
static MmapqIndexedQueue *two_lanes(MmapqIndexedAppender **a0, MmapqIndexedAppender **a1)
{
    MmapqIndexedQueue *q = new_queue(1 << 20, 0, NULL);
    *a0 = new_appender(q, 0);
    append1(*a0, 'a');
    *a1 = new_appender(q, 1);
    append1(*a1, 'b');
    return q;
}

/* Poller, first message of lane 1: the lazy payload accessor for lane 1 is
 * created on this poll. Base: SIGSEGV for k = 1..18. */
static int case_poll_new_lane(long k)
{
    MmapqIndexedAppender *a0, *a1;
    MmapqIndexedQueue *q = two_lanes(&a0, &a1);
    MmapqIndexedPoller *p = NULL;
    if (mmapq_indexed_queue_create_poller(q, &p) != 0) exit(93);
    if (mmapq_indexed_poller_poll(p, advance, NULL) != MMAPQ_POLL_ADVANCED) exit(94);
    arm(k);
    MmapqPollResult r = mmapq_indexed_poller_poll(p, advance, NULL);
    disarm();
    int out = AF_OK;
    if (r != MMAPQ_POLL_ADVANCED) {
        if (r != MMAPQ_POLL_ERROR) exit(10);
        if (mmapq_indexed_poller_last_error(p) != MMAPQ_EIO) exit(11);
        if (mmapq_indexed_poller_poll(p, advance, NULL) != MMAPQ_POLL_ADVANCED) exit(12);
        out = AF_ERR;
    }
    mmapq_indexed_poller_close(p);
    mmapq_indexed_appender_close(a1);
    mmapq_indexed_appender_close(a0);
    mmapq_indexed_queue_close(q);
    return out;
}

/* Reader, read(1): the same lazy accessor. Base: SIGSEGV for k = 1..18. */
static int case_read_new_lane(long k)
{
    MmapqIndexedAppender *a0, *a1;
    MmapqIndexedQueue *q = two_lanes(&a0, &a1);
    MmapqIndexedReader *r = NULL;
    if (mmapq_indexed_queue_create_reader(q, &r) != 0) exit(93);
    MmapqReadingContext ctx;
    if (mmapq_indexed_reader_read(r, 0, &ctx) == NULL || ctx.status != MMAPQ_ENTRY_AVAILABLE) exit(94);
    arm(k);
    (void)mmapq_indexed_reader_read(r, 1, &ctx);
    disarm();
    int out = AF_OK;
    if (ctx.status != MMAPQ_ENTRY_AVAILABLE) {
        if (ctx.status != MMAPQ_ENTRY_ERROR) exit(10);
        if (mmapq_indexed_reader_last_error(r) != MMAPQ_EIO) exit(11);
        if (mmapq_indexed_reader_read(r, 1, &ctx) == NULL || ctx.status != MMAPQ_ENTRY_AVAILABLE) exit(12);
        out = AF_ERR;
    }
    mmapq_indexed_reader_close(r);
    mmapq_indexed_appender_close(a1);
    mmapq_indexed_appender_close(a0);
    mmapq_indexed_queue_close(q);
    return out;
}

/* Poller crossing into payload file 1 (2 regions per file): the rolled
 * mapper opens the next file's mapper. Base: SIGSEGV for k = 1..2. */
static int case_poll_next_file(long k)
{
    MmapqIndexedQueue *q = new_queue(2 * REGION, 0, NULL);
    MmapqIndexedAppender *a0 = new_appender(q, 0);
    static char buf[30000];
    memset(buf, 'x', sizeof buf);
    for (int i = 0; i < 12; i++)
        if (mmapq_indexed_appender_append(a0, buf, sizeof buf) < 0) exit(92);
    MmapqIndexedPoller *p = NULL;
    if (mmapq_indexed_queue_create_poller(q, &p) != 0) exit(93);
    for (int i = 0; i < 7; i++)            /* messages 0..6 lie in file 0 */
        if (mmapq_indexed_poller_poll(p, advance, NULL) != MMAPQ_POLL_ADVANCED) exit(94);
    arm(k);
    MmapqPollResult r = MMAPQ_POLL_ADVANCED;
    for (int i = 0; i < 3 && r == MMAPQ_POLL_ADVANCED; i++)
        r = mmapq_indexed_poller_poll(p, advance, NULL);
    disarm();
    int out = AF_OK;
    if (r != MMAPQ_POLL_ADVANCED) {
        if (r != MMAPQ_POLL_ERROR) exit(10);
        if (mmapq_indexed_poller_last_error(p) != MMAPQ_EIO) exit(11);
        if (mmapq_indexed_poller_poll(p, advance, NULL) != MMAPQ_POLL_ADVANCED) exit(12);
        out = AF_ERR;
    }
    mmapq_indexed_poller_close(p);
    mmapq_indexed_appender_close(a0);
    mmapq_indexed_queue_close(q);
    return out;
}

/* A fresh poller's first poll initialises its meta. An allocation failure
 * there must not disable the poller (base: ENOMEM latched — every later
 * poll is ERROR). */
static int case_poll_meta_init(long k)
{
    MmapqIndexedQueue *q = new_queue(1 << 20, 0, NULL);
    MmapqIndexedAppender *a0 = new_appender(q, 0);
    append1(a0, 'a');
    MmapqIndexedPoller *p = NULL;
    if (mmapq_indexed_queue_create_poller(q, &p) != 0) exit(93);
    arm(k);
    MmapqPollResult r = mmapq_indexed_poller_poll(p, advance, NULL);
    disarm();
    int out = AF_OK;
    if (r != MMAPQ_POLL_ADVANCED) {
        if (r != MMAPQ_POLL_ERROR) exit(10);
        int e = mmapq_indexed_poller_last_error(p);
        if (e != MMAPQ_ENOMEM && e != MMAPQ_EIO) exit(11);
        if (mmapq_indexed_poller_poll(p, advance, NULL) != MMAPQ_POLL_ADVANCED) exit(12);
        out = AF_ERR;
    }
    mmapq_indexed_poller_close(p);
    mmapq_indexed_appender_close(a0);
    mmapq_indexed_queue_close(q);
    return out;
}

/* The same for a fresh reader's first read. */
static int case_read_meta_init(long k)
{
    MmapqIndexedQueue *q = new_queue(1 << 20, 0, NULL);
    MmapqIndexedAppender *a0 = new_appender(q, 0);
    append1(a0, 'a');
    MmapqIndexedReader *r = NULL;
    if (mmapq_indexed_queue_create_reader(q, &r) != 0) exit(93);
    MmapqReadingContext ctx;
    arm(k);
    (void)mmapq_indexed_reader_read(r, 0, &ctx);
    disarm();
    int out = AF_OK;
    if (ctx.status != MMAPQ_ENTRY_AVAILABLE) {
        if (ctx.status != MMAPQ_ENTRY_ERROR) exit(10);
        int e = mmapq_indexed_reader_last_error(r);
        if (e != MMAPQ_ENOMEM && e != MMAPQ_EIO) exit(11);
        if (mmapq_indexed_reader_read(r, 0, &ctx) == NULL || ctx.status != MMAPQ_ENTRY_AVAILABLE) exit(12);
        out = AF_ERR;
    }
    mmapq_indexed_reader_close(r);
    mmapq_indexed_appender_close(a0);
    mmapq_indexed_queue_close(q);
    return out;
}

/* Appender create. An allocation failure is MMAPQ_ENOMEM, or MMAPQ_EIO
 * where it happens inside a file mapping (the write-side rule), never
 * ETIMEDOUT (base: k = 79..94) and never a crash (base: k = 95..102); the
 * same id can then be created and appends. With a non-empty queue the
 * appender joins after lane 1's messages. */
static int appender_create_case(long k, int nonempty)
{
    MmapqIndexedQueue *q = new_queue(1 << 20, 0, NULL);
    MmapqIndexedAppender *a1 = NULL;
    if (nonempty) {
        a1 = new_appender(q, 1);
        for (int i = 0; i < 5; i++) append1(a1, 'b');
    }
    MmapqIndexedAppender *a0 = NULL;
    arm(k);
    int rc = mmapq_indexed_queue_create_appender_with_id(q, 0, &a0);
    disarm();
    int out = AF_OK;
    if (rc != 0) {
        if (rc != MMAPQ_ENOMEM && rc != MMAPQ_EIO) exit(10);
        if (a0 != NULL) exit(11);
        if (mmapq_indexed_queue_create_appender_with_id(q, 0, &a0) != 0) exit(12);
        out = AF_ERR;
    }
    if (mmapq_indexed_appender_append(a0, "a", 1) != (nonempty ? 5 : 0)) exit(13);
    mmapq_indexed_appender_close(a0);
    if (a1) mmapq_indexed_appender_close(a1);
    mmapq_indexed_queue_close(q);
    return out;
}

static int case_appender_create(long k)          { return appender_create_case(k, 0); }
static int case_appender_create_nonempty(long k) { return appender_create_case(k, 1); }

/* Archiver, archive_up_to_index(3) on an archivable queue with two lanes.
 * The fault may hit the meta open, the header reads, the payload reads or
 * a lane meta open: MMAPQ_ENOMEM or MMAPQ_EIO — never EINVAL (base: the
 * meta open), ECORRUPT (base: a lane meta open) or a crash; a retry
 * archives. */
static int case_archive(long k)
{
    MmapqIndexedQueue *q = new_queue(1 << 20, 1, NULL);
    MmapqIndexedAppender *a0 = new_appender(q, 0);
    MmapqIndexedAppender *a1 = new_appender(q, 1);
    append1(a0, 'a');
    append1(a1, 'b');
    append1(a0, 'c');
    MmapqIndexedArchiver *ar = NULL;
    if (mmapq_indexed_queue_create_archiver(q, &ar) != 0) exit(93);
    arm(k);
    int rc = mmapq_indexed_archiver_archive_up_to_index(ar, 3);
    disarm();
    int out = AF_OK;
    if (rc != 0) {
        if (rc != MMAPQ_ENOMEM && rc != MMAPQ_EIO) exit(10);
        if (mmapq_indexed_archiver_archive_up_to_index(ar, 3) != 0) exit(12);
        out = AF_ERR;
    }
    if (mmapq_indexed_archiver_start_index(ar) != 3) exit(13);
    mmapq_indexed_archiver_close(ar);
    mmapq_indexed_appender_close(a1);
    mmapq_indexed_appender_close(a0);
    mmapq_indexed_queue_close(q);
    return out;
}

/* archivable_files lists from one directory pass whose arrays grow with
 * realloc (the file-index walk from 0 it replaced allocated nothing). A
 * failed realloc returns MMAPQ_ENOMEM with nothing leaked; a retry lists. */
static int case_listing(long k)
{
    MmapqIndexedQueue *q = new_queue(1 << 20, 1, NULL);
    MmapqIndexedAppender *a0 = new_appender(q, 0);
    append1(a0, 'a');
    append1(a0, 'b');
    MmapqIndexedArchiver *ar = NULL;
    if (mmapq_indexed_queue_create_archiver(q, &ar) != 0) exit(93);
    if (mmapq_indexed_archiver_archive_up_to_index(ar, 1) != 0) exit(94);
    char *paths[8] = {0};
    arm_realloc(k);
    int n = mmapq_indexed_archiver_archivable_files(ar, paths, 8);
    disarm();
    int out = AF_OK;
    if (n < 0) {
        if (n != MMAPQ_ENOMEM) exit(10);
        n = mmapq_indexed_archiver_archivable_files(ar, paths, 8);
        out = AF_ERR;
    }
    if (n != 0) exit(12);              /* nothing is wholly below the line */
    mmapq_indexed_archiver_close(ar);
    mmapq_indexed_appender_close(a0);
    mmapq_indexed_queue_close(q);
    return out;
}

/* Uncommitted iterator over committed / uncommitted / committed: the range
 * scan grows its array with realloc. Base (CAND-39): SIGSEGV. */
static int case_uncommitted_ranges(long k)
{
    MmapqIndexedQueue *q = new_queue(1 << 20, 0, NULL);
    MmapqIndexedAppender *a = new_appender(q, 0);
    append1(a, 'a');
    if (mmapq_indexed_appender_append_uncommitted(a, "b", 1) < 0) exit(92);
    append1(a, 'c');
    MmapqUncommittedPayloadIterator *it = NULL;
    arm_realloc(k);
    int rc = mmapq_indexed_appender_uncommitted_iterator_checked(
        a, MMAPQ_PAYLOAD_ITERATOR_NOT_SET, MMAPQ_PAYLOAD_ITERATOR_NOT_SET, &it);
    disarm();
    int out = AF_OK;
    if (rc != 0) {
        if (rc != MMAPQ_ENOMEM) exit(10);
        rc = mmapq_indexed_appender_uncommitted_iterator_checked(
            a, MMAPQ_PAYLOAD_ITERATOR_NOT_SET, MMAPQ_PAYLOAD_ITERATOR_NOT_SET, &it);
        if (rc != 0) exit(12);
        out = AF_ERR;
    }
    const void *d; int32_t len; int64_t off;
    if (mmapq_uncommitted_iterator_next(it, &d, &len, &off) != 1 ||
        len != 1 || *(const char *)d != 'b') exit(13);
    if (mmapq_uncommitted_iterator_next(it, &d, &len, &off) != 0) exit(14);
    mmapq_indexed_appender_close(a);
    mmapq_indexed_queue_close(q);
    return out;
}

/* ── Batch lane ──────────────────────────────────────────────────────────── */

static MmapqNextMove batch_advance(int64_t i, MmapqBatchReadingContext *c, void *x)
{
    (void)i; (void)c; (void)x;
    return MMAPQ_NEXT_ADVANCE;
}

static MmapqIndexedBatchQueue *new_batch_queue(int archivable)
{
    MmapqIndexedBatchQueue *q = NULL;
    if (mmapq_indexed_batch_queue_create(dir, "bq", REGION, RING, 1, 1 << 20, 0, TIMEOUT,
                                         archivable, NULL, NULL, &q) != 0)
        exit(90);
    return q;
}

static MmapqIndexedBatchAppender *new_batch_appender(MmapqIndexedBatchQueue *q, uint8_t id)
{
    MmapqIndexedBatchAppender *a = NULL;
    if (mmapq_indexed_batch_queue_create_appender_with_id(q, id, &a) != 0) exit(91);
    return a;
}

static void batch1(MmapqIndexedBatchAppender *a, char c)
{
    if (mmapq_indexed_batch_appender_append_and_commit(a, &c, 1) < 0) exit(92);
}

/* Batches 0, 1, 2 from lanes 0, 1, 0. */
static MmapqIndexedBatchQueue *batch_two_lanes(int archivable, MmapqIndexedBatchAppender **a0,
                                               MmapqIndexedBatchAppender **a1)
{
    MmapqIndexedBatchQueue *q = new_batch_queue(archivable);
    *a0 = new_batch_appender(q, 0);
    batch1(*a0, 'a');
    *a1 = new_batch_appender(q, 1);
    batch1(*a1, 'b');
    batch1(*a0, 'c');
    return q;
}

static void batch_close(MmapqIndexedBatchQueue *q, MmapqIndexedBatchAppender *a0,
                        MmapqIndexedBatchAppender *a1)
{
    mmapq_indexed_batch_appender_close(a1);
    mmapq_indexed_batch_appender_close(a0);
    mmapq_indexed_batch_queue_close(q);
}

/* Batch poller, first batch of lane 1. Base: SIGSEGV for k = 2..19. */
static int case_batch_poll_new_lane(long k)
{
    MmapqIndexedBatchAppender *a0, *a1;
    MmapqIndexedBatchQueue *q = batch_two_lanes(0, &a0, &a1);
    MmapqIndexedBatchPoller *p = NULL;
    if (mmapq_indexed_batch_queue_create_poller(q, &p) != 0) exit(93);
    if (mmapq_indexed_batch_poller_poll(p, batch_advance, NULL) != MMAPQ_POLL_ADVANCED) exit(94);
    arm(k);
    MmapqPollResult r = mmapq_indexed_batch_poller_poll(p, batch_advance, NULL);
    disarm();
    int out = AF_OK;
    if (r != MMAPQ_POLL_ADVANCED) {
        if (r != MMAPQ_POLL_ERROR) exit(10);
        int e = mmapq_indexed_batch_poller_last_error(p);
        if (e != MMAPQ_EIO && e != MMAPQ_ENOMEM) exit(11);
        if (mmapq_indexed_batch_poller_poll(p, batch_advance, NULL) != MMAPQ_POLL_ADVANCED) exit(12);
        out = AF_ERR;
    }
    mmapq_indexed_batch_poller_close(p);
    batch_close(q, a0, a1);
    return out;
}

/* Batch reader, read(1). Base: SIGSEGV for k = 1..18. */
static int case_batch_read_new_lane(long k)
{
    MmapqIndexedBatchAppender *a0, *a1;
    MmapqIndexedBatchQueue *q = batch_two_lanes(0, &a0, &a1);
    MmapqIndexedBatchReader *r = NULL;
    if (mmapq_indexed_batch_queue_create_reader(q, &r) != 0) exit(93);
    MmapqBatchReadingContext ctx;
    if (mmapq_indexed_batch_reader_read(r, 0, &ctx) == NULL ||
        ctx.status != MMAPQ_BATCH_ENTRY_AVAILABLE) exit(94);
    arm(k);
    (void)mmapq_indexed_batch_reader_read(r, 1, &ctx);
    disarm();
    int out = AF_OK;
    if (ctx.status != MMAPQ_BATCH_ENTRY_AVAILABLE) {
        if (ctx.status != MMAPQ_BATCH_ENTRY_ERROR) exit(10);
        if (mmapq_indexed_batch_reader_last_error(r) != MMAPQ_EIO) exit(11);
        if (mmapq_indexed_batch_reader_read(r, 1, &ctx) == NULL ||
            ctx.status != MMAPQ_BATCH_ENTRY_AVAILABLE) exit(12);
        out = AF_ERR;
    }
    mmapq_indexed_batch_reader_close(r);
    batch_close(q, a0, a1);
    return out;
}

/* Fresh batch poller / reader: meta init must not latch ENOMEM. */
static int case_batch_poll_meta_init(long k)
{
    MmapqIndexedBatchQueue *q = new_batch_queue(0);
    MmapqIndexedBatchAppender *a0 = new_batch_appender(q, 0);
    batch1(a0, 'a');
    MmapqIndexedBatchPoller *p = NULL;
    if (mmapq_indexed_batch_queue_create_poller(q, &p) != 0) exit(93);
    arm(k);
    MmapqPollResult r = mmapq_indexed_batch_poller_poll(p, batch_advance, NULL);
    disarm();
    int out = AF_OK;
    if (r != MMAPQ_POLL_ADVANCED) {
        if (r != MMAPQ_POLL_ERROR) exit(10);
        int e = mmapq_indexed_batch_poller_last_error(p);
        if (e != MMAPQ_ENOMEM && e != MMAPQ_EIO) exit(11);
        if (mmapq_indexed_batch_poller_poll(p, batch_advance, NULL) != MMAPQ_POLL_ADVANCED) exit(12);
        out = AF_ERR;
    }
    mmapq_indexed_batch_poller_close(p);
    mmapq_indexed_batch_appender_close(a0);
    mmapq_indexed_batch_queue_close(q);
    return out;
}

static int case_batch_read_meta_init(long k)
{
    MmapqIndexedBatchQueue *q = new_batch_queue(0);
    MmapqIndexedBatchAppender *a0 = new_batch_appender(q, 0);
    batch1(a0, 'a');
    MmapqIndexedBatchReader *r = NULL;
    if (mmapq_indexed_batch_queue_create_reader(q, &r) != 0) exit(93);
    MmapqBatchReadingContext ctx;
    arm(k);
    (void)mmapq_indexed_batch_reader_read(r, 0, &ctx);
    disarm();
    int out = AF_OK;
    if (ctx.status != MMAPQ_BATCH_ENTRY_AVAILABLE) {
        if (ctx.status != MMAPQ_BATCH_ENTRY_ERROR) exit(10);
        int e = mmapq_indexed_batch_reader_last_error(r);
        if (e != MMAPQ_ENOMEM && e != MMAPQ_EIO) exit(11);
        if (mmapq_indexed_batch_reader_read(r, 0, &ctx) == NULL ||
            ctx.status != MMAPQ_BATCH_ENTRY_AVAILABLE) exit(12);
        out = AF_ERR;
    }
    mmapq_indexed_batch_reader_close(r);
    mmapq_indexed_batch_appender_close(a0);
    mmapq_indexed_batch_queue_close(q);
    return out;
}

/* Batch appender create (lane 2 on a queue with lanes 0 and 1). */
static int case_batch_appender_create(long k)
{
    MmapqIndexedBatchAppender *a0, *a1;
    MmapqIndexedBatchQueue *q = batch_two_lanes(0, &a0, &a1);
    MmapqIndexedBatchAppender *a2 = NULL;
    arm(k);
    int rc = mmapq_indexed_batch_queue_create_appender_with_id(q, 2, &a2);
    disarm();
    int out = AF_OK;
    if (rc != 0) {
        if (rc != MMAPQ_ENOMEM && rc != MMAPQ_EIO) exit(10);
        if (a2 != NULL) exit(11);
        if (mmapq_indexed_batch_queue_create_appender_with_id(q, 2, &a2) != 0) exit(12);
        out = AF_ERR;
    }
    if (mmapq_indexed_batch_appender_append_and_commit(a2, "d", 1) != 3) exit(13);
    mmapq_indexed_batch_appender_close(a2);
    batch_close(q, a0, a1);
    return out;
}

/* Batch archiver, archive_up_to_index(3). Base: EINVAL (meta open),
 * SIGSEGV (rolled cache, cached NULL payload accessor), ECORRUPT (lane meta
 * open). */
static int case_batch_archive(long k)
{
    MmapqIndexedBatchAppender *a0, *a1;
    MmapqIndexedBatchQueue *q = batch_two_lanes(1, &a0, &a1);
    MmapqIndexedBatchArchiver *ar = NULL;
    if (mmapq_indexed_batch_queue_create_archiver(q, &ar) != 0) exit(93);
    arm(k);
    int rc = mmapq_indexed_batch_archiver_archive_up_to_index(ar, 3);
    disarm();
    int out = AF_OK;
    if (rc != 0) {
        if (rc != MMAPQ_ENOMEM && rc != MMAPQ_EIO) exit(10);
        if (mmapq_indexed_batch_archiver_archive_up_to_index(ar, 3) != 0) exit(12);
        out = AF_ERR;
    }
    if (mmapq_indexed_batch_archiver_start_index(ar) != 3) exit(13);
    mmapq_indexed_batch_archiver_close(ar);
    batch_close(q, a0, a1);
    return out;
}

/* The batch archiver's listing: same directory pass, same contract. */
static int case_batch_listing(long k)
{
    MmapqIndexedBatchAppender *a0, *a1;
    MmapqIndexedBatchQueue *q = batch_two_lanes(1, &a0, &a1);
    MmapqIndexedBatchArchiver *ar = NULL;
    if (mmapq_indexed_batch_queue_create_archiver(q, &ar) != 0) exit(93);
    if (mmapq_indexed_batch_archiver_archive_up_to_index(ar, 1) != 0) exit(94);
    char *paths[8] = {0};
    arm_realloc(k);
    int n = mmapq_indexed_batch_archiver_archivable_files(ar, paths, 8);
    disarm();
    int out = AF_OK;
    if (n < 0) {
        if (n != MMAPQ_ENOMEM) exit(10);
        n = mmapq_indexed_batch_archiver_archivable_files(ar, paths, 8);
        out = AF_ERR;
    }
    if (n != 0) exit(12);              /* nothing is wholly below the line */
    mmapq_indexed_batch_archiver_close(ar);
    batch_close(q, a0, a1);
    return out;
}

/* Uncommitted batches over committed / uncommitted / committed. */
static int case_batch_uncommitted_ranges(long k)
{
    MmapqIndexedBatchQueue *q = new_batch_queue(0);
    MmapqIndexedBatchAppender *a = new_batch_appender(q, 0);
    batch1(a, 'a');
    MmapqMutableBatch *b = NULL;
    if (mmapq_indexed_batch_appender_start_batch_checked(a, &b) != 0) exit(92);
    if (mmapq_mutable_batch_append(b, "b", 1) < 0) exit(92);
    if (mmapq_mutable_batch_complete_uncommitted(b) < 0) exit(92);
    batch1(a, 'c');
    MmapqUncommittedBatchIterator *it = NULL;
    arm_realloc(k);
    int rc = mmapq_indexed_batch_appender_uncommitted_batches_checked(a, &it);
    disarm();
    int out = AF_OK;
    if (rc != 0) {
        if (rc != MMAPQ_ENOMEM) exit(10);
        if (mmapq_indexed_batch_appender_uncommitted_batches_checked(a, &it) != 0) exit(12);
        out = AF_ERR;
    }
    int64_t off; int32_t n; MmapqBatchPayloadIterator *msgs;
    if (mmapq_uncommitted_batch_next(it, &off, &n, &msgs) != 1 || n != 1) exit(13);
    if (mmapq_uncommitted_batch_next(it, &off, &n, &msgs) != 0) exit(14);
    mmapq_indexed_batch_appender_close(a);
    mmapq_indexed_batch_queue_close(q);
    return out;
}

/* ── Closed async runtime ────────────────────────────────────────────────── */

/* The read runtime is closed after the poller has started; the first
 * message of lane 1 needs a new async payload accessor, whose registration
 * fails on the closed runtime: POLL_ERROR + ETIMEDOUT (base: SIGSEGV). No
 * fault injection; the sweep runs it once. */
static int case_closed_runtime(long k)
{
    (void)k;
    MmapqIdleStrategy *idle = NULL;
    MmapqRuntime *rt = NULL;
    if (mmapq_idle_strategy_busy_spin_create(&idle) != 0) exit(95);
    if (mmapq_runtime_create("afp", idle, MMAPQ_RUNTIME_DEFAULT_CLOSE_TIMEOUT_NS,
                             NULL, NULL, &rt) != 0) exit(96);
    MmapqIndexedQueue *q = new_queue(1 << 20, 0, rt);
    MmapqIndexedAppender *a0 = new_appender(q, 0);
    append1(a0, 'a');
    MmapqIndexedAppender *a1 = new_appender(q, 1);
    append1(a1, 'b');
    MmapqIndexedPoller *p = NULL;
    if (mmapq_indexed_queue_create_poller(q, &p) != 0) exit(93);
    if (mmapq_indexed_poller_poll(p, advance, NULL) != MMAPQ_POLL_ADVANCED) exit(94);
    if (mmapq_runtime_close(rt) != 0) exit(97);
    if (mmapq_indexed_poller_poll(p, advance, NULL) != MMAPQ_POLL_ERROR) exit(10);
    if (mmapq_indexed_poller_last_error(p) != MMAPQ_ETIMEDOUT) exit(11);
    /* The process exits here: closing the participants of a closed runtime
     * is the documented leak-on-detach path, so no leak check applies. */
    _exit(AF_ERR);
}

/* ── Tests ───────────────────────────────────────────────────────────────── */

void test_afp_poll_new_lane(void)              { sweep("p1", case_poll_new_lane, 25); }
void test_afp_read_new_lane(void)              { sweep("r1", case_read_new_lane, 25); }
void test_afp_poll_next_file(void)             { sweep("p2", case_poll_next_file, 8); }
void test_afp_poll_meta_init(void)             { sweep("pi", case_poll_meta_init, 60); }
void test_afp_read_meta_init(void)             { sweep("ri", case_read_meta_init, 60); }
void test_afp_appender_create(void)            { sweep("a1", case_appender_create, 115); }
void test_afp_appender_create_nonempty(void)   { sweep("a2", case_appender_create_nonempty, 115); }
void test_afp_archive(void)                    { sweep("sa", case_archive, 80); }
void test_afp_uncommitted_ranges(void)         { sweep("ur", case_uncommitted_ranges, 3); }
void test_afp_listing(void)                    { sweep("ls", case_listing, 3); }
void test_afp_batch_poll_new_lane(void)        { sweep("bp", case_batch_poll_new_lane, 25); }
void test_afp_batch_read_new_lane(void)        { sweep("br", case_batch_read_new_lane, 25); }
void test_afp_batch_poll_meta_init(void)       { sweep("bpi", case_batch_poll_meta_init, 60); }
void test_afp_batch_read_meta_init(void)       { sweep("bri", case_batch_read_meta_init, 60); }
void test_afp_batch_appender_create(void)      { sweep("bc", case_batch_appender_create, 115); }
void test_afp_batch_archive(void)              { sweep("ba", case_batch_archive, 80); }
void test_afp_batch_uncommitted_ranges(void)   { sweep("bu", case_batch_uncommitted_ranges, 3); }
void test_afp_batch_listing(void)              { sweep("bl", case_batch_listing, 3); }

void test_afp_closed_runtime(void)
{
    snprintf(dir, sizeof dir, "/tmp/mmapq_test_afp_as_%d", (int)getpid());
    rm_rf(dir);
    fflush(stdout);
    fflush(stderr);
    pid_t pid = fork();
    TEST_ASSERT_TRUE(pid >= 0);
    if (pid == 0) { mkdir(dir, 0755); case_closed_runtime(0); }
    int st = 0;
    TEST_ASSERT_EQUAL_INT(pid, waitpid(pid, &st, 0));
    rm_rf(dir);
    TEST_ASSERT_FALSE_MESSAGE(WIFSIGNALED(st), "closed runtime: killed by a signal");
    TEST_ASSERT_EQUAL_INT(AF_ERR, WEXITSTATUS(st));
}

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_afp_poll_new_lane);
    RUN_TEST(test_afp_read_new_lane);
    RUN_TEST(test_afp_poll_next_file);
    RUN_TEST(test_afp_poll_meta_init);
    RUN_TEST(test_afp_read_meta_init);
    RUN_TEST(test_afp_appender_create);
    RUN_TEST(test_afp_appender_create_nonempty);
    RUN_TEST(test_afp_archive);
    RUN_TEST(test_afp_uncommitted_ranges);
    RUN_TEST(test_afp_listing);
    RUN_TEST(test_afp_batch_poll_new_lane);
    RUN_TEST(test_afp_batch_read_new_lane);
    RUN_TEST(test_afp_batch_poll_meta_init);
    RUN_TEST(test_afp_batch_read_meta_init);
    RUN_TEST(test_afp_batch_appender_create);
    RUN_TEST(test_afp_batch_archive);
    RUN_TEST(test_afp_batch_uncommitted_ranges);
    RUN_TEST(test_afp_batch_listing);
    RUN_TEST(test_afp_closed_runtime);
    return UNITY_END();
}
