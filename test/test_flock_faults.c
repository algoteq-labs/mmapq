/*
 * test_flock_faults.c — CAND-27: a failed flock(LOCK_EX) or fstat while a
 * fixed-size file (queue meta, appender meta, appender ID pool) is created
 * is reported, never skipped.
 *
 * Built with -Wl,--wrap=flock -Wl,--wrap=fstat (see scripts/test.sh). Public
 * API only. Each case runs in a forked child: before CAND-27 a failed lock or
 * stat skipped the initialiser and mapped the zero-length file, so the first
 * access died with SIGBUS; the parent reports the signal instead of dying.
 * The child exits with exit(), so under `test.sh --asan` LeakSanitizer checks
 * the failure path.
 */
#include "unity.h"
#include "indexed_queue.h"
#include "indexed_appender.h"
#include "indexed_poller.h"
#include "mmap_platform.h"

#include <errno.h>
#include <ftw.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

/* ── Fault injection ─────────────────────────────────────────────────────── */

extern int __real_flock(int, int);
extern int __real_fstat(int, struct stat *);

static _Atomic int flock_skip;       /* LOCK_EX calls to let through first */
static _Atomic int flock_fails;      /* then LOCK_EX calls to fail */
static _Atomic int flock_errno;
static _Atomic int fstat_fail_armed; /* fail the next fstat on the fd just locked */
static _Atomic int fstat_errno;
static _Atomic int locked_fd = -1;

int __wrap_flock(int fd, int op)
{
    if ((op & ~LOCK_NB) == LOCK_EX) {
        if (atomic_load(&flock_skip) > 0) {
            atomic_fetch_sub(&flock_skip, 1);
        } else if (atomic_load(&flock_fails) > 0) {
            atomic_fetch_sub(&flock_fails, 1);
            errno = atomic_load(&flock_errno);
            return -1;
        }
        int rc = __real_flock(fd, op);
        if (rc == 0) atomic_store(&locked_fd, fd);
        return rc;
    }
    return __real_flock(fd, op);
}

int __wrap_fstat(int fd, struct stat *st)
{
    if (atomic_load(&fstat_fail_armed) && fd == atomic_load(&locked_fd)) {
        atomic_store(&fstat_fail_armed, 0);
        errno = atomic_load(&fstat_errno);
        return -1;
    }
    return __real_fstat(fd, st);
}

static void fail_flock(int skip, int times, int err)
{
    atomic_store(&flock_errno, err);
    atomic_store(&flock_skip, skip);
    atomic_store(&flock_fails, times);
}
static void fail_fstat_after_lock(int err) { atomic_store(&fstat_errno, err); atomic_store(&locked_fd, -1); atomic_store(&fstat_fail_armed, 1); }
static void disarm(void)
{
    atomic_store(&flock_skip, 0);
    atomic_store(&flock_fails, 0);
    atomic_store(&fstat_fail_armed, 0);
}

/* ── Fork per case ───────────────────────────────────────────────────────── */

#define OK_CODE 50   /* not 0 or 1: a leaking child exits 1 under LeakSanitizer */

static char dir[256];

static int rm_entry(const char *p, const struct stat *s, int f, struct FTW *w)
{
    (void)s; (void)f; (void)w;
    return remove(p);
}

static void rm_rf(const char *d) { (void)nftw(d, rm_entry, 16, FTW_DEPTH | FTW_PHYS); }

static void run(const char *name, int (*fn)(void))
{
    snprintf(dir, sizeof dir, "/tmp/mmapq_test_flock_%s_%d", name, (int)getpid());
    rm_rf(dir);
    fflush(stdout);
    fflush(stderr);
    pid_t pid = fork();
    TEST_ASSERT_TRUE(pid >= 0);
    if (pid == 0) {
        mkdir(dir, 0755);
        exit(fn());
    }
    int st = 0;
    TEST_ASSERT_EQUAL_INT(pid, waitpid(pid, &st, 0));
    rm_rf(dir);
    char msg[128];
    if (WIFSIGNALED(st)) {
        snprintf(msg, sizeof msg, "%s: killed by signal %d", name, WTERMSIG(st));
        TEST_FAIL_MESSAGE(msg);
    }
    if (WEXITSTATUS(st) != OK_CODE) {
        snprintf(msg, sizeof msg, "%s: check %d failed%s", name, WEXITSTATUS(st),
                 WEXITSTATUS(st) == 1 ? " (or a LeakSanitizer report above)" : "");
        TEST_FAIL_MESSAGE(msg);
    }
}

void setUp(void)    {}
void tearDown(void) {}

static MmapqIndexedQueue *new_queue(void)
{
    MmapqIndexedQueue *q = NULL;
    if (mmapq_indexed_queue_create(dir, "q", 65536, 4, 1, 1 << 20, 0, 200000000ull,
                                   0, NULL, NULL, &q) != 0)
        exit(90);
    return q;
}

static MmapqNextMove advance(int64_t i, uint8_t a, const void *d, int32_t l, void *c)
{
    (void)i; (void)a; (void)d; (void)l; (void)c;
    return MMAPQ_NEXT_ADVANCE;
}

/* The first appender of a new queue creates three fixed-size files, each
 * under LOCK_EX, in this order: the appender ID pool, the queue meta and the
 * lane's appender meta. The LOCK_EX of file k (1..3) fails with err: the create returns want
 * and returns no appender; a retry creates it, and the message is read back,
 * so every file was initialised. */
static int lock_case(int k, int err, int want)
{
    MmapqIndexedQueue *q = new_queue();
    MmapqIndexedAppender *a = NULL;
    fail_flock(k - 1, 1, err);
    int rc = mmapq_indexed_queue_create_appender_with_id(q, 0, &a);
    disarm();
    if (rc != want) return 10;
    if (a != NULL) return 11;
    if (mmapq_indexed_queue_create_appender_with_id(q, 0, &a) != 0) return 12;
    if (mmapq_indexed_appender_append(a, "m", 1) != 0) return 13;
    MmapqIndexedPoller *p = NULL;
    if (mmapq_indexed_queue_create_poller(q, &p) != 0) return 14;
    if (mmapq_indexed_poller_poll(p, advance, NULL) != MMAPQ_POLL_ADVANCED) return 15;
    mmapq_indexed_poller_close(p);
    mmapq_indexed_appender_close(a);
    mmapq_indexed_queue_close(q);
    return OK_CODE;
}

static int case_lock_enolck_1(void) { return lock_case(1, ENOLCK, MMAPQ_ETIMEDOUT); }
static int case_lock_enolck_2(void) { return lock_case(2, ENOLCK, MMAPQ_ETIMEDOUT); }
static int case_lock_enolck_3(void) { return lock_case(3, ENOLCK, MMAPQ_ETIMEDOUT); }
static int case_lock_einval(void)   { return lock_case(1, EINVAL, MMAPQ_EIO); }

/* An interrupted flock is retried: the create succeeds. */
static int case_lock_eintr(void)
{
    MmapqIndexedQueue *q = new_queue();
    MmapqIndexedAppender *a = NULL;
    fail_flock(0, 2, EINTR);
    int rc = mmapq_indexed_queue_create_appender_with_id(q, 0, &a);
    disarm();
    if (rc != 0) return 10;
    if (mmapq_indexed_appender_append(a, "m", 1) != 0) return 13;
    mmapq_indexed_appender_close(a);
    mmapq_indexed_queue_close(q);
    return OK_CODE;
}

/* fstat fails under the lock: reported (EIO), then a retry succeeds. */
static int case_fstat_eio(void)
{
    MmapqIndexedQueue *q = new_queue();
    MmapqIndexedAppender *a = NULL;
    fail_fstat_after_lock(EIO);
    int rc = mmapq_indexed_queue_create_appender_with_id(q, 0, &a);
    disarm();
    if (rc != MMAPQ_EIO) return 10;
    if (a != NULL) return 11;
    if (mmapq_indexed_queue_create_appender_with_id(q, 0, &a) != 0) return 12;
    if (mmapq_indexed_appender_append(a, "m", 1) != 0) return 13;
    mmapq_indexed_appender_close(a);
    mmapq_indexed_queue_close(q);
    return OK_CODE;
}

void test_flock_enolck_id_pool_is_etimedout(void)      { run("enolck1", case_lock_enolck_1); }
void test_flock_enolck_queue_meta_is_etimedout(void)   { run("enolck2", case_lock_enolck_2); }
void test_flock_enolck_appender_meta_is_etimedout(void) { run("enolck3", case_lock_enolck_3); }
void test_flock_other_error_is_eio_then_retry_succeeds(void)  { run("einval", case_lock_einval); }
void test_flock_eintr_is_retried(void)                        { run("eintr", case_lock_eintr); }
void test_fstat_under_lock_is_eio_then_retry_succeeds(void)   { run("fstat", case_fstat_eio); }

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_flock_enolck_id_pool_is_etimedout);
    RUN_TEST(test_flock_enolck_queue_meta_is_etimedout);
    RUN_TEST(test_flock_enolck_appender_meta_is_etimedout);
    RUN_TEST(test_flock_other_error_is_eio_then_retry_succeeds);
    RUN_TEST(test_flock_eintr_is_retried);
    RUN_TEST(test_fstat_under_lock_is_eio_then_retry_succeeds);
    return UNITY_END();
}
