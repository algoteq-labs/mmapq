/*
 * test_flock_faults.c — CAND-27: a failed flock(LOCK_EX) or fstat while a
 * fixed-size file (queue meta, appender meta, appender ID pool) is created
 * is reported, never skipped. And META-CREATE-CRASH-01: a process killed at any
 * point while it creates them leaves files that the next one can use.
 *
 * Built with -Wl,--wrap=flock,fstat,pwrite,ftruncate (see scripts/test.sh). Public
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
#include "indexed_batch_queue.h"
#include "mmap_platform.h"

#include <errno.h>
#include <fcntl.h>
#include <ftw.h>
#include <signal.h>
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

extern ssize_t __real_pwrite(int, const void *, size_t, off_t);
extern int __real_ftruncate(int, off_t);

/* Kill this process around its kill_at-th write or resize of a file: before
 * the call, or after it. 0 = disarmed. */
static int kill_at, kill_after, write_calls;

static void kill_here(int after)
{
    if (kill_at != 0 && write_calls == kill_at && kill_after == after) raise(SIGKILL);
}

ssize_t __wrap_pwrite(int fd, const void *buf, size_t n, off_t offset)
{
    write_calls++;
    kill_here(0);
    ssize_t rc = __real_pwrite(fd, buf, n, offset);
    kill_here(1);
    return rc;
}

int __wrap_ftruncate(int fd, off_t length)
{
    write_calls++;
    kill_here(0);
    int rc = __real_ftruncate(fd, length);
    kill_here(1);
    return rc;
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

/* ── A process killed while it creates the files (META-CREATE-CRASH-01) ──── */

/* Create an archivable queue's files as appender 0 does. 0 or an MMAPQ_* code. */
static int create_files(int batch)
{
    int rc;
    if (batch) {
        MmapqIndexedBatchQueue *q = NULL;
        MmapqIndexedBatchAppender *a = NULL;
        rc = mmapq_indexed_batch_queue_create(dir, "q", 65536, 4, 1, 1 << 20, 0, 200000000ull,
                                              1, NULL, NULL, &q);
        if (rc != 0) return rc;
        rc = mmapq_indexed_batch_queue_create_appender_with_id(q, 0, &a);
        mmapq_indexed_batch_appender_close(a);
        mmapq_indexed_batch_queue_close(q);
    } else {
        MmapqIndexedQueue *q = NULL;
        MmapqIndexedAppender *a = NULL;
        rc = mmapq_indexed_queue_create(dir, "q", 65536, 4, 1, 1 << 20, 0, 200000000ull,
                                        1, NULL, NULL, &q);
        if (rc != 0) return rc;
        rc = mmapq_indexed_queue_create_appender_with_id(q, 0, &a);
        mmapq_indexed_appender_close(a);
        mmapq_indexed_queue_close(q);
    }
    return rc;
}

/* The 64 bytes of a file of the queue. Returns the number read, -1 if there is none. */
static int read_file(const char *name, char *bytes)
{
    char path[512];
    snprintf(path, sizeof path, "%s/q/%s", dir, name);
    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;
    int n = (int)read(fd, bytes, 64);
    close(fd);
    return n;
}

/* Kill the creator around every one of its writes in turn. Whatever it leaves,
 * the next process gets the files an undisturbed creator makes, byte for byte.
 * The dead writer still holds its appender id; removing the id pool stands in
 * for the operator's mmapq-ids --unset. */
static int kill_case(int batch)
{
    static const char *const names[] = { "meta", "appender_meta_0" };
    char want[2][64], got[64], pool[512];

    if (create_files(batch) != 0) return 10;
    for (int f = 0; f < 2; f++)
        if (read_file(names[f], want[f]) != 64) return 11;
    if (want[0][24] != 1) return 12;                    /* archivable */

    for (int after = 0; after < 2; after++) {
        int kills = 0;
        for (int at = 1; ; at++) {
            rm_rf(dir);
            mkdir(dir, 0755);
            pid_t pid = fork();
            if (pid < 0) return 13;
            if (pid == 0) {
                kill_at = at;
                kill_after = after;
                write_calls = 0;
                _exit(create_files(batch) == 0 ? 0 : 1);
            }
            int st = 0;
            if (waitpid(pid, &st, 0) != pid) return 14;
            if (WIFEXITED(st)) {                        /* no at-th write: done */
                if (WEXITSTATUS(st) != 0) return 15;
                break;
            }
            if (WTERMSIG(st) != SIGKILL) return 16;
            kills++;

            snprintf(pool, sizeof pool, "%s/q/appender_id_pool", dir);
            unlink(pool);
            int rc = create_files(batch);
            if (rc != 0) {
                printf("killed %s write %d: create returned %d\n", after ? "after" : "before", at, rc);
                return 17;
            }
            for (int f = 0; f < 2; f++) {
                if (read_file(names[f], got) != 64 || memcmp(got, want[f], 64) != 0) {
                    printf("killed %s write %d: %s is damaged\n", after ? "after" : "before", at, names[f]);
                    return 18;
                }
            }
        }
        if (kills < 3) return 19;                       /* the id pool and both metas, at least */
    }
    return OK_CODE;
}

static int case_kill_single(void) { return kill_case(0); }
static int case_kill_batch(void)  { return kill_case(1); }

void test_killed_creator_leaves_usable_files(void)       { run("kill1", case_kill_single); }
void test_killed_creator_leaves_usable_files_batch(void) { run("kill2", case_kill_batch); }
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
    RUN_TEST(test_killed_creator_leaves_usable_files);
    RUN_TEST(test_killed_creator_leaves_usable_files_batch);
    return UNITY_END();
}
