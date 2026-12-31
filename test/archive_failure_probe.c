#include "internal/queue_meta.h"
/* Reuse the suites' real two-record queues. Inject at link time so production
 * builds need no new fault injection points. See archive_failure_probe.sh. */
#include <errno.h>
#include "internal/header_reader.h"
#define main original_suite
#ifdef BATCH
#include "test_indexed_batch_archiver.c"
#define ARCH MmapqIndexedBatchArchiver
#define TWO batch_two_lane_geometry
#define SETUP batch_single_lane_geometry
#define OPEN tiny_batch_archiver
#define OFFSET batch_arch_start_offset
#define LINE TINYB_A_END
#define API(name) mmapq_indexed_batch_archiver_##name
#else
#include "test_indexed_archiver.c"
#define ARCH MmapqIndexedArchiver
#define TWO two_lane_geometry
#define SETUP single_lane_geometry
#define OPEN tiny_archiver
#define OFFSET arch_start_offset
#define LINE TINY_A_END
#define API(name) mmapq_indexed_archiver_##name
#endif
#undef main

static int fault;
int __real_flock(int, int);
int __wrap_flock(int fd, int op)
{
    if (fault == 1) { fault = 0; errno = EIO; return -1; }
    return __real_flock(fd, op);
}

int64_t __real_mmapqi_header_search_last_index_checked(
    int64_t, StartIndexSupplier, void *, RegionAccessor *, Buffer *, const char *, int *);
int64_t __wrap_mmapqi_header_search_last_index_checked(
    int64_t i, StartIndexSupplier fn, void *ctx, RegionAccessor *a, Buffer *buf,
    const char *q, int *error)
{
    if (fault == 2) { fault = 0; *error = MMAPQ_EIO; return -1; }
    return __real_mmapqi_header_search_last_index_checked(i, fn, ctx, a, buf, q, error);
}

struct dirent;
struct dirent *__real_readdir(void *);
struct dirent *__wrap_readdir(void *dir)
{
    if (fault == 3) { fault = 0; errno = EIO; return NULL; }
    return __real_readdir(dir);
}

static void test_recovery(void)
{
    SETUP();
    ARCH *arch = OPEN();
    int64_t initial = OFFSET(arch, 0);
    fault = 2;
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, API(archive_up_to_index)(arch, 1));
    TEST_ASSERT_EQUAL_INT(0, fault);
    TEST_ASSERT_EQUAL_INT64(1, API(start_index)(arch));
    TEST_ASSERT_EQUAL_INT64(initial, OFFSET(arch, 0));
    AppenderMeta *m = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapqi_appender_meta_open_ro(DIR, QUEUE, 0, &m));
    TEST_ASSERT_EQUAL_INT64(LINE, appender_meta_archive_offset(m));
    TEST_ASSERT_EQUAL_INT(0, API(archive_up_to_index)(arch, 2));
    TEST_ASSERT_EQUAL_INT64(2, API(start_index)(arch));
    TEST_ASSERT_TRUE(appender_meta_archive_offset(m) > LINE);
    TEST_ASSERT_EQUAL_INT64(appender_meta_archive_offset(m), OFFSET(arch, 0));
    mmapqi_appender_meta_close(m);
    char *paths[64] = {0};
    for (int f = 1; f <= 3; f += 2) {
        fault = f;
        TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, API(archivable_files)(arch, paths, 64));
        TEST_ASSERT_EQUAL_INT(0, fault);
        int n = API(archivable_files)(arch, paths, 64);
        TEST_ASSERT_TRUE(n > 0);
        ARCH *other = OPEN();
        char *again[64] = {0};
        TEST_ASSERT_EQUAL_INT(n, API(archivable_files)(other, again, 64));
        for (int i = 0; i < n; ++i) {
            TEST_ASSERT_EQUAL_STRING(paths[i], again[i]);
            free(paths[i]);
            free(again[i]);
        }
        API(close)(other);
    }
    API(close)(arch);
}

static int meta_fault;
int __real_mmapqi_queue_meta_open_ro(const char *, const char *, int, QueueMeta **);
int __wrap_mmapqi_queue_meta_open_ro(const char *d, const char *q, int type, QueueMeta **out)
{
    if (meta_fault == 1) { *out = NULL; return MMAPQ_ENOMEM; }
    return __real_mmapqi_queue_meta_open_ro(d, q, type, out);
}

int __real_mmapqi_appender_meta_open_rw(const char *, const char *, uint8_t, AppenderMeta **);
int __wrap_mmapqi_appender_meta_open_rw(const char *d, const char *q, uint8_t id, AppenderMeta **out)
{
    if (meta_fault == 3 && id == 1) { *out = NULL; return MMAPQ_EIO; }
    if (meta_fault == 2) { *out = NULL; return MMAPQ_ENOMEM; }
    return __real_mmapqi_appender_meta_open_rw(d, q, id, out);
}

static void check_meta_failure(int target)
{
    meta_fault = 0;
    const int expected = target == 3 ? 2 : 1;
    const int error = target == 3 ? MMAPQ_EIO : MMAPQ_ENOMEM;
    if (target == 3) TWO();
    else SETUP();
    ARCH *a = OPEN();
    TEST_ASSERT_EQUAL_INT(0, API(archive_up_to_index)(a, 2 * expected));
    API(close)(a);
    char *paths[64] = {0};
    a = OPEN();
    meta_fault = target;
    int listed = API(archivable_files)(a, paths, 64);
    meta_fault = 0;
    TEST_ASSERT_EQUAL_INT(error, listed);
    TEST_ASSERT_NULL(paths[0]);
    TEST_ASSERT_EQUAL_INT(expected, API(archivable_files)(a, paths, 64));
    API(close)(a);
    a = OPEN();
    meta_fault = target;
    int reclaimed = API(reclaim_files)(a, paths, expected);
    meta_fault = 0;
    TEST_ASSERT_EQUAL_INT(error, reclaimed);
    TEST_ASSERT_EQUAL_INT(expected, API(reclaim_files)(a, paths, expected));
    for (int i = 0; i < expected; ++i) free(paths[i]);
    API(close)(a);
}

static void test_queue_meta_failure(void) { check_meta_failure(1); }
static void test_lane_meta_failure(void) { check_meta_failure(2); }

static void test_other_lane_io_failure(void) { check_meta_failure(3); }

static void test_missing_directory(void)
{
    ARCH *a = OPEN();
    char *paths[1] = {0};
    TEST_ASSERT_EQUAL_INT(0, API(archivable_files)(a, paths, 1));
    /* Second review RCR-09: reclaim of a missing queue is zero too, and
     * neither call creates the directory. */
    char mark[] = "/nonexistent/payload_0_0";
    char *marks[1] = { mark };
    TEST_ASSERT_EQUAL_INT(0, API(reclaim_files)(a, marks, 1));
    char qdir[512];
    snprintf(qdir, sizeof qdir, "%s/%s", DIR, QUEUE);
    struct stat st;
    TEST_ASSERT_EQUAL_INT(-1, stat(qdir, &st));
    TEST_ASSERT_EQUAL_INT(MMAPQ_ENOENT, API(archive_up_to_index)(a, 1));
    API(close)(a);
}

/* ── Second review RCR-04: the reclaim interlocks guide 06 describes ────── */

static int unlink_fail_at;   /* fail the n-th unlink (1-based), once */
int __real_unlink(const char *);
int __wrap_unlink(const char *p)
{
    if (unlink_fail_at > 0 && --unlink_fail_at == 0) { errno = EIO; return -1; }
    return __real_unlink(p);
}

static int present(const char *p)
{
    struct stat st;
    return lstat(p, &st) == 0;
}

/* A dangling symlink with a canonical name is listed (the listing is a
 * name scan), and reclaim removes the link, never the file it points to. */
static void test_dangling_symlink_listed(void)
{
    SETUP();
    ARCH *a = OPEN();
    TEST_ASSERT_EQUAL_INT(0, API(archive_up_to_index)(a, 2));
    char *paths[64] = {0};
    int n = API(archivable_files)(a, paths, 64);
    TEST_ASSERT_TRUE(n > 0);
    char aside[4200];
    snprintf(aside, sizeof aside, "%s.aside", paths[0]);
    TEST_ASSERT_EQUAL_INT(0, rename(paths[0], aside));
    TEST_ASSERT_EQUAL_INT(0, symlink("no-such-target", paths[0]));
    char *again[64] = {0};
    TEST_ASSERT_EQUAL_INT(n, API(archivable_files)(a, again, 64));
    TEST_ASSERT_EQUAL_STRING(paths[0], again[0]);
    for (int i = 0; i < n; ++i) free(again[i]);
    /* Point the link at the real file: reclaim unlinks the link only. */
    TEST_ASSERT_EQUAL_INT(0, unlink(paths[0]));
    TEST_ASSERT_EQUAL_INT(0, symlink(aside, paths[0]));
    TEST_ASSERT_EQUAL_INT(1, API(reclaim_files)(a, paths, 1));
    TEST_ASSERT_FALSE(present(paths[0]));
    TEST_ASSERT_TRUE(present(aside));
    for (int i = 0; i < n; ++i) free(paths[i]);
    API(close)(a);
}

/* A lock, directory-read or tail-search failure inside reclaim's re-list
 * deletes nothing. */
static void test_failed_relist_deletes_nothing(void)
{
    TWO();
    ARCH *a = OPEN();
    TEST_ASSERT_EQUAL_INT(0, API(archive_up_to_index)(a, 4));
    char *paths[64] = {0};
    int n = API(archivable_files)(a, paths, 64);
    TEST_ASSERT_TRUE(n >= 2);
    for (int f = 1; f <= 3; ++f) {
        fault = f;
        TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, API(reclaim_files)(a, paths, n));
        TEST_ASSERT_EQUAL_INT(0, fault);
        for (int i = 0; i < n; ++i) TEST_ASSERT_TRUE(present(paths[i]));
    }
    TEST_ASSERT_EQUAL_INT(n, API(reclaim_files)(a, paths, n));
    for (int i = 0; i < n; ++i) free(paths[i]);
    API(close)(a);
}

/* An unlink failure partway: the earlier deletion stands, the call
 * reports MMAPQ_EIO, and a retry re-lists and deletes only the rest. */
static void test_unlink_failure_partway(void)
{
    TWO();
    ARCH *a = OPEN();
    TEST_ASSERT_EQUAL_INT(0, API(archive_up_to_index)(a, 4));
    char *paths[64] = {0};
    int n = API(archivable_files)(a, paths, 64);
    TEST_ASSERT_TRUE(n >= 2);
    unlink_fail_at = 2;
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, API(reclaim_files)(a, paths, n));
    TEST_ASSERT_EQUAL_INT(0, unlink_fail_at);
    int left = 0;
    for (int i = 0; i < n; ++i) left += present(paths[i]);
    TEST_ASSERT_EQUAL_INT(n - 1, left);
    TEST_ASSERT_EQUAL_INT(n - 1, API(reclaim_files)(a, paths, n));
    for (int i = 0; i < n; ++i) TEST_ASSERT_FALSE(present(paths[i]));
    for (int i = 0; i < n; ++i) free(paths[i]);
    API(close)(a);
}

/* Second review RCR-31: a queue path that does not fit in 4096 bytes is
 * MMAPQ_EIO. The directory is built from short components, so no single
 * component is too long for the system (which would give ENAMETOOLONG,
 * already MMAPQ_EIO): truncated, the path is just a missing one, and before
 * the check it read as an absent (empty) queue — 0 from the listing and
 * reclaim, MMAPQ_ENOENT from archiving. */
static void overlong_dir(char *buf, size_t size, size_t len)
{
    size_t n = 0;
    n += (size_t)snprintf(buf, size, "/tmp");
    while (n + 3 < len && n + 3 < size) { memcpy(buf + n, "/dd", 3); n += 3; }
    buf[n] = '\0';
}

static void test_overlong_path_is_eio(void)
{
    char dir[4300];
    char *paths[1] = {0};
    char mark[] = "/tmp/x";
    char *marks[1] = { mark };
    /* the directory alone overflows */
    overlong_dir(dir, sizeof dir, 4200);
    ARCH *a = NULL;
    TEST_ASSERT_EQUAL_INT(0, API(create)(dir, QUEUE, 4, rt, &a));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, API(archivable_files)(a, paths, 1));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, API(reclaim_files)(a, marks, 1));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, API(archive_up_to_index)(a, 1));
    API(close)(a);
    /* directory + "/" + queue name overflows inside the queue name */
    overlong_dir(dir, sizeof dir, 4090);
    TEST_ASSERT_TRUE(strlen(dir) + 1 + strlen(QUEUE) >= 4096);
    TEST_ASSERT_TRUE(strlen(dir) < 4096);
    TEST_ASSERT_EQUAL_INT(0, API(create)(dir, QUEUE, 4, rt, &a));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, API(archivable_files)(a, paths, 1));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, API(reclaim_files)(a, marks, 1));
    API(close)(a);
}

int main(void)
{
    mkdir(DIR, 0775);   /* the suite makes it in its own main(), which does not run here */
    UNITY_BEGIN();
    RUN_TEST(test_recovery);
    RUN_TEST(test_queue_meta_failure);
    RUN_TEST(test_lane_meta_failure);
    RUN_TEST(test_other_lane_io_failure);
    RUN_TEST(test_missing_directory);
    RUN_TEST(test_dangling_symlink_listed);
    RUN_TEST(test_failed_relist_deletes_nothing);
    RUN_TEST(test_unlink_failure_partway);
    RUN_TEST(test_overlong_path_is_eio);
    rmdir(DIR);
    return UNITY_END();
}
