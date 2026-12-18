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
    TEST_ASSERT_EQUAL_INT(MMAPQ_ENOENT, API(archive_up_to_index)(a, 1));
    API(close)(a);
}

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_recovery);
    RUN_TEST(test_queue_meta_failure);
    RUN_TEST(test_lane_meta_failure);
    RUN_TEST(test_other_lane_io_failure);
    RUN_TEST(test_missing_directory);
    return UNITY_END();
}
