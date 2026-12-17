/* Reuse the suites' real two-record queues. Inject at link time so production
 * builds need no new fault injection points. See archive_failure_probe.sh. */
#include <errno.h>
#include "internal/header_reader.h"
#define main original_suite
#ifdef BATCH
#include "test_indexed_batch_archiver.c"
#define ARCH MmapqIndexedBatchArchiver
#define SETUP batch_single_lane_geometry
#define OPEN tiny_batch_archiver
#define OFFSET batch_arch_start_offset
#define LINE TINYB_A_END
#define API(name) mmapq_indexed_batch_archiver_##name
#else
#include "test_indexed_archiver.c"
#define ARCH MmapqIndexedArchiver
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

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_recovery);
    return UNITY_END();
}
