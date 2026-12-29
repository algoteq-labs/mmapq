#include "unity.h"
#include "internal/fixed_size_region.h"
#include "internal/file_initialiser.h"
#include "internal/platform_internal.h"
#include "mmap_platform.h"

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

#define FILE_PATH "/tmp/mmap_test_fixed_region.bin"
#define SIZE      64

void setUp(void)    { unlink(FILE_PATH); }
void tearDown(void) { unlink(FILE_PATH); }

/* A new file has its blocks when create returns. A sparse one raised SIGBUS at
 * the first store on a full disk (the appender id pool's first id). */
void test_new_file_has_its_blocks(void)
{
    RegionAccessor *region = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapqi_fixed_size_region_create(FILE_PATH, SIZE, mmapqi_file_init_zeros, NULL, &region));
    struct stat st;
    TEST_ASSERT_EQUAL_INT(0, stat(FILE_PATH, &st));
    TEST_ASSERT_EQUAL_INT64(SIZE, (int64_t)st.st_size);
    TEST_ASSERT_TRUE_MESSAGE(st.st_blocks > 0, "the new file is sparse");
    mmapqi_fixed_size_region_destroy(region);
}

static int init_calls;
static int init_fails_once(int fd, size_t size, void *ctx)
{
    (void)ctx;
    /* The size first, then the fields. */
    if (ftruncate(fd, (off_t)size) != 0) return -1;
    if (++init_calls == 1) { errno = ENOSPC; return -1; }
    return pwrite(fd, "ok", 2, 0) == 2 ? 0 : -1;
}

/* A failed initialisation must not pass for a finished one: the file was left
 * at its full size, and the next open skipped the initialiser. */
void test_failed_initialisation_is_repeated(void)
{
    RegionAccessor *region = NULL;
    init_calls = 0;
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, mmapqi_fixed_size_region_create(FILE_PATH, SIZE, init_fails_once, NULL, &region));
    TEST_ASSERT_NULL(region);
    TEST_ASSERT_EQUAL_INT(0, mmapqi_fixed_size_region_create(FILE_PATH, SIZE, init_fails_once, NULL, &region));
    TEST_ASSERT_EQUAL_INT_MESSAGE(2, init_calls, "the second open took the file for initialised");
    Buffer buf = {0};
    TEST_ASSERT_EQUAL_INT(WRAP_SUCCESS, region_accessor_wrap(region, 0, &buf));
    TEST_ASSERT_EQUAL_MEMORY("ok", buf.data, 2);
    mmapqi_fixed_size_region_destroy(region);
}

static int counted_calls;
static int init_counts(int fd, size_t size, void *ctx) { (void)fd; (void)size; (void)ctx; counted_calls++; return 0; }

/* The disk fills up while the zeros are written: an error, no initialiser, and
 * an empty file again. A file size limit in the middle of the file stands in
 * for the full disk. */
void test_failed_zero_write_is_reported(void)
{
    RegionAccessor *region = NULL;
    struct rlimit old, half;
    TEST_ASSERT_EQUAL_INT(0, getrlimit(RLIMIT_FSIZE, &old));
    half = old;
    half.rlim_cur = SIZE / 2;
    void (*prev)(int) = signal(SIGXFSZ, SIG_IGN);
    counted_calls = 0;
    int limited = setrlimit(RLIMIT_FSIZE, &half);
    int rc = mmapqi_fixed_size_region_create(FILE_PATH, SIZE, init_counts, NULL, &region);
    int restored = setrlimit(RLIMIT_FSIZE, &old);
    signal(SIGXFSZ, prev);
    TEST_ASSERT_EQUAL_INT(0, limited);
    TEST_ASSERT_EQUAL_INT(0, restored);
    TEST_ASSERT_EQUAL_INT_MESSAGE(MMAPQ_EIO, rc, "the failed write was not reported");
    TEST_ASSERT_NULL(region);
    TEST_ASSERT_EQUAL_INT(0, counted_calls);
    struct stat st;
    TEST_ASSERT_EQUAL_INT(0, stat(FILE_PATH, &st));
    TEST_ASSERT_EQUAL_INT64(0, (int64_t)st.st_size);
}

/* A file with contents: it has them, and its blocks; a file that is there
 * keeps its own. */
void test_new_file_gets_its_contents(void)
{
    char one[SIZE], two[SIZE];
    memset(one, 1, SIZE);
    memset(two, 2, SIZE);
    RegionAccessor *region = NULL;
    TEST_ASSERT_EQUAL_INT(MMAPQ_EINVAL, mmapqi_fixed_size_region_create_with_contents(FILE_PATH, SIZE, NULL, &region));
    TEST_ASSERT_EQUAL_INT(0, mmapqi_fixed_size_region_create_with_contents(FILE_PATH, SIZE, one, &region));
    struct stat st;
    TEST_ASSERT_EQUAL_INT(0, stat(FILE_PATH, &st));
    TEST_ASSERT_EQUAL_INT64(SIZE, (int64_t)st.st_size);
    TEST_ASSERT_TRUE_MESSAGE(st.st_blocks > 0, "the new file is sparse");
    mmapqi_fixed_size_region_destroy(region);

    TEST_ASSERT_EQUAL_INT(0, mmapqi_fixed_size_region_create_with_contents(FILE_PATH, SIZE, two, &region));
    Buffer buf = {0};
    TEST_ASSERT_EQUAL_INT(WRAP_SUCCESS, region_accessor_wrap(region, 0, &buf));
    TEST_ASSERT_EQUAL_MEMORY(one, buf.data, SIZE);
    mmapqi_fixed_size_region_destroy(region);
}

/* The disk is full after half of the contents: an error and an empty file, so
 * that the next open writes all of it. */
void test_short_write_of_the_contents_is_reported(void)
{
    char contents[SIZE];
    memset(contents, 7, SIZE);
    RegionAccessor *region = NULL;
    struct rlimit old, half;
    TEST_ASSERT_EQUAL_INT(0, getrlimit(RLIMIT_FSIZE, &old));
    half = old;
    half.rlim_cur = SIZE / 2;
    void (*prev)(int) = signal(SIGXFSZ, SIG_IGN);
    int limited = setrlimit(RLIMIT_FSIZE, &half);
    int rc = mmapqi_fixed_size_region_create_with_contents(FILE_PATH, SIZE, contents, &region);
    int restored = setrlimit(RLIMIT_FSIZE, &old);
    signal(SIGXFSZ, prev);
    TEST_ASSERT_EQUAL_INT(0, limited);
    TEST_ASSERT_EQUAL_INT(0, restored);
    TEST_ASSERT_EQUAL_INT_MESSAGE(MMAPQ_EIO, rc, "the short write was not reported");
    TEST_ASSERT_NULL(region);
    struct stat st;
    TEST_ASSERT_EQUAL_INT(0, stat(FILE_PATH, &st));
    TEST_ASSERT_EQUAL_INT64(0, (int64_t)st.st_size);

    TEST_ASSERT_EQUAL_INT(0, mmapqi_fixed_size_region_create_with_contents(FILE_PATH, SIZE, contents, &region));
    Buffer buf = {0};
    TEST_ASSERT_EQUAL_INT(WRAP_SUCCESS, region_accessor_wrap(region, 0, &buf));
    TEST_ASSERT_EQUAL_MEMORY(contents, buf.data, SIZE);
    mmapqi_fixed_size_region_destroy(region);
}

static atomic_int page_size_callers;
static void *first_page_size(void *arg)
{
    (void)arg;
    /* relaxed: the threads meet without ordering their first calls */
    atomic_fetch_add_explicit(&page_size_callers, 1, memory_order_relaxed);
    while (atomic_load_explicit(&page_size_callers, memory_order_relaxed) < 2) { }
    return (void *)page_size();
}

/* PAGE-SIZE-RACE-01: threads may make the first call together (writers that
 * open at the same moment). The cached value was a plain long: a data race,
 * which ThreadSanitizer reports here. Each file that uses page_size() has its
 * own cache; this one's is first used here. */
void test_first_page_size_calls_do_not_race(void)
{
    pthread_t t[2];
    void *size[2];
    for (int i = 0; i < 2; i++) TEST_ASSERT_EQUAL_INT(0, pthread_create(&t[i], NULL, first_page_size, NULL));
    for (int i = 0; i < 2; i++) TEST_ASSERT_EQUAL_INT(0, pthread_join(t[i], &size[i]));
    for (int i = 0; i < 2; i++) TEST_ASSERT_EQUAL_INT64(sysconf(_SC_PAGESIZE), (int64_t)size[i]);
}

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_new_file_has_its_blocks);
    RUN_TEST(test_failed_initialisation_is_repeated);
    RUN_TEST(test_failed_zero_write_is_reported);
    RUN_TEST(test_new_file_gets_its_contents);
    RUN_TEST(test_short_write_of_the_contents_is_reported);
    RUN_TEST(test_first_page_size_calls_do_not_race);
    return UNITY_END();
}
