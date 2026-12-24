#include "unity.h"
#include "internal/fixed_size_region.h"
#include "internal/file_initialiser.h"
#include "mmap_platform.h"

#include <errno.h>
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
    /* As the queue's own initialisers do: the size first, then the fields. */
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

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_new_file_has_its_blocks);
    RUN_TEST(test_failed_initialisation_is_repeated);
    return UNITY_END();
}
