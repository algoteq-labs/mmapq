#include "unity.h"
#include "internal/file_mapper.h"
#include "internal/file_initialiser.h"

#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <stdint.h>
#include <pthread.h>
#include <stdatomic.h>
#include <time.h>
#include "internal/test_hooks.h"

static const char   *TEST_FILE   = "/tmp/mmap_test_rw.dat";
static const int32_t REGION_SIZE = 4096;
static const int64_t MAX_SIZE    = 4096 * 16;

static FileMapper *fm = NULL;

void setUp(void)
{
    unlink(TEST_FILE);
    int fmerr = mmapqi_file_mapper_single_rw_create(
        TEST_FILE, MAX_SIZE, mmapqi_file_init_zeros, NULL, 0, &fm);
    TEST_ASSERT_EQUAL_INT(0, fmerr);
    TEST_ASSERT_NOT_NULL(fm);
}

void tearDown(void)
{
    if (fm != NULL) {
        file_mapper_close(fm);
        mmapqi_file_mapper_destroy(fm);
        fm = NULL;
    }
    unlink(TEST_FILE);
}

/* The library's mmap, which test.sh links through here: the next call can fail. */
static _Atomic int mmap_errno;      /* 0: do not fail */
void *__real_mmap(void *addr, size_t length, int prot, int flags, int fd, off_t offset) __attribute__((weak));
void *__wrap_mmap(void *addr, size_t length, int prot, int flags, int fd, off_t offset);
void *__wrap_mmap(void *addr, size_t length, int prot, int flags, int fd, off_t offset)
{
    int err = atomic_exchange(&mmap_errno, 0);
    if (err != 0) { errno = err; return MAP_FAILED; }
    return __real_mmap(addr, length, prot, flags, fd, offset);
}

/* ── map tests ───────────────────────────────────────────────────────────── */

void test_rw_map_creates_file(void)
{
    uintptr_t addr = file_mapper_map(fm, 0, REGION_SIZE);
    TEST_ASSERT_NOT_EQUAL(FILE_MAPPER_NULL_ADDRESS, addr);

    struct stat st;
    stat(TEST_FILE, &st);
    TEST_ASSERT_GREATER_OR_EQUAL(REGION_SIZE, st.st_size);

    file_mapper_unmap(fm, addr, 0, REGION_SIZE);
}

void test_rw_map_returns_valid_address(void)
{
    uintptr_t addr = file_mapper_map(fm, 0, REGION_SIZE);
    TEST_ASSERT_NOT_EQUAL(FILE_MAPPER_NULL_ADDRESS,     addr);
    TEST_ASSERT_NOT_EQUAL(FILE_MAPPER_FILE_NOT_FOUND,   addr);
    TEST_ASSERT_NOT_EQUAL(FILE_MAPPER_BEYOND_FILE_SIZE, addr);
    file_mapper_unmap(fm, addr, 0, REGION_SIZE);
}

void test_rw_map_write_persists(void)
{
    /* Write via mmap */
    uintptr_t addr = file_mapper_map(fm, 0, REGION_SIZE);
    uint64_t *p = (uint64_t *)addr;
    *p = 0xCAFEBABEDEADBEEFULL;
    file_mapper_unmap(fm, addr, 0, REGION_SIZE);
    file_mapper_close(fm);
    mmapqi_file_mapper_destroy(fm);
    fm = NULL;

    /* Read back with RO mapper */
    FileMapper *ro = NULL;
    int rw_ro_err = mmapqi_file_mapper_single_ro_create(
        TEST_FILE, mmapqi_file_init_none, NULL, 0, &ro);
    TEST_ASSERT_EQUAL_INT(0, rw_ro_err);
    TEST_ASSERT_NOT_NULL(ro);
    uintptr_t ro_addr = file_mapper_map(ro, 0, REGION_SIZE);
    TEST_ASSERT_NOT_EQUAL(FILE_MAPPER_NULL_ADDRESS, ro_addr);

    uint64_t *read_val = (uint64_t *)ro_addr;
    TEST_ASSERT_EQUAL_HEX64(0xCAFEBABEDEADBEEFULL, *read_val);

    file_mapper_unmap(ro, ro_addr, 0, REGION_SIZE);
    file_mapper_close(ro);
    mmapqi_file_mapper_destroy(ro);
}

void test_rw_map_extends_file_on_demand(void)
{
    /* Map second region — file must extend */
    uintptr_t addr = file_mapper_map(fm, REGION_SIZE, REGION_SIZE);
    TEST_ASSERT_NOT_EQUAL(FILE_MAPPER_NULL_ADDRESS, addr);

    struct stat st;
    stat(TEST_FILE, &st);
    TEST_ASSERT_GREATER_OR_EQUAL(REGION_SIZE * 2, st.st_size);

    file_mapper_unmap(fm, addr, REGION_SIZE, REGION_SIZE);
}

void test_rw_map_sequential_regions(void)
{
    for (int i = 0; i < 4; i++) {
        int64_t pos  = (int64_t)i * REGION_SIZE;
        uintptr_t addr = file_mapper_map(fm, pos, REGION_SIZE);
        TEST_ASSERT_NOT_EQUAL(FILE_MAPPER_NULL_ADDRESS, addr);

        /* Write region index at start of each region */
        *(int32_t *)addr = i;
        file_mapper_unmap(fm, addr, pos, REGION_SIZE);
    }

    /* Read back */
    FileMapper *ro = NULL;
    int rw_ro2 = mmapqi_file_mapper_single_ro_create(
        TEST_FILE, mmapqi_file_init_none, NULL, 0, &ro);
    TEST_ASSERT_EQUAL_INT(0, rw_ro2);
    TEST_ASSERT_NOT_NULL(ro);
    for (int i = 0; i < 4; i++) {
        int64_t pos  = (int64_t)i * REGION_SIZE;
        uintptr_t addr = file_mapper_map(ro, pos, REGION_SIZE);
        TEST_ASSERT_EQUAL_INT(i, *(int32_t *)addr);
        file_mapper_unmap(ro, addr, pos, REGION_SIZE);
    }
    file_mapper_close(ro);
    mmapqi_file_mapper_destroy(ro);
}

void test_rw_close_is_idempotent(void)
{
    file_mapper_close(fm);
    file_mapper_close(fm);  /* should not crash */
}

/* ── Two mappers growing one file (shrink race) ─────────────────────────── */

#ifdef MMAPQ_TEST_HOOKS
/* A header file is grown by every appender of the queue, each through its own
 * mapper. Mapper A finds the empty file shorter than one region and is held
 * (by the hook, after its unlocked length check) before it extends; mapper B
 * then extends the same file to two regions, maps the second and writes a
 * sentinel at its last byte. When A goes on, its extension to one region must
 * not cut the file back: with an unlocked fstat + ftruncate it did, and so did
 * a locked ftruncate that trusted the length read before the lock. B's next
 * write there was SIGBUS; the sentinel, written before the cut, was lost. The
 * test checks the length and reads the sentinel back with pread (not through
 * the mapping) before anything touches the mapped pages again, so the old
 * code fails an assertion instead of dying. */
#define GROW_FILE     "/tmp/mmap_test_rw_grow.dat"
#define GROW_REGION   65536
#define GROW_SENTINEL 0x5A

static _Atomic int grow_a_held;      /* A is inside the hook */
static _Atomic int grow_b_done;      /* B has extended, mapped and written */

static void grow_hold_short_extender(const char *path, int64_t current, int64_t min_length)
{
    (void)path; (void)current;
    if (min_length != GROW_REGION) return;               /* only A (one region) is held */
    atomic_store(&grow_a_held, 1);
    for (int i = 0; i < 5000 && !atomic_load(&grow_b_done); i++) {
        struct timespec ts = {0, 1000000};                /* 1 ms, at most 5 s */
        nanosleep(&ts, NULL);
    }
}

static void *grow_map_first_region(void *arg)
{
    FileMapper *m = (FileMapper *)arg;
    return (void *)file_mapper_map(m, 0, GROW_REGION);
}

void test_rw_concurrent_growth_never_shrinks(void)
{
    unlink(GROW_FILE);
    int fd = open(GROW_FILE, O_RDWR | O_CREAT | O_EXCL, 0644);   /* as the frontier create: length 0 */
    TEST_ASSERT_TRUE(fd >= 0);
    close(fd);

    FileMapper *a = NULL, *b = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapqi_file_mapper_single_rw_create(
        GROW_FILE, 16 * GROW_REGION, mmapqi_file_init_none, NULL, 1, &a));
    TEST_ASSERT_EQUAL_INT(0, mmapqi_file_mapper_single_rw_create(
        GROW_FILE, 16 * GROW_REGION, mmapqi_file_init_none, NULL, 1, &b));

    atomic_store(&grow_a_held, 0);
    atomic_store(&grow_b_done, 0);
    mmapq_test_hook_set_rw_extend_pre(grow_hold_short_extender);

    pthread_t ta;
    TEST_ASSERT_EQUAL_INT(0, pthread_create(&ta, NULL, grow_map_first_region, a));
    for (int i = 0; i < 5000 && !atomic_load(&grow_a_held); i++) {
        struct timespec ts = {0, 1000000};
        nanosleep(&ts, NULL);
    }
    TEST_ASSERT_TRUE_MESSAGE(atomic_load(&grow_a_held), "mapper A never reached the extension");

    uintptr_t b_addr = file_mapper_map(b, GROW_REGION, GROW_REGION);   /* B: grows to two regions */
    TEST_ASSERT_TRUE(b_addr != FILE_MAPPER_NULL_ADDRESS && b_addr != FILE_MAPPER_IO_ERROR
                     && b_addr != FILE_MAPPER_FILE_NOT_FOUND);
    ((volatile unsigned char *)b_addr)[GROW_REGION - 1] = GROW_SENTINEL;   /* before A goes on */
    atomic_store(&grow_b_done, 1);

    void *a_ret = NULL;
    TEST_ASSERT_EQUAL_INT(0, pthread_join(ta, &a_ret));
    mmapq_test_hook_set_rw_extend_pre(NULL);
    uintptr_t a_addr = (uintptr_t)a_ret;
    TEST_ASSERT_TRUE(a_addr != FILE_MAPPER_NULL_ADDRESS && a_addr != FILE_MAPPER_IO_ERROR
                     && a_addr != FILE_MAPPER_FILE_NOT_FOUND);

    struct stat st;
    TEST_ASSERT_EQUAL_INT(0, stat(GROW_FILE, &st));
    TEST_ASSERT_EQUAL_INT64_MESSAGE(2 * GROW_REGION, (int64_t)st.st_size,
        "the file was cut back below a region another mapper had mapped");
    unsigned char got = 0;
    fd = open(GROW_FILE, O_RDONLY);
    TEST_ASSERT_TRUE(fd >= 0);
    ssize_t n = pread(fd, &got, 1, 2 * GROW_REGION - 1);
    close(fd);
    TEST_ASSERT_EQUAL_INT_MESSAGE(1, (int)n, "the sentinel's byte is past the end of the file");
    TEST_ASSERT_EQUAL_HEX8_MESSAGE(GROW_SENTINEL, got, "the sentinel written before the other extension was lost");

    ((volatile char *)b_addr)[GROW_REGION - 2] = 7;      /* safe only if the length held */
    ((volatile char *)a_addr)[GROW_REGION - 1] = 5;

    file_mapper_unmap(a, a_addr, 0, GROW_REGION);
    file_mapper_unmap(b, b_addr, GROW_REGION, GROW_REGION);
    file_mapper_close(a); mmapqi_file_mapper_destroy(a);
    file_mapper_close(b); mmapqi_file_mapper_destroy(b);
    unlink(GROW_FILE);
}

/* A kernel without MADV_POPULATE_WRITE: the map falls back to MAP_POPULATE and
 * the pre-touch. Forced, because on a current kernel no other test gets there. */
void test_rw_map_falls_back_without_populate_write(void)
{
    unlink(GROW_FILE);
    int fd = open(GROW_FILE, O_RDWR | O_CREAT | O_EXCL, 0644);   /* length 0: the map extends it */
    TEST_ASSERT_TRUE(fd >= 0);
    close(fd);
    FileMapper *m = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapqi_file_mapper_single_rw_create(
        GROW_FILE, 16 * GROW_REGION, mmapqi_file_init_none, NULL, 1, &m));
    mmapq_test_hook_set_populate_write_errno(EINVAL);
    uintptr_t addr = file_mapper_map(m, GROW_REGION, GROW_REGION);
    int failures = mmapq_test_hook_populate_write_failures();
    mmapq_test_hook_set_populate_write_errno(0);
    TEST_ASSERT_EQUAL_INT_MESSAGE(1, failures, "the map never tried populate_write");
    TEST_ASSERT_TRUE(addr != FILE_MAPPER_NULL_ADDRESS && addr != FILE_MAPPER_IO_ERROR
                     && addr != FILE_MAPPER_FILE_NOT_FOUND);
    for (int i = 0; i < GROW_REGION; i++)
        TEST_ASSERT_EQUAL_HEX8(0, ((volatile unsigned char *)addr)[i]);
    ((volatile unsigned char *)addr)[GROW_REGION - 1] = GROW_SENTINEL;
    file_mapper_unmap(m, addr, GROW_REGION, GROW_REGION);

    addr = file_mapper_map(m, GROW_REGION, GROW_REGION);
    TEST_ASSERT_EQUAL_HEX8(GROW_SENTINEL, ((volatile unsigned char *)addr)[GROW_REGION - 1]);
    file_mapper_unmap(m, addr, GROW_REGION, GROW_REGION);
    file_mapper_close(m); mmapqi_file_mapper_destroy(m);
    unlink(GROW_FILE);
}

/* What a full disk without fallocate does to a map: MADV_POPULATE_WRITE says
 * EFAULT where a store would raise SIGBUS. The map must report it, not go on to
 * the pre-touch. The failed map has extended the file, so the retry, and a
 * mapper opened later, find it long enough: they must check it all the same.
 * Without fallocate the later mapper knows only from the refused reservation. */
void test_rw_map_reports_unwritable_region(void)
{
    unlink(GROW_FILE);
    FileMapper *a = NULL, *b = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapqi_file_mapper_single_rw_create(
        GROW_FILE, 16 * GROW_REGION, mmapqi_file_init_none, NULL, 0, &a));
    TEST_ASSERT_EQUAL_INT(0, mmapqi_file_mapper_single_rw_create(
        GROW_FILE, 16 * GROW_REGION, mmapqi_file_init_none, NULL, 0, &b));
    mmapq_test_hook_set_no_fallocate(1);
    mmapq_test_hook_set_populate_write_errno(EFAULT);
    uintptr_t first = file_mapper_map(a, 0, GROW_REGION);
    uintptr_t retry = file_mapper_map(a, 0, GROW_REGION);
    uintptr_t later = file_mapper_map(b, 0, GROW_REGION);
    int failures = mmapq_test_hook_populate_write_failures();
    mmapq_test_hook_set_populate_write_errno(0);         /* space again */
    uintptr_t addr = file_mapper_map(a, 0, GROW_REGION);
    mmapq_test_hook_set_no_fallocate(0);
    TEST_ASSERT_TRUE_MESSAGE(first == FILE_MAPPER_IO_ERROR, "the map did not report the unwritable region");
    TEST_ASSERT_TRUE_MESSAGE(retry == FILE_MAPPER_IO_ERROR, "the retry handed out the unwritable region");
    TEST_ASSERT_TRUE_MESSAGE(later == FILE_MAPPER_IO_ERROR, "a later mapper handed out the unwritable region");
    TEST_ASSERT_EQUAL_INT(3, failures);
    TEST_ASSERT_TRUE_MESSAGE(file_mapper_is_address(addr), "the map did not recover");
    ((volatile unsigned char *)addr)[GROW_REGION - 1] = GROW_SENTINEL;
    file_mapper_unmap(a, addr, 0, GROW_REGION);

    /* Reserved, and still unwritable (a disk error, say): the same mapper
     * remembers. A new mapper, because b was refused a reservation above and
     * would check every region anyway. */
    file_mapper_close(b); mmapqi_file_mapper_destroy(b);
    TEST_ASSERT_EQUAL_INT(0, mmapqi_file_mapper_single_rw_create(
        GROW_FILE, 16 * GROW_REGION, mmapqi_file_init_none, NULL, 0, &b));
    mmapq_test_hook_set_populate_write_errno(EFAULT);
    first = file_mapper_map(b, GROW_REGION, GROW_REGION);
    retry = file_mapper_map(b, GROW_REGION, GROW_REGION);
    mmapq_test_hook_set_populate_write_errno(0);
    TEST_ASSERT_TRUE(first == FILE_MAPPER_IO_ERROR);
    TEST_ASSERT_TRUE(retry == FILE_MAPPER_IO_ERROR);

    /* A page with a memory error is no more writable. */
    mmapq_test_hook_set_populate_write_errno(EHWPOISON);
    first = file_mapper_map(a, 2 * GROW_REGION, GROW_REGION);
    mmapq_test_hook_set_populate_write_errno(0);
    TEST_ASSERT_TRUE_MESSAGE(first == FILE_MAPPER_IO_ERROR, "the map did not report the memory error");
    /* Nor in a mapper that has its blocks reserved and no reason yet to check them. */
    FileMapper *c = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapqi_file_mapper_single_rw_create(
        GROW_FILE, 16 * GROW_REGION, mmapqi_file_init_none, NULL, 0, &c));
    mmapq_test_hook_set_populate_write_errno(EHWPOISON);
    first = file_mapper_map(c, 3 * GROW_REGION, GROW_REGION);
    mmapq_test_hook_set_populate_write_errno(0);
    file_mapper_close(c); mmapqi_file_mapper_destroy(c);
    TEST_ASSERT_TRUE_MESSAGE(first == FILE_MAPPER_IO_ERROR, "a reserved region with a memory error was handed out");
    file_mapper_close(a); mmapqi_file_mapper_destroy(a);
    file_mapper_close(b); mmapqi_file_mapper_destroy(b);
    unlink(GROW_FILE);
}

/* Without fallocate the preparation is the only check that a region can be
 * written. If it fails for another reason than a full disk, the region must not
 * be handed out unchecked: a store to it could still raise SIGBUS. */
static void test_rw_map_refuses_a_region_it_could_not_check(void)
{
    static const struct { int err; uintptr_t want; const char *what; } unchecked[] = {
        { ENOMEM, FILE_MAPPER_IO_ERROR,     "ENOMEM" },
        { EAGAIN, FILE_MAPPER_NULL_ADDRESS, "EAGAIN is tried again" },
    };
    FileMapper *m = NULL;
    unlink(GROW_FILE);
    TEST_ASSERT_EQUAL_INT(0, mmapqi_file_mapper_single_rw_create(
        GROW_FILE, 16 * GROW_REGION, mmapqi_file_init_none, NULL, 0, &m));
    uintptr_t addr;

    /* The blocks are reserved: any region is safe, whatever the preparation says. */
    mmapq_test_hook_set_populate_write_errno(ENOMEM);
    addr = file_mapper_map(m, 0, GROW_REGION);
    mmapq_test_hook_set_populate_write_errno(0);
    TEST_ASSERT_TRUE_MESSAGE(file_mapper_is_address(addr), "a reserved region was refused");
    file_mapper_unmap(m, addr, 0, GROW_REGION);
    atomic_store(&mmap_errno, ENOMEM);                   /* its first map, for the preparation, fails */
    addr = file_mapper_map(m, 5 * GROW_REGION, GROW_REGION);
    TEST_ASSERT_TRUE_MESSAGE(file_mapper_is_address(addr), "a reserved region was refused");
    file_mapper_unmap(m, addr, 5 * GROW_REGION, GROW_REGION);

    mmapq_test_hook_set_no_fallocate(1);
    for (size_t i = 0; i < sizeof unchecked / sizeof unchecked[0]; i++) {
        int64_t at = (int64_t)(i + 1) * GROW_REGION;
        mmapq_test_hook_set_populate_write_errno(unchecked[i].err);
        uintptr_t first = file_mapper_map(m, at, GROW_REGION);
        uintptr_t retry = file_mapper_map(m, at, GROW_REGION);   /* the file is long enough now */
        mmapq_test_hook_set_populate_write_errno(0);
        addr = file_mapper_map(m, at, GROW_REGION);
        if (first != unchecked[i].want || retry != unchecked[i].want || !file_mapper_is_address(addr))
            mmapq_test_hook_set_no_fallocate(0);
        TEST_ASSERT_TRUE_MESSAGE(first == unchecked[i].want, unchecked[i].what);
        TEST_ASSERT_TRUE_MESSAGE(retry == unchecked[i].want, unchecked[i].what);
        TEST_ASSERT_TRUE_MESSAGE(file_mapper_is_address(addr), "the map did not recover");
        file_mapper_unmap(m, addr, at, GROW_REGION);
    }

    /* The same when the region could not even be mapped for the preparation: the
     * map after it must not hand the region out. Reserved, it may. */
    atomic_store(&mmap_errno, ENOMEM);
    addr = file_mapper_map(m, 3 * GROW_REGION, GROW_REGION);
    TEST_ASSERT_EQUAL_INT_MESSAGE(0, atomic_exchange(&mmap_errno, 0), "the library's mmap does not come through here");
    if (addr != FILE_MAPPER_IO_ERROR) mmapq_test_hook_set_no_fallocate(0);
    TEST_ASSERT_TRUE_MESSAGE(addr == FILE_MAPPER_IO_ERROR, "a region that could not be mapped for its check was handed out");

    /* A kernel without the call: nothing can be checked there, and queues work as before. */
    mmapq_test_hook_set_populate_write_errno(EINVAL);
    addr = file_mapper_map(m, 4 * GROW_REGION, GROW_REGION);
    mmapq_test_hook_set_populate_write_errno(0);
    mmapq_test_hook_set_no_fallocate(0);
    TEST_ASSERT_TRUE_MESSAGE(file_mapper_is_address(addr), "an old kernel can no longer write");
    file_mapper_unmap(m, addr, 4 * GROW_REGION, GROW_REGION);
    file_mapper_close(m); mmapqi_file_mapper_destroy(m);
    unlink(GROW_FILE);
}
#endif

/* ── main ────────────────────────────────────────────────────────────────── */

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_rw_map_creates_file);
    RUN_TEST(test_rw_map_returns_valid_address);
    RUN_TEST(test_rw_map_write_persists);
    RUN_TEST(test_rw_map_extends_file_on_demand);
    RUN_TEST(test_rw_map_sequential_regions);
    RUN_TEST(test_rw_close_is_idempotent);
#ifdef MMAPQ_TEST_HOOKS
    RUN_TEST(test_rw_concurrent_growth_never_shrinks);
    RUN_TEST(test_rw_map_falls_back_without_populate_write);
    RUN_TEST(test_rw_map_reports_unwritable_region);
    RUN_TEST(test_rw_map_refuses_a_region_it_could_not_check);
#endif
    return UNITY_END();
}
