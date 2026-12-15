/* test_c40_boundary_rejoin.c — CAND-40 pins: rejoin after a stream whose last
 * entry ends at, or within 4 bytes of, a FILE boundary, with the next payload
 * file absent.
 *
 * The state arises in normal use:
 *   - sync mapping (no write runtime): the writer creates the next file only
 *     when an append needs it, so a clean close leaves it absent;
 *   - async mapping: the mapper creates the next file as the writer enters a
 *     file's last region; a crash before it does leaves it absent. Removing
 *     the file after a clean close reproduces that state exactly.
 * Before 196b7b9 the restart walk refused this state with MMAPQ_ECORRUPT
 * (async with the file removed, and every sync case). These pins hold the
 * corrected behaviour: the rejoin succeeds, the next entry lands at the start
 * of the next file with the next index, and every committed entry reads back
 * byte for byte. An uncommitted last entry stays where it is (the rejoin
 * never commits it, and the next append does not overwrite it).
 *
 * Matrix, per lane (single and batch): mapping {async, sync} x last entry
 * {committed, uncommitted} x next file {present after close, removed} x bytes
 * left before the file end {0, 4}. Public API only, so the suite also builds
 * against older trees (the fail-first check runs it on 196b7b9^). */
#include "unity.h"
#include "mmapq.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>

#define C40_DIR     "/tmp/mmapq_c40_boundary"
#define C40_RS      32768                      /* region size (header-block multiple) */
#define C40_FILE    ((int64_t)C40_RS * 2)      /* two regions per file */
#define C40_ID      7
#define C40_TIMEOUT 2000000000ULL

static MmapqRuntime *c40_rt;                    /* async runtime, shared by every case */
static char c40_buf[C40_RS];

void setUp(void) {}
void tearDown(void) {}

static void c40_fresh(const char *qn)
{
    char cmd[256];
    snprintf(cmd, sizeof cmd, "rm -rf " C40_DIR "/%s && mkdir -p " C40_DIR "/%s", qn, qn);
    TEST_ASSERT_EQUAL_INT(0, system(cmd));
}

/* 1 if the next payload file of the test appender exists */
static int c40_next_exists(const char *qn)
{
    char p[256];
    struct stat st;
    snprintf(p, sizeof p, C40_DIR "/%s/payload_%d_1", qn, C40_ID);
    return stat(p, &st) == 0;
}

static void c40_remove_next(const char *qn)
{
    char p[256];
    snprintf(p, sizeof p, C40_DIR "/%s/payload_%d_1", qn, C40_ID);
    (void)unlink(p);
}

static int c40_all(const void *data, int32_t len, char c)
{
    const char *d = data;
    for (int32_t i = 0; i < len; i++) if (d[i] != c) return 0;
    return 1;
}

/* ── single lane ─────────────────────────────────────────────────────────── */

static void c40_single_case(int async, int commit_last, int remove_next, int left)
{
    char qn[64];
    snprintf(qn, sizeof qn, "s_%d_%d_%d_%d", async, commit_last, remove_next, left);
    c40_fresh(qn);
    MmapqRuntime *rt = async ? c40_rt : NULL;
    const int32_t len0 = C40_RS - 64 - 4;          /* fills region 0 exactly   */
    const int32_t len1 = C40_RS - 4 - left;        /* ends `left` bytes short of the file end */

    MmapqIndexedQueue *q = NULL;
    MmapqIndexedAppender *a = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create(C40_DIR, qn, C40_RS, 4, 1, C40_FILE, 0,
                                                        C40_TIMEOUT, 0, rt, rt, &q));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_appender_with_id(q, C40_ID, &a));
    memset(c40_buf, 'a', (size_t)len0);
    TEST_ASSERT_EQUAL_INT64(0, mmapq_indexed_appender_append(a, c40_buf, len0));
    memset(c40_buf, 'b', (size_t)len1);
    if (commit_last)
        TEST_ASSERT_EQUAL_INT64(1, mmapq_indexed_appender_append(a, c40_buf, len1));
    else
        TEST_ASSERT_EQUAL_INT64(C40_RS, mmapq_indexed_appender_append_uncommitted(a, c40_buf, len1));
    mmapq_indexed_appender_close(a);
    mmapq_indexed_queue_close(q);

    /* the state the pin is about: sync never created the next file; async did */
    TEST_ASSERT_EQUAL_INT_MESSAGE(async, c40_next_exists(qn), qn);
    if (remove_next) c40_remove_next(qn);

    /* restart: reopen and rejoin with the same id */
    q = NULL; a = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create(C40_DIR, qn, C40_RS, 4, 1, C40_FILE, 0,
                                                        C40_TIMEOUT, 0, rt, rt, &q));
    TEST_ASSERT_EQUAL_INT_MESSAGE(0, mmapq_indexed_queue_create_appender_with_id(q, C40_ID, &a), qn);
    const int64_t next = commit_last ? 2 : 1;
    TEST_ASSERT_EQUAL_INT64_MESSAGE(next, mmapq_indexed_appender_append(a, "z", 1), qn);
    mmapq_indexed_appender_close(a);

    /* read everything back */
    MmapqIndexedReader *r = NULL;
    MmapqReadingContext ctx;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_reader(q, &r));
    mmapq_indexed_reader_read(r, 0, &ctx);
    TEST_ASSERT_EQUAL_INT(MMAPQ_ENTRY_AVAILABLE, ctx.status);
    TEST_ASSERT_EQUAL_INT32(len0, ctx.length);
    TEST_ASSERT_TRUE(c40_all(ctx.data, ctx.length, 'a'));
    if (commit_last) {
        mmapq_indexed_reader_read(r, 1, &ctx);
        TEST_ASSERT_EQUAL_INT(MMAPQ_ENTRY_AVAILABLE, ctx.status);
        TEST_ASSERT_EQUAL_INT32(len1, ctx.length);
        TEST_ASSERT_EQUAL_INT64(C40_RS, ctx.msg_offset);
        TEST_ASSERT_TRUE(c40_all(ctx.data, ctx.length, 'b'));
    }
    mmapq_indexed_reader_read(r, next, &ctx);
    TEST_ASSERT_EQUAL_INT(MMAPQ_ENTRY_AVAILABLE, ctx.status);
    TEST_ASSERT_EQUAL_INT32(1, ctx.length);
    TEST_ASSERT_EQUAL_INT64_MESSAGE(C40_FILE, ctx.msg_offset, qn);   /* start of the next file */
    TEST_ASSERT_EQUAL_MEMORY("z", ctx.data, 1);
    mmapq_indexed_reader_read(r, next + 1, &ctx);
    TEST_ASSERT_EQUAL_INT(MMAPQ_ENTRY_END_OF_STREAM, ctx.status);
    mmapq_indexed_reader_close(r);
    mmapq_indexed_queue_close(q);
}

/* ── batch lane ──────────────────────────────────────────────────────────── */

static void c40_batch_case(int async, int commit_last, int remove_next, int left)
{
    char qn[64];
    snprintf(qn, sizeof qn, "b_%d_%d_%d_%d", async, commit_last, remove_next, left);
    c40_fresh(qn);
    MmapqRuntime *rt = async ? c40_rt : NULL;
    /* one-message batches: [count 4][length 4][payload] */
    const int32_t len0 = C40_RS - 64 - 8;          /* fills region 0 exactly   */
    const int32_t len1 = C40_RS - 8 - left;        /* ends `left` bytes short of the file end */

    MmapqIndexedBatchQueue *q = NULL;
    MmapqIndexedBatchAppender *a = NULL;
    MmapqMutableBatch *b = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create(C40_DIR, qn, C40_RS, 4, 1, C40_FILE, 0,
                                                              C40_TIMEOUT, 0, rt, rt, &q));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_appender_with_id(q, C40_ID, &a));
    memset(c40_buf, 'a', (size_t)len0);
    TEST_ASSERT_EQUAL_INT64(0, mmapq_indexed_batch_appender_append_and_commit(a, c40_buf, len0));
    memset(c40_buf, 'b', (size_t)len1);
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_appender_start_batch_checked(a, &b));
    TEST_ASSERT_EQUAL_INT32(0, mmapq_mutable_batch_append(b, c40_buf, len1));
    if (commit_last)
        TEST_ASSERT_EQUAL_INT64(1, mmapq_mutable_batch_complete(b));
    else
        TEST_ASSERT_EQUAL_INT64(C40_RS, mmapq_mutable_batch_complete_uncommitted(b));
    mmapq_indexed_batch_appender_close(a);
    mmapq_indexed_batch_queue_close(q);

    TEST_ASSERT_EQUAL_INT_MESSAGE(async, c40_next_exists(qn), qn);
    if (remove_next) c40_remove_next(qn);

    q = NULL; a = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create(C40_DIR, qn, C40_RS, 4, 1, C40_FILE, 0,
                                                              C40_TIMEOUT, 0, rt, rt, &q));
    TEST_ASSERT_EQUAL_INT_MESSAGE(0, mmapq_indexed_batch_queue_create_appender_with_id(q, C40_ID, &a), qn);
    const int64_t next = commit_last ? 2 : 1;
    TEST_ASSERT_EQUAL_INT64_MESSAGE(next, mmapq_indexed_batch_appender_append_and_commit(a, "z", 1), qn);
    mmapq_indexed_batch_appender_close(a);

    MmapqIndexedBatchReader *r = NULL;
    MmapqBatchReadingContext ctx;
    const void *d = NULL;
    int32_t n = 0;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_reader(q, &r));

    mmapq_indexed_batch_reader_read(r, 0, &ctx);
    TEST_ASSERT_EQUAL_INT(MMAPQ_BATCH_ENTRY_AVAILABLE, ctx.status);
    TEST_ASSERT_EQUAL_INT32(1, ctx.message_count);
    TEST_ASSERT_EQUAL_INT(1, mmapq_batch_iterator_next(ctx.iterator, &d, &n));
    TEST_ASSERT_EQUAL_INT32(len0, n);
    TEST_ASSERT_TRUE(c40_all(d, n, 'a'));
    if (commit_last) {
        mmapq_indexed_batch_reader_read(r, 1, &ctx);
        TEST_ASSERT_EQUAL_INT(MMAPQ_BATCH_ENTRY_AVAILABLE, ctx.status);
        TEST_ASSERT_EQUAL_INT64(C40_RS, ctx.batch_offset);
        TEST_ASSERT_EQUAL_INT32(1, ctx.message_count);
        TEST_ASSERT_EQUAL_INT(1, mmapq_batch_iterator_next(ctx.iterator, &d, &n));
        TEST_ASSERT_EQUAL_INT32(len1, n);
        TEST_ASSERT_TRUE(c40_all(d, n, 'b'));
    }
    mmapq_indexed_batch_reader_read(r, next, &ctx);
    TEST_ASSERT_EQUAL_INT(MMAPQ_BATCH_ENTRY_AVAILABLE, ctx.status);
    TEST_ASSERT_EQUAL_INT64_MESSAGE(C40_FILE, ctx.batch_offset, qn);  /* start of the next file */
    TEST_ASSERT_EQUAL_INT32(1, ctx.message_count);
    TEST_ASSERT_EQUAL_INT(1, mmapq_batch_iterator_next(ctx.iterator, &d, &n));
    TEST_ASSERT_EQUAL_INT32(1, n);
    TEST_ASSERT_EQUAL_MEMORY("z", d, 1);
    mmapq_indexed_batch_reader_read(r, next + 1, &ctx);
    TEST_ASSERT_EQUAL_INT(MMAPQ_BATCH_ENTRY_END_OF_STREAM, ctx.status);
    mmapq_indexed_batch_reader_close(r);
    mmapq_indexed_batch_queue_close(q);
}

/* ── the matrix ──────────────────────────────────────────────────────────── */

static void c40_single_matrix(int async, int commit_last)
{
    for (int rm = 0; rm <= 1; rm++)
        for (int left = 0; left <= 4; left += 4)
            c40_single_case(async, commit_last, rm, left);
}

static void c40_batch_matrix(int async, int commit_last)
{
    for (int rm = 0; rm <= 1; rm++)
        for (int left = 0; left <= 4; left += 4)
            c40_batch_case(async, commit_last, rm, left);
}

void test_c40_single_async_committed(void)   { c40_single_matrix(1, 1); }
void test_c40_single_async_uncommitted(void) { c40_single_matrix(1, 0); }
void test_c40_single_sync_committed(void)    { c40_single_matrix(0, 1); }
void test_c40_single_sync_uncommitted(void)  { c40_single_matrix(0, 0); }
void test_c40_batch_async_committed(void)    { c40_batch_matrix(1, 1); }
void test_c40_batch_async_uncommitted(void)  { c40_batch_matrix(1, 0); }
void test_c40_batch_sync_committed(void)     { c40_batch_matrix(0, 1); }
void test_c40_batch_sync_uncommitted(void)   { c40_batch_matrix(0, 0); }

int main(void)
{
    if (mmapq_runtime_region_mapper(&c40_rt) != 0) return 1;
    UNITY_BEGIN();
    RUN_TEST(test_c40_single_async_committed);
    RUN_TEST(test_c40_single_async_uncommitted);
    RUN_TEST(test_c40_single_sync_committed);
    RUN_TEST(test_c40_single_sync_uncommitted);
    RUN_TEST(test_c40_batch_async_committed);
    RUN_TEST(test_c40_batch_async_uncommitted);
    RUN_TEST(test_c40_batch_sync_committed);
    RUN_TEST(test_c40_batch_sync_uncommitted);
    int rc = UNITY_END();
    mmapq_runtime_close(c40_rt);
    mmapq_runtime_destroy(c40_rt);
    if (system("rm -rf " C40_DIR) != 0) {}
    return rc;
}
