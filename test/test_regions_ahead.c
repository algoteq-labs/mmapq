/*
 * test_regions_ahead.c — regions_to_map_ahead reaches every participant.
 *
 * Up to 0.2.2 a queue stored the value and never read it: writers, pollers
 * and readers mapped one region ahead whatever it said. These tests watch what
 * the runtime thread is asked to map (the map-process hook) and check the
 * accepted range, the distance for each participant of both queue kinds, the
 * default of the factories that take no such parameter, and that the region
 * the caller needs next is prepared first.
 */
#include "unity.h"
#include "indexed_queue.h"
#include "indexed_batch_queue.h"
#include "indexed_appender.h"
#include "indexed_poller.h"
#include "indexed_reader.h"
#include "indexed_batch_appender.h"
#include "indexed_batch_poller.h"
#include "indexed_batch_reader.h"
#include "runtime.h"
#include "runtime_rounds.h"
#include "mmap_platform.h"
#include "internal/region_ring_accessor.h"
#include "internal/test_hooks.h"
#include <pthread.h>
#include <stdatomic.h>
#include <time.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define DIR       "/tmp/mmap_test_regions_ahead"
#define REGION_SZ 65536
#define MAX_FILE  ((int64_t)REGION_SZ * 64)
#define SMALL_FILE ((int64_t)REGION_SZ * 4)   /* a new file every 4 regions */
#define ENTRIES   (REGION_SZ / 8)             /* header entries in a region */
#define TIMEOUT   UINT64_C(5000000000)

static MmapqRuntime *rt = NULL;

static void cleanup(void)
{
    int rc = system("rm -rf " DIR);
    (void)rc;
}

void setUp(void)
{
    cleanup();
    TEST_ASSERT_EQUAL_INT(0, mkdir(DIR, 0775));
    TEST_ASSERT_EQUAL_INT(0, mmapq_runtime_region_mapper(&rt));
    count_rounds(rt);
}

void tearDown(void)
{
#ifdef MMAPQ_TEST_HOOKS
    mmapq_test_hook_set_async_map_process_pre(NULL);
#endif
    if (rt) { stop_counting(rt); mmapq_runtime_destroy(rt); rt = NULL; }
    cleanup();
}

static int make_queue(int ring, int ahead, MmapqIndexedQueue **q)
{
    return mmapq_indexed_queue_create(DIR, "q", REGION_SZ, ring, ahead, MAX_FILE, 0, TIMEOUT, 0, rt, rt, q);
}

static int make_batch_queue(int ring, int ahead, MmapqIndexedBatchQueue **q)
{
    return mmapq_indexed_batch_queue_create(DIR, "q", REGION_SZ, ring, ahead, MAX_FILE, 0, TIMEOUT, 0, rt, rt, q);
}

/* ── The accepted range ──────────────────────────────────────────────────── */

static void test_range_leaves_room_for_the_region_just_left(void)
{
    struct { int ring, ahead, rc; } cases[] = {
        { 2, -1, MMAPQ_EINVAL }, { 2, 0, 0 }, { 2, 1, 0 }, { 2, 2, MMAPQ_EINVAL },
        { 4, -1, MMAPQ_EINVAL }, { 4, 0, 0 }, { 4, 2, 0 }, { 4, 3, MMAPQ_EINVAL }, { 4, 4, MMAPQ_EINVAL }, { 4, 99, MMAPQ_EINVAL },
        { 8, 6, 0 }, { 8, 7, MMAPQ_EINVAL }, { 16, 14, 0 }, { 16, 15, MMAPQ_EINVAL },
    };
    for (size_t i = 0; i < sizeof cases / sizeof cases[0]; i++) {
        MmapqIndexedQueue *q = NULL;
        MmapqIndexedBatchQueue *b = NULL;
        TEST_ASSERT_EQUAL_INT(cases[i].rc, make_queue(cases[i].ring, cases[i].ahead, &q));
        TEST_ASSERT_EQUAL_INT(cases[i].rc, make_batch_queue(cases[i].ring, cases[i].ahead, &b));
        TEST_ASSERT_EQUAL_INT(cases[i].rc == 0, q != NULL);
        TEST_ASSERT_EQUAL_INT(cases[i].rc == 0, b != NULL);
        mmapq_indexed_queue_close(q);
        mmapq_indexed_batch_queue_close(b);
    }
}

static void test_default_fits_every_ring(void)
{
    TEST_ASSERT_EQUAL_INT(2, MMAPQ_INDEXED_QUEUE_DEFAULT_REGIONS_TO_MAP_AHEAD);
    TEST_ASSERT_EQUAL_INT(1, mmapqi_default_regions_ahead(2));
    for (int ring = 4; ring <= 64; ring *= 2) TEST_ASSERT_EQUAL_INT(2, mmapqi_default_regions_ahead(ring));
}

/* A batch over several regions writes its count at its first byte: with the
 * largest distance the region just left is still mapped, and one further back
 * is mapped again in the slot of one mapped ahead. */
static void test_batch_over_five_regions_with_the_largest_distance(void)
{
    MmapqIndexedBatchQueue *q = NULL;
    MmapqIndexedBatchAppender *a = NULL;
    MmapqIndexedBatchReader *r = NULL;
    TEST_ASSERT_EQUAL_INT(0, make_batch_queue(4, 2, &q));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_appender(q, &a));
    static char msg[1000];
    const int count = 5 * REGION_SZ / 1000;
    for (int64_t batch = 0; batch < 3; batch++) {
        MmapqMutableBatch *m = NULL;
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_appender_start_batch_checked(a, &m));
        for (int i = 0; i < count; i++) {
            memset(msg, 'a' + i % 26, sizeof msg);
            TEST_ASSERT_GREATER_OR_EQUAL_INT32(0, mmapq_mutable_batch_append(m, msg, sizeof msg));
        }
        TEST_ASSERT_EQUAL_INT64(batch, mmapq_mutable_batch_complete(m));
    }
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_reader(q, &r));
    TEST_ASSERT_EQUAL_INT64(2, mmapq_indexed_batch_reader_last_index(r));
    for (int64_t batch = 0; batch < 3; batch++) {
        MmapqBatchReadingContext ctx;
        mmapq_indexed_batch_reader_read(r, batch, &ctx);
        TEST_ASSERT_EQUAL_INT(MMAPQ_BATCH_ENTRY_AVAILABLE, ctx.status);
        int n = 0;
        while (mmapq_batch_iterator_advance(ctx.iterator)) {
            const uint8_t *data = mmapq_batch_iterator_current_data_ffi(ctx.iterator);
            TEST_ASSERT_EQUAL_INT32(1000, mmapq_batch_iterator_current_length_ffi(ctx.iterator));
            TEST_ASSERT_EQUAL_UINT8('a' + n % 26, data[0]);
            TEST_ASSERT_EQUAL_UINT8('a' + n % 26, data[999]);
            n++;
        }
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_reader_last_error(r));
        TEST_ASSERT_EQUAL_INT(count, n);
    }
    mmapq_indexed_batch_reader_close(r);
    mmapq_indexed_batch_appender_close(a);
    mmapq_indexed_batch_queue_close(q);
}

/* ── What the runtime thread is asked for ────────────────────────────────── */
#ifdef MMAPQ_TEST_HOOKS

#define LOG_MAX 4096
static struct { int rw, payload; int64_t region; } maps[LOG_MAX];
static atomic_int map_count;
static atomic_int map_delay_us;   /* makes one mapping slow, as on a busy disk */
static _Atomic int64_t hold_region = -1;   /* the runtime thread waits while it maps this payload region for reading */

static void log_map(const char *prefix, int is_rw, int64_t position)
{
    int i = atomic_load(&map_count);   /* one runtime thread writes */
    if (i < LOG_MAX) {
        maps[i].rw      = is_rw;
        maps[i].payload = prefix != NULL && strstr(prefix, "payload_") != NULL;
        maps[i].region  = position / REGION_SZ;
        atomic_store(&map_count, i + 1);
    }
    int us = atomic_load(&map_delay_us);
    if (us > 0) usleep((useconds_t)us);
    if (!is_rw && i < LOG_MAX && maps[i].payload && maps[i].region == atomic_load(&hold_region)) {
        atomic_store(&hold_region, -2);            /* held; -1 releases it */
        while (atomic_load(&hold_region) == -2) usleep(100);
    }
}

static void start_log(int delay_us)
{
    atomic_store(&map_count, 0);
    atomic_store(&map_delay_us, delay_us);
    mmapq_test_hook_set_async_map_process_pre(log_map);
}

static int64_t furthest(int rw, int payload)
{
    int64_t most = -1;
    for (int i = 0, n = atomic_load(&map_count); i < n; i++)
        if (maps[i].rw == rw && maps[i].payload == payload && maps[i].region > most) most = maps[i].region;
    return most;
}

/* Waits until region is asked for, then until one more would show. */
static int64_t settled(int rw, int payload, int64_t region)
{
    for (int i = 0; i < 5000 && furthest(rw, payload) < region; i++) usleep(1000);
    served();
    return furthest(rw, payload);
}

static const struct { int ring, ahead; } distances[] = { { 4, 0 }, { 4, 1 }, { 4, 2 }, { 2, 1 }, { 8, 6 } };
#define DISTANCES ((int)(sizeof distances / sizeof distances[0]))
static char kilobyte[1000];

static void test_writers_map_as_far_ahead_as_the_queue_says(void)
{
    for (int i = 0; i < DISTANCES; i++) {
        MmapqIndexedQueue *q = NULL; MmapqIndexedAppender *a = NULL, *b = NULL;
        cleanup(); mkdir(DIR, 0775);
        TEST_ASSERT_EQUAL_INT(0, make_queue(distances[i].ring, distances[i].ahead, &q));
        for (int with_id = 0; with_id < 2; with_id++) {
            start_log(0);
            TEST_ASSERT_EQUAL_INT(0, with_id ? mmapq_indexed_queue_create_appender_with_id(q, 7, &b)
                                             : mmapq_indexed_queue_create_appender(q, &a));
            TEST_ASSERT_EQUAL_INT64(with_id, mmapq_indexed_appender_append(with_id ? b : a, "x", 1));
            TEST_ASSERT_EQUAL_INT64(distances[i].ahead, settled(1, 1, distances[i].ahead));
            TEST_ASSERT_EQUAL_INT64(distances[i].ahead, settled(1, 0, distances[i].ahead));
        }
        mmapq_indexed_appender_close(a); mmapq_indexed_appender_close(b);
        mmapq_indexed_queue_close(q);
    }
}

static void test_batch_writers_map_as_far_ahead_as_the_queue_says(void)
{
    for (int i = 0; i < DISTANCES; i++) {
        MmapqIndexedBatchQueue *q = NULL; MmapqIndexedBatchAppender *a = NULL, *b = NULL;
        cleanup(); mkdir(DIR, 0775);
        TEST_ASSERT_EQUAL_INT(0, make_batch_queue(distances[i].ring, distances[i].ahead, &q));
        for (int with_id = 0; with_id < 2; with_id++) {
            start_log(0);
            TEST_ASSERT_EQUAL_INT(0, with_id ? mmapq_indexed_batch_queue_create_appender_with_id(q, 7, &b)
                                             : mmapq_indexed_batch_queue_create_appender(q, &a));
            TEST_ASSERT_EQUAL_INT64(with_id, mmapq_indexed_batch_appender_append_and_commit(with_id ? b : a, "x", 1));
            TEST_ASSERT_EQUAL_INT64(distances[i].ahead, settled(1, 1, distances[i].ahead));
            TEST_ASSERT_EQUAL_INT64(distances[i].ahead, settled(1, 0, distances[i].ahead));
        }
        mmapq_indexed_batch_appender_close(a); mmapq_indexed_batch_appender_close(b);
        mmapq_indexed_batch_queue_close(q);
    }
}

/* 45 regions of payload, 65 messages of 1,000 bytes in each. */
#define PER_REGION 65
#define REGIONS    45

static void fill(void)
{
    MmapqIndexedQueue *q = NULL; MmapqIndexedAppender *a = NULL;
    TEST_ASSERT_EQUAL_INT(0, make_queue(4, 2, &q));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_appender(q, &a));
    for (int i = 0; i < PER_REGION * REGIONS; i++) TEST_ASSERT_EQUAL_INT64(i, mmapq_indexed_appender_append(a, kilobyte, sizeof kilobyte));
    mmapq_indexed_appender_close(a);
    mmapq_indexed_queue_close(q);
}

static void fill_batches(void)
{
    MmapqIndexedBatchQueue *q = NULL; MmapqIndexedBatchAppender *a = NULL;
    TEST_ASSERT_EQUAL_INT(0, make_batch_queue(4, 2, &q));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_appender(q, &a));
    for (int i = 0; i < PER_REGION * REGIONS; i++) TEST_ASSERT_EQUAL_INT64(i, mmapq_indexed_batch_appender_append_and_commit(a, kilobyte, sizeof kilobyte));
    mmapq_indexed_batch_appender_close(a);
    mmapq_indexed_batch_queue_close(q);
}

/* A batch that begins in one region and has its message in the next sends the
 * writer back to store the count. Up to 0.2.2 that step asked for regions
 * further back, in the slots of the ones mapped ahead, and those had to be
 * mapped again. The runtime thread gets to see what the step asked for:
 * the writer's next append asks for something else. */
static void test_a_batch_writer_maps_every_region_once(void)
{
    static const struct { int ring, ahead; } rings[] = { { 4, 1 }, { 4, 2 }, { 8, 2 }, { 8, 6 } };
    static char big[16000];   /* four in a region; the fifth batch crosses */
    for (size_t k = 0; k < sizeof rings / sizeof rings[0]; k++) {
        MmapqIndexedBatchQueue *q = NULL; MmapqIndexedBatchAppender *a = NULL;
        cleanup(); mkdir(DIR, 0775);
        TEST_ASSERT_EQUAL_INT(0, make_batch_queue(rings[k].ring, rings[k].ahead, &q));
        start_log(0);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_appender(q, &a));
        for (int i = 0; i < 80; i++) {
            TEST_ASSERT_EQUAL_INT64(i, mmapq_indexed_batch_appender_append_and_commit(a, big, sizeof big));
            served();
        }
        int64_t last = settled(1, 1, 19 + rings[k].ahead);
        int times[64] = { 0 };
        TEST_ASSERT_LESS_THAN_INT64(64, last);
        for (int i = 0, n = atomic_load(&map_count); i < n; i++)
            if (maps[i].rw && maps[i].payload) times[maps[i].region]++;
        for (int64_t r = 0; r <= last; r++) TEST_ASSERT_EQUAL_INT(1, times[r]);
        mmapq_test_hook_set_async_map_process_pre(NULL);
        mmapq_indexed_batch_appender_close(a);
        mmapq_indexed_batch_queue_close(q);
    }
}

/* A batch that began three regions back takes the slot of the next region
 * (ring of 4) to store its count. The next append, still in the same region,
 * asks for the next one again, before the writer needs it. */
static void test_a_long_step_back_gets_the_next_region_back(void)
{
    MmapqIndexedBatchQueue *q = NULL; MmapqIndexedBatchAppender *a = NULL; MmapqMutableBatch *m = NULL;
    TEST_ASSERT_EQUAL_INT(0, make_batch_queue(4, 2, &q));
    start_log(0);
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_appender(q, &a));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_appender_start_batch_checked(a, &m));
    for (int i = 0; i < 3 * PER_REGION + 10; i++) TEST_ASSERT_GREATER_OR_EQUAL_INT32(0, mmapq_mutable_batch_append(m, kilobyte, sizeof kilobyte));
    TEST_ASSERT_EQUAL_INT64(5, settled(1, 1, 5));       /* the writer is in region 3 */
    TEST_ASSERT_EQUAL_INT64(0, mmapq_mutable_batch_complete(m));
    served();
    int before = atomic_load(&map_count), again = 0;
    TEST_ASSERT_EQUAL_INT64(1, mmapq_indexed_batch_appender_append_and_commit(a, "x", 1));
    served();
    for (int i = before, n = atomic_load(&map_count); i < n; i++) again += maps[i].rw && maps[i].payload && maps[i].region == 4;
    TEST_ASSERT_EQUAL_INT(1, again);
    mmapq_test_hook_set_async_map_process_pre(NULL);
    mmapq_indexed_batch_appender_close(a);
    mmapq_indexed_batch_queue_close(q);
}

/* The step back is not a change of direction: the regions ahead are still
 * prepared nearest first. The runtime thread is held at region 5 while the
 * writer, in region 3, completes a batch that began in region 0. */
static _Atomic int64_t hold_writer_region = -1;   /* as hold_region, for writing */
static void hold_and_log(const char *prefix, int is_rw, int64_t position)
{
    log_map(prefix, is_rw, position);
    if (is_rw && prefix != NULL && strstr(prefix, "payload_") != NULL && position / REGION_SZ == atomic_load(&hold_writer_region)) {
        atomic_store(&hold_writer_region, -2);
        while (atomic_load(&hold_writer_region) == -2) usleep(100);
    }
}
static void test_a_step_back_keeps_the_order_of_the_regions_ahead(void)
{
    MmapqIndexedBatchQueue *q = NULL; MmapqIndexedBatchAppender *a = NULL; MmapqMutableBatch *m = NULL;
    TEST_ASSERT_EQUAL_INT(0, make_batch_queue(8, 4, &q));
    start_log(0);
    mmapq_test_hook_set_async_map_process_pre(hold_and_log);
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_appender(q, &a));
    TEST_ASSERT_EQUAL_INT64(4, settled(1, 1, 4));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_appender_start_batch_checked(a, &m));
    /* Region 5 is asked for from region 1. Wait there until the thread is held:
     * a scan that the writer overtakes looks further ahead at each step and can
     * serve region 6 before 5. The order is a hint, so that is allowed. */
    atomic_store(&hold_writer_region, 5);
    int i = 0;
    for (; i < PER_REGION + 10; i++) TEST_ASSERT_GREATER_OR_EQUAL_INT32(0, mmapq_mutable_batch_append(m, kilobyte, sizeof kilobyte));
    for (int ms = 0; ms < 5000 && atomic_load(&hold_writer_region) != -2; ms++) usleep(1000);
    TEST_ASSERT_EQUAL_INT64(-2, atomic_load(&hold_writer_region));
    for (; i < 3 * PER_REGION + 10; i++) TEST_ASSERT_GREATER_OR_EQUAL_INT32(0, mmapq_mutable_batch_append(m, kilobyte, sizeof kilobyte));
    TEST_ASSERT_EQUAL_INT64(0, mmapq_mutable_batch_complete(m));
    int from = atomic_load(&map_count);                  /* regions 6 and 7 wait */
    atomic_store(&hold_writer_region, -1);
    TEST_ASSERT_EQUAL_INT64(7, settled(1, 1, 7));
    int64_t order[2] = { -1, -1 }; int n = 0;
    for (int k = from, end = atomic_load(&map_count); k < end && n < 2; k++)
        if (maps[k].rw && maps[k].payload) order[n++] = maps[k].region;
    TEST_ASSERT_EQUAL_INT64(6, order[0]);
    TEST_ASSERT_EQUAL_INT64(7, order[1]);
    mmapq_test_hook_set_async_map_process_pre(NULL);
    mmapq_indexed_batch_appender_close(a);
    mmapq_indexed_batch_queue_close(q);
}

static MmapqNextMove go_on(int64_t index, uint8_t appender, const void *data, int32_t length, void *ctx)
{
    (void)index; (void)appender; (void)data; (void)length; (void)ctx;
    return MMAPQ_NEXT_ADVANCE;
}
static MmapqNextMove go_on_batch(int64_t index, MmapqBatchReadingContext *batch, void *ctx)
{
    (void)index; (void)ctx;
    TEST_ASSERT_EQUAL_INT(1, mmapq_batch_iterator_advance(batch->iterator));
    return MMAPQ_NEXT_ADVANCE;
}

/* Pollers and readers ask at half of a region. */
static void test_pollers_and_readers_map_as_far_ahead_as_the_queue_says(void)
{
    fill();
    for (int i = 0; i < DISTANCES; i++) {
        MmapqIndexedQueue *q = NULL; MmapqIndexedPoller *p = NULL; MmapqIndexedReader *r = NULL;
        TEST_ASSERT_EQUAL_INT(0, make_queue(distances[i].ring, distances[i].ahead, &q));
        start_log(0);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_poller(q, &p));
        for (int m = 0; m < PER_REGION / 2 + 5; m++) TEST_ASSERT_EQUAL_INT(MMAPQ_POLL_ADVANCED, mmapq_indexed_poller_poll(p, go_on, NULL));
        TEST_ASSERT_EQUAL_INT64(distances[i].ahead, settled(0, 1, distances[i].ahead));
        start_log(0);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_reader(q, &r));
        MmapqReadingContext ctx;
        TEST_ASSERT_EQUAL_INT32(1000, mmapq_indexed_reader_read(r, PER_REGION / 2 + 5, &ctx)->length);
        TEST_ASSERT_EQUAL_INT64(distances[i].ahead, settled(0, 1, distances[i].ahead));
        mmapq_indexed_poller_close(p); mmapq_indexed_reader_close(r);
        mmapq_indexed_queue_close(q);
    }
}

static void test_batch_pollers_and_readers_map_as_far_ahead_as_the_queue_says(void)
{
    fill_batches();
    for (int i = 0; i < DISTANCES; i++) {
        MmapqIndexedBatchQueue *q = NULL; MmapqIndexedBatchPoller *p = NULL; MmapqIndexedBatchReader *r = NULL;
        TEST_ASSERT_EQUAL_INT(0, make_batch_queue(distances[i].ring, distances[i].ahead, &q));
        start_log(0);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_poller(q, &p));
        for (int m = 0; m < PER_REGION / 2 + 5; m++) mmapq_indexed_batch_poller_poll(p, go_on_batch, NULL);
        TEST_ASSERT_EQUAL_INT64(PER_REGION / 2 + 5, mmapq_indexed_batch_poller_current_batch_index(p));
        TEST_ASSERT_EQUAL_INT64(distances[i].ahead, settled(0, 1, distances[i].ahead));
        start_log(0);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_reader(q, &r));
        MmapqBatchReadingContext ctx;
        TEST_ASSERT_EQUAL_INT(MMAPQ_BATCH_ENTRY_AVAILABLE, mmapq_indexed_batch_reader_read(r, PER_REGION / 2 + 5, &ctx)->status);
        TEST_ASSERT_EQUAL_INT(1, mmapq_batch_iterator_advance(ctx.iterator));
        TEST_ASSERT_EQUAL_INT64(distances[i].ahead, settled(0, 1, distances[i].ahead));
        mmapq_indexed_batch_poller_close(p); mmapq_indexed_batch_reader_close(r);
        mmapq_indexed_batch_queue_close(q);
    }
}

/* Requests for this region since the log had `from` lines. */
static int asked_since(int from, int rw, int payload, int64_t region)
{
    int times = 0;
    for (int i = from, n = atomic_load(&map_count); i < n; i++)
        times += maps[i].rw == rw && maps[i].payload == payload && maps[i].region == region;
    return times;
}

/* The runtime thread creates the next header file when it prepares a region of
 * it, so the writer waits for none: not for the first region of a file, and not
 * for the next, which up to 0.2.2 was asked for before the file existed. */
static void test_a_writer_finds_every_region_ready_across_header_files(void)
{
    static const struct { int ring, ahead; } rings[] = { { 4, 1 }, { 4, 2 }, { 8, 6 } };
    for (size_t k = 0; k < sizeof rings / sizeof rings[0]; k++)
        for (int batch = 0; batch < 2; batch++) {
            MmapqIndexedQueue *q = NULL; MmapqIndexedAppender *a = NULL;
            MmapqIndexedBatchQueue *bq = NULL; MmapqIndexedBatchAppender *ba = NULL;
            cleanup(); mkdir(DIR, 0775);
            if (batch) {
                TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create(DIR, "q", REGION_SZ, rings[k].ring, rings[k].ahead, SMALL_FILE, 0, TIMEOUT, 0, rt, rt, &bq));
                TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_queue_create_appender(bq, &ba));
            } else {
                TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create(DIR, "q", REGION_SZ, rings[k].ring, rings[k].ahead, SMALL_FILE, 0, TIMEOUT, 0, rt, rt, &q));
                TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_appender(q, &a));
            }
            for (int64_t region = 0, index = 0; region < 13; region++) {
                served();
                start_log(0);
                for (; index < (region + 1) * ENTRIES; index++)
                    TEST_ASSERT_EQUAL_INT64(index, batch ? mmapq_indexed_batch_appender_append_and_commit(ba, "x", 1) : mmapq_indexed_appender_append(a, "x", 1));
                if (region > 0) TEST_ASSERT_EQUAL_INT(0, asked_since(0, 1, 0, region));
            }
            mmapq_test_hook_set_async_map_process_pre(NULL);
            mmapq_indexed_appender_close(a); mmapq_indexed_queue_close(q);
            mmapq_indexed_batch_appender_close(ba); mmapq_indexed_batch_queue_close(bq);
        }
}

/* A poller 1.2 regions behind a writer asks for the second region ahead before
 * the writer has made it. It must ask again from the next region. */
static void test_a_poller_close_behind_finds_every_region_ready(void)
{
    static const struct { int ring, ahead; } rings[] = { { 4, 1 }, { 4, 2 }, { 8, 6 } };
    for (size_t k = 0; k < sizeof rings / sizeof rings[0]; k++) {
        MmapqIndexedQueue *w = NULL, *q = NULL; MmapqIndexedAppender *a = NULL; MmapqIndexedPoller *p = NULL;
        cleanup(); mkdir(DIR, 0775);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create(DIR, "q", REGION_SZ, 4, 1, SMALL_FILE, 0, TIMEOUT, 0, NULL, NULL, &w));
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_appender(w, &a));
        int64_t written = 0;
        for (; written < ENTRIES + ENTRIES / 5; written++) TEST_ASSERT_EQUAL_INT64(written, mmapq_indexed_appender_append(a, "x", 1));
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create(DIR, "q", REGION_SZ, rings[k].ring, rings[k].ahead, SMALL_FILE, 0, TIMEOUT, 0, rt, rt, &q));
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_poller(q, &p));
        for (int64_t region = 0; region < 13; region++) {
            served();
            start_log(0);
            for (int i = 0; i < ENTRIES; i++) {
                TEST_ASSERT_EQUAL_INT(MMAPQ_POLL_ADVANCED, mmapq_indexed_poller_poll(p, go_on, NULL));
                TEST_ASSERT_EQUAL_INT64(written, mmapq_indexed_appender_append(a, "x", 1)); written++;
            }
            if (region > 0) TEST_ASSERT_EQUAL_INT(0, asked_since(0, 0, 0, region));
        }
        mmapq_test_hook_set_async_map_process_pre(NULL);
        mmapq_indexed_poller_close(p); mmapq_indexed_queue_close(q);
        mmapq_indexed_appender_close(a); mmapq_indexed_queue_close(w);
    }
}

/* The factories without the parameter use the default for their ring. */
static void test_direct_factories_use_the_default(void)
{
    fill();
    for (int ring = 2; ring <= 4; ring *= 2) {
        int64_t want = mmapqi_default_regions_ahead(ring), last = REGIONS - 1;
        MmapqIndexedAppender *a = NULL; MmapqIndexedPoller *p = NULL; MmapqIndexedReader *r = NULL;
        start_log(0);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_appender_create_with_id(DIR, "q", REGION_SZ, ring, MAX_FILE, TIMEOUT, 0, rt, (uint8_t)(20 + ring), 0, &a));
        TEST_ASSERT_GREATER_THAN_INT64(last, mmapq_indexed_appender_append(a, "x", 1));
        TEST_ASSERT_EQUAL_INT64(want, settled(1, 1, want));
        start_log(0);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_poller_create(DIR, "q", ring, TIMEOUT, rt, &p));
        for (int m = 0; m < PER_REGION / 2 + 5; m++) TEST_ASSERT_EQUAL_INT(MMAPQ_POLL_ADVANCED, mmapq_indexed_poller_poll(p, go_on, NULL));
        TEST_ASSERT_EQUAL_INT64(want, settled(0, 1, want));
        start_log(0);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_reader_create(DIR, "q", ring, TIMEOUT, rt, &r));
        MmapqReadingContext ctx;
        TEST_ASSERT_EQUAL_INT32(1000, mmapq_indexed_reader_read(r, PER_REGION / 2 + 5, &ctx)->length);
        TEST_ASSERT_EQUAL_INT64(want, settled(0, 1, want));
        mmapq_indexed_appender_close(a); mmapq_indexed_poller_close(p); mmapq_indexed_reader_close(r);
    }
}

/* ── The order ───────────────────────────────────────────────────────────── */

/* How many other payload regions were prepared after region `from` and before
 * region `want`. */
static int in_front(int rw, int64_t from, int64_t want)
{
    int n = -1;
    for (int i = 0, c = atomic_load(&map_count); i < c; i++) {
        if (maps[i].rw != rw || !maps[i].payload) continue;
        if (maps[i].region == want) return n;
        if (maps[i].region == from) n = 0; else if (n >= 0) n++;
    }
    return 1000;
}

/* The writer asks for region 1 as soon as region 0 is mapped, when the runtime
 * thread may just have looked at region 1 and found nothing. It can be busy
 * with one other region then, not with all thirteen: in slot order region 1
 * came last, 39 ms late with 14 ahead (XPS, 2026-12-25). */
static void test_the_next_region_is_prepared_first(void)
{
    for (int round = 0; round < 10; round++) {
        MmapqIndexedQueue *q = NULL; MmapqIndexedAppender *a = NULL;
        cleanup(); mkdir(DIR, 0775);
        TEST_ASSERT_EQUAL_INT(0, make_queue(16, 14, &q));
        start_log(1000);
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_appender(q, &a));
        TEST_ASSERT_EQUAL_INT64(0, mmapq_indexed_appender_append(a, "x", 1));
        TEST_ASSERT_EQUAL_INT64(14, settled(1, 1, 14));
        TEST_ASSERT_LESS_OR_EQUAL_INT(1, in_front(1, 0, 1));
        atomic_store(&map_delay_us, 0);
        mmapq_indexed_appender_close(a);
        mmapq_indexed_queue_close(q);
    }
}

static void *read_region_40(void *reader)
{
    MmapqReadingContext ctx;
    mmapq_indexed_reader_read(reader, 40 * PER_REGION + 5, &ctx);
    return NULL;
}

/* While the runtime thread maps region 26, the reader goes on to region 40.
 * Region 40 must be next, before 27 to 31, which were asked for earlier. */
static void test_a_region_asked_for_meanwhile_is_next(void)
{
    fill();
    MmapqIndexedQueue *q = NULL; MmapqIndexedReader *r = NULL;
    MmapqReadingContext ctx;
    pthread_t t;
    TEST_ASSERT_EQUAL_INT(0, make_queue(8, 6, &q));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_reader(q, &r));
    start_log(0);
    atomic_store(&hold_region, 26);
    TEST_ASSERT_EQUAL_INT32(1000, mmapq_indexed_reader_read(r, 25 * PER_REGION + 60, &ctx)->length);
    for (int i = 0; i < 5000 && atomic_load(&hold_region) != -2; i++) usleep(1000);
    TEST_ASSERT_EQUAL_INT64(-2, atomic_load(&hold_region));
    TEST_ASSERT_EQUAL_INT(0, pthread_create(&t, NULL, read_region_40, r));
    /* Its request is in when it has run for a while: it spins until the region
     * is mapped. Its own processor time, since it can start late. */
    clockid_t ran; struct timespec cpu = { 0, 0 };
    TEST_ASSERT_EQUAL_INT(0, pthread_getcpuclockid(t, &ran));
    for (int i = 0; i < 5000 && cpu.tv_sec == 0 && cpu.tv_nsec < 10000000; i++) { usleep(1000); clock_gettime(ran, &cpu); }
    atomic_store(&hold_region, -1);
    pthread_join(t, NULL);
    TEST_ASSERT_TRUE_MESSAGE(cpu.tv_sec > 0 || cpu.tv_nsec >= 10000000, "the reader did not get to run");
    TEST_ASSERT_EQUAL_INT(0, in_front(0, 26, 40));
    mmapq_indexed_reader_close(r);
    mmapq_indexed_queue_close(q);
}

/* The same for a reader that goes backwards: region 23 first, then 22 ... */
static void test_the_previous_region_is_prepared_first_going_backwards(void)
{
    fill();
    MmapqIndexedQueue *q = NULL; MmapqIndexedReader *r = NULL;
    MmapqReadingContext ctx;
    TEST_ASSERT_EQUAL_INT(0, make_queue(16, 14, &q));
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_queue_create_reader(q, &r));
    start_log(0);
    TEST_ASSERT_EQUAL_INT32(1000, mmapq_indexed_reader_read(r, 25 * PER_REGION + 60, &ctx)->length);
    TEST_ASSERT_EQUAL_INT64(39, settled(0, 1, 39));
    start_log(1000);
    TEST_ASSERT_EQUAL_INT32(1000, mmapq_indexed_reader_read(r, 24 * PER_REGION + 60, &ctx)->length);
    for (int i = 0; i < 5000 && in_front(0, 24, 10) == 1000; i++) usleep(1000);
    TEST_ASSERT_LESS_OR_EQUAL_INT(1, in_front(0, 24, 23));
    TEST_ASSERT_LESS_OR_EQUAL_INT(2, in_front(0, 24, 22));
    atomic_store(&map_delay_us, 0);
    mmapq_indexed_reader_close(r);
    mmapq_indexed_queue_close(q);
}
#endif

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_range_leaves_room_for_the_region_just_left);
    RUN_TEST(test_default_fits_every_ring);
    RUN_TEST(test_batch_over_five_regions_with_the_largest_distance);
#ifdef MMAPQ_TEST_HOOKS
    RUN_TEST(test_writers_map_as_far_ahead_as_the_queue_says);
    RUN_TEST(test_batch_writers_map_as_far_ahead_as_the_queue_says);
    RUN_TEST(test_a_batch_writer_maps_every_region_once);
    RUN_TEST(test_a_long_step_back_gets_the_next_region_back);
    RUN_TEST(test_a_step_back_keeps_the_order_of_the_regions_ahead);
    RUN_TEST(test_pollers_and_readers_map_as_far_ahead_as_the_queue_says);
    RUN_TEST(test_batch_pollers_and_readers_map_as_far_ahead_as_the_queue_says);
    RUN_TEST(test_a_writer_finds_every_region_ready_across_header_files);
    RUN_TEST(test_a_poller_close_behind_finds_every_region_ready);
    RUN_TEST(test_direct_factories_use_the_default);
    RUN_TEST(test_the_next_region_is_prepared_first);
    RUN_TEST(test_a_region_asked_for_meanwhile_is_next);
    RUN_TEST(test_the_previous_region_is_prepared_first_going_backwards);
#endif
    return UNITY_END();
}
