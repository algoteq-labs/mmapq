/*
 * What the moves and the index queries say when the queue cannot be read, and
 * what becomes of a position taken before the queue exists.
 *
 * A call that cannot read the queue must say so. Taking an unreadable part for
 * the end of the queue delivers old messages again, and taking an unreadable
 * queue for a new one (start index 0) skips everything that was archived.
 *
 * Every case runs on both queue types. A file is made unreadable by putting a
 * symlink that points to itself in its place: that fails for root too.
 */
#include "mmapq.h"
#include "internal/region_accessor.h"
#include "internal/test_hooks.h"
#include "unity.h"

#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define REGION   32768
#define PER_FILE (REGION / 8)        /* headers in one header file */
#define COUNT    10000               /* three header files */
#define TIMEOUT  ((uint64_t)2000000000)

static char dir[64];

/* ── Both queue types behind one set of calls ────────────────────────────── */

typedef struct {
    const char *name;
    void   *(*create)(int64_t start_index, int archivable);
    void    (*close)(void *q);
    void   *(*appender)(void *q);
    void    (*appender_close)(void *a);
    int64_t (*append)(void *a, const void *data, int32_t length);
    void   *(*poller)(void);
    void    (*poller_close)(void *p);
    int     (*poll)(void *p, int64_t *delivered);
    int     (*to_index)(void *p, int64_t index);
    int     (*to_end)(void *p);
    int     (*to_last)(void *p);
    int     (*to_start)(void *p);
    int64_t (*cursor)(const void *p);
    int64_t (*start_index)(void *p);
    int     (*exists)(void *p, int64_t index);
    int     (*error)(const void *p);
    void   *(*reader)(void);
    void    (*reader_close)(void *r);
    int64_t (*reader_start)(void *r);
    int64_t (*reader_last)(void *r);
    int     (*reader_status)(void *r, int64_t index);
    int     (*reader_error)(const void *r);
    void   *(*archiver)(void);
    void    (*archiver_close)(void *a);
    int     (*archive)(void *a, int64_t index);
    int64_t (*archiver_start)(void *a);
    int     (*archiver_checked)(void *a, int *archivable);
} Lane;

static MmapqNextMove on_message(int64_t i, uint8_t id, const void *d, int32_t n, void *ctx)
{
    (void)id; (void)d; (void)n;
    *(int64_t *)ctx = i;
    return MMAPQ_NEXT_ADVANCE;
}

static MmapqNextMove on_batch(int64_t i, MmapqBatchReadingContext *b, void *ctx)
{
    (void)b;
    *(int64_t *)ctx = i;
    return MMAPQ_NEXT_ADVANCE;
}

#define LANE(P, Q, A, O, R, V, PREFIX, HANDLER, APPEND, LAST, CURSOR)                              \
static void *P##_create(int64_t start, int archivable)                                              \
{                                                                                                   \
    Q *q = NULL;                                                                                    \
    TEST_ASSERT_EQUAL_INT(0, PREFIX##_queue_create(dir, "q", REGION, 4, 1, REGION, start, TIMEOUT,  \
                                                   archivable, NULL, NULL, &q));                    \
    return q;                                                                                       \
}                                                                                                   \
static void P##_close(void *q) { PREFIX##_queue_close(q); }                                         \
static void *P##_appender(void *q)                                                                  \
{                                                                                                   \
    A *a = NULL;                                                                                    \
    TEST_ASSERT_EQUAL_INT(0, PREFIX##_queue_create_appender(q, &a));                                \
    return a;                                                                                       \
}                                                                                                   \
static void P##_appender_close(void *a) { PREFIX##_appender_close(a); }                             \
static int64_t P##_append(void *a, const void *d, int32_t n) { return APPEND(a, d, n); }            \
static void *P##_poller(void)                                                                       \
{                                                                                                   \
    O *p = NULL;                                                                                    \
    TEST_ASSERT_EQUAL_INT(0, PREFIX##_poller_create(dir, "q", 4, TIMEOUT, NULL, &p));               \
    return p;                                                                                       \
}                                                                                                   \
static void P##_poller_close(void *p) { PREFIX##_poller_close(p); }                                 \
static int P##_poll(void *p, int64_t *i) { *i = -1; return (int)PREFIX##_poller_poll(p, HANDLER, i); } \
static int P##_to_index(void *p, int64_t i) { return PREFIX##_poller_move_to_index(p, i); }         \
static int P##_to_end(void *p) { return PREFIX##_poller_move_to_end(p); }                           \
static int P##_to_last(void *p) { return LAST(p); }                                                 \
static int P##_to_start(void *p) { return PREFIX##_poller_move_to_start(p); }                       \
static int64_t P##_cursor(const void *p) { return CURSOR(p); }                                      \
static int64_t P##_start(void *p) { return PREFIX##_poller_start_index(p); }                        \
static int P##_exists(void *p, int64_t i) { return PREFIX##_poller_exists(p, i); }                  \
static int P##_error(const void *p) { return PREFIX##_poller_last_error(p); }                       \
static void *P##_reader(void)                                                                       \
{                                                                                                   \
    R *r = NULL;                                                                                    \
    TEST_ASSERT_EQUAL_INT(0, PREFIX##_reader_create(dir, "q", 4, TIMEOUT, NULL, &r));               \
    return r;                                                                                       \
}                                                                                                   \
static void P##_reader_close(void *r) { PREFIX##_reader_close(r); }                                 \
static int64_t P##_reader_start(void *r) { return PREFIX##_reader_start_index(r); }                 \
static int64_t P##_reader_last(void *r) { return PREFIX##_reader_last_index(r); }                   \
static int P##_reader_status(void *r, int64_t i) { return (int)PREFIX##_reader_entry_status(r, i); } \
static int P##_reader_error(const void *r) { return PREFIX##_reader_last_error(r); }                \
static void *P##_archiver(void)                                                                     \
{                                                                                                   \
    V *v = NULL;                                                                                    \
    TEST_ASSERT_EQUAL_INT(0, PREFIX##_archiver_create(dir, "q", 4, NULL, &v));                      \
    return v;                                                                                       \
}                                                                                                   \
static void P##_archiver_close(void *v) { PREFIX##_archiver_close(v); }                             \
static int P##_archive(void *v, int64_t i) { return PREFIX##_archiver_archive_up_to_index(v, i); }  \
static int64_t P##_archiver_start(void *v) { return PREFIX##_archiver_start_index(v); }             \
static int P##_archiver_checked(void *v, int *o) { return PREFIX##_archiver_archivable_checked(v, o); } \
static const Lane P = {                                                                             \
    #P, P##_create, P##_close, P##_appender, P##_appender_close, P##_append, P##_poller,            \
    P##_poller_close, P##_poll, P##_to_index, P##_to_end, P##_to_last, P##_to_start, P##_cursor,    \
    P##_start, P##_exists, P##_error, P##_reader, P##_reader_close, P##_reader_start,               \
    P##_reader_last, P##_reader_status, P##_reader_error, P##_archiver, P##_archiver_close,         \
    P##_archive, P##_archiver_start, P##_archiver_checked };

LANE(single, MmapqIndexedQueue, MmapqIndexedAppender, MmapqIndexedPoller, MmapqIndexedReader,
     MmapqIndexedArchiver, mmapq_indexed, on_message, mmapq_indexed_appender_append,
     mmapq_indexed_poller_move_to_last, mmapq_indexed_poller_current_index)
LANE(batch, MmapqIndexedBatchQueue, MmapqIndexedBatchAppender, MmapqIndexedBatchPoller,
     MmapqIndexedBatchReader, MmapqIndexedBatchArchiver, mmapq_indexed_batch, on_batch,
     mmapq_indexed_batch_appender_append_and_commit,
     mmapq_indexed_batch_poller_move_to_last_existing_batch,
     mmapq_indexed_batch_poller_current_batch_index)

_Static_assert((int)MMAPQ_ENTRY_ERROR == (int)MMAPQ_BATCH_ENTRY_ERROR &&
               (int)MMAPQ_ENTRY_END_OF_STREAM == (int)MMAPQ_BATCH_ENTRY_END_OF_STREAM,
               "one status check serves both queue types");

/* ── Files ───────────────────────────────────────────────────────────────── */

static void queue_path(char *out, size_t n, const char *file, const char *suffix)
{
    snprintf(out, n, "%s/q/%s%s", dir, file, suffix);
}

static void hide(const char *file)
{
    char path[160], saved[160];
    queue_path(path, sizeof path, file, "");
    queue_path(saved, sizeof saved, file, ".saved");
    TEST_ASSERT_EQUAL_INT_MESSAGE(0, rename(path, saved), file);
    TEST_ASSERT_EQUAL_INT(0, symlink(file, path));
}

static void restore(const char *file)
{
    char path[160], saved[160];
    queue_path(path, sizeof path, file, "");
    queue_path(saved, sizeof saved, file, ".saved");
    TEST_ASSERT_EQUAL_INT(0, unlink(path));
    TEST_ASSERT_EQUAL_INT(0, rename(saved, path));
}

static void remove_queue(void)
{
    char cmd[128];
    snprintf(cmd, sizeof cmd, "rm -rf '%s'/*", dir);
    TEST_ASSERT_EQUAL_INT(0, system(cmd));
}

void setUp(void)
{
    snprintf(dir, sizeof dir, "/tmp/mmapq_poserr_XXXXXX");
    TEST_ASSERT_NOT_NULL(mkdtemp(dir));
}

void tearDown(void)
{
#ifdef MMAPQ_TEST_HOOKS
    mmapq_test_hook_header_wrap_inject(0);
    mmapq_test_hook_set_pre_read_seam(NULL);
#endif
    remove_queue();
    rmdir(dir);
}

/* A queue with `count` messages, closed again; archived up to `archive`. */
static void fill(const Lane *L, int64_t start, int archivable, int64_t count, int64_t archive)
{
    void *q = L->create(start, archivable), *a = L->appender(q);
    for (int64_t i = 0; i < count; i++)
        TEST_ASSERT_EQUAL_INT64(start + i, L->append(a, "message", 7));
    if (archive > 0) {
        void *v = L->archiver();
        TEST_ASSERT_EQUAL_INT(0, L->archive(v, archive));
        L->archiver_close(v);
    }
    L->appender_close(a);
    L->close(q);
}

static void expect_poll(const Lane *L, void *p, int result, int64_t delivered)
{
    int64_t got;
    TEST_ASSERT_EQUAL_INT_MESSAGE(result, L->poll(p, &got), L->name);
    TEST_ASSERT_EQUAL_INT64_MESSAGE(delivered, got, L->name);
}

static void expect_refused(const Lane *L, const void *p, int moved, int error, int64_t cursor)
{
    TEST_ASSERT_EQUAL_INT_MESSAGE(0, moved, L->name);
    TEST_ASSERT_EQUAL_INT_MESSAGE(error, L->error(p), L->name);
    TEST_ASSERT_EQUAL_INT64_MESSAGE(cursor, L->cursor(p), L->name);
}

static void expect_moved(const Lane *L, const void *p, int moved, int64_t cursor)
{
    TEST_ASSERT_EQUAL_INT_MESSAGE(1, moved, L->name);
    TEST_ASSERT_EQUAL_INT_MESSAGE(0, L->error(p), L->name);
    TEST_ASSERT_EQUAL_INT64_MESSAGE(cursor, L->cursor(p), L->name);
}

/* ── A header file that cannot be read ───────────────────────────────────── */

static void header_file_unreadable(const Lane *L)
{
    fill(L, 0, 0, COUNT, 0);
    for (int file = 0; file < 3; file++) {
        for (int64_t from = 0; from <= 17; from += 17) {
            if (file == 0 && from != 0) continue;   /* 17 is in file 0 itself */
            char name[32];
            snprintf(name, sizeof name, "header_%d", file);
            void *p = L->poller();
            expect_moved(L, p, L->to_index(p, 0), 0);
            L->poller_close(p);

            p = L->poller();
            if (from != 0) expect_moved(L, p, L->to_index(p, from), from);
            hide(name);
            expect_refused(L, p, L->to_end(p), MMAPQ_EIO, from);
            expect_refused(L, p, L->to_last(p), MMAPQ_EIO, from);
            restore(name);

            /* the same calls on the same poller, then exactly the next message */
            expect_moved(L, p, L->to_last(p), COUNT - 1);
            expect_moved(L, p, L->to_end(p), COUNT);
            expect_poll(L, p, MMAPQ_POLL_END_OF_STREAM, -1);
            L->poller_close(p);
        }
    }
    void *p = L->poller(), *q = L->create(0, 0), *a = L->appender(q);
    hide("header_1");
    expect_refused(L, p, L->to_end(p), MMAPQ_EIO, 0);
    restore("header_1");
    expect_moved(L, p, L->to_end(p), COUNT);
    TEST_ASSERT_EQUAL_INT64(COUNT, L->append(a, "message", 7));
    expect_poll(L, p, MMAPQ_POLL_ADVANCED, COUNT);
    expect_poll(L, p, MMAPQ_POLL_END_OF_STREAM, -1);
    L->appender_close(a); L->close(q); L->poller_close(p);
}
static void test_header_file_unreadable_single(void) { header_file_unreadable(&single); }
static void test_header_file_unreadable_batch(void)  { header_file_unreadable(&batch); }

/* Either of two entries proves a position; only without both is it an error. */
static void move_to_index_beside_unreadable(const Lane *L)
{
    fill(L, 0, 0, COUNT, 0);
    void *p = L->poller();
    hide("header_1");
    expect_refused(L, p, L->to_index(p, PER_FILE + 1), MMAPQ_EIO, 0);
    expect_moved(L, p, L->to_index(p, PER_FILE), PER_FILE);           /* the one before is committed */
    expect_poll(L, p, MMAPQ_POLL_ERROR, -1);                          /* so the poll reports it */
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, L->error(p));
    expect_moved(L, p, L->to_index(p, 2 * PER_FILE), 2 * PER_FILE);   /* itself is committed */
    expect_moved(L, p, L->to_index(p, PER_FILE), PER_FILE);
    restore("header_1");
    expect_poll(L, p, MMAPQ_POLL_ADVANCED, PER_FILE);

    /* no such position: not an error, and no error left from before */
    hide("header_0");
    void *fresh = L->poller();
    expect_refused(L, fresh, L->to_index(fresh, 5), MMAPQ_EIO, 0);
    expect_refused(L, fresh, L->to_index(fresh, COUNT + 1), 0, 0);
    expect_refused(L, fresh, L->to_index(fresh, 100 * COUNT), 0, 0);
    expect_refused(L, fresh, L->to_index(fresh, -1), 0, 0);
    expect_moved(L, fresh, L->to_index(fresh, COUNT), COUNT);
    restore("header_0");
    L->poller_close(fresh); L->poller_close(p);
    remove_queue();

    /* The entry before decides. It is committed, or not, whatever the next
     * file is; and if it cannot be read, nobody knows. */
    fill(L, 0, 0, PER_FILE, 0);
    p = L->poller();
    hide("header_0");
    expect_refused(L, p, L->to_index(p, PER_FILE), MMAPQ_EIO, 0);
    restore("header_0");
    L->poller_close(p);
    remove_queue();

    fill(L, 0, 0, 5, 0);
    char next[160];
    queue_path(next, sizeof next, "header_1", "");
    TEST_ASSERT_EQUAL_INT(0, symlink("header_1", next));
    p = L->poller();
    expect_refused(L, p, L->to_index(p, PER_FILE), 0, 0);
    expect_refused(L, p, L->to_index(p, PER_FILE + 1), MMAPQ_EIO, 0);
    expect_moved(L, p, L->to_index(p, 5), 5);
    L->poller_close(p);
}
static void test_move_to_index_beside_unreadable_single(void) { move_to_index_beside_unreadable(&single); }
static void test_move_to_index_beside_unreadable_batch(void)  { move_to_index_beside_unreadable(&batch); }

static void queries_report_header_errors(const Lane *L)
{
    fill(L, 0, 0, COUNT, 0);
    void *p = L->poller(), *r = L->reader();
    hide("header_1");
    TEST_ASSERT_EQUAL_INT(0, L->exists(p, PER_FILE));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, L->error(p));
    TEST_ASSERT_EQUAL_INT(1, L->exists(p, 3));
    TEST_ASSERT_EQUAL_INT(0, L->error(p));
    TEST_ASSERT_EQUAL_INT(0, L->exists(p, PER_FILE));
    TEST_ASSERT_EQUAL_INT64(0, L->start_index(p));
    TEST_ASSERT_EQUAL_INT(0, L->error(p));
    TEST_ASSERT_EQUAL_INT(0, L->exists(p, COUNT));
    TEST_ASSERT_EQUAL_INT(0, L->error(p));

    TEST_ASSERT_EQUAL_INT64(-1, L->reader_last(r));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, L->reader_error(r));
    TEST_ASSERT_EQUAL_INT64(0, L->reader_start(r));
    TEST_ASSERT_EQUAL_INT(0, L->reader_error(r));
    TEST_ASSERT_EQUAL_INT(MMAPQ_ENTRY_ERROR, L->reader_status(r, PER_FILE));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, L->reader_error(r));
    TEST_ASSERT_EQUAL_INT(MMAPQ_ENTRY_AVAILABLE, L->reader_status(r, 3));
    TEST_ASSERT_EQUAL_INT(0, L->reader_error(r));
    restore("header_1");
    TEST_ASSERT_EQUAL_INT64(COUNT - 1, L->reader_last(r));
    TEST_ASSERT_EQUAL_INT(0, L->reader_error(r));
    L->reader_close(r); L->poller_close(p);
}
static void test_queries_report_header_errors_single(void) { queries_report_header_errors(&single); }
static void test_queries_report_header_errors_batch(void)  { queries_report_header_errors(&batch); }

/* ── A queue that cannot be opened ───────────────────────────────────────── */

static void everything_fails_with(const Lane *L, void *p, void *r, void *v, int error)
{
    expect_refused(L, p, L->to_index(p, 0), error, 0);
    expect_refused(L, p, L->to_index(p, 7), error, 0);
    expect_refused(L, p, L->to_end(p), error, 0);
    expect_refused(L, p, L->to_last(p), error, 0);
    expect_refused(L, p, L->to_start(p), error, 0);
    TEST_ASSERT_EQUAL_INT64(-1, L->start_index(p));
    TEST_ASSERT_EQUAL_INT(error, L->error(p));
    TEST_ASSERT_EQUAL_INT64(0, L->cursor(p));
    TEST_ASSERT_EQUAL_INT(0, L->exists(p, 3));
    TEST_ASSERT_EQUAL_INT(error, L->error(p));

    TEST_ASSERT_EQUAL_INT64(-1, L->reader_start(r));
    TEST_ASSERT_EQUAL_INT(error, L->reader_error(r));
    TEST_ASSERT_EQUAL_INT64(-1, L->reader_last(r));
    TEST_ASSERT_EQUAL_INT(error, L->reader_error(r));
    TEST_ASSERT_EQUAL_INT(MMAPQ_ENTRY_ERROR, L->reader_status(r, 3));
    TEST_ASSERT_EQUAL_INT(error, L->reader_error(r));

    int archivable = 1;
    TEST_ASSERT_EQUAL_INT64(-1, L->archiver_start(v));
    TEST_ASSERT_EQUAL_INT(error, L->archiver_checked(v, &archivable));
}

static void meta_unreadable(const Lane *L)
{
    fill(L, 0, 1, 20, 5);
    void *p = L->poller(), *r = L->reader(), *v = L->archiver();
    hide("meta");
    everything_fails_with(L, p, r, v, MMAPQ_EIO);
    restore("meta");

    TEST_ASSERT_EQUAL_INT64(5, L->start_index(p));
    TEST_ASSERT_EQUAL_INT64(5, L->reader_start(r));
    TEST_ASSERT_EQUAL_INT64(5, L->archiver_start(v));
    TEST_ASSERT_EQUAL_INT64(19, L->reader_last(r));
    expect_refused(L, p, L->to_index(p, 0), 0, 5);      /* archived; the open placed the cursor */
    expect_moved(L, p, L->to_start(p), 5);
    expect_poll(L, p, MMAPQ_POLL_ADVANCED, 5);
    L->archiver_close(v); L->reader_close(r); L->poller_close(p);
}
static void test_meta_unreadable_single(void) { meta_unreadable(&single); }
static void test_meta_unreadable_batch(void)  { meta_unreadable(&batch); }

static void wrong_queue_type(const Lane *L, const Lane *other)
{
    fill(other, 0, 1, 20, 0);
    void *p = L->poller(), *r = L->reader(), *v = L->archiver();
    everything_fails_with(L, p, r, v, MMAPQ_ESCHEMA);
    L->archiver_close(v); L->reader_close(r); L->poller_close(p);
}
static void test_wrong_queue_type_single(void) { wrong_queue_type(&single, &batch); }
static void test_wrong_queue_type_batch(void)  { wrong_queue_type(&batch, &single); }

/* ── A position taken before the queue exists ────────────────────────────── */

static void missing_queue_is_empty(const Lane *L)
{
    void *p = L->poller(), *r = L->reader(), *v = L->archiver();
    /* 0: no queue; 1: its creator has written only a part of the meta */
    for (int part = 0; part < 2; part++) {
        if (part) {
            char path[160];
            queue_path(path, sizeof path, "", "");
            TEST_ASSERT_EQUAL_INT(0, mkdir(path, 0755));
            queue_path(path, sizeof path, "meta", "");
            int fd = open(path, O_CREAT | O_WRONLY, 0644);
            TEST_ASSERT_TRUE(fd >= 0);
            TEST_ASSERT_EQUAL_INT(8, (int)write(fd, "12345678", 8));
            close(fd);
        }
        expect_moved(L, p, L->to_index(p, 0), 0);
        expect_moved(L, p, L->to_end(p), 0);
        expect_moved(L, p, L->to_start(p), 0);
        expect_refused(L, p, L->to_last(p), 0, 0);
        expect_refused(L, p, L->to_index(p, 1), 0, 0);
        TEST_ASSERT_EQUAL_INT64(0, L->start_index(p));
        TEST_ASSERT_EQUAL_INT(0, L->error(p));
        TEST_ASSERT_EQUAL_INT(0, L->exists(p, 0));
        TEST_ASSERT_EQUAL_INT(0, L->error(p));
        expect_poll(L, p, MMAPQ_POLL_END_OF_STREAM, -1);

        TEST_ASSERT_EQUAL_INT64(0, L->reader_start(r));
        TEST_ASSERT_EQUAL_INT(0, L->reader_error(r));
        TEST_ASSERT_EQUAL_INT64(-1, L->reader_last(r));
        TEST_ASSERT_EQUAL_INT(0, L->reader_error(r));
        TEST_ASSERT_EQUAL_INT(MMAPQ_ENTRY_END_OF_STREAM, L->reader_status(r, 0));
        TEST_ASSERT_EQUAL_INT(0, L->reader_error(r));
        TEST_ASSERT_EQUAL_INT64(0, L->archiver_start(v));
    }
    L->archiver_close(v); L->reader_close(r); L->poller_close(p);
}
static void test_missing_queue_is_empty_single(void) { missing_queue_is_empty(&single); }
static void test_missing_queue_is_empty_batch(void)  { missing_queue_is_empty(&batch); }

static int move_by(const Lane *L, void *p, int way)
{
    return way == 0 ? L->to_index(p, 0) : way == 1 ? L->to_end(p) : L->to_start(p);
}

static void position_survives_creation(const Lane *L)
{
    for (int way = 0; way < 3; way++) {
        /* written and archived before the next poll: reported, not skipped */
        void *p = L->poller();
        expect_moved(L, p, move_by(L, p, way), 0);
        fill(L, 0, 1, 20, 5);
        expect_poll(L, p, MMAPQ_POLL_ARCHIVED, -1);
        TEST_ASSERT_EQUAL_INT64(0, L->cursor(p));
        expect_refused(L, p, L->to_index(p, 0), 0, 0);
        expect_moved(L, p, L->to_start(p), 5);
        expect_poll(L, p, MMAPQ_POLL_ADVANCED, 5);
        L->poller_close(p);
        remove_queue();

        /* nothing archived: from the first message on */
        p = L->poller();
        expect_moved(L, p, move_by(L, p, way), 0);
        fill(L, 0, 1, 20, 0);
        expect_poll(L, p, MMAPQ_POLL_ADVANCED, 0);
        L->poller_close(p);
        remove_queue();

        /* no archiving, first message 37: the queue never held one before it */
        p = L->poller();
        expect_moved(L, p, move_by(L, p, way), 0);
        fill(L, 37, 0, 3, 0);
        expect_poll(L, p, MMAPQ_POLL_ADVANCED, 37);
        L->poller_close(p);
        remove_queue();
    }
    /* a poller that never moved starts at the start index, as before */
    void *p = L->poller();
    expect_poll(L, p, MMAPQ_POLL_END_OF_STREAM, -1);
    TEST_ASSERT_EQUAL_INT64(0, L->start_index(p));
    fill(L, 0, 1, 20, 5);
    expect_poll(L, p, MMAPQ_POLL_ADVANCED, 5);
    L->poller_close(p);
}
static void test_position_survives_creation_single(void) { position_survives_creation(&single); }
static void test_position_survives_creation_batch(void)  { position_survives_creation(&batch); }

/* ── A timeout ───────────────────────────────────────────────────────────── */

#ifdef MMAPQ_TEST_HOOKS
static void timeout_is_reported(const Lane *L)
{
    fill(L, 0, 0, 10, 0);
    void *p = L->poller();
    expect_moved(L, p, L->to_index(p, 2), 2);
    mmapq_test_hook_header_wrap_inject(WRAP_MAP_TIMED_OUT);
    expect_refused(L, p, L->to_index(p, 5), MMAPQ_ETIMEDOUT, 2);
    expect_refused(L, p, L->to_end(p), MMAPQ_ETIMEDOUT, 2);
    expect_refused(L, p, L->to_last(p), MMAPQ_ETIMEDOUT, 2);
    TEST_ASSERT_EQUAL_INT(0, L->exists(p, 5));
    TEST_ASSERT_EQUAL_INT(MMAPQ_ETIMEDOUT, L->error(p));
    expect_moved(L, p, L->to_start(p), 0);                /* needs no header */
    mmapq_test_hook_header_wrap_inject(0);
    expect_moved(L, p, L->to_end(p), 10);
    L->poller_close(p);
}
static void test_timeout_is_reported_single(void) { timeout_is_reported(&single); }
static void test_timeout_is_reported_batch(void)  { timeout_is_reported(&batch); }
#endif

/* ── An archiver that moves the start index during the call ──────────────── */

#ifdef MMAPQ_TEST_HOOKS
static const Lane *race_lane;
static int64_t race_archive;     /* archive up to here before the next header read */
static const char *race_hide;    /* then make this file unreadable, or remove it */
static int race_remove;

static void archive_now(int64_t index)
{
    (void)index;
    mmapq_test_hook_set_pre_read_seam(NULL);
    void *v = race_lane->archiver();
    TEST_ASSERT_EQUAL_INT(0, race_lane->archive(v, race_archive));
    race_lane->archiver_close(v);
    hide(race_hide);
    if (race_remove) {
        char path[160];
        queue_path(path, sizeof path, race_hide, "");
        TEST_ASSERT_EQUAL_INT(0, unlink(path));
    }
}

static void *racing_poller(const Lane *L, int64_t archive, int remove)
{
    remove_queue();
    fill(L, 0, 1, PER_FILE, 0);
    race_lane = L; race_archive = archive; race_hide = "header_0"; race_remove = remove;
    void *p = L->poller();
    TEST_ASSERT_EQUAL_INT64(0, L->start_index(p));
    mmapq_test_hook_set_pre_read_seam(archive_now);
    return p;
}

static void archived_during_the_call(const Lane *L)
{
    /* to exactly the index: it is the new start, with or without the old file */
    for (int remove = 0; remove < 2; remove++) {
        void *p = racing_poller(L, PER_FILE, remove);
        expect_moved(L, p, L->to_index(p, PER_FILE), PER_FILE);
        expect_poll(L, p, MMAPQ_POLL_END_OF_STREAM, -1);
        L->poller_close(p);
    }
    /* past it: archived, which is an answer and not an error */
    void *p = racing_poller(L, PER_FILE, 0);
    expect_refused(L, p, L->to_index(p, 7), 0, 0);
    L->poller_close(p);
    p = racing_poller(L, PER_FILE, 0);
    TEST_ASSERT_EQUAL_INT(0, L->exists(p, 7));
    TEST_ASSERT_EQUAL_INT(0, L->error(p));
    L->poller_close(p);
    /* not as far: the unreadable entry is a live one */
    p = racing_poller(L, 5, 0);
    expect_refused(L, p, L->to_index(p, 7), MMAPQ_EIO, 0);
    L->poller_close(p);
    p = racing_poller(L, 5, 0);
    TEST_ASSERT_EQUAL_INT(0, L->exists(p, 7));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, L->error(p));
    L->poller_close(p);
}
static void test_archived_during_the_call_single(void) { archived_during_the_call(&single); }
static void test_archived_during_the_call_batch(void)  { archived_during_the_call(&batch); }
#endif

/* ── The batch reader keeps its iterator's error in a second place ───────── */

static void test_batch_reader_queries_clear_the_iterator_error(void)
{
    static char big[REGION - 4];
    MmapqIndexedBatchQueue *q = batch.create(0, 0);
    MmapqIndexedBatchAppender *a = batch.appender(q);
    MmapqMutableBatch *b = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_appender_start_batch_checked(a, &b));
    TEST_ASSERT_EQUAL_INT(0, mmapq_mutable_batch_append(b, "first", 5));
    TEST_ASSERT_EQUAL_INT(1, mmapq_mutable_batch_append(b, big, sizeof big));   /* in payload file 1 */
    TEST_ASSERT_EQUAL_INT64(0, mmapq_mutable_batch_complete(b));

    for (int call = 0; call < 3; call++) {
        MmapqIndexedBatchReader *r = batch.reader();
        MmapqBatchReadingContext ctx;
        hide("payload_0_1");
        mmapq_indexed_batch_reader_read(r, 0, &ctx);
        TEST_ASSERT_EQUAL_INT(MMAPQ_BATCH_ENTRY_AVAILABLE, ctx.status);
        int n = 0;
        while (mmapq_batch_iterator_advance(ctx.iterator)) n++;
        TEST_ASSERT_EQUAL_INT(1, n);
        TEST_ASSERT_EQUAL_INT(MMAPQ_EIO, mmapq_indexed_batch_reader_last_error(r));
        restore("payload_0_1");
        if (call == 0) TEST_ASSERT_EQUAL_INT64(0, mmapq_indexed_batch_reader_start_index(r));
        if (call == 1) TEST_ASSERT_EQUAL_INT64(0, mmapq_indexed_batch_reader_last_index(r));
        if (call == 2) TEST_ASSERT_EQUAL_INT(1, mmapq_indexed_batch_reader_has_entry(r, 0));
        TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_reader_last_error(r));
        batch.reader_close(r);
    }
    batch.appender_close(a);
    batch.close(q);
}

/* ── The codes of a message that is too long or too late ─────────────────── */

static void message_length_limits(const Lane *L)
{
    static char big[REGION];
    void *q = L->create(0, 0), *a = L->appender(q);
    TEST_ASSERT_EQUAL_INT64(MMAPQ_EMSGSIZE, L->append(a, big, REGION - 3));
    TEST_ASSERT_EQUAL_INT64(MMAPQ_EINVAL, L->append(a, big, 0));
    TEST_ASSERT_EQUAL_INT64(MMAPQ_EINVAL, L->append(a, NULL, REGION - 3));
    TEST_ASSERT_EQUAL_INT64(0, L->append(a, big, REGION - 4));
    TEST_ASSERT_EQUAL_INT64(1, L->append(a, "message", 7));
    L->appender_close(a); L->close(q);
}
static void test_message_length_limits_single(void) { message_length_limits(&single); }
static void test_message_length_limits_batch(void)  { message_length_limits(&batch); }

static void test_message_length_limits_other_calls(void)
{
    static char big[REGION];
    void *q = single.create(0, 0), *a = single.appender(q);
    TEST_ASSERT_EQUAL_INT64(MMAPQ_EMSGSIZE, mmapq_indexed_appender_append_uncommitted(a, big, REGION - 3));
    TEST_ASSERT_TRUE(mmapq_indexed_appender_append_uncommitted(a, big, REGION - 4) >= 0);
    single.appender_close(a); single.close(q);
    remove_queue();

    q = batch.create(0, 0); a = batch.appender(q);
    MmapqMutableBatch *b = NULL;
    void *slot = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_appender_start_batch_checked(a, &b));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EMSGSIZE, mmapq_mutable_batch_append(b, big, REGION - 3));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EMSGSIZE, mmapq_mutable_batch_append_reserved(b, REGION - 3, &slot));
    TEST_ASSERT_EQUAL_INT(0, mmapq_mutable_batch_append(b, big, REGION - 4));
    TEST_ASSERT_EQUAL_INT(1, mmapq_mutable_batch_append_reserved(b, REGION - 4, &slot));
    TEST_ASSERT_EQUAL_INT64(0, mmapq_mutable_batch_complete(b));
    batch.appender_close(a); batch.close(q);
}

/* Overtaken is said once: the library then no longer knows the offset. */
static void test_overtaken_is_returned_once(void)
{
    void *q = single.create(0, 1), *a = single.appender(q);
    int64_t late = mmapq_indexed_appender_append_uncommitted(a, "late", 4);
    TEST_ASSERT_TRUE(late >= 0);
    for (int i = 0; i < 5; i++) TEST_ASSERT_EQUAL_INT64(i, single.append(a, "message", 7));
    void *v = single.archiver();
    TEST_ASSERT_EQUAL_INT(0, single.archive(v, 3));
    TEST_ASSERT_EQUAL_INT64(MMAPQ_EOVERTAKEN, mmapq_indexed_appender_commit(a, late));
    TEST_ASSERT_EQUAL_INT64(MMAPQ_EINVAL, mmapq_indexed_appender_commit(a, late));
    TEST_ASSERT_EQUAL_INT64(5, single.append(a, "late", 4));
    single.archiver_close(v); single.appender_close(a); single.close(q);
    remove_queue();

    q = batch.create(0, 1); a = batch.appender(q);
    MmapqMutableBatch *b = NULL;
    TEST_ASSERT_EQUAL_INT(0, mmapq_indexed_batch_appender_start_batch_checked(a, &b));
    TEST_ASSERT_EQUAL_INT(0, mmapq_mutable_batch_append(b, "late", 4));
    late = mmapq_mutable_batch_complete_uncommitted(b);
    TEST_ASSERT_TRUE(late >= 0);
    for (int i = 0; i < 5; i++) TEST_ASSERT_EQUAL_INT64(i, batch.append(a, "message", 7));
    v = batch.archiver();
    TEST_ASSERT_EQUAL_INT(0, batch.archive(v, 3));
    TEST_ASSERT_EQUAL_INT64(MMAPQ_EOVERTAKEN, mmapq_indexed_batch_appender_commit_batch(a, late));
    TEST_ASSERT_EQUAL_INT64(MMAPQ_EINVAL, mmapq_indexed_batch_appender_commit_batch(a, late));
    batch.archiver_close(v); batch.appender_close(a); batch.close(q);
}

static void not_archivable(const Lane *L)
{
    fill(L, 0, 0, 5, 0);
    void *v = L->archiver();
    TEST_ASSERT_EQUAL_INT(MMAPQ_ENOTARCHIVABLE, L->archive(v, 3));
    TEST_ASSERT_EQUAL_INT(MMAPQ_EINVAL, L->archive(v, -1));
    L->archiver_close(v);
}
static void test_not_archivable_single(void) { not_archivable(&single); }
static void test_not_archivable_batch(void)  { not_archivable(&batch); }

int main(void)
{
    UNITY_BEGIN();
    RUN_TEST(test_header_file_unreadable_single);
    RUN_TEST(test_header_file_unreadable_batch);
    RUN_TEST(test_move_to_index_beside_unreadable_single);
    RUN_TEST(test_move_to_index_beside_unreadable_batch);
    RUN_TEST(test_queries_report_header_errors_single);
    RUN_TEST(test_queries_report_header_errors_batch);
    RUN_TEST(test_meta_unreadable_single);
    RUN_TEST(test_meta_unreadable_batch);
    RUN_TEST(test_wrong_queue_type_single);
    RUN_TEST(test_wrong_queue_type_batch);
    RUN_TEST(test_missing_queue_is_empty_single);
    RUN_TEST(test_missing_queue_is_empty_batch);
    RUN_TEST(test_position_survives_creation_single);
    RUN_TEST(test_position_survives_creation_batch);
#ifdef MMAPQ_TEST_HOOKS
    RUN_TEST(test_timeout_is_reported_single);
    RUN_TEST(test_timeout_is_reported_batch);
    RUN_TEST(test_archived_during_the_call_single);
    RUN_TEST(test_archived_during_the_call_batch);
#endif
    RUN_TEST(test_batch_reader_queries_clear_the_iterator_error);
    RUN_TEST(test_message_length_limits_single);
    RUN_TEST(test_message_length_limits_batch);
    RUN_TEST(test_message_length_limits_other_calls);
    RUN_TEST(test_overtaken_is_returned_once);
    RUN_TEST(test_not_archivable_single);
    RUN_TEST(test_not_archivable_batch);
    return UNITY_END();
}
