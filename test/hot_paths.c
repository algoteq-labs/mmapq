/* hot_paths.c: one loop for each call on the message path, for
 * scripts/hot_path_count.sh, which counts the instructions of each under
 * callgrind. Each measured_* function makes N calls. Sync mapping (no
 * runtime), 64-byte payloads, a new queue in the directory given. */
#include "mmapq.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define N 20000   /* hot_path_count.sh divides by it */
static char buf[64];
static int sink;

static MmapqNextMove h(int64_t i, uint8_t a, const void *d, int32_t l, void *c)
{ (void)i; (void)a; (void)d; sink += l; (void)c; return MMAPQ_NEXT_ADVANCE; }
static MmapqNextMove hb(int64_t i, MmapqBatchReadingContext *c, void *x)
{ (void)i; (void)x; while (mmapq_batch_iterator_advance(c->iterator)) sink++; return MMAPQ_NEXT_ADVANCE; }

__attribute__((noinline)) void measured_append(MmapqIndexedAppender *a)
{ for (int k = 0; k < N; k++) mmapq_indexed_appender_append(a, buf, 64); }
__attribute__((noinline)) void measured_poll_busy(MmapqIndexedPoller *p)
{ for (int k = 0; k < N; k++) mmapq_indexed_poller_poll(p, h, NULL); }
__attribute__((noinline)) void measured_poll_idle(MmapqIndexedPoller *p)
{ for (int k = 0; k < N; k++) mmapq_indexed_poller_poll(p, h, NULL); }
__attribute__((noinline)) void measured_read(MmapqIndexedReader *r)
{ MmapqReadingContext c; for (int k = 0; k < N; k++) mmapq_indexed_reader_read(r, k, &c); }
__attribute__((noinline)) void measured_batch_append(MmapqIndexedBatchAppender *a)
{ for (int k = 0; k < N; k++) mmapq_indexed_batch_appender_append_and_commit(a, buf, 64); }
__attribute__((noinline)) void measured_batch_poll(MmapqIndexedBatchPoller *p)
{ for (int k = 0; k < N; k++) mmapq_indexed_batch_poller_poll(p, hb, NULL); }
__attribute__((noinline)) void measured_batch_read(MmapqIndexedBatchReader *r)
{ MmapqBatchReadingContext c; for (int k = 0; k < N; k++) mmapq_indexed_batch_reader_read(r, k, &c); }

int main(int argc, char **argv)
{
    const char *dir = argc > 1 ? argv[1] : "/tmp/mmapq_hot_paths";
    memset(buf, 'x', sizeof buf);
    MmapqIndexedQueue *q = NULL; MmapqIndexedAppender *a = NULL;
    MmapqIndexedPoller *p = NULL; MmapqIndexedReader *r = NULL;
    if (mmapq_indexed_queue_create(dir, "s", 1 << 22, 4, 0, (int64_t)1 << 26, 0,
                                   10000000000ULL, 0, NULL, NULL, &q)) return 1;
    if (mmapq_indexed_queue_create_appender(q, &a)) return 2;
    mmapq_indexed_appender_append(a, buf, 64);            /* warm */
    measured_append(a);
    mmapq_indexed_queue_create_poller(q, &p);
    mmapq_indexed_poller_poll(p, h, NULL);                /* warm: init + index 0 */
    measured_poll_busy(p);
    measured_poll_idle(p);
    mmapq_indexed_queue_create_reader(q, &r);
    MmapqReadingContext rc; mmapq_indexed_reader_read(r, 0, &rc);
    measured_read(r);

    MmapqIndexedBatchQueue *bq = NULL; MmapqIndexedBatchAppender *ba = NULL;
    MmapqIndexedBatchPoller *bp = NULL; MmapqIndexedBatchReader *br = NULL;
    if (mmapq_indexed_batch_queue_create(dir, "b", 1 << 22, 4, 0, (int64_t)1 << 26, 0,
                                         10000000000ULL, 0, NULL, NULL, &bq)) return 3;
    if (mmapq_indexed_batch_queue_create_appender(bq, &ba)) return 4;
    mmapq_indexed_batch_appender_append_and_commit(ba, buf, 64);
    measured_batch_append(ba);
    mmapq_indexed_batch_queue_create_poller(bq, &bp);
    mmapq_indexed_batch_poller_poll(bp, hb, NULL);
    measured_batch_poll(bp);
    mmapq_indexed_batch_queue_create_reader(bq, &br);
    MmapqBatchReadingContext bc; mmapq_indexed_batch_reader_read(br, 0, &bc);
    measured_batch_read(br);
    printf("sink %d\n", sink);
    return 0;
}
