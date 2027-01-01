#include "indexed_batch_poller.h"
#include "internal/queue_meta.h"
#include "internal/queue_region_accessor.h"
#include "internal/header_reader.h"
#include "internal/header_codec.h"
#include "batch_payload_iterator.h"
#include "internal/mmap_assert.h"
#include "internal/test_hooks.h"
#include "internal/regions_ahead.h"
#include "internal/region_ring_accessor.h"
#include "mmap_platform.h"
#include "internal/batch_payload_iterator_internal.h"

#include <stdlib.h>
#include <string.h>

struct MmapqIndexedBatchPoller {
    char                *directory;
    char                *queue_name;
    int                  ring_size;
    int                  regions_to_map_ahead;
    uint64_t             timeout_ns;
    MmapqRuntime             *runtime;

    QueueMeta           *queue_meta;
    QueueRegionAccessor *ro_acc;
    RegionAccessor      *header_acc;

    int64_t              current_batch_index;
    MmapqBatchPayloadIterator *iterators[MAX_APPENDERS];

    Buffer               header_buf;
    int                  closed;
    int                  meta_init_failed;
    int                  init_result;
    int                  last_error;       /* MMAPQ_* code of the last failed call, 0 otherwise */
    int                  placed_before_open; /* a move succeeded before the queue existed */
};

/* ── Internal Helpers ────────────────────────────────────────────────────── */

static int poller_init(MmapqIndexedBatchPoller *p)
{
    if (p->queue_meta) return 1;
    if (p->meta_init_failed) return 0;
    int rc = mmapqi_queue_meta_open_ro(p->directory, p->queue_name, QUEUE_TYPE_BATCH, &p->queue_meta);
    if (rc != 0) {
        if (mmapqi_meta_init_latches(rc))   /* only ESCHEMA / ECORRUPT are final */
            p->meta_init_failed = 1;
        p->init_result = rc;
        return 0;
    }

    int acc_rc = mmapqi_queue_region_accessor_create_ro(p->directory, p->queue_name, queue_meta_region_size(p->queue_meta), p->ring_size, p->regions_to_map_ahead, queue_meta_max_file_size(p->queue_meta), p->timeout_ns, p->runtime, &p->ro_acc);
    if (acc_rc != 0) {
        mmapqi_queue_meta_close(p->queue_meta);
        p->queue_meta = NULL;
        p->init_result = acc_rc;
        return 0;
    }
    p->header_acc = queue_region_accessor_header(p->ro_acc);
    /* Start at the queue's start index. A move that succeeded before the queue
     * existed stays at 0 if entries were archived since, so that the next poll
     * reports MMAPQ_POLL_ARCHIVED instead of skipping them. The start index of
     * a queue that is not archivable never moves: it holds its first entry. */
    if (!(p->placed_before_open && p->queue_meta->archivable))
        p->current_batch_index = queue_meta_start_index(p->queue_meta);
    return 1;
}

/* ALLOC-FAIL-01: an iterator whose payload accessor is the FAILED accessor
 * (its lazy creation failed: an allocation, or the runtime registration)
 * is dropped after its first failed read, so the next poll creates the
 * accessor again; the read itself already failed through the FAILED
 * accessor's wrap (MMAPQ_EIO / MMAPQ_ETIMEDOUT). Out of line and cold:
 * get_iterator and the success path keep their instructions (gate 8). */
static __attribute__((noinline, cold))
void drop_failed_iterator(MmapqIndexedBatchPoller *p, MmapqBatchPayloadIterator *it)
{
    if (mmapqi_region_accessor_failed_rc(it->payload_acc) == 0) return;
    for (int id = 0; id < MAX_APPENDERS; id++) {
        if (p->iterators[id] == it) {
            p->iterators[id] = NULL;
            free(it);
            return;
        }
    }
}

static MmapqBatchPayloadIterator *get_iterator(MmapqIndexedBatchPoller *p, uint8_t appender_id)
{
    MmapqBatchPayloadIterator *it = p->iterators[appender_id];
    if (it) return it;

    it = calloc(1, sizeof(MmapqBatchPayloadIterator));
    if (it == NULL) return NULL;
    it->queue_name  = p->queue_name;
    it->payload_acc = mmapqi_queue_region_accessor_payload(p->ro_acc, appender_id);
    p->iterators[appender_id] = it;
    return it;
}

/* ── Factory ─────────────────────────────────────────────────────────────── */

int mmapq_indexed_batch_poller_create(
    const char *directory,
    const char *queue_name,
    int         ring_size,
    uint64_t    timeout_ns,
    MmapqRuntime    *runtime,
    MmapqIndexedBatchPoller **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (directory  == NULL) return MMAPQ_EINVAL;
    if (queue_name == NULL) return MMAPQ_EINVAL;

    MmapqIndexedBatchPoller *p = calloc(1, sizeof(MmapqIndexedBatchPoller));
    if (p == NULL) return MMAPQ_ENOMEM;

    p->directory  = strdup(directory);
    if (p->directory == NULL) { free(p); return MMAPQ_ENOMEM; }
    p->queue_name = strdup(queue_name);
    if (p->queue_name == NULL) { free(p->directory); free(p); return MMAPQ_ENOMEM; }
    p->ring_size  = ring_size;
    p->regions_to_map_ahead = mmapqi_default_regions_ahead(ring_size);
    p->timeout_ns = timeout_ns;
    p->runtime    = runtime;
    p->closed           = 0;
    /* meta_init_failed and init_result are zero-initialised by calloc */

    *out = p;
    return 0;
}

void mmapqi_indexed_batch_poller_set_regions_ahead(MmapqIndexedBatchPoller *p, int regions_to_map_ahead)
{
    p->regions_to_map_ahead = regions_to_map_ahead;
}

/* ── Polling ─────────────────────────────────────────────────────────────── */

BatchPollResult mmapq_indexed_batch_poller_poll(MmapqIndexedBatchPoller *p, MmapqBatchHandler handler, void *ctx)
{
    if (p == NULL)    return MMAPQ_POLL_ERROR;
    p->last_error = 0;

    if (p->closed)     { p->last_error = MMAPQ_ECLOSED; return MMAPQ_POLL_ERROR; }
    if (handler == NULL) { p->last_error = MMAPQ_EINVAL; return MMAPQ_POLL_ERROR; }

    if (__builtin_expect(!poller_init(p), 0)) {
        if (p->init_result == MMAPQ_ENOENT || p->init_result == MMAPQ_ENOTREADY)
            return MMAPQ_POLL_END_OF_STREAM;
        p->last_error = p->init_result;
        return MMAPQ_POLL_ERROR;
    }

    long start_idx = queue_meta_start_index(p->queue_meta);
    if (p->current_batch_index < start_idx) return MMAPQ_POLL_ARCHIVED;
    /* POLL-ARCH-01 pin seam: after the check, before the header read. */
    PRE_READ_SEAM_HOOK(p->current_batch_index);

    /* Header read: a mapping timeout is MMAPQ_POLL_ERROR + last_error
     * ETIMEDOUT (CAND-17, single-poller parity), unless start_index moved
     * past the cursor in the window between the check above and this read
     * — then ARCHIVED (POLL-ARCH-01; same reclaim ordering proof as the
     * single poller). A MISSING header file below an unmoved start_index
     * is the written frontier — END_OF_STREAM (revised Q6). The cursor
     * does not advance on any failure. herr stays 0 unless wrap() itself
     * failed — a successful wrap of an unwritten slot does not touch it. */
    int herr = 0;
    uint64_t header = mmapqi_header_read_sequential(p->header_acc, &p->header_buf, p->current_batch_index, &herr);
    if (header == HEADER_NULL) {
        if (herr != 0) {
            /* POLL-ARCH-01 failure-path re-check. Unconditional gate
             * (owner Q3), like the pre-read check above: a non-archivable
             * queue's start_index is fixed at creation, so the gate is an
             * optimisation, not a semantic requirement. */
            if (p->current_batch_index < queue_meta_start_index(p->queue_meta)) {
                return MMAPQ_POLL_ARCHIVED;
            }
            if (herr == MMAPQI_HEADER_FILE_MISSING) {
                return MMAPQ_POLL_END_OF_STREAM;
            }
            p->last_error = herr;
            return MMAPQ_POLL_ERROR;
        }
        return MMAPQ_POLL_END_OF_STREAM;
    }

    uint8_t aid = header_appender_id(header);
    int64_t pos = header_payload_position(header);

    MmapqBatchPayloadIterator *it = get_iterator(p, aid);
    if (it == NULL) { p->last_error = MMAPQ_ENOMEM; return MMAPQ_POLL_ERROR; }
    int32_t msg_count = mmapq_batch_iterator_read_message_count(it, pos);
    if (msg_count <= 0) {
        drop_failed_iterator(p, it);
        /* POLL-ARCH-01: the re-check runs BEFORE the CORRUPT/ERROR
         * decision — outside walk mode a file miss under a committed
         * header maps to MMAPQ_ECORRUPT (mmapqi_committed_wrap_rc), so the
         * code alone cannot tell a reclaim from real corruption; a
         * start_index moved past the cursor can. Unconditional gate
         * (owner Q3), like the pre-read check. */
        if (p->current_batch_index < queue_meta_start_index(p->queue_meta)) {
            return MMAPQ_POLL_ARCHIVED;
        }
        p->last_error = msg_count < 0 ? msg_count : MMAPQ_ECORRUPT;
        return p->last_error == MMAPQ_ECORRUPT ? MMAPQ_POLL_CORRUPT : MMAPQ_POLL_ERROR;
    }
    mmapq_batch_iterator_init(it, pos, msg_count, 0);

    MmapqBatchReadingContext batch_ctx;
    batch_ctx.index         = p->current_batch_index;
    batch_ctx.status        = MMAPQ_BATCH_ENTRY_AVAILABLE;
    batch_ctx.batch_offset  = pos;
    batch_ctx.message_count = msg_count;
    batch_ctx.appender_id   = aid;
    memset(batch_ctx.reserved, 0, sizeof(batch_ctx.reserved));
    batch_ctx.iterator = it;

    MmapqNextMove move = handler(p->current_batch_index, &batch_ctx, ctx);
    if (it->last_error != 0) {
        /* POLL-ARCH-01: a failed mid-batch payload read gets the same
         * re-check, before the CORRUPT/ERROR decision (same reasoning as
         * read_message_count above; owner Q3 unconditional gate). */
        if (p->current_batch_index < queue_meta_start_index(p->queue_meta)) {
            return MMAPQ_POLL_ARCHIVED;
        }
        p->last_error = it->last_error;
        return it->last_error == MMAPQ_ECORRUPT ? MMAPQ_POLL_CORRUPT : MMAPQ_POLL_ERROR;
    }

    switch (move) {
        case MMAPQ_NEXT_ADVANCE:
            p->current_batch_index++;
            return MMAPQ_POLL_ADVANCED;

        case MMAPQ_NEXT_STOP:
            return MMAPQ_POLL_STOPPED;

        case MMAPQ_NEXT_RETREAT:
            if (p->current_batch_index > start_idx) {
                p->current_batch_index--;
                return MMAPQ_POLL_RETREATED;
            }
            return MMAPQ_POLL_STOPPED;

        default:
            return MMAPQ_POLL_STOPPED;
    }
}

/* ── Positioning ─────────────────────────────────────────────────────────── */

static int64_t poller_start_index_fn(void *ctx)
{
    return queue_meta_start_index(((MmapqIndexedBatchPoller *)ctx)->queue_meta);
}

/* The error of a failed poller_init: 0 for a queue that does not exist yet. */
static int open_failed(const MmapqIndexedBatchPoller *p)
{
    return mmapqi_open_error(p->init_result);
}

/* A move on a queue that does not exist yet: it is empty, so its start and its
 * end are index 0. poller_init keeps the position when the queue appears. */
static int place_before_open(MmapqIndexedBatchPoller *p)
{
    p->current_batch_index = 0;
    p->placed_before_open = 1;
    return 1;
}

/* MOVE-STATUS-01: the NULL guards of the single-message poller
 * (indexed_poller.c); a NULL handle used to be dereferenced. The closed
 * checks match the single poller only: close frees the handle, so they
 * cannot protect a call made after it (the bindings refuse closed
 * handles themselves). */
int mmapq_indexed_batch_poller_move_to_index(MmapqIndexedBatchPoller *p, int64_t index)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (p->closed) { p->last_error = MMAPQ_ECLOSED; return 0; }
    if (!header_index_in_range(index)) return 0;

    if (!poller_init(p)) {
        p->last_error = open_failed(p);
        if (p->last_error != 0 || index != 0) return 0;
        return place_before_open(p);
    }

    if (index < queue_meta_start_index(p->queue_meta)) return 0;  /* archived */

    if (p->current_batch_index == index) return 1;

    /* Valid at the start index, and at or one past a committed entry. There are
     * no gaps, so the entry before decides: err holds the result of that read,
     * which comes last. If index itself cannot be read, the next poll says so. */
    int err = 0;
    if (index == queue_meta_start_index(p->queue_meta) ||
        mmapqi_header_exists_checked(p->header_acc, &p->header_buf, index, &err) ||
        (index > 0 &&
         mmapqi_header_exists_checked(p->header_acc, &p->header_buf, index - 1, &err))) {
        p->current_batch_index = index;
        return 1;
    }
    /* An archiver may have moved the start index meanwhile, and its files may be
     * gone: at index, the position is valid; past it, index is archived. */
    int64_t start = queue_meta_start_index(p->queue_meta);
    if (index == start) {
        p->current_batch_index = index;
        return 1;
    }
    if (index > start) p->last_error = err;
    return 0;
}

int mmapq_indexed_batch_poller_move_to_end(MmapqIndexedBatchPoller *p)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (p->closed) { p->last_error = MMAPQ_ECLOSED; return 0; }

    if (!poller_init(p)) {
        p->last_error = open_failed(p);
        return p->last_error != 0 ? 0 : place_before_open(p);
    }

    int64_t start = queue_meta_start_index(p->queue_meta);
    int64_t from  = p->current_batch_index > start ? p->current_batch_index : start;

    int err = 0;
    int64_t last = mmapqi_header_search_last_index_checked(
        from, poller_start_index_fn, p,
        p->header_acc, &p->header_buf, p->queue_name, &err);
    if (err != 0) { p->last_error = err; return 0; }

    if (last != HEADER_NULL_INDEX) {
        p->current_batch_index = last + 1;
        return 1;
    }

    /* No entry at from: the queue is empty, or the cursor is already at the
     * end. Never step back: every entry below the cursor was committed, so
     * the end is not before it. */
    start = queue_meta_start_index(p->queue_meta);
    p->current_batch_index = from > start ? from : start;
    return 1;
}

int mmapq_indexed_batch_poller_move_to_last_existing_batch(MmapqIndexedBatchPoller *p)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (p->closed) { p->last_error = MMAPQ_ECLOSED; return 0; }

    if (!poller_init(p)) { p->last_error = open_failed(p); return 0; }

    int64_t start = queue_meta_start_index(p->queue_meta);
    int64_t from  = p->current_batch_index - 1 > start ? p->current_batch_index - 1 : start;

    int err = 0;
    int64_t last = mmapqi_header_search_last_index_checked(
        from, poller_start_index_fn, p,
        p->header_acc, &p->header_buf, p->queue_name, &err);
    if (err != 0) { p->last_error = err; return 0; }
    if (last == HEADER_NULL_INDEX) return 0;

    p->current_batch_index = last;
    return 1;
}

int mmapq_indexed_batch_poller_move_to_start(MmapqIndexedBatchPoller *p)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (p->closed) { p->last_error = MMAPQ_ECLOSED; return 0; }

    if (!poller_init(p)) {
        p->last_error = open_failed(p);
        return p->last_error != 0 ? 0 : place_before_open(p);
    }

    p->current_batch_index = queue_meta_start_index(p->queue_meta);
    return 1;
}

int64_t mmapq_indexed_batch_poller_current_batch_index(const MmapqIndexedBatchPoller *p) { if (p == NULL) return 0; return p->current_batch_index; }
int64_t mmapq_indexed_batch_poller_start_index(MmapqIndexedBatchPoller *p)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (!poller_init(p)) {
        p->last_error = open_failed(p);
        return p->last_error != 0 ? -1 : QUEUE_META_INITIAL_START_INDEX;
    }
    return queue_meta_start_index(p->queue_meta);
}

int mmapq_indexed_batch_poller_exists(MmapqIndexedBatchPoller *p, int64_t batch_index)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (!header_index_in_range(batch_index)) return 0;
    if (!poller_init(p)) { p->last_error = open_failed(p); return 0; }
    if (batch_index < queue_meta_start_index(p->queue_meta)) return 0;

    int err = 0;
    if (mmapqi_header_exists_checked(p->header_acc, &p->header_buf, batch_index, &err)) return 1;
    /* An archiver that passed the index meanwhile may have taken the file away. */
    if (err != 0 && batch_index >= queue_meta_start_index(p->queue_meta)) p->last_error = err;
    return 0;
}

/* ── Error accessor ────────────────────────────────────────────────────────── */

int mmapq_indexed_batch_poller_last_error(const MmapqIndexedBatchPoller *p)
{
    return p == NULL ? 0 : p->last_error;
}

void mmapq_indexed_batch_poller_close(MmapqIndexedBatchPoller *p)
{
    if (!p || p->closed) return;
    p->closed = 1;
    for (int i = 0; i < MAX_APPENDERS; i++) if (p->iterators[i]) { free(p->iterators[i]); p->iterators[i] = NULL; }
    if (p->ro_acc) mmapqi_queue_region_accessor_close(p->ro_acc);
    if (p->queue_meta) mmapqi_queue_meta_close(p->queue_meta);
    free(p->directory);
    free(p->queue_name);
    free(p);
}
