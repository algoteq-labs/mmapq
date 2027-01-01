#include "indexed_poller.h"
#include "internal/queue_meta.h"
#include "internal/queue_region_accessor.h"
#include "internal/header_reader.h"
#include "internal/header_codec.h"
#include "internal/mmap_assert.h"
#include "internal/test_hooks.h"
#include "internal/regions_ahead.h"
#include "internal/region_ring_accessor.h"
#include "mmap_platform.h"

#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>

/* ── Internal state ──────────────────────────────────────────────────────── */

struct MmapqIndexedPoller {
    char                *directory;
    char                *queue_name;
    int                  ring_size;
    int                  regions_to_map_ahead;
    uint64_t             timeout_ns;
    MmapqRuntime             *runtime;

    /* Lazy-init state */
    QueueMeta           *queue_meta;
    QueueRegionAccessor *ro_acc;
    RegionAccessor      *header_acc;

    /* Cursor */
    int64_t current_index;

    /* Reusable buffers */
    Buffer header_buf;
    Buffer payload_buf;

    int closed;
    int meta_init_failed;
    int init_result;
    int last_error;       /* MMAPQ_* code of the last failed call, 0 otherwise */
    int placed_before_open; /* a move succeeded before the queue existed */
};

/* ── Start index supplier ────────────────────────────────────────────────── */

static int64_t poller_start_index_fn(void *ctx)
{
    MmapqIndexedPoller *p = (MmapqIndexedPoller *)ctx;
    if (p->queue_meta == NULL) return QUEUE_META_INITIAL_START_INDEX;
    return queue_meta_start_index(p->queue_meta);
}

/* ── Lazy init ───────────────────────────────────────────────────────────── */

static int poller_init(MmapqIndexedPoller *p)
{
    if (p->queue_meta != NULL) return 1;
    if (p->meta_init_failed) return 0;

    int rc = mmapqi_queue_meta_open_ro(p->directory, p->queue_name, QUEUE_TYPE_NORMAL, &p->queue_meta);
    if (rc != 0) {
        if (mmapqi_meta_init_latches(rc))   /* only ESCHEMA / ECORRUPT are final */
            p->meta_init_failed = 1;
        p->init_result = rc;
        return 0;
    }

    int acc_rc = mmapqi_queue_region_accessor_create_ro(
        p->directory, p->queue_name,
        queue_meta_region_size(p->queue_meta),
        p->ring_size,
        p->regions_to_map_ahead,
        queue_meta_max_file_size(p->queue_meta),
        p->timeout_ns, p->runtime,
        &p->ro_acc);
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
        p->current_index = queue_meta_start_index(p->queue_meta);

    return 1;
}

/* ── Factory ─────────────────────────────────────────────────────────────── */

int mmapq_indexed_poller_create(
    const char *directory,
    const char *queue_name,
    int         ring_size,
    uint64_t    timeout_ns,
    MmapqRuntime    *runtime,
    MmapqIndexedPoller **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (directory  == NULL) return MMAPQ_EINVAL;
    if (queue_name == NULL) return MMAPQ_EINVAL;

    MmapqIndexedPoller *p = calloc(1, sizeof(MmapqIndexedPoller));
    if (p == NULL) return MMAPQ_ENOMEM;

    p->directory           = strdup(directory);
    if (p->directory == NULL) { free(p); return MMAPQ_ENOMEM; }
    p->queue_name          = strdup(queue_name);
    if (p->queue_name == NULL) { free(p->directory); free(p); return MMAPQ_ENOMEM; }
    p->ring_size           = ring_size;
    p->regions_to_map_ahead = mmapqi_default_regions_ahead(ring_size);
    p->timeout_ns          = timeout_ns;
    p->runtime             = runtime;
    p->current_index       = QUEUE_META_INITIAL_START_INDEX;
    p->closed              = 0;
    /* meta_init_failed and init_result are zero-initialised by calloc */

    *out = p;
    return 0;
}

void mmapqi_indexed_poller_set_regions_ahead(MmapqIndexedPoller *p, int regions_to_map_ahead)
{
    p->regions_to_map_ahead = regions_to_map_ahead;
}

/* ── mmapq_indexed_poller_poll ─────────────────────────────────────────────────── */

MmapqPollResult mmapq_indexed_poller_poll(
    MmapqIndexedPoller *p,
    MmapqMessageHandler handler,
    void          *ctx)
{
    if (p == NULL)    return MMAPQ_POLL_ERROR;
    p->last_error = 0;
    if (p->closed)    { p->last_error = MMAPQ_ECLOSED; return MMAPQ_POLL_ERROR; }
    if (handler == NULL) { p->last_error = MMAPQ_EINVAL; return MMAPQ_POLL_ERROR; }

    if (!poller_init(p)) {
        if (p->init_result == MMAPQ_ENOENT || p->init_result == MMAPQ_ENOTREADY)
            return MMAPQ_POLL_END_OF_STREAM;
        p->last_error = p->init_result;
        return MMAPQ_POLL_ERROR;
    }

    /*
     * Optimisation: a non-archivable queue's start_index is fixed at
     * creation (it may be non-zero, e.g. a PRESERVE-mode transfer
     * destination), so for them this check reads a value that never
     * moves — caching it saves overhead in the hot loop.
     */
    if (p->queue_meta->archivable) {
        int64_t start_index = queue_meta_start_index(p->queue_meta);
        if (p->current_index < start_index) {
            return MMAPQ_POLL_ARCHIVED;
        }
        /* POLL-ARCH-01 pin seam: after the check, before the header read. */
        PRE_READ_SEAM_HOOK(p->current_index);
    }

    /* Read header at current index — sequential wrap to trigger premap.
     * A mapping timeout is MMAPQ_POLL_ERROR + last_error ETIMEDOUT, exactly
     * like the payload wrap below (CAND-17),
     * UNLESS start_index moved past the cursor in the window between the
     * pre-read check above and this read — then the answer is ARCHIVED
     * (POLL-ARCH-01): the archiver reclaims a header file only once
     * start_index is past every index in it, so a moved start_index is the
     * proof the entry was archived, not a timeout. A MISSING header file
     * below an unmoved start_index is the written frontier (the next
     * region not yet created/grown) — END_OF_STREAM, as an unwritten slot
     * is (revised Q6). The cursor does not advance on any failure. herr
     * stays 0 unless wrap() itself failed — a successful wrap of an
     * unwritten slot does not touch it. */
    int herr = 0;
    uint64_t header = mmapqi_header_read_sequential(p->header_acc, &p->header_buf,
                                                    p->current_index, &herr);

    if (header == HEADER_NULL) {
        if (herr != 0) {
            /* POLL-ARCH-01 failure-path re-check. Gated on archivable
             * (owner Q3): a non-archivable queue's start_index is fixed
             * at creation, so the gate is an optimisation, not a semantic
             * requirement — the load would read the same value. */
            if (p->queue_meta->archivable &&
                p->current_index < queue_meta_start_index(p->queue_meta)) {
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

    /* Prefetch the next header slot (512 bytes ahead due to vertical walk) */
    __builtin_prefetch(p->header_buf.data + 512, 0, 3);

    /* Decode and read payload */
    uint8_t  appender_id     = header_appender_id(header);
    int64_t  payload_position = header_payload_position(header);

    RegionAccessor *payload_acc =
        mmapqi_queue_region_accessor_payload(p->ro_acc, appender_id);

    WrapResult r = region_accessor_wrap(payload_acc, payload_position, &p->payload_buf);
    if (r != WRAP_SUCCESS) {
        /* POLL-ARCH-01 failure-path re-check (the soak's path: a reclaimed
         * payload file). Same gate and reasoning as the header branch
         * above (Q3 comment). Not reclaimed: a mapping timeout is
         * ERROR + ETIMEDOUT; a missing or short payload file under a
         * committed header is CORRUPT + ECORRUPT, as on the batch path
         * (mmapqi_committed_wrap_rc). */
        if (p->queue_meta->archivable &&
            p->current_index < queue_meta_start_index(p->queue_meta)) {
            return MMAPQ_POLL_ARCHIVED;
        }
        p->last_error = mmapqi_committed_wrap_rc(r);
        return p->last_error == MMAPQ_ECORRUPT ? MMAPQ_POLL_CORRUPT : MMAPQ_POLL_ERROR;
    }

    if (p->payload_buf.capacity <= PAYLOAD_LENGTH_SIZE) {
        p->last_error = MMAPQ_ECORRUPT;
        return MMAPQ_POLL_CORRUPT;
    }
    int32_t length;
    memcpy(&length, p->payload_buf.data + PAYLOAD_LENGTH_OFFSET, sizeof(int32_t));

    if (length <= 0 || length > p->payload_buf.capacity - PAYLOAD_LENGTH_SIZE) { p->last_error = MMAPQ_ECORRUPT; return MMAPQ_POLL_CORRUPT; }

    const void *data = p->payload_buf.data + PAYLOAD_DATA_OFFSET;

    /* Call handler */
    MmapqNextMove directive =
        handler(p->current_index, appender_id, data, length, ctx);

    /* Apply directive */
    switch (directive) {
    case MMAPQ_NEXT_ADVANCE:
        p->current_index++;
        return MMAPQ_POLL_ADVANCED;

    case MMAPQ_NEXT_RETREAT: {
        int64_t start_index = queue_meta_start_index(p->queue_meta);
        if (p->current_index > start_index) {
            p->current_index--;
            return MMAPQ_POLL_RETREATED;
        }
        return MMAPQ_POLL_STOPPED;
    }

    case MMAPQ_NEXT_STOP:
        return MMAPQ_POLL_STOPPED;

    default:
        MMAP_ASSERT(0, "mmapq_indexed_poller_poll: unknown handler directive");
        return MMAPQ_POLL_STOPPED;
    }
}

/* ── Cursor positioning ──────────────────────────────────────────────────── */

/* The error of a failed poller_init: 0 for a queue that does not exist yet. */
static int open_failed(const MmapqIndexedPoller *p)
{
    return mmapqi_open_error(p->init_result);
}

/* A move on a queue that does not exist yet: it is empty, so its start and its
 * end are index 0. poller_init keeps the position when the queue appears. */
static int place_before_open(MmapqIndexedPoller *p)
{
    p->current_index = 0;
    p->placed_before_open = 1;
    return 1;
}

int mmapq_indexed_poller_move_to_index(MmapqIndexedPoller *p, int64_t index)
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

    /* Valid at the start index, and at or one past a committed entry. There are
     * no gaps, so the entry before decides: err holds the result of that read,
     * which comes last. If index itself cannot be read, the next poll says so. */
    int err = 0;
    if (index == queue_meta_start_index(p->queue_meta) ||
        mmapqi_header_exists_checked(p->header_acc, &p->header_buf, index, &err) ||
        (index > 0 &&
         mmapqi_header_exists_checked(p->header_acc, &p->header_buf, index - 1, &err))) {
        p->current_index = index;
        return 1;
    }
    /* An archiver may have moved the start index meanwhile, and its files may be
     * gone: at index, the position is valid; past it, index is archived. */
    int64_t start = queue_meta_start_index(p->queue_meta);
    if (index == start) {
        p->current_index = index;
        return 1;
    }
    if (index > start) p->last_error = err;
    return 0;
}

int mmapq_indexed_poller_move_to_end(MmapqIndexedPoller *p)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (p->closed) { p->last_error = MMAPQ_ECLOSED; return 0; }

    if (!poller_init(p)) {
        p->last_error = open_failed(p);
        return p->last_error != 0 ? 0 : place_before_open(p);
    }

    int64_t start = queue_meta_start_index(p->queue_meta);
    int64_t from  = p->current_index > start ? p->current_index : start;

    int err = 0;
    int64_t last = mmapqi_header_search_last_index_checked(
        from, poller_start_index_fn, p,
        p->header_acc, &p->header_buf, p->queue_name, &err);
    if (err != 0) { p->last_error = err; return 0; }

    if (last != HEADER_NULL_INDEX) {
        p->current_index = last + 1;
        return 1;
    }

    /* No entry at from: the queue is empty, or the cursor is already at the
     * end. Never step back: every entry below the cursor was committed, so
     * the end is not before it. */
    start = queue_meta_start_index(p->queue_meta);
    p->current_index = from > start ? from : start;
    return 1;
}

int mmapq_indexed_poller_move_to_last(MmapqIndexedPoller *p)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (p->closed) { p->last_error = MMAPQ_ECLOSED; return 0; }

    if (!poller_init(p)) { p->last_error = open_failed(p); return 0; }

    int64_t start = queue_meta_start_index(p->queue_meta);
    int64_t from  = p->current_index - 1 > start ? p->current_index - 1 : start;

    int err = 0;
    int64_t last = mmapqi_header_search_last_index_checked(
        from, poller_start_index_fn, p,
        p->header_acc, &p->header_buf, p->queue_name, &err);
    if (err != 0) { p->last_error = err; return 0; }
    if (last == HEADER_NULL_INDEX) return 0;

    p->current_index = last;
    return 1;
}

int mmapq_indexed_poller_move_to_start(MmapqIndexedPoller *p)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (p->closed) { p->last_error = MMAPQ_ECLOSED; return 0; }

    if (!poller_init(p)) {
        p->last_error = open_failed(p);
        return p->last_error != 0 ? 0 : place_before_open(p);
    }

    p->current_index = queue_meta_start_index(p->queue_meta);
    return 1;
}

/* ── Metadata ─────────────────────────────────────────────────────────────── */

int64_t mmapq_indexed_poller_current_index(const MmapqIndexedPoller *p)
{
    if (p == NULL) return 0;
    return p->current_index;
}

int64_t mmapq_indexed_poller_start_index(MmapqIndexedPoller *p)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (!poller_init(p)) {
        p->last_error = open_failed(p);
        return p->last_error != 0 ? -1 : QUEUE_META_INITIAL_START_INDEX;
    }
    return queue_meta_start_index(p->queue_meta);
}

int mmapq_indexed_poller_exists(MmapqIndexedPoller *p, int64_t index)
{
    if (p == NULL) return 0;
    p->last_error = 0;
    if (!header_index_in_range(index)) return 0;
    if (!poller_init(p)) { p->last_error = open_failed(p); return 0; }
    if (index < queue_meta_start_index(p->queue_meta)) return 0;

    int err = 0;
    if (mmapqi_header_exists_checked(p->header_acc, &p->header_buf, index, &err)) return 1;
    /* An archiver that passed the index meanwhile may have taken the file away. */
    if (err != 0 && index >= queue_meta_start_index(p->queue_meta)) p->last_error = err;
    return 0;
}

/* ── Error accessor ────────────────────────────────────────────────────────── */

int mmapq_indexed_poller_last_error(const MmapqIndexedPoller *p)
{
    return p == NULL ? 0 : p->last_error;
}

/* ── mmapq_indexed_poller_close ────────────────────────────────────────────────── */

void mmapq_indexed_poller_close(MmapqIndexedPoller *p)
{
    if (p == NULL || p->closed) return;
    p->closed = 1;

    if (p->ro_acc != NULL) {
        mmapqi_queue_region_accessor_close(p->ro_acc);
        p->ro_acc = NULL;
    }
    if (p->queue_meta != NULL) {
        mmapqi_queue_meta_close(p->queue_meta);
        p->queue_meta = NULL;
    }

    free(p->directory);
    free(p->queue_name);
    free(p);
}
