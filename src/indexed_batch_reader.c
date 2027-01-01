#include "indexed_batch_reader.h"
#include "internal/queue_meta.h"
#include "internal/queue_region_accessor.h"
#include "internal/header_reader.h"
#include "internal/header_codec.h"
#include "internal/mmap_assert.h"
#include "internal/test_hooks.h"
#include "internal/regions_ahead.h"
#include "internal/region_ring_accessor.h"
#include "mmap_platform.h"
#include "internal/batch_payload_iterator_internal.h"

#include <stdlib.h>
#include <string.h>

struct MmapqIndexedBatchReader {
    char                *directory;
    char                *queue_name;
    int                  ring_size;
    int                  regions_to_map_ahead;
    uint64_t             timeout_ns;
    MmapqRuntime             *runtime;

    /* Lazy-init */
    QueueMeta           *queue_meta;
    QueueRegionAccessor *ro_acc;
    RegionAccessor      *header_acc;

    /*
     * Reusable buffer — must be a struct member, not a pointer.
     * mmapqi_header_read() and mmapqi_header_search_last_index() take &r->header_buf.
     * Using the context's payload_buf here would be incorrect since
     * mmapq_batch_iterator_init() immediately re-wraps it for payload access.
     */
    Buffer               header_buf;

    /* Reusable iterator storage — owned by this reader, borrowed by the
     * MmapqBatchReadingContext during read calls. Valid only until the next
     * read call on this reader. */
    MmapqBatchPayloadIterator  batch_iterator;

    int64_t cached_last_index;
    int     closed;
    int     meta_init_failed;
    int     init_result;
    int     last_error;       /* MMAPQ_* code from last MMAPQ_BATCH_ENTRY_ERROR, 0 otherwise */
};

static int64_t reader_start_index_fn(void *ctx)
{
    MmapqIndexedBatchReader *r = (MmapqIndexedBatchReader *)ctx;
    if (r->queue_meta == NULL) return QUEUE_META_INITIAL_START_INDEX;
    return queue_meta_start_index(r->queue_meta);
}

static int reader_init(MmapqIndexedBatchReader *r)
{
    if (r->queue_meta != NULL) return 1;
    if (r->meta_init_failed) return 0;

    int rc = mmapqi_queue_meta_open_ro(r->directory, r->queue_name, QUEUE_TYPE_BATCH, &r->queue_meta);
    if (rc != 0) {
        if (mmapqi_meta_init_latches(rc))   /* only ESCHEMA / ECORRUPT are final */
            r->meta_init_failed = 1;
        r->init_result = rc;
        return 0;
    }

    int acc_rc = mmapqi_queue_region_accessor_create_ro(
        r->directory, r->queue_name,
        queue_meta_region_size(r->queue_meta),
        r->ring_size,
        r->regions_to_map_ahead,
        queue_meta_max_file_size(r->queue_meta),
        r->timeout_ns, r->runtime,
        &r->ro_acc);
    if (acc_rc != 0) {
        mmapqi_queue_meta_close(r->queue_meta);
        r->queue_meta = NULL;
        r->init_result = acc_rc;
        return 0;
    }

    r->header_acc = queue_region_accessor_header(r->ro_acc);
    return 1;
}

int mmapq_indexed_batch_reader_create(
    const char *directory,
    const char *queue_name,
    int         ring_size,
    uint64_t    timeout_ns,
    MmapqRuntime    *runtime,
    MmapqIndexedBatchReader **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (directory  == NULL) return MMAPQ_EINVAL;
    if (queue_name == NULL) return MMAPQ_EINVAL;

    MmapqIndexedBatchReader *r = calloc(1, sizeof(MmapqIndexedBatchReader));
    if (r == NULL) return MMAPQ_ENOMEM;

    r->directory            = strdup(directory);
    if (r->directory == NULL) { free(r); return MMAPQ_ENOMEM; }
    r->queue_name           = strdup(queue_name);
    if (r->queue_name == NULL) { free(r->directory); free(r); return MMAPQ_ENOMEM; }
    r->ring_size            = ring_size;
    r->regions_to_map_ahead = mmapqi_default_regions_ahead(ring_size);
    r->timeout_ns           = timeout_ns;
    r->runtime              = runtime;
    r->cached_last_index    = HEADER_NULL_INDEX;
    r->closed               = 0;
    /* meta_init_failed and init_result are zero-initialised by calloc */

    *out = r;
    return 0;
}

void mmapqi_indexed_batch_reader_set_regions_ahead(MmapqIndexedBatchReader *r, int regions_to_map_ahead)
{
    r->regions_to_map_ahead = regions_to_map_ahead;
}

/* Both places an error is kept in: the reader and its iterator. */
static void clear_error(MmapqIndexedBatchReader *r)
{
    r->last_error = 0;
    r->batch_iterator.last_error = 0;
}

static void reader_fill_context(MmapqIndexedBatchReader *r, int64_t index, MmapqBatchReadingContext *ctx)
{
    clear_error(r);
    ctx->index         = index;
    ctx->batch_offset  = -1;
    ctx->message_count = 0;
    ctx->iterator      = NULL;

    if (!reader_init(r)) {
        ctx->status = (r->init_result == MMAPQ_ENOENT
                    || r->init_result == MMAPQ_ENOTREADY)
            ? MMAPQ_BATCH_ENTRY_END_OF_STREAM
            : MMAPQ_BATCH_ENTRY_ERROR;
        if (ctx->status == MMAPQ_BATCH_ENTRY_ERROR) r->last_error = r->init_result;
        return;
    }

    int64_t start = queue_meta_start_index(r->queue_meta);
    if (index < start) {
        ctx->status = MMAPQ_BATCH_ENTRY_ARCHIVED;
        return;
    }
    /* POLL-ARCH-01 pin seam: after the check, before the header read. */
    PRE_READ_SEAM_HOOK(index);

    /*
     * Use the reader's own header_buf, not the r->batch_iterator's
     * payload_buf. The payload_buf is immediately re-wrapped by
     * mmapq_batch_iterator_init for payload access — using it here would
     * corrupt the header read.
     *
     * POLL-ARCH-01: the checked_missing read + failure-path re-check — a
     * failed header read is BATCH_ENTRY_ARCHIVED when start_index moved
     * past the index in the window between the pre-read check above and
     * this read; a MISSING header file below an unmoved start_index is
     * the written frontier — END_OF_STREAM (revised Q6); anything else
     * keeps today's BATCH_ENTRY_ERROR + last_error. Gated on archivable
     * (owner Q3): a non-archivable queue's start_index is fixed at
     * creation, so the gate is an optimisation, not a semantic
     * requirement. MMAPQI_HEADER_FILE_MISSING is internal — never stored
     * in the public last_error.
     */
    uint64_t header;
    int hr = mmapqi_header_read_checked_missing(r->header_acc, &r->header_buf, index, &header);
    if (hr != 0) {
        if (r->queue_meta->archivable &&
            index < queue_meta_start_index(r->queue_meta)) {
            ctx->status = MMAPQ_BATCH_ENTRY_ARCHIVED;
            return;
        }
        if (hr == MMAPQI_HEADER_FILE_MISSING) {
            ctx->status = MMAPQ_BATCH_ENTRY_END_OF_STREAM;
            return;
        }
        r->last_error = hr;
        ctx->status = MMAPQ_BATCH_ENTRY_ERROR;
        return;
    }
    if (header == HEADER_NULL) {
        ctx->status = MMAPQ_BATCH_ENTRY_END_OF_STREAM;
        return;
    }

    uint8_t  appender_id      = header_appender_id(header);
    int64_t  payload_position = header_payload_position(header);

    RegionAccessor *payload_acc =
        mmapqi_queue_region_accessor_payload(r->ro_acc, appender_id);

    r->batch_iterator.queue_name  = r->queue_name;
    r->batch_iterator.payload_acc = payload_acc;

    int32_t message_count = mmapq_batch_iterator_read_message_count(&r->batch_iterator, payload_position);
    if (message_count <= 0) {
        /* POLL-ARCH-01: the re-check runs BEFORE the error decision — a
         * file miss under a committed header maps to MMAPQ_ECORRUPT outside
         * walk mode (mmapqi_committed_wrap_rc), so the code alone cannot
         * tell a reclaim from real corruption; a start_index moved past
         * the index can. Same Q3 gate as the header branch above. */
        if (r->queue_meta->archivable &&
            index < queue_meta_start_index(r->queue_meta)) {
            ctx->status = MMAPQ_BATCH_ENTRY_ARCHIVED;
            return;
        }
        r->last_error = message_count < 0 ? message_count : MMAPQ_ECORRUPT;
        ctx->status = MMAPQ_BATCH_ENTRY_ERROR;
        return;
    }

    mmapq_batch_iterator_init(&r->batch_iterator, payload_position, message_count, 0);
    ctx->iterator = &r->batch_iterator;

    ctx->batch_offset  = payload_position;
    ctx->message_count = message_count;
    ctx->appender_id   = appender_id;
    ctx->status        = MMAPQ_BATCH_ENTRY_AVAILABLE;
}

MmapqBatchReadingContext *mmapq_indexed_batch_reader_read(
    MmapqIndexedBatchReader  *r,
    int64_t              index,
    MmapqBatchReadingContext *ctx)
{
    if (r == NULL)   return NULL;
    if (ctx == NULL) return NULL;
    if (r->closed)   { r->last_error = MMAPQ_ECLOSED; ctx->status = MMAPQ_BATCH_ENTRY_ERROR; return ctx; }
    if (!header_index_in_range(index)) { r->last_error = MMAPQ_EINVAL; ctx->status = MMAPQ_BATCH_ENTRY_ERROR; return ctx; }

    reader_fill_context(r, index, ctx);
    return ctx;
}

MmapqBatchReadingContext *mmapq_indexed_batch_reader_read_first(
    MmapqIndexedBatchReader  *r,
    MmapqBatchReadingContext *ctx)
{
    if (r == NULL)   return NULL;
    if (ctx == NULL) return NULL;
    if (r->closed)   { r->last_error = MMAPQ_ECLOSED; ctx->status = MMAPQ_BATCH_ENTRY_ERROR; return ctx; }

    int64_t start = reader_init(r)
        ? queue_meta_start_index(r->queue_meta)
        : QUEUE_META_INITIAL_START_INDEX;

    reader_fill_context(r, start, ctx);
    return ctx;
}

MmapqBatchReadingContext *mmapq_indexed_batch_reader_read_last(
    MmapqIndexedBatchReader  *r,
    MmapqBatchReadingContext *ctx)
{
    if (r == NULL)   return NULL;
    if (ctx == NULL) return NULL;
    if (r->closed)   { r->last_error = MMAPQ_ECLOSED; ctx->status = MMAPQ_BATCH_ENTRY_ERROR; return ctx; }

    int64_t last = mmapq_indexed_batch_reader_last_index(r);
    if (last == HEADER_NULL_INDEX) {
        ctx->index         = HEADER_NULL_INDEX;
        ctx->batch_offset  = -1;
        ctx->message_count = 0;
        ctx->iterator      = NULL;
        ctx->status = r->last_error != 0
            ? MMAPQ_BATCH_ENTRY_ERROR : MMAPQ_BATCH_ENTRY_END_OF_STREAM;
        return ctx;
    }

    reader_fill_context(r, last, ctx);
    return ctx;
}

int64_t mmapq_indexed_batch_reader_last_index(MmapqIndexedBatchReader *r)
{
    if (r == NULL)  return HEADER_NULL_INDEX;
    clear_error(r);
    if (r->closed) { r->last_error = MMAPQ_ECLOSED; return HEADER_NULL_INDEX; }

    if (!reader_init(r)) { r->last_error = mmapqi_open_error(r->init_result); return HEADER_NULL_INDEX; }

    int64_t from = r->cached_last_index == HEADER_NULL_INDEX
        ? queue_meta_start_index(r->queue_meta)
        : r->cached_last_index;

    int64_t last = mmapqi_header_search_last_index_checked(
        from, reader_start_index_fn, r,
        r->header_acc, &r->header_buf, r->queue_name, &r->last_error);
    if (r->last_error != 0) return HEADER_NULL_INDEX;

    if (last != HEADER_NULL_INDEX) {
        r->cached_last_index = last;
    }

    return r->cached_last_index;
}

int64_t mmapq_indexed_batch_reader_start_index(MmapqIndexedBatchReader *r)
{
    if (r == NULL) return QUEUE_META_INITIAL_START_INDEX;
    clear_error(r);
    if (!reader_init(r)) {
        r->last_error = mmapqi_open_error(r->init_result);
        return r->last_error != 0 ? -1 : QUEUE_META_INITIAL_START_INDEX;
    }
    return queue_meta_start_index(r->queue_meta);
}

MmapqBatchEntryStatus mmapq_indexed_batch_reader_entry_status(MmapqIndexedBatchReader *r, int64_t index)
{
    if (r == NULL)  return MMAPQ_BATCH_ENTRY_ERROR;
    clear_error(r);
    if (r->closed)  { r->last_error = MMAPQ_ECLOSED; return MMAPQ_BATCH_ENTRY_ERROR; }

    if (!reader_init(r)) {
        r->last_error = mmapqi_open_error(r->init_result);
        return r->last_error != 0 ? MMAPQ_BATCH_ENTRY_ERROR : MMAPQ_BATCH_ENTRY_END_OF_STREAM;
    }
    /* Only the upper bound is rejected; a negative index keeps the legacy
     * fall-through to ARCHIVED below. Above MMAPQI_MAX_INDEX the header
     * position would alias an already-written slot. */
    if (index > MMAPQI_MAX_INDEX) { r->last_error = MMAPQ_EINVAL; return MMAPQ_BATCH_ENTRY_ERROR; }
    if (index < queue_meta_start_index(r->queue_meta)) return MMAPQ_BATCH_ENTRY_ARCHIVED;
    /* POLL-ARCH-01 pin seam: after the check, before the header read. */
    PRE_READ_SEAM_HOOK(index);

    /* POLL-ARCH-01 (owner ACCEPTED Q1): the checked read, so a header
     * mapping timeout surfaces BATCH_ENTRY_ERROR + last_error instead of
     * collapsing to END_OF_STREAM (the enum comment at
     * include/indexed_batch_reader.h is now true), plus the failure-path
     * start_index re-check: moved past the index → ARCHIVED; a MISSING
     * header file below an unmoved start_index stays END_OF_STREAM
     * (revised Q6). last_error is set only on the error branch, exactly
     * as before; the internal MMAPQI_HEADER_FILE_MISSING never reaches
     * it. has_entry is unchanged: false for EOS, ERROR and ARCHIVED
     * alike. */
    uint64_t header;
    int hr = mmapqi_header_read_checked_missing(r->header_acc, &r->header_buf, index, &header);
    if (hr != 0) {
        if (r->queue_meta->archivable &&
            index < queue_meta_start_index(r->queue_meta)) {
            return MMAPQ_BATCH_ENTRY_ARCHIVED;
        }
        if (hr == MMAPQI_HEADER_FILE_MISSING) {
            return MMAPQ_BATCH_ENTRY_END_OF_STREAM;
        }
        r->last_error = hr;
        return MMAPQ_BATCH_ENTRY_ERROR;
    }
    return header != HEADER_NULL ? MMAPQ_BATCH_ENTRY_AVAILABLE : MMAPQ_BATCH_ENTRY_END_OF_STREAM;
}

/* ── Error accessor ────────────────────────────────────────────────────────── */

int mmapq_indexed_batch_reader_last_error(const MmapqIndexedBatchReader *r)
{
    if (r == NULL) return 0;
    return r->last_error != 0 ? r->last_error : r->batch_iterator.last_error;
}

/* ── Accessors ─────────────────────────────────────────────────────────────── */

QueueMeta *mmapqi_indexed_batch_reader_queue_meta(MmapqIndexedBatchReader *r)
{
    if (r == NULL) return NULL;
    if (!reader_init(r)) { r->last_error = r->init_result; return NULL; }
    return r->queue_meta;
}

void mmapq_indexed_batch_reader_close(MmapqIndexedBatchReader *r)
{
    if (r == NULL || r->closed) return;
    r->closed = 1;

    if (r->ro_acc != NULL) {
        mmapqi_queue_region_accessor_close(r->ro_acc);
        r->ro_acc = NULL;
    }
    if (r->queue_meta != NULL) {
        mmapqi_queue_meta_close(r->queue_meta);
        r->queue_meta = NULL;
    }

    free(r->directory);
    free(r->queue_name);
    free(r);
}
