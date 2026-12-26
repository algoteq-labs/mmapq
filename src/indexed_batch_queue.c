#include "indexed_batch_queue.h"
#include "indexed_batch_reader.h"
#include "indexed_batch_archiver.h"
#include "indexed_queue.h"
#include "internal/regions_ahead.h"
#include "internal/region_ring_accessor.h"
#include "mmap_platform.h"
#include "internal/mmap_assert.h"
#include "internal/header_codec.h"
#include "internal/platform_internal.h"
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <errno.h>

struct MmapqIndexedBatchQueue {
    char    *directory;
    char    *queue_name;
    int32_t  region_size;
    int      ring_size;
    int      regions_to_map_ahead;
    int64_t  max_file_size;
    int64_t  start_index;
    int      archivable;
    uint64_t timeout_ns;
    MmapqRuntime *write_runtime;
    MmapqRuntime *read_runtime;

    int        closed;
};

static int create_queue_directory(const char *directory, const char *queue_name)
{
    char path[4096];
    snprintf(path, sizeof(path), "%s/%s", directory, queue_name);

    /* EEXIST is fine — the directory already exists. A missing base
     * directory is MMAPQ_ENOENT; any other failure is permanent or
     * transient by errno (mmapqi_fs_errno_rc), never a bare -1. */
    if (mkdir(path, 0775) != 0 && errno != EEXIST) {
        return mmapqi_fs_errno_rc(errno);
    }
    return 0;
}

int mmapq_indexed_batch_queue_create(
    const char *directory,
    const char *queue_name,
    int32_t     region_size,
    int         ring_size,
    int         regions_to_map_ahead,
    int64_t     max_file_size,
    int64_t     start_index,
    uint64_t    timeout_ns,
    int         archivable,
    MmapqRuntime    *write_runtime,
    MmapqRuntime    *read_runtime,
    MmapqIndexedBatchQueue **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (directory  == NULL) return MMAPQ_EINVAL;
    if (queue_name == NULL) return MMAPQ_EINVAL;
    if (region_size <= 0) return MMAPQ_EINVAL;
    if ((region_size & (region_size - 1)) != 0) return MMAPQ_EINVAL;
    /* CAND-38 geometry rule — see mmapq_indexed_queue_create. */
    if (region_size % MMAPQI_HEADER_BLOCK_BYTES != 0) return MMAPQ_EINVAL;
    if (region_size % mmapqi_page_size() != 0) return MMAPQ_EINVAL;
    if (ring_size <= 0) return MMAPQ_EINVAL;
    if ((ring_size & (ring_size - 1)) != 0) return MMAPQ_EINVAL;
    if (ring_size < mmapq_min_ring_size(region_size)) return MMAPQ_EINVAL;
    if (regions_to_map_ahead < 0) return MMAPQ_EINVAL;
    if (regions_to_map_ahead > mmapqi_max_regions_ahead(ring_size)) return MMAPQ_EINVAL;
    if (max_file_size <= 0) return MMAPQ_EINVAL;
    if (max_file_size % region_size != 0) return MMAPQ_EINVAL;
    /* Explicit though implied today — reclaim's contiguity assumption
     * depends on it (see mmapq_indexed_queue_create). */
    if (max_file_size % MMAPQI_HEADER_BLOCK_BYTES != 0) return MMAPQ_EINVAL;
    if (!header_index_in_range(start_index)) return MMAPQ_EINVAL;

    MmapqIndexedBatchQueue *q = calloc(1, sizeof(MmapqIndexedBatchQueue));
    if (q == NULL) return MMAPQ_ENOMEM;

    q->directory = strdup(directory);
    if (q->directory == NULL) { free(q); return MMAPQ_ENOMEM; }
    q->queue_name = strdup(queue_name);
    if (q->queue_name == NULL) { free(q->directory); free(q); return MMAPQ_ENOMEM; }

    q->region_size          = region_size;
    q->ring_size            = ring_size;
    q->regions_to_map_ahead = regions_to_map_ahead;
    q->max_file_size        = max_file_size;
    q->start_index          = start_index;
    q->archivable           = archivable;
    q->timeout_ns           = timeout_ns;
    q->write_runtime        = write_runtime;
    q->read_runtime         = read_runtime;
    q->closed               = 0;

    *out = q;
    return 0;
}

int mmapq_indexed_batch_queue_create_default(
    const char *directory,
    const char *queue_name,
    MmapqRuntime    *write_runtime,
    MmapqRuntime    *read_runtime,
    MmapqIndexedBatchQueue **out)
{
    return mmapq_indexed_batch_queue_create(
        directory, queue_name,
        MMAPQ_INDEXED_QUEUE_DEFAULT_REGION_SIZE,
        MMAPQ_INDEXED_QUEUE_DEFAULT_RING_SIZE,
        MMAPQ_INDEXED_QUEUE_DEFAULT_REGIONS_TO_MAP_AHEAD,
        MMAPQ_INDEXED_QUEUE_DEFAULT_MAX_FILE_SIZE,
        0,
        MMAPQ_INDEXED_QUEUE_DEFAULT_TIMEOUT_NS,
        0,
        write_runtime, read_runtime, out);
}

int mmapq_indexed_batch_queue_create_appender(
    MmapqIndexedBatchQueue *q, MmapqIndexedBatchAppender **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (q == NULL) return MMAPQ_EINVAL;
    if (q->closed) return MMAPQ_ECLOSED;
    int drc = create_queue_directory(q->directory, q->queue_name);
    if (drc != 0) return drc;
    return mmapqi_indexed_batch_appender_create_ahead(
        q->directory, q->queue_name,
        q->region_size, q->ring_size, q->regions_to_map_ahead,
        q->max_file_size, q->timeout_ns,
        q->archivable, q->write_runtime, -1,
        q->start_index, out);
}

int mmapq_indexed_batch_queue_create_appender_with_id(
    MmapqIndexedBatchQueue *q, uint8_t appender_id, MmapqIndexedBatchAppender **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (q == NULL) return MMAPQ_EINVAL;
    if (q->closed) return MMAPQ_ECLOSED;
    int drc = create_queue_directory(q->directory, q->queue_name);
    if (drc != 0) return drc;
    return mmapqi_indexed_batch_appender_create_ahead(
        q->directory, q->queue_name,
        q->region_size, q->ring_size, q->regions_to_map_ahead,
        q->max_file_size, q->timeout_ns,
        q->archivable, q->write_runtime, appender_id,
        q->start_index, out);
}

int mmapq_indexed_batch_queue_create_poller(
    MmapqIndexedBatchQueue *q, MmapqIndexedBatchPoller **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (q == NULL) return MMAPQ_EINVAL;
    if (q->closed) return MMAPQ_ECLOSED;
    int rc = mmapq_indexed_batch_poller_create(q->directory, q->queue_name,
        q->ring_size, q->timeout_ns, q->read_runtime, out);
    if (rc == 0) mmapqi_indexed_batch_poller_set_regions_ahead(*out, q->regions_to_map_ahead);
    return rc;
}

int mmapq_indexed_batch_queue_create_reader(
    MmapqIndexedBatchQueue *q, MmapqIndexedBatchReader **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (q == NULL) return MMAPQ_EINVAL;
    if (q->closed) return MMAPQ_ECLOSED;
    int rc = mmapq_indexed_batch_reader_create(q->directory, q->queue_name,
        q->ring_size, q->timeout_ns, q->read_runtime, out);
    if (rc == 0) mmapqi_indexed_batch_reader_set_regions_ahead(*out, q->regions_to_map_ahead);
    return rc;
}

int mmapq_indexed_batch_queue_create_archiver(
    MmapqIndexedBatchQueue *q, MmapqIndexedBatchArchiver **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (q == NULL) return MMAPQ_EINVAL;
    if (q->closed) return MMAPQ_ECLOSED;
    return mmapq_indexed_batch_archiver_create(
        q->directory, q->queue_name, q->ring_size, q->read_runtime, out);
}

void mmapq_indexed_batch_queue_close(MmapqIndexedBatchQueue *q)
{
    if (!q || q->closed) return;
    q->closed = 1;
    free(q->directory);
    free(q->queue_name);
    free(q);
}
