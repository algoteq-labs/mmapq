/*
 * regions_ahead.h — hands a queue's regions_to_map_ahead to its participants.
 *
 * The public factories of appenders, pollers and readers have no such
 * parameter: they use the default for their ring size. A queue has one, and
 * creates its participants through these. The queue has checked the value
 * (0 .. mmapqi_max_regions_ahead).
 */
#ifndef REGIONS_AHEAD_H
#define REGIONS_AHEAD_H

#include "../../include/indexed_appender.h"
#include "../../include/indexed_poller.h"
#include "../../include/indexed_reader.h"
#include "../../include/indexed_batch_appender.h"
#include "../../include/indexed_batch_poller.h"
#include "../../include/indexed_batch_reader.h"

/* As mmapq_indexed_appender_create (appender_id < 0: the next free ID) and
 * _create_with_id. */
int mmapqi_indexed_appender_create_ahead(
    const char *directory, const char *queue_name, int32_t region_size, int ring_size,
    int regions_to_map_ahead, int64_t max_file_size, uint64_t timeout_ns, int archivable,
    MmapqRuntime *runtime, int appender_id, int64_t start_index, MmapqIndexedAppender **out);
int mmapqi_indexed_batch_appender_create_ahead(
    const char *directory, const char *queue_name, int32_t region_size, int ring_size,
    int regions_to_map_ahead, int64_t max_file_size, uint64_t timeout_ns, int archivable,
    MmapqRuntime *runtime, int appender_id, int64_t start_index, MmapqIndexedBatchAppender **out);

/* Pollers and readers map on their first use: call these before it. */
void mmapqi_indexed_poller_set_regions_ahead(MmapqIndexedPoller *p, int regions_to_map_ahead);
void mmapqi_indexed_reader_set_regions_ahead(MmapqIndexedReader *r, int regions_to_map_ahead);
void mmapqi_indexed_batch_poller_set_regions_ahead(MmapqIndexedBatchPoller *p, int regions_to_map_ahead);
void mmapqi_indexed_batch_reader_set_regions_ahead(MmapqIndexedBatchReader *r, int regions_to_map_ahead);

#endif /* REGIONS_AHEAD_H */
