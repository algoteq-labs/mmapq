#ifndef MMAPQ_INDEXED_BATCH_QUEUE_H
#define MMAPQ_INDEXED_BATCH_QUEUE_H

#include <stdint.h>
#include "indexed_batch_appender.h"
#include "indexed_batch_poller.h"
#include "indexed_batch_reader.h"
#include "indexed_batch_archiver.h"
#include "runtime.h"

/**
 * MmapqIndexedBatchQueue — factory and lifecycle owner for an indexed batch queue.
 *
 * A batch queue stores ordered sequences of batches, each containing one or
 * more messages. It is the top-level object from which appenders, pollers,
 * and readers are created.
 * The factory holds immutable creation preferences and runtime pointers, with
 * no metadata mapping. Participant creation may run concurrently; close must
 * not overlap any factory call.
 *
 * Separate runtimes may be specified for the write side (appender) and the
 * read side (pollers, readers), allowing independent background mapper threads
 * with different core pinning. Passing the same runtime for both is valid.
 *
 * The queue does not own the appenders/pollers/readers it creates — each must
 * be closed independently before or after closing the queue.
 *
 */

typedef struct MmapqIndexedBatchQueue MmapqIndexedBatchQueue;

/* ── Factory ─────────────────────────────────────────────────────────────── */

/**
 * Create an indexed batch queue with explicit parameters.
 *
 * If the queue already exists on disk, the on-disk configuration (region_size,
 * max_file_size, start_index) is authoritative and the corresponding arguments
 * are ignored. The queue meta file is always the source of truth.
 *
 * directory:          path to the directory for queue files
 * queue_name:         logical name of the queue
 * region_size:        payload region size in bytes: power of 2 and a
 *                     multiple of 32 KB (one transposed header block), and a
 *                     multiple of the OS page size (CAND-38 geometry rule —
 *                     see mmapq_indexed_queue_create)
 * ring_size:          number of simultaneously mapped regions
 * regions_to_map_ahead: how many regions the runtime threads prepare ahead,
 *                     0 to ring_size - 2 (see mmapq_indexed_queue_create)
 * max_file_size:      maximum size of a single rolled payload file (a
 *                     multiple of region_size, therefore of the 32 KB
 *                     header block)
 * start_index:        initial batch index (typically 0; must be in
 *                     [0, 2^56 - 1])
 * timeout_ns:         region-mapping timeout in nanoseconds
 * archivable:         1 to create archivable queue (0 = default, not archivable)
 * write_runtime:      background mapper runtime for the appender side
 * read_runtime:       background mapper runtime for the poller/reader side
 * out:                on success, set to the new queue
 * Returns: 0 on success, or an MMAPQ_* error code
 */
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
    MmapqIndexedBatchQueue **out);

/**
 * Create an indexed batch queue with default parameters.
 *
 * Uses INDEXED_QUEUE_DEFAULT_* constants from indexed_queue.h for
 * region_size, ring_size, regions_to_map_ahead, max_file_size, and timeout_ns.
 * start_index is 0.
 *
 * directory:    path to the directory for queue files
 * queue_name:   logical name of the queue
 * write_runtime: background mapper runtime for the appender side
 * read_runtime: background mapper runtime for the poller/reader side
 * out:          on success, set to the new queue
 * Returns: 0 on success, or an MMAPQ_* error code
 */
int mmapq_indexed_batch_queue_create_default(
    const char *directory,
    const char *queue_name,
    MmapqRuntime    *write_runtime,
    MmapqRuntime    *read_runtime,
    MmapqIndexedBatchQueue **out);

/* ── Component factories ─────────────────────────────────────────────────── */

/**
 * Create a batch appender on the write side of this queue.
 *
 * Uses the queue's write_runtime for background region mapping.
 * The appender must be closed independently with mmapq_indexed_batch_appender_close().
 *
 * q:   the queue (must not be closed)
 * out: on success, set to the new appender
 * Returns: 0 on success, or an MMAPQ_* error code
 */
int mmapq_indexed_batch_queue_create_appender(
    MmapqIndexedBatchQueue *q, MmapqIndexedBatchAppender **out);

/**
 * Create a batch appender with a specific appender ID.
 *
 * Acquires the given ID from the queue's appender ID pool. Returns an error
 * code if the ID is already in use or if the queue is closed.
 *
 * q:           the queue (must not be closed)
 * appender_id: the desired appender ID (0-255)
 * out:         on success, set to the new appender
 * Returns: 0 on success, or an MMAPQ_* error code
 */
int mmapq_indexed_batch_queue_create_appender_with_id(
    MmapqIndexedBatchQueue *q, uint8_t appender_id, MmapqIndexedBatchAppender **out);

/**
 * Create a batch poller on the read side of this queue.
 *
 * Uses the queue's read_runtime for background region mapping.
 * The poller must be closed independently with mmapq_indexed_batch_poller_close().
 *
 * q:   the queue (must not be closed)
 * out: on success, set to the new poller positioned at the queue's start index
 * Returns: 0 on success, or an MMAPQ_* error code
 */
int mmapq_indexed_batch_queue_create_poller(
    MmapqIndexedBatchQueue *q, MmapqIndexedBatchPoller **out);

/**
 * Create a batch reader on the read side of this queue.
 *
 * Uses the queue's read_runtime for background region mapping.
 * The reader must be closed independently with mmapq_indexed_batch_reader_close().
 *
 * q:   the queue (must not be closed)
 * out: on success, set to the new reader
 * Returns: 0 on success, or an MMAPQ_* error code
 */
int mmapq_indexed_batch_queue_create_reader(
    MmapqIndexedBatchQueue *q, MmapqIndexedBatchReader **out);

/* ── Lifecycle ────────────────────────────────────────────────────────────── */

/**
 * Create a batch archiver for this queue.
 *
 * The queue meta file must have been created with the archivable flag set
 * (via queue_meta_open_rw with archivable=1). The archiver must be closed
 * independently with mmapq_indexed_batch_archiver_close().
 *
 * q:   the queue (must not be closed)
 * out: on success, set to the new batch archiver
 * Returns: 0 on success, or an MMAPQ_* error code
 */
int mmapq_indexed_batch_queue_create_archiver(
    MmapqIndexedBatchQueue *q, MmapqIndexedBatchArchiver **out);

/**
 * Close the queue and release its configuration resources.
 *
 * Does not close appenders, pollers, or readers created from this queue —
 * those must be closed independently. After this call the queue pointer
 * must not be used.
 */
void mmapq_indexed_batch_queue_close(MmapqIndexedBatchQueue *q);

#endif /* MMAPQ_INDEXED_BATCH_QUEUE_H */
