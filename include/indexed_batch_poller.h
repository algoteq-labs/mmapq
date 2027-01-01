#ifndef MMAPQ_INDEXED_BATCH_POLLER_H
#define MMAPQ_INDEXED_BATCH_POLLER_H

#include <stdint.h>
#include "mmap_platform.h"
#include "poller.h"
#include "runtime.h"
#include "indexed_batch_reader.h"

/**
 * MmapqIndexedBatchPoller — sequential batch consumer.
 *
 * Delivers one complete batch per poll() call. The handler receives the
 * batch index and a MmapqBatchReadingContext whose iterator field points to a
 * MmapqBatchPayloadIterator positioned before the first message. The handler
 * calls mmapq_batch_iterator_advance() to iterate messages, then returns a
 * MmapqNextMove directive to control cursor movement.
 *
 * This is a per-batch poller — the atomic unit of delivery is a batch,
 * matching the atomic unit of commit. There is no per-message granularity.
 * Consumers that need per-message random access should use MmapqIndexedBatchReader.
 *
 * POLL OPERATION:
 *   1. If queue not yet created → MMAPQ_POLL_END_OF_STREAM.
 *   2. If currentBatchIndex < startIndex → MMAPQ_POLL_ARCHIVED.
 *   3. Read header at currentBatchIndex.
 *   4. If NULL_HEADER → MMAPQ_POLL_END_OF_STREAM.
 *   5. Decode appenderId + payloadPosition from header.
 *   6. Read message count from payload, init iterator before message 0.
 *   7. Populate MmapqBatchReadingContext with batch info + iterator pointer.
 *   8. Call handler(batch_index, &context, ctx).
 *   9. Apply the returned directive:
 *        MMAPQ_NEXT_ADVANCE  → currentBatchIndex++
 *        MMAPQ_NEXT_STOP     → cursor held
 *        MMAPQ_NEXT_RETREAT  → currentBatchIndex-- (if > startIndex)
 *  10. Return the poll result.
 *
 * CURSOR POSITIONING:
 *   move_to_index():               jump to a specific batch index
 *   move_to_end():                 jump past the last committed batch
 *   move_to_last_existing_batch(): jump to the last committed batch
 *   move_to_start():               jump to the earliest unarchived batch
 *
 * THREAD CONFINEMENT:
 *   Not thread-safe. One MmapqIndexedBatchPoller per consumer thread.
 */

typedef struct MmapqIndexedBatchPoller MmapqIndexedBatchPoller;

/**
 * BatchPollResult — alias for MmapqPollResult, returned by batch poll().
 *
 * Has the same variants as MmapqPollResult (MMAPQ_POLL_END_OF_STREAM, MMAPQ_POLL_ADVANCED,
 * MMAPQ_POLL_STOPPED, MMAPQ_POLL_RETREATED, MMAPQ_POLL_ARCHIVED, MMAPQ_POLL_ERROR).
 */
typedef MmapqPollResult BatchPollResult;

/**
 * MmapqBatchHandler — callback invoked once per poll() call, for one batch.
 *
 * The MmapqBatchReadingContext's iterator is positioned BEFORE message 0.
 * Handlers MUST call mmapq_batch_iterator_advance() before the first call to
 * mmapq_batch_iterator_current_data_ffi() / mmapq_batch_iterator_current_length_ffi().
 *
 * The context and its iterator are flyweight views into mapped memory —
 * valid only for the duration of this call. Do not retain the pointer.
 *
 * batch_index: zero-based index of the delivered batch
 * context:     batch context with iterator positioned before msg 0
 * ctx:         caller-supplied context pointer
 * Returns:     cursor directive: ADVANCE, STOP, or RETREAT
 */
typedef MmapqNextMove (*MmapqBatchHandler)(
    int64_t              batch_index,
    MmapqBatchReadingContext *context,
    void                *ctx);

/* ── Factory ─────────────────────────────────────────────────────────────── */

/**
 * Create a poller for the named queue, positioned at start_index.
 *
 * The poller may be created before the queue exists — poll() will return
 * MMAPQ_POLL_END_OF_STREAM until batches are committed.
 *
 * directory:  path to the directory containing queue files
 * queue_name: logical name of the queue
 * ring_size:  number of simultaneously mapped regions
 * timeout_ns: region-mapping timeout in nanoseconds
 * runtime:    background region-mapper runtime
 * Returns: a new poller; never NULL (asserts on allocation failure)
 */
int mmapq_indexed_batch_poller_create(
    const char *directory,
    const char *queue_name,
    int         ring_size,
    uint64_t    timeout_ns,
    MmapqRuntime    *runtime,
    MmapqIndexedBatchPoller **out);

/* ── Polling ─────────────────────────────────────────────────────────────── */

/**
 * Poll the next batch, delivering it to @p handler.
 *
 * The handler is called at most once per poll() invocation. If no committed
 * batch exists at the current index, returns MMAPQ_POLL_END_OF_STREAM without
 * invoking the handler.
 *
 * Message iteration inside the handler via mmapq_batch_iterator_advance is
 * unchecked (0 = exhaustion OR error), but the poller itself checks the
 * iterator's error channel after the handler returns: a mid-batch mapping
 * timeout or corruption yields MMAPQ_POLL_ERROR / MMAPQ_POLL_CORRUPT (never
 * a partial batch treated as consumed) and the cursor does not advance.
 * Handlers that need the failure cause inline may iterate with the checked
 * mmapq_batch_iterator_next step instead.
 *
 * p:      the poller
 * handler: callback to receive the batch context
 * ctx:    caller context passed through to the handler
 * Returns: the result of the poll operation
 */
BatchPollResult mmapq_indexed_batch_poller_poll(
    MmapqIndexedBatchPoller *p,
    MmapqBatchHandler        handler,
    void               *ctx);

/* ── Cursor positioning ──────────────────────────────────────────────────── */

/*
 * The four moves return 1 if the cursor stands at the position asked for, else
 * 0 with the cursor where it was. After a 0, mmapq_indexed_batch_poller_last_error() says why:
 *
 *   0      there is no such position;
 *   other  the MMAPQ_* code of a read that failed: a timeout, a file that
 *          cannot be read, a queue of the wrong type. Do not poll as if the
 *          cursor had moved. The same call can be repeated, after a timeout at
 *          once, otherwise after the cause is fixed (MMAPQ_ESCHEMA and
 *          MMAPQ_ECORRUPT are final).
 *
 * A queue that does not exist yet is empty: its start, its end and index 0 are
 * the same position, and moving there succeeds. The position holds: if messages
 * were written and archived before the queue is first opened here, the next
 * poll returns MMAPQ_POLL_ARCHIVED. So it does on an archivable queue that was
 * created with a start index above 0, such as a copy of an archived one. On a
 * queue created without archiving, the poller starts at its start index
 * instead. That is the first batch the queue ever held; if the queue is a copy
 * of a part of another one, nothing reports what the copy left out.
 *
 * A poller that has not moved starts at the start index, which it reads when
 * it first opens the queue. A NULL p returns 0.
 */

/**
 * mmapq_indexed_batch_poller_move_to_index — move the cursor to batch_index.
 *
 * Valid from the start index to one past the last committed batch, where the
 * poller waits for the next one. An index that is archived, further ahead, or
 * outside [0, 2^56 - 1] is no such position. A batch that cannot be read is
 * still a valid position if the one before it is committed: the next poll
 * reports the error.
 */
MMAPQ_CHECK_RESULT
int mmapq_indexed_batch_poller_move_to_index(MmapqIndexedBatchPoller *p, int64_t batch_index);

/**
 * mmapq_indexed_batch_poller_move_to_end — move the cursor to one past the last
 * committed batch, so that poll() delivers only what is committed later.
 *
 * Never moves the cursor back.
 */
MMAPQ_CHECK_RESULT
int mmapq_indexed_batch_poller_move_to_end(MmapqIndexedBatchPoller *p);

/**
 * mmapq_indexed_batch_poller_move_to_last_existing_batch — move the cursor to the
 * last committed batch. An empty queue has no such position.
 */
MMAPQ_CHECK_RESULT
int mmapq_indexed_batch_poller_move_to_last_existing_batch(MmapqIndexedBatchPoller *p);

/**
 * mmapq_indexed_batch_poller_move_to_start — move the cursor to the start index, the
 * first batch that is not archived.
 */
MMAPQ_CHECK_RESULT
int mmapq_indexed_batch_poller_move_to_start(MmapqIndexedBatchPoller *p);

/* ── Metadata ─────────────────────────────────────────────────────────────── */

/**
 * Return the current batch index (cursor position).
 */
int64_t mmapq_indexed_batch_poller_current_batch_index(const MmapqIndexedBatchPoller *p);

/**
 * Return the first unarchived batch index (logical start of readable queue).
 *
 * Returns -1 if the queue cannot be read: last_error says why. A queue that
 * does not exist yet has start index 0.
 */
int64_t mmapq_indexed_batch_poller_start_index(MmapqIndexedBatchPoller *p);

/**
 * Return 1 if a committed batch exists at @p batch_index, 0 otherwise.
 *
 * batch_index outside [0, 2^56 - 1] returns 0 (such indices would alias
 * already-written slots). A 0 with last_error set means that the batch could
 * not be read. Does not alter the poller's cursor.
 */
int mmapq_indexed_batch_poller_exists(MmapqIndexedBatchPoller *p, int64_t batch_index);

/* ── Error accessor ────────────────────────────────────────────────────────── */

/**
 * mmapq_indexed_batch_poller_last_error — why the last call failed: an MMAPQ_* code,
 * or 0 if it did not fail.
 *
 * poll(), the moves, start_index() and exists() clear it first, so it belongs
 * to the last of these calls only. Read it before the next one.
 */
int mmapq_indexed_batch_poller_last_error(const MmapqIndexedBatchPoller *p);

/* ── Lifecycle ────────────────────────────────────────────────────────────── */

/**
 * Close the poller and release all associated resources.
 *
 * After this call the pointer must not be used: every call on it, a move
 * or a second close included, reads freed memory. close(NULL) is a no-op.
 */
void mmapq_indexed_batch_poller_close(MmapqIndexedBatchPoller *p);

#endif /* MMAPQ_INDEXED_BATCH_POLLER_H */
