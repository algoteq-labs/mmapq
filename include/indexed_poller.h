#ifndef MMAPQ_INDEXED_POLLER_H
#define MMAPQ_INDEXED_POLLER_H

#include <stdint.h>
#include "mmap_platform.h"
#include "poller.h"
#include "runtime.h"

/**
 * MmapqIndexedPoller — sequential consumer of the indexed queue.
 *
 * The poller maintains a cursor (currentIndex) and moves it forward,
 * backward, or holds based on the handler's directive.
 *
 * POLL OPERATION:
 *   1. If queue not yet created → MMAPQ_POLL_END_OF_STREAM.
 *   2. If currentIndex < startIndex → MMAPQ_POLL_ARCHIVED.
 *   3. Read header at currentIndex.
 *   4. If NULL_HEADER → MMAPQ_POLL_END_OF_STREAM.
 *   5. Decode appenderId + payloadPosition from header.
 *   6. Wrap payload accessor at payloadPosition, read length, wrap message.
 *   7. Call message_handler(index, appenderId, data, length, ctx).
 *   8. Apply the returned directive (ADVANCE / STOP / RETREAT).
 *   9. Return the poll result.
 *
 * MOVEMENT:
 *   ADVANCE  → currentIndex++  (return MMAPQ_POLL_ADVANCED)
 *   STOP     → currentIndex unchanged (return MMAPQ_POLL_STOPPED)
 *   RETREAT  → currentIndex-- if > startIndex (return MMAPQ_POLL_RETREATED or MMAPQ_POLL_STOPPED)
 *
 * CURSOR POSITIONING:
 *   move_to_index():      jump to a specific index
 *   move_to_end():        jump past the last committed entry
 *   move_to_last():       jump to the last committed entry
 *   move_to_start():      jump to the earliest unarchived entry
 *
 * LAZY INIT:
 *   Region accessors are created on the first poll() or move() call.
 *   If the queue does not exist yet, poll() returns MMAPQ_POLL_END_OF_STREAM
 *   and the init is retried on the next call.
 *
 * THREAD CONFINEMENT:
 *   Not thread-safe. One MmapqIndexedPoller per thread.
 */

/* ── Message handler ─────────────────────────────────────────────────────── */

/**
 * MmapqMessageHandler — callback invoked for each message by poll().
 *
 * index:      queue index of this message
 * appender_id: which appender wrote it
 * data:       pointer into mapped memory — valid only during this call
 * length:     payload byte count
 * ctx:        caller-supplied context
 *
 * Returns a directive controlling cursor movement.
 */
typedef MmapqNextMove (*MmapqMessageHandler)(
    int64_t     index,
    uint8_t     appender_id,
    const void *data,
    int32_t     length,
    void       *ctx);

/* ── MmapqIndexedPoller ────────────────────────────────────────────────────────── */

typedef struct MmapqIndexedPoller MmapqIndexedPoller;

/* ── Factory ─────────────────────────────────────────────────────────────── */

/**
 * mmapq_indexed_poller_create — create a new sequential poller.
 *
 * directory:    base queue directory
 * queue_name:   queue subdirectory name
 * ring_size:    number of regions in the ring
 * timeout_ns:   mapping timeout in nanoseconds
 * runtime:      region mapper runtime
 *
 * Note: configuration parameters (region_size, max_file_size) are
 * automatically discovered from the queue's metadata file.
 *
 * The poller begins at startIndex (typically 0 or the queue's current
 * start_index). Lazy init — region accessors are created on first use.
 */
int mmapq_indexed_poller_create(
    const char *directory,
    const char *queue_name,
    int         ring_size,
    uint64_t    timeout_ns,
    MmapqRuntime    *runtime,
    MmapqIndexedPoller **out);

/* ── Poll ────────────────────────────────────────────────────────────────── */

/**
 * mmapq_indexed_poller_poll — read and process one message.
 *
 * handler: called if a message exists at currentIndex. The buffer passed
 *          to the handler is a flyweight — do not cache the pointer.
 * ctx:     passed to handler.
 *
 * Returns a MmapqPollResult describing what happened:
 *   MMAPQ_POLL_ADVANCED, MMAPQ_POLL_STOPPED, MMAPQ_POLL_RETREATED on success;
 *   MMAPQ_POLL_END_OF_STREAM if no message yet;
 *   MMAPQ_POLL_ARCHIVED if currentIndex is below startIndex;
 *   MMAPQ_POLL_ERROR on mapping timeout;
 *   MMAPQ_POLL_CORRUPT if committed payload data is invalid.
 */
MmapqPollResult mmapq_indexed_poller_poll(
    MmapqIndexedPoller *p,
    MmapqMessageHandler handler,
    void          *ctx);

/* ── Cursor positioning ──────────────────────────────────────────────────── */

/*
 * The four moves return 1 if the cursor stands at the position asked for, else
 * 0 with the cursor where it was. After a 0, mmapq_indexed_poller_last_error() says why:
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
 * instead. That is the first message the queue ever held; if the queue is a copy
 * of a part of another one, nothing reports what the copy left out.
 *
 * A poller that has not moved starts at the start index, which it reads when
 * it first opens the queue. A NULL p returns 0.
 */

/**
 * mmapq_indexed_poller_move_to_index — move the cursor to index.
 *
 * Valid from the start index to one past the last committed entry, where the
 * poller waits for the next one. An index that is archived, further ahead, or
 * outside [0, 2^56 - 1] is no such position. An entry that cannot be read is
 * still a valid position if the one before it is committed: the next poll
 * reports the error.
 */
MMAPQ_CHECK_RESULT
int mmapq_indexed_poller_move_to_index(MmapqIndexedPoller *p, int64_t index);

/**
 * mmapq_indexed_poller_move_to_end — move the cursor to one past the last
 * committed entry, so that poll() delivers only what is committed later.
 *
 * Never moves the cursor back.
 */
MMAPQ_CHECK_RESULT
int mmapq_indexed_poller_move_to_end(MmapqIndexedPoller *p);

/**
 * mmapq_indexed_poller_move_to_last — move the cursor to the
 * last committed entry. An empty queue has no such position.
 */
MMAPQ_CHECK_RESULT
int mmapq_indexed_poller_move_to_last(MmapqIndexedPoller *p);

/**
 * mmapq_indexed_poller_move_to_start — move the cursor to the start index, the
 * first entry that is not archived.
 */
MMAPQ_CHECK_RESULT
int mmapq_indexed_poller_move_to_start(MmapqIndexedPoller *p);

/* ── Metadata ─────────────────────────────────────────────────────────────── */

/**
 * mmapq_indexed_poller_current_index — the index the next poll will read.
 *
 * After a poll that delivered index i and advanced, it is i + 1; after a
 * successful move to index i, it is i. A poller that has neither polled
 * nor moved yet reports 0; its first poll positions it at start_index.
 *
 * Inside the poll handler it is still the delivered index: the cursor
 * moves after the handler returns. A snapshot taken there, after applying
 * the delivered entry, is identified by that index + 1.
 */
int64_t mmapq_indexed_poller_current_index(const MmapqIndexedPoller *p);

/**
 * mmapq_indexed_poller_start_index — lowest readable index (fixed at creation for non-archivable queues — may be non-zero, e.g. a PRESERVE-mode transfer destination).
 *
 * Returns -1 if the queue cannot be read: last_error says why. A queue that
 * does not exist yet has start index 0.
 */
int64_t mmapq_indexed_poller_start_index(MmapqIndexedPoller *p);

/**
 * mmapq_indexed_poller_exists — returns 1 if a committed entry exists at index.
 *
 * index outside [0, 2^56 - 1] returns 0 (such indices would alias
 * already-written slots). A 0 with last_error set means that the entry could
 * not be read.
 */
int mmapq_indexed_poller_exists(MmapqIndexedPoller *p, int64_t index);

/* ── Error accessor ────────────────────────────────────────────────────────── */

/**
 * mmapq_indexed_poller_last_error — why the last call failed: an MMAPQ_* code,
 * or 0 if it did not fail.
 *
 * poll(), the moves, start_index() and exists() clear it first, so it belongs
 * to the last of these calls only. Read it before the next one.
 */
int mmapq_indexed_poller_last_error(const MmapqIndexedPoller *p);

/* ── Lifecycle ───────────────────────────────────────────────────────────── */

/**
 * mmapq_indexed_poller_close — close and free the poller.
 *
 * After this call the pointer must not be used: every call on it, a move
 * or a second close included, reads freed memory. close(NULL) is a no-op.
 */
void mmapq_indexed_poller_close(MmapqIndexedPoller *p);

#endif /* MMAPQ_INDEXED_POLLER_H */
