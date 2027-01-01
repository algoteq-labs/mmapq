#ifndef MMAPQ_INDEXED_BATCH_ARCHIVER_H
#define MMAPQ_INDEXED_BATCH_ARCHIVER_H

#include <stdint.h>
#include "runtime.h"

/**
 * MmapqIndexedBatchArchiver — manages archiving of entries in an indexed batch queue.
 *
 * Functionally identical to MmapqIndexedArchiver but operates on a batch queue
 * where each header entry points to a batch payload rather than a single
 * message. The key difference in the forward archiving path is how the
 * "next write offset" is calculated: for batches, the iterator must exhaust
 * the entire batch (all messages) to find nextPayloadPosition, whereas the
 * normal archiver reads a single length field after the committed position.
 *
 * Physical reclamation follows mark -> reclaim: archivable_files() returns
 * the marks, then reclaim_files() deletes the marks that a fresh COMPLETE
 * listing still reports — the re-list and the unlink happen in a single
 * shared hold of archive.lock, so an undo cannot slip between them and lose
 * its restored files (CAND-36; see doc/design/archiving-design.md, "Deleting
 * files"). There is no wait: CAND-54's commit-intent protocol bounds each
 * lane's listing at the least of start_offset, the live floor and the
 * intent, so a file a
 * stalled commit is about to publish into is never listed. A mark is a
 * snapshot, not permission. Callers who delete files themselves instead of
 * calling reclaim_files() are safe provided no undo (archive_up_to_index
 * to an index below start_index) runs between their archivable_files()
 * call and their last unlink() of the files it returned.
 *
 * The payload boundary is computed from headers — the end of the archived
 * batch with the maximum payload position, lowered below any live batch
 * that sits under it (see indexed_archiver.h for the full rule).
 *
 * Archiving is serialised per queue on <dir>/<queue>/archive.lock (flock):
 * archive_up_to_index holds it exclusively, archivable_files and
 * reclaim_files shared — a listing or reclaim never observes an archive in
 * progress, and an archive or undo never runs while a reclaim holds the
 * lock. The first appender of an archivable queue creates the lock file, so
 * a full disk cannot keep the queue from being archived. If the file is
 * missing all the same, archiving and listing create it, or fail with
 * MMAPQ_EIO if they cannot.
 *
 * Archiving can move in two directions:
 *   Forward (index > current start_index): mark batches as archived.
 *   Backward / undo (index < current start_index): restore access —
 *   only possible if the files covering those batches still exist. Deleted
 *   files can be put back only while no process has the queue open (see
 *   indexed_archiver.h).
 *
 * Thread-confined: not safe for concurrent access.
 *
 */

typedef struct MmapqIndexedBatchArchiver MmapqIndexedBatchArchiver;

/* ── Factory ─────────────────────────────────────────────────────────────── */

/**
 * Create a batch archiver for the named queue.
 *
 * directory:  path to the directory containing queue files
 * queue_name: logical name of the queue
 * ring_size:  number of simultaneously mapped regions
 * runtime:    background region-mapper runtime for header/payload access
 * Returns: a new archiver; never NULL (asserts on allocation failure)
 */
int mmapq_indexed_batch_archiver_create(
    const char *directory,
    const char *queue_name,
    int         ring_size,
    MmapqRuntime    *runtime,
    MmapqIndexedBatchArchiver **out);

/* ── Archiving ───────────────────────────────────────────────────────────── */

/**
 * Report whether the queue is archivable.
 *
 * Batch twin of mmapq_indexed_archiver_archivable_checked — see
 * indexed_archiver.h for the full contract. The meta is opened read-only
 * on first use and cached. While it is not determinable yet the open's
 * code is returned unchanged and the call is retryable on the same
 * archiver: MMAPQ_ENOENT, MMAPQ_ENOTREADY, MMAPQ_ETIMEDOUT, MMAPQ_ENOMEM
 * or MMAPQ_EIO (retry after fixing the cause). Only MMAPQ_ESCHEMA and
 * MMAPQ_ECORRUPT are sticky, reported unchanged on this and every later
 * call. A genuine answer is a zero return with
 * archivable_out set to 1 or 0.
 *
 * a:              the batch archiver
 * archivable_out: receives 1 if archivable, 0 if not; cleared to 0 on any
 *                 non-zero return
 * Returns: 0 on success; MMAPQ_EINVAL if a or archivable_out is NULL;
 *          otherwise the meta-open or region-accessor MMAPQ_* code
 */
int mmapq_indexed_batch_archiver_archivable_checked(MmapqIndexedBatchArchiver *a,
                                                    int *archivable_out);

/**
 * Archive all batches up to @p index (exclusive).
 *
 * Forward archiving (index > current start_index):
 *   - Reads and validates every header in [start_index, index) — each must
 *     reference a complete batch, else MMAPQ_ECORRUPT before any mutation.
 *   - Per appender, computes the candidate boundary as the position after
 *     the archived batch with the maximum payload position (the batch
 *     iterator exhausts that batch to find it).
 *   - Publishes the boundary (never below the current one), then commits
 *     the new start_index atomically in queue meta.
 *   - Makes one pass over the live headers [index, end of stream),
 *     lowering the boundary below any live batch that sits under it.
 *   - If a live-pass read fails, restores every boundary to its pre-call
 *     value and returns the error; the new start_index stands.
 *
 * Backward archiving / undo (index < current start_index):
 *   - Walks headers forward from index to current start_index.
 *   - Determines all header and payload file indices touched by the range.
 *   - Validates those files exist before modifying anything.
 *   - Lowers each appender's boundary to the lowest batch payload position
 *     in that range — never raises it.
 *   - Commits the new (lower) start_index.
 *
 * Both directions hold the queue's archive.lock exclusively (see the file
 * comment above).
 *
 * No-op if index == current start_index.
 *
 * a:     the archiver
 * index: first unarchived batch index (all prior indices archived);
 *        must be in [0, 2^56 - 1]
 * Returns: 0 on success; MMAPQ_EINVAL if archiver is NULL, index is
 *          outside [0, 2^56 - 1], or an undo covers too many files at
 *          once; MMAPQ_ENOTARCHIVABLE if the queue was created without
 *          archiving; while
 *          the queue cannot be opened, the open's code (as
 *          mmapq_indexed_archiver_archive_up_to_index); any other negative
 *          MMAPQ_* code is a failure to read, validate or update the range.
 */
int mmapq_indexed_batch_archiver_archive_up_to_index(MmapqIndexedBatchArchiver *a, int64_t index);

/* ── Query ───────────────────────────────────────────────────────────────── */

/**
 * Return the current start index (first unarchived batch).
 *
 * Returns -1 if the queue cannot be read; archivable_checked() then returns
 * the reason. A queue that does not exist yet has start index 0.
 */
int64_t mmapq_indexed_batch_archiver_start_index(MmapqIndexedBatchArchiver *a);

/**
 * Return the payload boundary for the given appender.
 *
 * start_offset is the per-appender deletion boundary: payload files wholly
 * below it may be reclaimed. A joining appender with no entry in the live
 * range walks forward from the archive line — exactly the larger of
 * start_offset and the archive line (CAND-54 L(ii); the line never moves
 * back) — never from a write position. Returns 0 if the appender ID is not used by this
 * queue.
 */
int mmapq_indexed_batch_archiver_start_offset(
    MmapqIndexedBatchArchiver *a, uint8_t appender_id, int64_t *out_offset);

/**
 * Populate @p paths_out with paths to files fully covered by the archive
 * boundary at the time of the call: files no live entry can need at the
 * time of the call. Delete them with reclaim_files() (always safe). If
 * you delete, move or compress them yourself, they are safe provided no
 * undo (archive_up_to_index below the current start_index) runs between
 * this call and your last unlink. An undo that ran before this call is
 * harmless, because the listing already reflects it.
 *
 * Includes header_N and payload_N_M files whose entire range falls below
 * the current start_index / start_offset, the latter bounded by
 * the least of start_offset, the live floor and the commit intent per
 * lane (CAND-35 + CAND-54 — a
 * lane whose commit_batch is in flight is bounded by its stored intent;
 * the pre-CAND-54 deletion wait is retired). Files are found by name: the
 * call reads the queue directory (appender-meta names, then header and
 * payload names) and includes entries with a canonical name, without a
 * stat of each target, so it costs the same at any start_index. A
 * dangling symlink with a canonical name is listed, and reclaim_files()
 * unlinks the link, not its target. Keep only library-created files in
 * the queue directory. A path built from directory and queue_name that
 * exceeds 4095 bytes is MMAPQ_EIO, as the system's ENAMETOOLONG would be.
 * The cap scan reads the live headers up to the tail read at the start of
 * the call, so a producer that keeps committing cannot keep it running.
 * See doc/design/archiving-design.md.
 *
 * a:         the archiver
 * paths_out: caller-allocated array of char* to populate; each returned
 *            path is a malloc'd string the caller owns and must release
 *            with free
 * max_paths: capacity of paths_out
 * Metadata initialization and lane-open errors propagate before any
 * paths are returned or removed. An absent queue yields zero.
 * Returns: number of paths written (may be less than max_paths), or a
 *          negative MMAPQ_* code: MMAPQ_ENOMEM (allocation failure),
 *          MMAPQ_ETIMEDOUT (a live-header read timed out during the cap
 *          scan; nothing listed), MMAPQ_EIO (archive.lock could not be
 *          taken, or the queue directory could not be read).
 */
int mmapq_indexed_batch_archiver_archivable_files(
    MmapqIndexedBatchArchiver *a,
    char                **paths_out,
    int                   max_paths);

/**
 * Delete the intersection of @p marked_paths with a fresh COMPLETE
 * archivable listing, in a single shared hold of archive.lock (CAND-36).
 *
 * Batch twin of mmapq_indexed_archiver_reclaim_files — see
 * indexed_archiver.h for the full contract (mark -> reclaim, always safe
 * — CAND-54 retired the wait; the re-list and the unlink under one
 * archive.lock SH hold so undo cannot interleave; skipped marks are live
 * again or already gone; ENOENT from a concurrent reclaimer is tolerated,
 * not counted). The re-list bounds each lane at the least of
 * start_offset, live_floor and the intent, exactly like
 * archivable_files() (CAND-35 + CAND-54) — inherited through the shared listing code. Marks are matched
 * by exact string comparison against the fresh listing — pass the path
 * strings exactly as archivable_files() returned them (no relative paths,
 * no patterns).
 *
 * a:            the archiver
 * marked_paths: the marks — paths from an earlier archivable_files()
 *               listing (the array and strings are only read)
 * n_marked:     number of entries in marked_paths
 * Metadata initialization and lane-open errors propagate before any
 * paths are returned or removed. An absent queue yields zero.
 * Returns: the number of files this call unlinked (>= 0), or a negative
 *          MMAPQ_* code: MMAPQ_EINVAL (invalid arguments), MMAPQ_ENOMEM
 *          (allocation failure), MMAPQ_ETIMEDOUT (a live-header read
 *          timed out during the re-list's cap scan), MMAPQ_EIO (lock or
 *          unlink failure).
 *          A missing queue directory yields 0, mirroring archivable_files.
 */
int mmapq_indexed_batch_archiver_reclaim_files(
    MmapqIndexedBatchArchiver *a,
    char                **marked_paths,
    int                   n_marked);

/* ── Lifecycle ───────────────────────────────────────────────────────────── */

/**
 * Close the archiver and release all associated resources.
 */
void mmapq_indexed_batch_archiver_close(MmapqIndexedBatchArchiver *a);

#endif /* MMAPQ_INDEXED_BATCH_ARCHIVER_H */
