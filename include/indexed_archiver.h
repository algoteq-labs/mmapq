#ifndef MMAPQ_INDEXED_ARCHIVER_H
#define MMAPQ_INDEXED_ARCHIVER_H

#include <stdint.h>
#include "runtime.h"

/**
 * MmapqIndexedArchiver — manages archiving of entries in an indexed queue.
 *
 * The archiver advances the queue's start index, updates per-appender
 * start offsets so new appenders resume from the correct payload position
 * after archiving, and reports which files are now fully covered by the
 * archive boundary and can be safely deleted, moved, or compressed.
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
 * Commit order is not write order: append_uncommitted + commit lets an
 * application commit payloads in any order (UDP resequencing). The payload
 * boundary is therefore computed from headers — the end of the archived
 * entry with the maximum payload position, lowered below any live payload
 * that sits under it — and an uncommitted payload overtaken by archiving
 * can no longer be committed (commit returns MMAPQ_EOVERTAKEN).
 *
 * Archiving is serialised per queue on <dir>/<queue>/archive.lock (flock):
 * archive_up_to_index holds it exclusively, archivable_files and
 * reclaim_files shared — a listing or reclaim never observes an archive in
 * progress, and an archive or undo never runs while a reclaim holds the
 * lock. The first appender of an archivable queue creates the lock file
 * (0664, filtered by the umask), so a full disk cannot keep the queue from
 * being archived. If the file is missing all the same, archiving and listing
 * create it, or fail with MMAPQ_EIO if they cannot. It is opened read-only:
 * archivers and listers running as different users need only read access to
 * it.
 *
 * Archiving can move in two directions:
 *   Forward (index > current start_index): mark entries as archived.
 *   Backward / undo (index < current start_index): restore access to
 *   previously archived entries — only possible if the files covering
 *   those entries have not been deleted. Deleted files can be put back
 *   only while no process has the queue open; on a queue in use, commits
 *   can be lost without an error (doc/reference/persistence-contract.md).
 *
 * Thread-confined: not safe for concurrent access.
 *
 */

typedef struct MmapqIndexedArchiver MmapqIndexedArchiver;

/* ── Factory ─────────────────────────────────────────────────────────────── */

/**
 * Create an archiver for the named queue.
 *
 * The queue must have been created by an appender before archiving is
 * possible. Creation is lazy. For a missing queue directory,
 * archive_up_to_index() returns MMAPQ_ENOENT and archivable_files()
 * and reclaim_files() return zero.
 *
 * directory:  path to the directory containing queue files
 * queue_name: logical name of the queue
 * ring_size:  number of simultaneously mapped regions (must be >= 2)
 * runtime:    background region-mapper runtime for header access
 * Returns: a new archiver; never NULL (asserts on allocation failure)
 */
int mmapq_indexed_archiver_create(
    const char *directory,
    const char *queue_name,
    int         ring_size,
    MmapqRuntime    *runtime,
    MmapqIndexedArchiver **out);

/* ── Archiving ───────────────────────────────────────────────────────────── */

/**
 * Report whether the queue is archivable.
 *
 * A queue is archivable if and only if its meta file was created with
 * archivable=1. A non-archivable queue's start_index is fixed at
 * creation (it may be non-zero, e.g. a PRESERVE-mode transfer
 * destination); archiving never moves it.
 *
 * The meta is opened read-only on first use and cached on the archiver.
 * While it is not determinable yet the open's code is returned unchanged
 * and the call is retryable on the same archiver: MMAPQ_ENOENT (no meta
 * file), MMAPQ_ENOTREADY (meta exists but is not fully written),
 * MMAPQ_ETIMEDOUT (mapping timed out), MMAPQ_ENOMEM (allocation failed)
 * or MMAPQ_EIO (the meta file cannot be opened, e.g. permission denied —
 * retry after fixing the cause). Only MMAPQ_ESCHEMA and MMAPQ_ECORRUPT
 * (wrong schema or type, invalid meta) are sticky: reported unchanged on
 * this and every later call. A
 * genuine answer is a zero return with archivable_out set to 1 or 0.
 *
 * a:              the archiver
 * archivable_out: receives 1 if archivable, 0 if not; cleared to 0 on any
 *                 non-zero return
 * Returns: 0 on success; MMAPQ_EINVAL if a or archivable_out is NULL;
 *          otherwise the meta-open or region-accessor MMAPQ_* code
 *          (MMAPQ_ESCHEMA/MMAPQ_ECORRUPT terminal; any other code
 *          retryable on this archiver)
 */
int mmapq_indexed_archiver_archivable_checked(MmapqIndexedArchiver *a,
                                              int *archivable_out);

/**
 * Archive all entries up to @p index (exclusive).
 *
 * Forward archiving (index > current start_index):
 *   - Reads and validates every header in [start_index, index) — each must
 *     reference a complete message, else MMAPQ_ECORRUPT before any mutation.
 *   - Per appender, computes the candidate boundary as the end of the
 *     archived entry with the maximum payload position (commit order is
 *     not write order under resequencing).
 *   - Publishes the boundary (never below the current one), then commits
 *     the new start_index atomically in queue meta.
 *   - Makes one pass over the live headers [index, end of stream),
 *     lowering the boundary below any live payload that sits under it.
 *   - If a live-pass read fails, restores every boundary to its pre-call
 *     value and returns the error; the new start_index stands (a retry of
 *     the same index is a no-op; the next forward archive recomputes the
 *     boundary).
 *
 * Backward archiving / undo (index < current start_index):
 *   - Walks headers forward from index to current start_index.
 *   - Validates that all header and payload files covering that range
 *     still exist on disk.
 *   - Lowers each appender's boundary to the lowest payload position in
 *     that range — never raises it.
 *   - Commits the new (lower) start_index.
 *
 * Both directions hold the queue's archive.lock exclusively (see the file
 * comment above).
 *
 * No-op if index == current start_index.
 *
 * a:     the archiver
 * index: first unarchived index (all prior indices will be archived)
 * Returns: 0 on success; MMAPQ_EINVAL if archiver is NULL, index is
 *          outside [0, 2^56 - 1], or an undo covers too many files at
 *          once; MMAPQ_ENOTARCHIVABLE if the queue was created without
 *          archiving.
 *          While the queue cannot be opened, the open's code, as from
 *          archivable_checked(): MMAPQ_ENOENT (not created yet: no queue
 *          directory or no meta file), MMAPQ_ENOTREADY, MMAPQ_ETIMEDOUT,
 *          MMAPQ_ENOMEM or MMAPQ_EIO (retryable on this archiver), or
 *          MMAPQ_ESCHEMA / MMAPQ_ECORRUPT (terminal).
 *          Any other negative MMAPQ_* code is a failure to read, validate
 *          or update the range (see the steps above).
 */
int mmapq_indexed_archiver_archive_up_to_index(MmapqIndexedArchiver *a, int64_t index);

/* ── Query ───────────────────────────────────────────────────────────────── */

/**
 * Return the current start index (first unarchived entry).
 *
 * Returns -1 if the queue cannot be read; archivable_checked() then returns
 * the reason. A queue that does not exist yet has start index 0.
 */
int64_t mmapq_indexed_archiver_start_index(MmapqIndexedArchiver *a);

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
int mmapq_indexed_archiver_start_offset(
    MmapqIndexedArchiver *a, uint8_t appender_id, int64_t *out_offset);

/**
 * Populate @p paths_out with paths to files fully covered by the archive
 * boundary at the time of the call: files no live entry can need at the
 * time of the call. Delete them with reclaim_files() (always safe). If
 * you delete, move or compress them yourself, they are safe provided no
 * undo (archive_up_to_index below the current start_index) runs between
 * this call and your last unlink. An undo that ran before this call is
 * harmless, because the listing already reflects it.
 *
 * Includes header_N and payload_N_M files whose entire index / byte range
 * falls below the current start_index / start_offset respectively, the
 * latter bounded per lane by the least of start_offset, the live floor
 * and the commit intent (CAND-35 + CAND-54): the live-header scan never lists below what it can
 * see is live, and a lane whose slow-path commit is in flight is bounded
 * by its stored intent — a file such a commit is about to publish into is
 * never listed, with no timing assumption (the pre-CAND-54 deletion wait
 * is retired). Files are found by name: the call reads the queue
 * directory (appender-meta names, then header and payload names) and
 * includes entries with a canonical name, without a stat of each target,
 * so it costs the same at any start_index. A dangling symlink with a
 * canonical name is listed, and reclaim_files() unlinks the link, not its
 * target. Keep only library-created files in the queue directory. A
 * path built from directory and queue_name that exceeds 4095 bytes is
 * MMAPQ_EIO, as the system's ENAMETOOLONG would be. The cap scan reads
 * the live headers up to the tail read at the start of the call, so a
 * producer that keeps committing cannot keep it running.
 * See doc/design/archiving-design.md.
 *
 * a:         the archiver
 * paths_out: caller-allocated array of char* to populate; each returned
 *            path is a malloc'd string the caller owns and must release
 *            with free
 * max_paths: capacity of paths_out
 * Metadata initialization and lane-open errors propagate before any
 * paths are returned or removed. An absent queue yields zero.
 * Returns: number of paths written to paths_out (may be less than
 *          max_paths), or a negative MMAPQ_* code: MMAPQ_ENOMEM
 *          (allocation failure), MMAPQ_ETIMEDOUT (a live-header read
 *          timed out during the cap scan; nothing listed), MMAPQ_EIO
 *          (archive.lock could not be taken, or the queue directory could
 *          not be read).
 */
int mmapq_indexed_archiver_archivable_files(
    MmapqIndexedArchiver *a,
    char           **paths_out,
    int              max_paths);

/**
 * Delete the intersection of @p marked_paths with a fresh COMPLETE
 * archivable listing, in a single shared hold of archive.lock (CAND-36).
 *
 * This is the deletion step of the mark -> reclaim protocol: mark the
 * files from an archivable_files() listing, then pass the marks here
 * (always safe — no wait; CAND-54 retired it). The re-list and the unlink
 * happen under one archive.lock SH hold, so an undo (which takes the lock
 * exclusively) cannot slip between them and have its restored files
 * deleted. The re-list is complete: it grows until nothing was truncated,
 * so a mark whose files sort after other appenders' in the enumeration is
 * never starved. The re-list bounds each lane at the least of
 * start_offset, live_floor and the intent, exactly like
 * archivable_files() (CAND-35 + CAND-54)
 * — inherited through the shared listing code.
 *
 * Marks that a fresh listing no longer reports are skipped — they are live
 * again (an undo ran before the hold) or already gone. A file already
 * unlinked by a concurrent reclaimer (the shared lock admits them) is
 * tolerated, not counted. Marks are matched by exact string comparison
 * against the fresh listing — pass the path strings exactly as
 * archivable_files() returned them (no relative paths, no patterns).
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
 *          unlink failure — files unlinked so far stay unlinked; a retry
 *          re-lists and skips them).
 *          A missing queue directory yields 0, mirroring archivable_files.
 */
int mmapq_indexed_archiver_reclaim_files(
    MmapqIndexedArchiver *a,
    char           **marked_paths,
    int              n_marked);

/**
 * Write a human-readable summary of the queue's file layout and index
 * ranges to @p sb, from its first byte.
 *
 * a:  the archiver
 * sb: caller-allocated buffer
 * n:  size of @p sb
 * Returns: the length of the summary, without the null terminator, if it is
 *          less than @p n. A value of @p n or more means that the summary did
 *          not fit: @p sb holds its first n - 1 bytes, terminated. The value
 *          is then not the size needed; call again with a larger buffer.
 *          0 if @p a or @p sb is NULL or @p n is not positive.
 */
int mmapq_indexed_archiver_print_summary(MmapqIndexedArchiver *a, char *sb, int n);

/* ── Lifecycle ───────────────────────────────────────────────────────────── */

/**
 * Close the archiver and release all associated resources.
 *
 * After this call the pointer must not be used.
 */
void mmapq_indexed_archiver_close(MmapqIndexedArchiver *a);

#endif /* MMAPQ_INDEXED_ARCHIVER_H */
