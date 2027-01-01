#include "internal/header_reader.h"
#include "internal/header_codec.h"
#include "internal/region_ring_accessor.h"
#include "internal/mmap_assert.h"
#include "internal/test_hooks.h"
#include "mmap_platform.h"

#include <stdint.h>
#include <stdatomic.h>

/* ── Test hook (P15) — never compiled into release builds ──────────────────
 * Substitutes the wrap result while armed. Armed only from the archivers'
 * live-header pass (the archiver-side hook decides when); the point is that
 * an injected WRAP_MAP_TIMED_OUT collapses to HEADER_NULL through the plain
 * read but reports MMAPQ_ETIMEDOUT through the checked read. */
#ifdef MMAPQ_TEST_HOOKS
static int header_wrap_inject;
void mmapq_test_hook_header_wrap_inject(int wrap_result)
{
    header_wrap_inject = wrap_result;
}
/* POLL-ARCH-01 §6.2(a): peek at the armed value for the sequential read's
 * static inline (internal/header_reader.h), which cannot see this TU's
 * storage — the same armed value as the plain/checked reads; reads, never
 * clears. */
int mmapqi_header_wrap_inject_peek(void)
{
    return header_wrap_inject;
}

/* ── POLL-ARCH-01 pre-read seam — see internal/test_hooks.h ────────────────
 * Fires at the six pre-read start_index checks (pollers, readers'
 * reader_fill_context, readers' entry_status) and in
 * mmapqi_header_exists_checked (moves, exists, last-index searches), after the
 * check passes and before the header read, so a pin can reproduce the archive race
 * (advance start_index + unlink the entry's files) inside the exact
 * window. */
static void (*pre_read_seam_hook)(int64_t);
void mmapq_test_hook_set_pre_read_seam(void (*fn)(int64_t))
{
    pre_read_seam_hook = fn;
}
void mmapqi_hook_pre_read_seam(int64_t index)
{
    if (pre_read_seam_hook != NULL) pre_read_seam_hook(index);
}
#endif

/* ── mmapqi_header_read ─────────────────────────────────────────────────────────── */

uint64_t mmapqi_header_read(
    RegionAccessor *header_accessor,
    Buffer         *buf,
    int64_t         index,
    const char     *queue_name)
{
    int64_t position = header_position(index);
    (void)queue_name;  /* used in MMAP_ASSERT message only */

    WrapResult r = region_accessor_wrap_no_premap(header_accessor, position, buf);
#ifdef MMAPQ_TEST_HOOKS
    if (header_wrap_inject != 0) r = (WrapResult)header_wrap_inject;
#endif

    if (r == WRAP_SUCCESS) {
        /*
         * Read with acquire semantics — pairs with the release CAS in
         * the appender. Ensures we see all payload bytes written before
         * the header was committed.
         */
        const _Atomic uint64_t *p = (const _Atomic uint64_t *)buf->data;
        return atomic_load_explicit(p, memory_order_acquire);
    }

    if (r == WRAP_FILE_NOT_FOUND || r == WRAP_BEYOND_FILE_SIZE || r == WRAP_MAP_TIMED_OUT ||
        r == WRAP_IO_ERROR) {
        /* Queue not yet accessible — treat as unwritten. This read has no
         * error channel; its callers are boolean probes (move_to_index,
         * contains) or run after a checked read of the same range
         * (READ-PERM-EOS-01: an IO_ERROR here was the fatal assert). */
        return HEADER_NULL;
    }

    /* WRAP_UNWRAPPED — fatal */
    MMAP_ASSERT(0,
        "mmapqi_header_read: FATAL — unexpected wrap result. "
        "This indicates region corruption.");
    return HEADER_NULL;  /* unreachable */
}

/* ── checked header reads ─────────────────────────────────────────────────── */

/* Shared body (POLL-ARCH-01 §2.8): identical to the historical
 * mmapqi_header_read_checked except the absent/not-yet-grown branch
 * returns the internal MMAPQI_HEADER_FILE_MISSING signal. The
 * MMAPQ_TEST_HOOKS header_wrap_inject substitution lives here, so both
 * entry points remain injected. */
int mmapqi_header_read_checked_missing(
    RegionAccessor *header_accessor, Buffer *buf, int64_t index, uint64_t *header)
{
    *header = HEADER_NULL;
    WrapResult result = region_accessor_wrap_no_premap(header_accessor, header_position(index), buf);
#ifdef MMAPQ_TEST_HOOKS
    if (header_wrap_inject != 0) result = (WrapResult)header_wrap_inject;
#endif
    if (result == WRAP_FILE_NOT_FOUND || result == WRAP_BEYOND_FILE_SIZE)
        return MMAPQI_HEADER_FILE_MISSING;
    if (result == WRAP_MAP_TIMED_OUT) return MMAPQ_ETIMEDOUT;
    if (result == WRAP_IO_ERROR) return MMAPQ_EIO;   /* READ-PERM-EOS-01 */
    if (result != WRAP_SUCCESS || buf->capacity < HEADER_SIZE) return MMAPQ_ECORRUPT;
    /* Acquire pairs with the appender's publication CAS, as in the legacy reader. */
    *header = atomic_load_explicit((const _Atomic uint64_t *)buf->data, memory_order_acquire);
    return 0;
}

int mmapqi_header_read_checked(
    RegionAccessor *header_accessor, Buffer *buf, int64_t index, uint64_t *header)
{
    int rc = mmapqi_header_read_checked_missing(header_accessor, buf, index, header);
    /* CONTRACT UNCHANGED (POLL-ARCH-01 §2.8): every non-reader caller —
     * the archivers (rollback / end-of-stream), the uncommitted iterators
     * (CAND-58 overtaken-restart), the search helper — treats a missing
     * header file as end-of-stream: 0 + HEADER_NULL. */
    return rc == MMAPQI_HEADER_FILE_MISSING ? 0 : rc;
}

int mmapqi_header_exists_checked(
    RegionAccessor *header_accessor, Buffer *buf, int64_t index, int *error)
{
#ifdef MMAPQ_TEST_HOOKS
    mmapqi_hook_pre_read_seam(index);
#endif
    uint64_t header;
    *error = mmapqi_header_read_checked(header_accessor, buf, index, &header);
    return header != HEADER_NULL;
}

static int header_found_checked(
    RegionAccessor *accessor, Buffer *buffer, int64_t index, const char *name, int *error)
{
    if (error == NULL) return header_found(accessor, buffer, index, name);
    return mmapqi_header_exists_checked(accessor, buffer, index, error);
}

/* ── mmapqi_header_search_last_index ────────────────────────────────────────────── */

/*
 * Last-index search, including the archive-hole detection restart logic.
 *
 * Algorithm:
 *   1. Verify from_index exists (handles empty queue and archive holes).
 *   2. Exponential probe forward to find upper bound: the distance from low
 *      doubles, not the index. Callers often start near the end (an appender
 *      that others have overtaken), and doubling the index would probe as far
 *      past the end as the queue is long, mapping a region at most probes.
 *   3. Binary search in [low, high] to narrow to last committed index.
 *   4. On NULL in either phase: check if start_index advanced past
 *      the probe point (archive hole) — if so, restart.
 */
int64_t mmapqi_header_search_last_index(
    int64_t from_index, StartIndexSupplier start_index_fn, void *start_index_ctx,
    RegionAccessor *header_accessor, Buffer *buf, const char *queue_name)
{
    return mmapqi_header_search_last_index_checked(
        from_index, start_index_fn, start_index_ctx, header_accessor, buf, queue_name, NULL);
}

int64_t mmapqi_header_search_last_index_checked(
    int64_t            from_index,
    StartIndexSupplier start_index_fn,
    void              *start_index_ctx,
    RegionAccessor    *header_accessor,
    Buffer            *buf,
    const char        *queue_name, int *error)
{
    if (error != NULL) *error = 0;
    while (1) {
        int64_t current_start = start_index_fn(start_index_ctx);
        int64_t low = from_index > current_start ? from_index : current_start;

        /* ── verify low exists ──────────────────────────────────────────── */
        if (!header_found_checked(header_accessor, buf, low, queue_name, error)) {
            if (error != NULL && *error != 0) return HEADER_NULL_INDEX;
            /* Check if start_index has moved past low (archive hole) */
            if (low >= start_index_fn(start_index_ctx)) {
                return HEADER_NULL_INDEX;  /* queue is empty */
            }
            continue;  /* start_index moved, retry with updated low */
        }

        /* ── exponential probe forward ──────────────────────────────────── */
        int64_t step = 1;
        int64_t high = low + step;

        int hole_detected = 0;

        while (1) {
            /* Never probe beyond the legal domain: entry points reject
             * indices > MMAPQI_MAX_INDEX, and reading there can alias a
             * valid slot (CAND-28 rolled-mapper truncation) — a phantom
             * "found" would park the caller at a bogus index. Treat the
             * first such probe as NULL and cap the binary search so its
             * mids stay <= MAX. */
            if (high > MMAPQI_MAX_INDEX) {
                high = MMAPQI_MAX_INDEX + 1;
                break;
            }
            if (header_found_checked(header_accessor, buf, high, queue_name, error)) {
                low = high;
                step <<= 1;             /* step <= 2 * MMAPQI_MAX_INDEX: no overflow */
                high = low + step;
            } else {
                if (error != NULL && *error != 0) return HEADER_NULL_INDEX;
                /* NULL at high — archive hole? */
                if (high < start_index_fn(start_index_ctx)) {
                    hole_detected = 1;
                }
                break;
            }
        }

        if (hole_detected) {
            continue;  /* restart from new start_index */
        }

        /* ── binary search in [low, high] ───────────────────────────────── */
        while (low < high) {
            int64_t mid = (low + high + 1) >> 1;  /* round up to avoid infinite loop */
            /* mid > MAX is possible when high was capped at MAX+1: treat as
             * NULL without reading (a read there can alias — see above). */
            if (mid <= MMAPQI_MAX_INDEX && header_found_checked(header_accessor, buf, mid, queue_name, error)) {
                low = mid;
            } else {
                if (error != NULL && *error != 0) return HEADER_NULL_INDEX;
                /* NULL at mid — archive hole? */
                if (mid < start_index_fn(start_index_ctx)) {
                    hole_detected = 1;
                    break;
                }
                high = mid - 1;
            }
        }

        if (hole_detected) {
            continue;  /* restart */
        }

        return low;  /* highest committed index */
    }
}

/* ── mmapqi_header_search_prepared ───────────────────────────────────────── */

int64_t mmapqi_header_search_prepared(
    RegionAccessor *ring_accessor, int64_t low,
    StartIndexSupplier start_index_fn, void *start_index_ctx)
{
    /* The mapped regions from low's on, as indices [.., end). The ring holds
     * each slot's region once, so this stops within ring_size steps. */
    const int64_t region_entries = region_accessor_size(ring_accessor) / HEADER_SIZE;
    int64_t end = low - low % region_entries;
    while (end <= MMAPQI_MAX_INDEX &&
           mmapqi_region_ring_accessor_peek(ring_accessor, header_position(end)) != NULL)
        end += region_entries;
    if (low >= end) return HEADER_NULL_INDEX;

    /* low is committed; high is empty, or end. Double the distance, then halve. */
    int64_t high = end;
    int64_t step = 1;
    int     doubling = 1;
    while (high - low > 1) {
        int64_t probe = low + step;
        if (!doubling || probe >= high) {
            doubling = 0;
            probe = low + (high - low) / 2;
        }
        const uint8_t *p = mmapqi_region_ring_accessor_peek(ring_accessor, header_position(probe));
        if (p == NULL) return HEADER_NULL_INDEX;          /* the runtime is shutting down */
        if (atomic_load_explicit((const _Atomic uint64_t *)p, memory_order_acquire) != HEADER_NULL) {
            low = probe;
            step <<= 1;
        } else {
            /* read start_index after the slot, as the search above does */
            if (probe < start_index_fn(start_index_ctx)) return HEADER_NULL_INDEX;
            high = probe;
            doubling = 0;
        }
    }
    return high == end ? HEADER_NULL_INDEX : low;         /* full to the end: look further */
}
