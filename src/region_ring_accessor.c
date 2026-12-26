#include "internal/region_ring_accessor.h"
#include "internal/mmap_assert.h"
#include "internal/test_hooks.h"
#include "indexed_queue.h"
#include "mmap_platform.h"

#include <stdlib.h>
#include <math.h>

/* CAND-59 test hook — see internal/test_hooks.h (P8 forces the
 * no-progress detector by rejecting at the floor-check site). */
#ifdef MMAPQ_TEST_HOOKS
static int c59_force_floor_reject_remaining;
void mmapq_test_hook_set_c59_force_floor_reject(int n) { c59_force_floor_reject_remaining = n; }
int mmapqi_c59_force_floor_reject_take(void)
{
    if (c59_force_floor_reject_remaining <= 0) return 0;
    c59_force_floor_reject_remaining--;
    return 1;
}
#endif

/* ── Internal state ──────────────────────────────────────────────────────── */

typedef struct {
    RegionRing *ring;
    int32_t     region_size;
    int         regions_to_map_ahead;
    int64_t     premap_trigger_offset;  /* bytes into region before premap fires */
    int32_t     regions_length_mask;    /* ring_size - 1, for fast modulo         */
    int         shift_for_region_size;  /* log2(region_size), for fast division   */
    int64_t     region_mask;            /* region_size - 1, for fast offset       */
    int64_t     current_absolute_index; /* last region index where premap fired   */
    int         forward_only;           /* a writer: see ..._set_forward_only     */
    /* CAND-59: optional adoption-time floor check (NULL = none). Installed
     * only on an appender's RW header accessor; see
     * mmapqi_region_ring_accessor_set_floor_check. */
    int       (*floor_check)(void *ctx, int64_t position);
    void       *floor_ctx;
} RingAccessorImpl;

/* ── Premap helper ───────────────────────────────────────────────────────── */

/**
 * trigger_premap_forward — request mapping of the next N regions ahead.
 *
 * Called when the position within the current region exceeds
 * premap_trigger_offset. Requests map() on upcoming regions so they
 * are ready before the boundary is crossed.
 *
 * This is idempotent — region_async_map() on an already-mapped or
 * already-requested region is a no-op.
 */
static void trigger_premap_forward(RingAccessorImpl *impl, int64_t absolute_index)
{
    int64_t forward_bound = absolute_index + impl->regions_to_map_ahead;
    for (int64_t map_index = absolute_index + 1; map_index <= forward_bound; map_index++) {
        int ring_slot = (int)(map_index & impl->regions_length_mask);
        int64_t map_position = map_index << impl->shift_for_region_size;
        region_map(impl->ring->regions[ring_slot], map_position);
    }
    impl->current_absolute_index = absolute_index;
}

/**
 * trigger_premap_backward — request mapping of the previous N regions.
 *
 * Called when traversing backwards (reverse replay, random access
 * going back). Premaps behind the current position.
 */
static void trigger_premap_backward(RingAccessorImpl *impl, int64_t absolute_index)
{
    int64_t backward_bound = absolute_index - impl->regions_to_map_ahead;
    if (backward_bound < 0) backward_bound = 0;
    for (int64_t map_index = absolute_index - 1; map_index >= backward_bound; map_index--) {
        int ring_slot = (int)(map_index & impl->regions_length_mask);
        int64_t map_position = map_index << impl->shift_for_region_size;
        region_map(impl->ring->regions[ring_slot], map_position);
    }
    impl->current_absolute_index = absolute_index;
}

int mmapqi_default_regions_ahead(int ring_size)
{
    int most = mmapqi_max_regions_ahead(ring_size);
    return MMAPQ_INDEXED_QUEUE_DEFAULT_REGIONS_TO_MAP_AHEAD < most
         ? MMAPQ_INDEXED_QUEUE_DEFAULT_REGIONS_TO_MAP_AHEAD : most;
}

/* ── wrap — sequential access with premap ────────────────────────────────── */

static WrapResult ring_accessor_wrap(RegionAccessor *self, int64_t position, Buffer *buffer)
{
    MMAP_ASSERT(self   != NULL, "ring_accessor_wrap: self is NULL");
    MMAP_ASSERT(buffer != NULL, "ring_accessor_wrap: buffer is NULL");
    if (position < 0) return WRAP_MAP_TIMED_OUT;

    RingAccessorImpl *impl = (RingAccessorImpl *)self->impl;

    int64_t absolute_index = position >> impl->shift_for_region_size;
    int     ring_slot      = (int)(absolute_index & impl->regions_length_mask);

    mmapqi_region_ring_set_wanted(impl->ring, absolute_index, impl->current_absolute_index > absolute_index);
    WrapResult result = region_wrap(impl->ring->regions[ring_slot], position, buffer);

    if (result == WRAP_SUCCESS) {
        /* CAND-59 items 2+4: the adoption-time floor check. Every adoption
         * of a header region by the commit path — a sync cold map, an async
         * cold map, and the adoption of a region the async ring pre-mapped
         * earlier — returns through this one branch, so the check runs
         * where the appender ADOPTS a mapping, never where a pre-map was
         * issued. A slot below start_index in a just-adopted mapping is
         * rejected (reported as WRAP_FILE_NOT_FOUND; the caller re-reads
         * start_index and jumps): the mapping may be a stray re-created
         * zero file, whose slots are all below start_index forever. Cold
         * path only — the in-region fast path in region_accessor.h never
         * reaches here. */
        if (impl->floor_check != NULL &&
            impl->floor_check(impl->floor_ctx, position)) {
            region_accessor_invalidate_fast_path(self);
            return WRAP_FILE_NOT_FOUND;
        }
#ifdef MMAPQ_TEST_HOOKS
        /* CAND-59 P8: forced floor rejection (armed by
         * mmapq_test_hook_set_c59_force_floor_reject) — at the floor-check
         * site, to drive the commit path's no-progress detector. */
        if (mmapqi_c59_force_floor_reject_take()) {
            region_accessor_invalidate_fast_path(self);
            return WRAP_FILE_NOT_FOUND;
        }
#endif
        /* Trigger premap only for async regions (regions_to_map_ahead > 0) */
        if (impl->regions_to_map_ahead > 0) {
            int64_t offset_in_region = position & impl->region_mask;
            if (offset_in_region >= impl->premap_trigger_offset) {
                if (impl->current_absolute_index < absolute_index) {
                    trigger_premap_forward(impl, absolute_index);
                } else if (impl->current_absolute_index > absolute_index) {
                    if (impl->forward_only) impl->current_absolute_index = absolute_index;
                    else                    trigger_premap_backward(impl, absolute_index);
                }
            }
        }

        self->mapped_capacity = buffer->capacity;
        /* Update fast-path cache */
        self->active_address = buffer->data;
        self->active_base    = position;
        if (impl->regions_to_map_ahead > 0 && impl->current_absolute_index != absolute_index) {
            /* Premap not yet fired for this region — fast path only up to trigger point */
            self->fast_path_end = (absolute_index << impl->shift_for_region_size) + impl->premap_trigger_offset;
        } else {
            /* Premap already fired or not needed — fast path until end of region */
            self->fast_path_end = position + buffer->capacity;
        }
    } else {
        /* The failed wrap may have unmapped the cached region (same-slot remap) */
        region_accessor_invalidate_fast_path(self);
    }

    return result;
}

/* ── CAND-59: the floor-check setter ─────────────────────────────────────── */

void mmapqi_region_ring_accessor_set_floor_check(
    RegionAccessor *acc, int (*fn)(void *ctx, int64_t position), void *ctx)
{
    MMAP_ASSERT(acc != NULL, "set_floor_check: acc is NULL");
    RingAccessorImpl *impl = (RingAccessorImpl *)acc->impl;
    impl->floor_check = fn;
    impl->floor_ctx   = ctx;
}

/* ── A writer's accessor ─────────────────────────────────────────────────── */

void mmapqi_region_ring_accessor_set_forward_only(RegionAccessor *acc)
{
    ((RingAccessorImpl *)acc->impl)->forward_only = 1;
}

/* ── Re-touch: forwarded to the ring ─────────────────────────────────────── */

void mmapqi_region_ring_accessor_set_retouch(RegionAccessor *acc, const _Atomic int64_t *frontier,
                                             int64_t align, int64_t min_window)
{
    mmapqi_region_ring_set_retouch(((RingAccessorImpl *)acc->impl)->ring, frontier, align, min_window);
}

int mmapqi_region_ring_accessor_close_detached(RegionAccessor *acc)
{
    return mmapqi_region_ring_close_detached(((RingAccessorImpl *)acc->impl)->ring);
}

const uint8_t *mmapqi_region_ring_accessor_peek(RegionAccessor *acc, int64_t position)
{
    RingAccessorImpl *impl = (RingAccessorImpl *)acc->impl;
    int64_t absolute_index = position >> impl->shift_for_region_size;
    const uint8_t *region = region_peek(impl->ring->regions[absolute_index & impl->regions_length_mask],
                                        absolute_index << impl->shift_for_region_size);
    return region == NULL ? NULL : region + (position & impl->region_mask);
}

/* ── wrap_no_premap — random access, no premap ───────────────────────────── */

static WrapResult ring_accessor_wrap_no_premap(RegionAccessor *self, int64_t position, Buffer *buffer)
{
    MMAP_ASSERT(self   != NULL, "ring_accessor_wrap_no_premap: self is NULL");
    MMAP_ASSERT(buffer != NULL, "ring_accessor_wrap_no_premap: buffer is NULL");
    if (position < 0) return WRAP_MAP_TIMED_OUT;

    RingAccessorImpl *impl = (RingAccessorImpl *)self->impl;

    int64_t absolute_index = position >> impl->shift_for_region_size;
    int     ring_slot      = (int)(absolute_index & impl->regions_length_mask);

    mmapqi_region_ring_set_wanted(impl->ring, absolute_index, 0);
    WrapResult result = region_wrap_no_premap(impl->ring->regions[ring_slot], position, buffer);
    if (result == WRAP_SUCCESS) {
        self->active_address = buffer->data;
        self->active_base    = position;
        self->fast_path_end = position + buffer->capacity;
        self->mapped_capacity = buffer->capacity;
    } else {
        /* The failed wrap may have unmapped the cached region (same-slot remap) */
        region_accessor_invalidate_fast_path(self);
    }
    return result;
}

/* ── close ───────────────────────────────────────────────────────────────── */

static void ring_accessor_close(RegionAccessor *self)
{
    MMAP_ASSERT(self != NULL, "ring_accessor_close: self is NULL");

    RingAccessorImpl *impl = (RingAccessorImpl *)self->impl;
    region_ring_close(impl->ring);
}

/* ── Factory ─────────────────────────────────────────────────────────────── */

int mmapqi_region_ring_accessor_create(
    RegionRing    *ring,
    int32_t        region_size,
    int            regions_to_map_ahead,
    double         premap_trigger_ratio,
    RegionAccessor **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (ring == NULL) return MMAPQ_EINVAL;
    if (region_size <= 0) return MMAPQ_EINVAL;
    if ((region_size & (region_size - 1)) != 0) return MMAPQ_EINVAL;
    if (regions_to_map_ahead < 0) return MMAPQ_EINVAL;
    if (regions_to_map_ahead >= ring->ring_size) return MMAPQ_EINVAL;
    if (premap_trigger_ratio < 0.0 || premap_trigger_ratio > 1.0) return MMAPQ_EINVAL;
    /*
     * Sync regions map on demand on the calling thread — requesting ahead
     * would just block the thread earlier with no latency benefit.
     */
    int effective_regions_ahead = ring->is_async ? regions_to_map_ahead : 0;

    RingAccessorImpl *impl = calloc(1, sizeof(RingAccessorImpl));
    if (impl == NULL) return MMAPQ_ENOMEM;

    impl->ring                  = ring;
    impl->region_size           = region_size;
    impl->regions_to_map_ahead  = effective_regions_ahead;
    impl->premap_trigger_offset = effective_regions_ahead > 0
        ? (int64_t)(region_size * premap_trigger_ratio)
        : 0;
    impl->regions_length_mask   = ring->ring_size - 1;
    impl->shift_for_region_size = __builtin_ctz((unsigned)region_size);
    impl->region_mask           = region_size - 1;
    impl->current_absolute_index = -1;

    RegionAccessor *acc = calloc(1, sizeof(RegionAccessor));
    if (acc == NULL) { free(impl); return MMAPQ_ENOMEM; }

    acc->wrap           = ring_accessor_wrap;
    acc->wrap_no_premap = ring_accessor_wrap_no_premap;
    acc->close          = ring_accessor_close;
    acc->region_size    = region_size;
    acc->impl           = impl;

    *out = acc;
    return 0;
}

/* ── Destroy ─────────────────────────────────────────────────────────────── */

void mmapqi_region_ring_accessor_destroy(RegionAccessor *acc)
{
    if (acc == NULL) return;
    region_accessor_close(acc);

    RingAccessorImpl *impl = (RingAccessorImpl *)acc->impl;
    mmapqi_region_ring_destroy(impl->ring);

    free(impl);
    free(acc);
}
