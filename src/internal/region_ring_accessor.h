#ifndef REGION_RING_ACCESSOR_H
#define REGION_RING_ACCESSOR_H

#include "internal/header_codec.h"
#include <stdatomic.h>
#include <stdint.h>
#include "internal/region_accessor.h"
#include "region_ring.h"
#include "file_mapper.h"
#include "mmap_assert.h"

/**
 * RegionRingAccessor — sliding window view over a RegionRing.
 *
 * Implements RegionAccessor. This is the object owned by appenders,
 * pollers, and readers. It translates logical positions into ring slot
 * indices, triggers premap of upcoming regions, and handles region
 * boundary crossing transparently.
 *
 * Premap strategy:
 *   When the position within the current region exceeds premap_trigger_offset
 *   (computed as region_size * premap_trigger_ratio), premap is requested
 *   for the next N regions (regions_to_map_ahead, typically 1).
 *   This ensures the next region is already MAPPED when the boundary is crossed,
 *   making the crossing zero-latency on the hot path.
 *
 * Forward vs backward premap:
 *   wrap()           — sequential forward access. Premaps ahead.
 *   wrap_no_premap() — random access. No premap triggered.
 *                      Also used for reverse traversal where forward
 *                      premap would be wasteful or incorrect.
 *
 * Owns its RegionRing. close() closes the ring and releases all resources.
 *
 * INVARIANT: regions_to_map_ahead < ring_size (MMAPQ_EINVAL otherwise). The
 * queues allow less: mmapqi_max_regions_ahead.
 * INVARIANT: region_size must be a power of two (MMAP_ASSERT enforced).
 * INVARIANT: premap_trigger_ratio must be in (0.0, 1.0] (MMAP_ASSERT enforced).
 */
/**
 * Create a RegionRingAccessor.
 *
 * ring:                   the RegionRing to wrap (ownership transferred)
 * region_size:            size of each region in bytes (power of two)
 * regions_to_map_ahead:   number of regions to premap ahead (typically 1).
 *                         Automatically forced to 0 when ring->is_async == 0:
 *                         sync regions map on demand so premapping ahead
 *                         has no benefit — it would just block the calling
 *                         thread earlier with no latency hiding.
 * premap_trigger_ratio:   fraction of region consumed before premap fires.
 *                         0.0 = trigger immediately on entering a new region
 *                         (used for writers at the frontier).
 *                         0.5 = trigger at halfway point (used for readers).
 *                         Ignored when effective regions_to_map_ahead == 0.
 * out:                    out-parameter for the created accessor (NULL on failure)
 *
 * Returns 0 on success, MMAPQ_EINVAL for NULL/invalid args,
 * MMAPQ_ENOMEM on allocation failure. Sets *out to NULL on failure.
 */
int mmapqi_region_ring_accessor_create(
    RegionRing    *ring,
    int32_t        region_size,
    int            regions_to_map_ahead,
    double         premap_trigger_ratio,
    RegionAccessor **out);

/**
 * Destroy a RegionRingAccessor created by mmapqi_region_ring_accessor_create().
 *
 * Calls close() on the accessor (which closes the underlying ring),
 * then frees all memory. After destroy(), the pointer must not be used.
 *
 * Note: pass the RegionAccessor* returned by mmapqi_region_ring_accessor_create().
 */
void mmapqi_region_ring_accessor_destroy(RegionAccessor *acc);

/**
 * CAND-59: install an adoption-time floor check on a ring accessor.
 *
 * fn(ctx, position) is called in the sequential wrap (not wrap_no_premap)
 * after a region is successfully mapped/adopted and before it is used or
 * cached in the fast path; nonzero rejects the adoption — the wrap returns
 * WRAP_FILE_NOT_FOUND and the fast path is invalidated. Never called on the
 * inline in-region fast path. Installed only on an appender's RW header
 * accessor (fn = "this slot is below start_index"); NULL removes it.
 */
void mmapqi_region_ring_accessor_set_floor_check(
    RegionAccessor *acc, int (*fn)(void *ctx, int64_t position), void *ctx);

/**
 * The address of position in a region the ring already has mapped, else NULL.
 *
 * Unlike the wraps it never requests a mapping, so it never waits, never
 * creates or extends a file, and leaves the accessor's current region and its
 * map-ahead as they are. The address is valid until the next wrap. It does not
 * run the floor check: a slot that reads empty may lie below start_index.
 */
const uint8_t *mmapqi_region_ring_accessor_peek(RegionAccessor *acc, int64_t position);

/* ── Default configuration ───────────────────────────────────────────────── */
#define REGION_RING_ACCESSOR_DEFAULT_PREMAP_RATIO   0.5
#define REGION_RING_ACCESSOR_DEFAULT_REGIONS_AHEAD  1

/* The largest regions_to_map_ahead a queue accepts: ring_size - 2, so that the
 * region just left stays mapped behind the current one (a batch that crosses
 * regions writes its count there). A ring of 2 has no room for both and keeps
 * the 1 it always had. */
static inline int mmapqi_max_regions_ahead(int ring_size)
{
    return ring_size > 3 ? ring_size - 2 : 1;
}

/* The default for this ring: MMAPQ_INDEXED_QUEUE_DEFAULT_REGIONS_TO_MAP_AHEAD,
 * or less where the ring is too small for it. */
int mmapqi_default_regions_ahead(int ring_size);

/* ── Append positions the runtime thread reads ───────────────────────────────
 * relaxed: the appending thread reads its own stores, and for the runtime
 * thread the value is a hint that orders nothing (async_retouch). */
static inline int64_t get_position(const _Atomic int64_t *position)
{
    return atomic_load_explicit(position, memory_order_relaxed);
}
static inline void set_position(_Atomic int64_t *position, int64_t value)
{
    atomic_store_explicit(position, value, memory_order_relaxed);
}

/* The least one sweep of the runtime thread covers, from the start of the
 * header block or payload page the append position is in: 64 KB, which is two
 * header blocks (8,192 entries) or 16 payload pages of 4 KB. Two pages where
 * that is more: with 64 KB pages, one page would be the one the producer is
 * already on, and it would fault on entering the next. */
static inline int64_t mmapqi_retouch_min_window(int64_t page)
{
    return 2 * page > 65536 ? 2 * page : 65536;
}
_Static_assert(2 * MMAPQI_HEADER_BLOCK_BYTES <= 65536, "a sweep must cover two header blocks");

/**
 * For a writer's accessor: a step back prepares nothing further back.
 *
 * A reader that goes back may be replaying in reverse, so the regions behind
 * it are prepared. A writer only steps back to store the count of a batch that
 * crossed into the next region, and goes on forward at once. Regions behind it
 * would take the slots of the ones prepared ahead (with 2 ahead on a ring of 4,
 * both), and those would be mapped again without their pages made writable: a
 * page fault for every page the writer enters. The step is remembered, so the
 * way forward asks for the regions ahead again, in case the step itself took
 * one of their slots: with 2 ahead on a ring of 4, storing the count of a batch
 * that touches three regions is enough, and the writer waits for that mapping.
 */
void mmapqi_region_ring_accessor_set_forward_only(RegionAccessor *acc);

/* The accessor's ring: see the same names in region_ring.h. */
void mmapqi_region_ring_accessor_set_retouch(RegionAccessor *acc, const _Atomic int64_t *frontier,
                                             int64_t align, int64_t min_window);
int  mmapqi_region_ring_accessor_close_detached(RegionAccessor *acc);

#endif /* REGION_RING_ACCESSOR_H */
