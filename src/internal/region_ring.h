#ifndef REGION_RING_H
#define REGION_RING_H

#include <stdint.h>
#include "region.h"
#include "file_mapper.h"
#include "mmap_assert.h"

/**
 * RegionRing — a fixed-size circular array of Region instances.
 *
 * Manages the lifecycle of N regions (typically 4, must be power of two)
 * over a contiguous logical address space backed by rolled files.
 *
 * The ring does not perform mapping decisions itself — that is the
 * responsibility of RegionRingAccessor. The ring simply owns the Region
 * array and the FileMapper, and coordinates shutdown.
 *
 * Sync ring:
 *   All mapping operations happen on the calling thread.
 *   close() unmaps all regions and closes the FileMapper immediately.
 *
 * Async ring:
 *   Mapping is driven by a RegionMapper registered with a MmapqRuntime.
 *   close() blocks until all regions reach UNMAPPED state (driven by
 *   the RegionMapper thread), then schedules deregistration of the
 *   RegionMapper from the MmapqRuntime via a DeregisterExecutable.
 *   This preserves the MmapqRuntime threading contract: unregister() must
 *   only be called from the MmapqRuntime thread.
 *
 * INVARIANT: ring_size must be a power of two (MMAP_ASSERT enforced).
 * INVARIANT: region_size must be a power of two (MMAP_ASSERT enforced).
 */
typedef struct RegionRing {
    void    (*close)(struct RegionRing *self);
    Region **regions;     /* array of ring_size Region pointers              */
    int      ring_size;   /* number of regions — power of two                */
    int      is_async;    /* 1 = async regions, 0 = sync regions             */
    void    *impl;
} RegionRing;

static inline void region_ring_close(RegionRing *ring)
{
    ring->close(ring);
}

/* Keep the pages ahead of *frontier writable (region_ring.c, "Re-touch"). The
 * window starts at *frontier rounded down to align and covers at least
 * min_window bytes. Does nothing on a sync ring. The runtime thread reads
 * *frontier until the ring has closed, so its owner may free it only if
 * mmapqi_region_ring_close_detached returned 0. */
void mmapqi_region_ring_set_retouch(RegionRing *ring, const _Atomic int64_t *frontier,
                                    int64_t align, int64_t min_window);

/* Close an async ring; no-op on a sync one. Returns 1 if the runtime thread
 * may still be using the ring's mapping state (the close leaked it). */
int  mmapqi_region_ring_close_detached(RegionRing *ring);

/* ── Factory functions ───────────────────────────────────────────────────── */

/* Forward declaration — MmapqRuntime defined in runtime.h */
typedef struct MmapqRuntime MmapqRuntime;

/**
 * Create a synchronous RegionRing.
 *
 * All mapping operations are performed synchronously on the calling thread.
 * No MmapqRuntime is required.
 *
 * ring_size:   number of regions in the ring (power of two, typically 4)
 * region_size: size of each region in bytes (power of two, page-aligned)
 * file_mapper: the FileMapper backing all regions in this ring
 * timeout_ns:  per-wrap timeout in nanoseconds
 * out:         out-parameter for the created RegionRing (NULL on failure)
 *
 * Returns 0 on success, MMAPQ_EINVAL for NULL/invalid args,
 * MMAPQ_ENOMEM on allocation failure. Sets *out to NULL on failure.
 */
int mmapqi_region_ring_sync_create(
    int         ring_size,
    int32_t     region_size,
    FileMapper *file_mapper,
    uint64_t    timeout_ns,
    RegionRing **out);

/**
 * Create an asynchronous RegionRing.
 *
 * Mapping is performed by the RegionMapper thread registered with runtime.
 * The ring registers an AsyncMappingExecutable with the MmapqRuntime on creation.
 * On close(), regions are unmapped (blocking on calling thread) and a
 * DeregisterExecutable is registered to remove the AsyncMappingExecutable
 * from the MmapqRuntime on the MmapqRuntime thread.
 *
 * INVARIANT: max_cache_size in the rolled FileMapper must be >= ring_size.
 *            The caller is responsible for enforcing this at construction.
 *
 * out:         out-parameter for the created RegionRing (NULL on failure)
 *
 * Returns 0 on success, MMAPQ_EINVAL for NULL/invalid args,
 * MMAPQ_ENOMEM on allocation failure. Sets *out to NULL on failure.
 */
int mmapqi_region_ring_async_create(
    int         ring_size,
    int32_t     region_size,
    FileMapper *file_mapper,
    uint64_t    timeout_ns,
    MmapqRuntime    *runtime,
    RegionRing **out);

/**
 * Destroy a RegionRing and free all associated memory.
 * Calls close() then frees the RegionRing struct, impl, and all Region instances.
 */
void mmapqi_region_ring_destroy(RegionRing *ring);

/**
 * Wrap the caller's position, in the region with this absolute index. On an
 * async ring the runtime thread is told first where the caller is and which way
 * it is going, so that the region it needs next is prepared first. That is a
 * hint: it orders the work and nothing else.
 */
WrapResult mmapqi_region_ring_wrap(RegionRing *ring, int64_t absolute_index, int64_t position,
                                   int backward, Buffer *buffer);

/* ── Default ring configuration ─────────────────────────────────────────── */
#define REGION_RING_DEFAULT_SIZE          4   /* power of two */
#define REGION_RING_DEFAULT_PREMAP_AHEAD  1   /* map 1 region ahead */

#endif /* REGION_RING_H */
