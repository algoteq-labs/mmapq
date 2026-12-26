#include "internal/region.h"
#include "internal/platform_internal.h"
#include "internal/file_mapper.h"
#include "internal/test_hooks.h"
#include "internal/test_reach.h"
#include "internal/mmap_assert.h"
#include "mmap_platform.h"

#include <stdlib.h>
#include <stdint.h>
#include <stdatomic.h>
#include <string.h>

/* ── State machine ───────────────────────────────────────────────────────── */

typedef struct AsyncRegionImpl AsyncRegionImpl;
typedef struct RegionStateOps  RegionStateOps;

struct RegionStateOps {
    const RegionStateOps *(*request_map)    (AsyncRegionImpl *impl, int64_t position);
    const RegionStateOps *(*request_unmap)  (AsyncRegionImpl *impl);
    const RegionStateOps *(*process_request)(AsyncRegionImpl *impl);
    const char            *name;
};

/* ── Forward declarations ────────────────────────────────────────────────── */

static const RegionStateOps *unmapped_request_map   (AsyncRegionImpl *impl, int64_t position);
static const RegionStateOps *unmapped_request_unmap (AsyncRegionImpl *impl);
static const RegionStateOps *unmapped_process       (AsyncRegionImpl *impl);
static const RegionStateOps *map_req_request_map    (AsyncRegionImpl *impl, int64_t position);
static const RegionStateOps *map_req_request_unmap  (AsyncRegionImpl *impl);
static const RegionStateOps *map_req_process        (AsyncRegionImpl *impl);
static const RegionStateOps *mapped_request_map     (AsyncRegionImpl *impl, int64_t position);
static const RegionStateOps *mapped_request_unmap   (AsyncRegionImpl *impl);
static const RegionStateOps *mapped_process         (AsyncRegionImpl *impl);
static const RegionStateOps *unmap_req_request_map  (AsyncRegionImpl *impl, int64_t position);
static const RegionStateOps *unmap_req_request_unmap(AsyncRegionImpl *impl);
static const RegionStateOps *unmap_req_process      (AsyncRegionImpl *impl);
static const RegionStateOps *error_request_map      (AsyncRegionImpl *impl, int64_t position);
static const RegionStateOps *error_request_unmap    (AsyncRegionImpl *impl);
static const RegionStateOps *error_process          (AsyncRegionImpl *impl);
static const RegionStateOps *unmanaged_request_map  (AsyncRegionImpl *impl, int64_t position);
static const RegionStateOps *unmanaged_request_unmap(AsyncRegionImpl *impl);
static const RegionStateOps *unmanaged_process      (AsyncRegionImpl *impl);

/* ── Static state tables ─────────────────────────────────────────────────── */

static const RegionStateOps UNMAPPED_OPS       = { unmapped_request_map,   unmapped_request_unmap,    unmapped_process,    "UNMAPPED"        };
static const RegionStateOps MAP_REQUESTED_OPS  = { map_req_request_map,    map_req_request_unmap,     map_req_process,     "MAP_REQUESTED"   };
static const RegionStateOps MAPPED_OPS         = { mapped_request_map,     mapped_request_unmap,      mapped_process,      "MAPPED"          };
static const RegionStateOps UNMAP_REQUESTED_OPS= { unmap_req_request_map,  unmap_req_request_unmap,   unmap_req_process,   "UNMAP_REQUESTED" };
static const RegionStateOps ERROR_OPS          = { error_request_map,      error_request_unmap,       error_process,       "ERROR"           };
static const RegionStateOps UNMANAGED_OPS      = { unmanaged_request_map,  unmanaged_request_unmap,   unmanaged_process,   "UNMANAGED"       };

/* ── Internal state ──────────────────────────────────────────────────────── */

#define NULL_POSITION (-1LL)

struct AsyncRegionImpl {
    FileMapper  *file_mapper;
    int32_t      region_size;
    uint64_t     timeout_ns;
    int          max_file_not_found_errors;
    int          max_beyond_file_size_errors;

    _Atomic(const RegionStateOps *) state;

    int64_t   position;
    uintptr_t address;
    int64_t   requested_position;
    uint64_t  mapped_ns;            /* when this mapping was made; runtime thread only */

    int       error_code;
    int64_t   error_position;   /* the position whose map failed (ERROR state) */
    int       awaited;          /* the last request was one a wrap waited for, not a premap; caller's thread only */
    int       file_not_found_counter;
    int       beyond_file_size_counter;
};

static inline const RegionStateOps *get_state(AsyncRegionImpl *impl)
{
    return atomic_load_explicit(&impl->state, memory_order_acquire);
}

static inline void set_state(AsyncRegionImpl *impl, const RegionStateOps *ops)
{
    atomic_store_explicit(&impl->state, ops, memory_order_release);
}

/* ── UNMAPPED ────────────────────────────────────────────────────────────── */

static const RegionStateOps *unmapped_request_map(AsyncRegionImpl *impl, int64_t position)
{
    impl->error_code         = 0;
    impl->requested_position = position;
    return &MAP_REQUESTED_OPS;
}

static const RegionStateOps *unmapped_request_unmap(AsyncRegionImpl *impl)
{
    (void)impl; return &UNMAPPED_OPS;
}

static const RegionStateOps *unmapped_process(AsyncRegionImpl *impl)
{
    (void)impl; return &UNMAPPED_OPS;
}

/* ── MAP_REQUESTED ───────────────────────────────────────────────────────── */

static const RegionStateOps *map_req_request_map(AsyncRegionImpl *impl, int64_t position)
{
    (void)impl; (void)position; return &MAP_REQUESTED_OPS;
}

static const RegionStateOps *map_req_request_unmap(AsyncRegionImpl *impl)
{
    (void)impl; return &MAP_REQUESTED_OPS;
}

/* CAND-59 test hook — see internal/test_hooks.h. */
#ifdef MMAPQ_TEST_HOOKS
static void (*_Atomic map_process_pre_hook)(const char *, int, int64_t);  /* set while the runtime thread runs */
void mmapq_test_hook_set_async_map_process_pre(void (*fn)(const char *, int, int64_t)) { map_process_pre_hook = fn; }
#define MAP_PROCESS_PRE(impl) do { \
    void (*_hook)(const char *, int, int64_t) = map_process_pre_hook; \
    if (_hook != NULL) { int _rw = 0; \
        const char *_pfx = mmapqi_rolled_prefix_and_mode((impl)->file_mapper, &_rw); \
        _hook(_pfx, _rw, (impl)->requested_position); \
    } \
} while (0)
#else
#define MAP_PROCESS_PRE(impl) do { } while (0)
#endif

static const RegionStateOps *map_req_process(AsyncRegionImpl *impl)
{
    MAP_PROCESS_PRE(impl);
    if (impl->address != 0 && impl->position != NULL_POSITION) {
        file_mapper_unmap(impl->file_mapper, impl->address,
                          impl->position, impl->region_size);
        impl->address  = 0;
        impl->position = NULL_POSITION;
    }

    uintptr_t addr = file_mapper_map(impl->file_mapper,
                                      impl->requested_position, impl->region_size);

    if (file_mapper_is_address(addr)) {
        impl->file_not_found_counter   = 0;
        impl->beyond_file_size_counter = 0;
        impl->address                  = addr;
        impl->position                 = impl->requested_position;
        impl->requested_position       = NULL_POSITION;
        impl->error_code               = 0;
        impl->mapped_ns                = mmapq_monotonic_nanos();
        return &MAPPED_OPS;
    }

    impl->error_code = (addr == FILE_MAPPER_FILE_NOT_FOUND)   ? (int)FILE_MAPPER_FILE_NOT_FOUND
                     : (addr == FILE_MAPPER_BEYOND_FILE_SIZE) ? (int)FILE_MAPPER_BEYOND_FILE_SIZE
                     : (addr == FILE_MAPPER_IO_ERROR)         ? (int)FILE_MAPPER_IO_ERROR
                     : 0;

    if (addr == FILE_MAPPER_FILE_NOT_FOUND)   impl->file_not_found_counter++;
    if (addr == FILE_MAPPER_BEYOND_FILE_SIZE) impl->beyond_file_size_counter++;

    impl->error_position     = impl->requested_position;
    impl->requested_position = NULL_POSITION;
    return &ERROR_OPS;
}

/* ── MAPPED ──────────────────────────────────────────────────────────────── */

static const RegionStateOps *mapped_request_map(AsyncRegionImpl *impl, int64_t position)
{
    if (impl->position == position) return &MAPPED_OPS;
    impl->error_code         = 0;
    impl->requested_position = position;
    return &MAP_REQUESTED_OPS;
}

static const RegionStateOps *mapped_request_unmap(AsyncRegionImpl *impl)
{
    (void)impl; return &UNMAP_REQUESTED_OPS;
}

static const RegionStateOps *mapped_process(AsyncRegionImpl *impl)
{
    (void)impl; return &MAPPED_OPS;
}

/* ── UNMAP_REQUESTED ─────────────────────────────────────────────────────── */

static const RegionStateOps *unmap_req_request_map(AsyncRegionImpl *impl, int64_t position)
{
    (void)impl; (void)position; return &UNMAP_REQUESTED_OPS;
}

static const RegionStateOps *unmap_req_request_unmap(AsyncRegionImpl *impl)
{
    (void)impl; return &UNMAP_REQUESTED_OPS;
}

static const RegionStateOps *unmap_req_process(AsyncRegionImpl *impl)
{
    if (impl->address != 0 && impl->position != NULL_POSITION) {
        file_mapper_unmap(impl->file_mapper, impl->address,
                          impl->position, impl->region_size);
        impl->address            = 0;
        impl->position           = NULL_POSITION;
        impl->requested_position = NULL_POSITION;
    }
    return &UNMAPPED_OPS;
}

/* ── ERROR ───────────────────────────────────────────────────────────────── */

static const RegionStateOps *error_request_map(AsyncRegionImpl *impl, int64_t position)
{
    (void)impl; (void)position; return &ERROR_OPS;
}

static const RegionStateOps *error_request_unmap(AsyncRegionImpl *impl)
{
    (void)impl; return &ERROR_OPS;
}

static const RegionStateOps *error_process(AsyncRegionImpl *impl)
{
    (void)impl; return &ERROR_OPS;
}

/* ── UNMANAGED ───────────────────────────────────────────────────────────── */

static const RegionStateOps *unmanaged_request_map(AsyncRegionImpl *impl, int64_t position)
{
    (void)impl; (void)position;
    MMAP_ASSERT(0, "request_map() on UNMANAGED region — runtime has stopped");
    return &UNMANAGED_OPS;
}

static const RegionStateOps *unmanaged_request_unmap(AsyncRegionImpl *impl)
{
    if (impl->address != 0 && impl->position != NULL_POSITION) {
        file_mapper_unmap(impl->file_mapper, impl->address,
                          impl->position, impl->region_size);
        impl->address  = 0;
        impl->position = NULL_POSITION;
    }
    return &UNMANAGED_OPS;
}

static const RegionStateOps *unmanaged_process(AsyncRegionImpl *impl)
{
    (void)impl; return &UNMANAGED_OPS;
}

/* ── wrap (RegionAccessor interface) ─────────────────────────────────────── */

static WrapResult await_mapped(AsyncRegionImpl *impl, int64_t region_start_position)
{
    const RegionStateOps *s = get_state(impl);
    if (__builtin_expect(s == &MAPPED_OPS && impl->position == region_start_position, 1)) {
        return WRAP_SUCCESS;
    }

    uint64_t start_ns = mmapq_monotonic_nanos();
    int spin = 0;

    /* A permanent failure left by a premap may be long out of date (a full disk
     * that has space again, a file readable again). Forget it and map now; if
     * that fails too, the loop reports it. Not one left by a wrap of this same
     * region that timed out before it saw the outcome: with a timeout shorter than a mapping,
     * every call would forget it and none report it. */
    if (s == &ERROR_OPS && impl->error_code == (int)FILE_MAPPER_IO_ERROR
        && !(impl->awaited && impl->error_position == region_start_position)) {
        impl->error_code = 0;
        set_state(impl, &UNMAPPED_OPS);
    }
    impl->awaited = 1;

    while (1) {
        s = get_state(impl);
        const RegionStateOps *next = s->request_map(impl, region_start_position);
        if (next != s) set_state(impl, next);

        s = get_state(impl);
        if (s == &MAPPED_OPS && impl->position == region_start_position) {
            return WRAP_SUCCESS;
        }

        if (s == &ERROR_OPS) {
            WrapResult result = WRAP_MAP_TIMED_OUT;
            if (impl->error_code == (int)FILE_MAPPER_IO_ERROR) {
                /* Permanent (the mapper classified the errno): report it
                 * now instead of retrying until the timeout — but only for
                 * the position that failed. The ERROR may belong to a
                 * premap of another region that shares this ring slot
                 * (the read-write premap fires at offset 0 of the region
                 * before, CAND-41's batch case: a count store re-wrapping
                 * region N while region N+2's file cannot be created);
                 * then it says nothing about this position: fall through
                 * to the reset below and map this one. */
                if (impl->error_position == region_start_position) {
                    impl->file_not_found_counter   = 0;   /* as the sync region does */
                    impl->beyond_file_size_counter = 0;
                    result = WRAP_IO_ERROR;
                }
            } else if (impl->error_code == (int)FILE_MAPPER_FILE_NOT_FOUND &&
                impl->file_not_found_counter >= impl->max_file_not_found_errors) {
                impl->file_not_found_counter = 0;
                result = WRAP_FILE_NOT_FOUND;
            } else if (impl->error_code == (int)FILE_MAPPER_BEYOND_FILE_SIZE &&
                       impl->beyond_file_size_counter >= impl->max_beyond_file_size_errors) {
                impl->beyond_file_size_counter = 0;
                result = WRAP_BEYOND_FILE_SIZE;
            }
            if (result != WRAP_MAP_TIMED_OUT) {
                impl->error_code = 0;
                set_state(impl, &UNMAPPED_OPS);
                return result;
            }
            /*
             * Counter not yet at threshold — reset ERROR→UNMAPPED so the
             * mapper thread will process another MAP_REQUESTED on the next
             * iteration. Without this reset the region stays stuck in ERROR
             * and the counter never accumulates.
             */
            impl->error_code = 0;
            set_state(impl, &UNMAPPED_OPS);
        }

        if (mmapq_monotonic_nanos() - start_ns >= impl->timeout_ns) {
            return WRAP_MAP_TIMED_OUT;
        }
        mmapq_spin_hint();
        if (++spin >= 1000) {
            spin = 0;
            sched_yield();
        }
    }
}

static WrapResult async_wrap(RegionAccessor *self, int64_t position, Buffer *buffer)
{
    MMAP_ASSERT(self != NULL,   "async_wrap: self is NULL");
    MMAP_ASSERT(buffer != NULL, "async_wrap: buffer is NULL");

    AsyncRegionImpl *impl    = (AsyncRegionImpl *)self->impl;
    int32_t  region_offset   = (int32_t)(position & (impl->region_size - 1));
    int64_t  region_start    = position - region_offset;

    WrapResult r = await_mapped(impl, region_start);
    if (r == WRAP_SUCCESS) {
        buffer->data     = (uint8_t *)impl->address + region_offset;
        buffer->capacity = impl->region_size - region_offset;

        /* Update fast-path cache */
        self->active_address = buffer->data;
        self->active_base    = position;
        self->fast_path_end = position + buffer->capacity;
        self->mapped_capacity = buffer->capacity;
    } else {
        /* The failed wrap may have unmapped the cached region (same-slot remap) */
        region_accessor_invalidate_fast_path(self);
    }
    return r;
}

static WrapResult async_wrap_no_premap(RegionAccessor *self, int64_t position, Buffer *buffer)
{
    return async_wrap(self, position, buffer);
}

static void async_close(RegionAccessor *self)
{
    MMAP_ASSERT(self != NULL, "async_close: self is NULL");

    AsyncRegionImpl *impl  = (AsyncRegionImpl *)self->impl;
    uint64_t start_ns = mmapq_monotonic_nanos();

    while (1) {
        const RegionStateOps *s    = get_state(impl);
        const RegionStateOps *next = s->request_unmap(impl);
        if (next != s) set_state(impl, next);

        s = get_state(impl);
        if (s == &UNMAPPED_OPS || s == &UNMANAGED_OPS) break;
        if (s == &ERROR_OPS) {
            impl->error_code = 0;
            set_state(impl, &UNMAPPED_OPS);
            break;
        }
        if (mmapq_monotonic_nanos() - start_ns >= impl->timeout_ns) break;

        /*
         * Self-drive: process any pending MAP_REQUESTED or UNMAP_REQUESTED
         * here. In normal operation the mapper thread does this, but during
         * close() — particularly in tests where the region is driven manually
         * without a mapper thread — we must drive it ourselves to avoid
         * spinning for the full timeout_ns waiting for a state transition
         * that nobody else will trigger.
         *
         * Calling process_request() from a non-mapper thread during close()
         * is safe: close() is called after the ring is deregistered from the
         * runtime (region_ring_close waits for deregistration), so the mapper
         * thread is guaranteed not to call process_request() concurrently.
         * (If the runtime thread was detached after a join timeout, the ring
         * skips region_close entirely instead — see mapper_detached in
         * region_ring.c — so the guarantee holds by omission there.)
         */
        mmapqi_region_async_process_request((Region *)self);

        mmapq_spin_hint();
    }
}

/* ── Region.map / Region.unmap ───────────────────────────────────────────── */

static int async_map(Region *self, int64_t position)
{
    MMAP_ASSERT(self != NULL,  "async_map: self is NULL");
    if (position < 0) return -1;

    AsyncRegionImpl *impl = (AsyncRegionImpl *)self->base.impl;
    const RegionStateOps *s    = get_state(impl);
    if (s == &ERROR_OPS) {
        /* An earlier request failed, perhaps because it came before the file
         * did: this one starts over. Without it the region would be mapped only
         * when the caller is there. The failures so far do not count against
         * the caller. The runtime thread leaves a region in ERROR alone. */
        impl->error_code               = 0;
        impl->file_not_found_counter   = 0;
        impl->beyond_file_size_counter = 0;
        set_state(impl, &UNMAPPED_OPS);
        s = &UNMAPPED_OPS;
    }
    const RegionStateOps *next = s->request_map(impl, position);
    if (next != s) { impl->awaited = 0; set_state(impl, next); }

    return (get_state(impl) == &MAPPED_OPS && impl->position == position) ? 1 : 0;
}

static int async_unmap(Region *self)
{
    MMAP_ASSERT(self != NULL, "async_unmap: self is NULL");

    AsyncRegionImpl *impl = (AsyncRegionImpl *)self->base.impl;
    const RegionStateOps *s    = get_state(impl);
    const RegionStateOps *next = s->request_unmap(impl);
    if (next != s) set_state(impl, next);

    s = get_state(impl);
    return (s == &UNMAPPED_OPS || s == &UNMANAGED_OPS) ? 1 : 0;
}

/* The mapping stays valid until this thread, the region's user, requests
 * another: the runtime thread only acts on requests. */
static const uint8_t *async_peek(Region *self, int64_t position)
{
    AsyncRegionImpl *impl = (AsyncRegionImpl *)self->base.impl;
    if (get_state(impl) != &MAPPED_OPS || impl->position != position) return NULL;
    return (const uint8_t *)impl->address;
}

/* ── RegionMapper thread interface ───────────────────────────────────────── */

int mmapqi_region_async_process_request(Region *r)
{
    MMAP_ASSERT(r != NULL, "mmapqi_region_async_process_request: r is NULL");
    AsyncRegionImpl *impl = (AsyncRegionImpl *)r->base.impl;
    const RegionStateOps *s    = get_state(impl);
    const RegionStateOps *next = s->process_request(impl);
    if (next != s) { set_state(impl, next); return 1; }
    return 0;
}

/* Take the write fault of every page in the range with a CAS (0 -> 0) on one
 * word of it, as rw_pretouch does before a region is published. Here the
 * region is in use. Each CAS is one atomic step that writes back the value it
 * read or writes nothing, so it cannot lose a byte the producer stores.
 *
 * Not MADV_POPULATE_WRITE: it holds the process's memory-map lock while it
 * waits for the filesystem, so every mmap() and munmap() in the process waits
 * too, a synchronous queue's included (180 ms of a 200 ms freeze, Linux 6.8
 * and 6.18, 2026-12-22). A store that waits held up only itself there.
 *
 * The first CAS fails on a page that holds data. On x86-64 a failed CAS still
 * takes the write fault. Elsewhere it may not store at all (ARM64), so a second
 * one writes back the value just read. That fails only after another store; if
 * from another process, the page may stay read-only here, for one more fault.
 *
 * In C11 terms this races with the producer's memcpy, which is not atomic, and
 * ThreadSanitizer would say so. In the hardware the CAS is ordered against
 * every plain store to its word. So this function alone is left out of the
 * race check. No SIGBUS that the producer would not take itself: a queue
 * file's length only grows and its blocks are reserved (file_mapper_single_rw.c). */
#if defined(__GNUC__) || defined(__clang__)
__attribute__((noinline, no_sanitize("thread")))
#endif
static void retouch_pages(uintptr_t address, int64_t length)
{
    long page = page_size();
    for (int64_t offset = 0; offset < length; offset += page) {
        _Atomic int64_t *word = (_Atomic int64_t *)(address + (uintptr_t)offset);
        int64_t value = 0;
        if (!atomic_compare_exchange_strong_explicit(word, &value, 0, memory_order_relaxed, memory_order_relaxed)) {
#if !defined(__x86_64__)
            atomic_compare_exchange_strong_explicit(word, &value, value, memory_order_relaxed, memory_order_relaxed);
#endif
        }
    }
}

#ifdef MMAPQ_TEST_HOOKS
void mmapq_test_hook_retouch_pages(void *address, int64_t length) { retouch_pages((uintptr_t)address, length); }
#endif

int mmapqi_region_async_retouch(Region *r, int64_t position, int64_t length,
                                uint64_t now_ns, uint64_t min_age_ns)
{
    AsyncRegionImpl *impl = (AsyncRegionImpl *)r->base.impl;
    int64_t start = position & ~(int64_t)(impl->region_size - 1);
    if (get_state(impl) != &MAPPED_OPS || impl->position != start) return 0;
    if (now_ns - impl->mapped_ns < min_age_ns) return 0;
    int64_t to_end = start + impl->region_size - position;
    retouch_pages(impl->address + (uintptr_t)(position - start), length < to_end ? length : to_end);
    return 1;
}

void mmapqi_region_async_unmanage(Region *r)
{
    MMAP_ASSERT(r != NULL, "mmapqi_region_async_unmanage: r is NULL");
    set_state((AsyncRegionImpl *)r->base.impl, &UNMANAGED_OPS);
}

/* ── Factory ─────────────────────────────────────────────────────────────── */

int mmapqi_region_async_create(
    FileMapper *file_mapper,
    int32_t     region_size,
    uint64_t    timeout_ns,
    int         max_file_not_found_errors,
    int         max_beyond_file_size_errors,
    Region    **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (file_mapper == NULL) return MMAPQ_EINVAL;
    if (region_size <= 0) return MMAPQ_EINVAL;
    if ((region_size & (region_size - 1)) != 0) return MMAPQ_EINVAL;

    AsyncRegionImpl *impl = calloc(1, sizeof(AsyncRegionImpl));
    if (impl == NULL) return MMAPQ_ENOMEM;

    impl->file_mapper                 = file_mapper;
    impl->region_size                 = region_size;
    impl->timeout_ns                  = timeout_ns;
    impl->max_file_not_found_errors   = max_file_not_found_errors;
    impl->max_beyond_file_size_errors = max_beyond_file_size_errors;
    impl->position                    = NULL_POSITION;
    impl->address                     = 0;
    impl->requested_position          = NULL_POSITION;
    impl->error_code                  = 0;
    impl->error_position              = NULL_POSITION;
    impl->file_not_found_counter      = 0;
    impl->beyond_file_size_counter    = 0;
    atomic_store_explicit(&impl->state, &UNMAPPED_OPS, memory_order_relaxed);

    Region *r = calloc(1, sizeof(Region));
    if (r == NULL) { free(impl); return MMAPQ_ENOMEM; }

    r->base.wrap           = async_wrap;
    r->base.wrap_no_premap = async_wrap_no_premap;
    r->base.close          = async_close;
    r->base.region_size    = region_size;
    r->base.impl           = impl;

    r->map   = async_map;
    r->unmap = async_unmap;
    r->peek  = async_peek;

    *out = r;
    return 0;
}
