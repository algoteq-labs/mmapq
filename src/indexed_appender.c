#include "internal/platform_internal.h"
#include "internal/region_ring_accessor.h"
#include "indexed_appender.h"
#include "internal/queue_files.h"
#include "internal/queue_meta.h"
#include "internal/queue_region_accessor.h"
#include "internal/appender_meta.h"
#include "internal/appender_id_pool.h"
#include "internal/header_reader.h"
#include "internal/header_codec.h"
#include "internal/payload_walk.h"
#include "internal/payload_iterator.h"
#include "internal/offset_set.h"
#include "internal/uncommitted_payload_iterator.h"
#include "internal/walk_classify.h"
#include "internal/test_hooks.h"
#include "internal/test_reach.h"
#include "internal/mmap_assert.h"
#include "internal/regions_ahead.h"
#include "mmap_platform.h"

#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <stdatomic.h>

/* ── Internal state ──────────────────────────────────────────────────────── */

/* Bounded linear scan to avoid livelock when the appender is far behind
 * the queue head. Falls back to a jump-based search for efficient catch-up. */
#define MAX_LINEAR_ATTEMPTS_BEFORE_SEARCH  100

struct MmapqIndexedAppender {
    char                *directory;
    char                *queue_name;
    uint8_t              appender_id;
    AppenderIdPool      *id_pool;
    AppenderMeta        *appender_meta;
    QueueMeta           *queue_meta;   /* Reconciled meta */
    QueueRegionAccessor *rw_acc;   /* RW header + RW payload (this appender) */
    RegionAccessor      *header_acc;
    RegionAccessor      *payload_acc;

    /* Read-only accessor for jump-based header search fallback */
    QueueRegionAccessor *ro_acc;
    RegionAccessor      *ro_header;
    Buffer               ro_buf;

    /* CAND-58 (spec §4.1): the walk accessor — RO + size-checked. The
     * uncommitted factory's span walk and header scan, the iterator's use
     * phase, and the join's payload walks map through it; it never creates,
     * so a probe of a reclaimed file misses (and classifies) instead of
     * re-creating the file as zeros. */
    QueueRegionAccessor *walk_acc;
    RegionAccessor      *walk_header;
    RegionAccessor      *walk_payload;

    /* The floor that classified the join walk's current overtaken failure
     * (the create-time restart loop's no-progress record). */
    int64_t             walk_ovt_floor;

    /* Append position state */
    int64_t current_index;
    /* Stored by the appending thread only; the runtime thread also reads them,
     * to re-touch the pages ahead (region_ring.c). Use the accessors below. */
    _Atomic int64_t current_header_position;
    _Atomic int64_t current_payload_position;
    int64_t last_appended;   /* payload offset of the most recent append —
                              * commit() fast-path key (CAND-30)            */

    /* Reusable buffers (flyweight) */
    Buffer header_buf;
    Buffer payload_buf;

    /* Iterators — created lazily on first iterator call */
    MmapqPayloadIterator            *uncommitted_inner;
    MmapqUncommittedPayloadIterator *uncommitted_iter;

    int closed;

    /* Outstanding-offset tracking (CAND-49 §3.3): the commit-validation
     * gate. The latest uncommitted offset is flag-tracked in
     * last_pending_offset (never in the set); earlier ones live in the set,
     * refilled by the uncommitted iterator on yield. At the END of the
     * struct so existing field offsets (and the hot paths' object code)
     * are unchanged. */
    OffsetSet            outstanding;
    int64_t              last_pending_offset;  /* PAYLOAD_ITERATOR_NOT_SET when none */

    /* CAND-54: the queue's on-disk archivable flag, cached at open from
     * the queue meta — NEVER the factory argument (a reopened queue keeps
     * its on-disk value; the commit-intent protocol's branch must follow
     * the disk, or a mismatched reopen silently drops the intent). */
    int                  archivable;

    /* APPEND-HOTPATH-01 R2: region_size − PAYLOAD_LENGTH_SIZE, cached once
     * at create from the reconciled meta. region_size is written once at
     * queue creation and cached in the meta (queue_meta.h — nothing mutates
     * it afterward), so the append boundary check needs no per-call pointer
     * chase into the meta. At the struct's end per the CAND-49 offset
     * discipline. */
    int32_t              max_message_length;
};

/* ── Stream offset callbacks ─────────────────────────────────────────────── */

static int64_t appender_start_of_stream(void *ctx)
{
    MmapqIndexedAppender *a = (MmapqIndexedAppender *)ctx;
    return appender_meta_start_offset(a->appender_meta);
}

static int64_t appender_end_of_stream(void *ctx)
{
    MmapqIndexedAppender *a = (MmapqIndexedAppender *)ctx;
    return get_position(&a->current_payload_position);
}

/* Archive line supplier for the uncommitted iterator (CAND-49 §3.9). */
static int64_t appender_archive_offset(void *ctx)
{
    MmapqIndexedAppender *a = (MmapqIndexedAppender *)ctx;
    return appender_meta_archive_offset(a->appender_meta);
}

/* CAND-58: the classification's payload floor — the archive line re-read
 * seq_cst AFTER a walk failure (spec §4.2; never start_offset, L(iv)). */
static int64_t appender_archive_offset_sc(void *ctx)
{
    MmapqIndexedAppender *a = (MmapqIndexedAppender *)ctx;
    return appender_meta_archive_offset_sc(a->appender_meta);
}

/* Refill helper (CAND-49 §3.3): make an iterator-yielded offset
 * committable. Skips the flag-tracked tail (already committable via the
 * fast path) — the skip rule; idempotent add is the backstop for
 * everything else. */
static int appender_refill_uncommitted(void *ctx, int64_t off)
{
    MmapqIndexedAppender *a = (MmapqIndexedAppender *)ctx;
    if (off == a->last_pending_offset) return 0;
    return mmapqi_offset_set_add(&a->outstanding, off);
}

/* ── Start index suppliers for header search ──────────────────────────────── */

static int64_t appender_start_index_from_meta(void *ctx)
{
    return queue_meta_start_index((const QueueMeta *)ctx);
}

/* ── Write padding at region boundary ───────────────────────────────────── */

/* always_inline: same §9.1 anchor as write_payload — keep the shipped
 * hot-path inlining shape under the CAND-49 TU growth. */
static __attribute__((always_inline)) inline int write_padding_if_needed(
    MmapqIndexedAppender *a, int32_t length)
{
    WrapResult r = region_accessor_wrap(a->payload_acc,
                                         get_position(&a->current_payload_position),
                                         &a->payload_buf);
    if (r != WRAP_SUCCESS) return mmapqi_write_wrap_rc(r);   /* EIO or ETIMEDOUT */

    int32_t capacity = a->payload_buf.capacity;

    if (capacity >= length + PAYLOAD_LENGTH_SIZE) {
        return 0;  /* enough space — no padding needed */
    }

    /*
     * Not enough space. Write padding so the payload_walk can skip past
     * this region boundary during recovery.
     *
     * Short padding: capacity <= 4 bytes — don't write anything, just
     *   skip. The walk detects this by seeing capacity <= PAYLOAD_LENGTH_SIZE.
     *
     * Long padding: capacity > 4 bytes — write a negative length field.
     *   Value = -(capacity - PAYLOAD_LENGTH_SIZE), so skip = abs(value) + 4 = capacity.
     */
    if (capacity > PAYLOAD_LENGTH_SIZE) {
        int32_t pad_value = PAYLOAD_LENGTH_SIZE - capacity;  /* negative */
        memcpy(a->payload_buf.data + PAYLOAD_LENGTH_OFFSET, &pad_value, sizeof(int32_t));
    }

    set_position(&a->current_payload_position, get_position(&a->current_payload_position) + capacity);

    /* Re-wrap at next region */
    r = region_accessor_wrap(a->payload_acc,
                              get_position(&a->current_payload_position),
                              &a->payload_buf);
    if (r != WRAP_SUCCESS) return mmapqi_write_wrap_rc(r);
    return 0;
}

/* ── Write payload bytes ─────────────────────────────────────────────────── */

/* always_inline: preserves the shipped hot-path object code exactly — with
 * the CAND-49 append_uncommitted growth in the same TU, gcc -O3 otherwise
 * flips write_payload from inlined (into append/append_uncommitted) to
 * outlined, a silent hot-path change (§9.1 byte identity). Semantics
 * unchanged. */
static __attribute__((always_inline)) inline int write_payload(
    MmapqIndexedAppender *a, const void *data, int32_t length,
    int64_t *out_offset)
{
    /* Order the previous record's payload bytes before this record's
     * length prefix (and before any padding marker below). Added for the
     * torn-tail rule (CAND-50 item 2: a crash tears only the lane's
     * highest-offset uncommitted record); that rule is no longer a
     * promise — the crash contract is framing only (owner 2026-11-13,
     * guide ch5). Framing does not need this fence: it needs only the
     * length store before this record's data (the fence below). Kept: it
     * costs no instructions and backs the documented hint (a crash leaves
     * at most the lane's last record partly written). With LTO=1
     * consecutive appends can be inlined into one stream and plain
     * memcpys carry no ordering guarantee (the CAND-51c §0 reasoning).
     * Compiler barrier only — a signal fence emits no instructions. */
    atomic_signal_fence(memory_order_release);
    MMAP_ASSERT(length + PAYLOAD_LENGTH_SIZE <= queue_meta_region_size(a->queue_meta),
        "write_payload: message too large — must fit within one region. "
        "Increase region_size or reduce message size.");
    int prc = write_padding_if_needed(a, length);
    if (prc != 0) return prc;   /* MMAPQ_EIO or MMAPQ_ETIMEDOUT */

    int64_t payload_offset = get_position(&a->current_payload_position);

    /* Write length prefix */
    memcpy(a->payload_buf.data + PAYLOAD_LENGTH_OFFSET, &length, sizeof(int32_t));
    /* The length store must precede the payload bytes in program order —
     * the no-leftover argument (CAND-49 §3.7, CAND-51c §0): a kill -9 may
     * leave a full length with partial content (the rejoin walk jumps its
     * declared extent) or a zero length (EOS), but never payload bytes
     * past EOS without their length. Plain memcpys carry no ordering
     * guarantee; the -O3 build happens to emit them in order today
     * (CAND-51c objdump evidence). Compiler barrier only — a signal fence
     * emits no instructions; cross-observer visibility is carried by the
     * header CAS (acq_rel) at commit. */
    atomic_signal_fence(memory_order_release);

    /* Write payload bytes */
    memcpy(a->payload_buf.data + PAYLOAD_DATA_OFFSET, data, (size_t)length);

    set_position(&a->current_payload_position, get_position(&a->current_payload_position) + PAYLOAD_LENGTH_SIZE + length);
    a->last_appended           = payload_offset;

    *out_offset = payload_offset;
    return 0;
}

/* ── CAS header commit ───────────────────────────────────────────────────── */

/* CAND-59 test hooks — see internal/test_hooks.h. */
#ifdef MMAPQ_TEST_HOOKS
static void (*mtlh_entry_hook)(uint8_t);
void mmapq_test_hook_set_mtlh_entry(void (*fn)(uint8_t lane)) { mtlh_entry_hook = fn; }
static void (*mtlh_clamped_hook)(uint8_t, int64_t);
void mmapq_test_hook_set_mtlh_clamped(void (*fn)(uint8_t lane, int64_t clamped_index)) { mtlh_clamped_hook = fn; }
static _Atomic int c59_header_not_found_count;
void mmapqi_c59_header_not_found_note(void) { atomic_fetch_add(&c59_header_not_found_count, 1); }
int mmapq_test_hook_c59_header_wrap_not_found_count(void) { return atomic_load(&c59_header_not_found_count); }
#define MTLH_ENTRY() do { if (mtlh_entry_hook != NULL) mtlh_entry_hook(a->appender_id); } while (0)
#define MTLH_CLAMPED(idx) do { if (mtlh_clamped_hook != NULL) mtlh_clamped_hook(a->appender_id, (idx)); } while (0)
#else
#define MTLH_ENTRY() do { } while (0)
#define MTLH_CLAMPED(idx) do { } while (0)
#endif

/* CAND-59 (spec v1.1 §3.2): the commit path's floor check, installed on
 * this appender's RW header ring accessor — fires only on the cold/adoption
 * seam (ring_accessor_wrap), never on the in-region fast path. */
static int commit_header_below_floor(void *ctx, int64_t position)
{
    return header_index(position) < queue_meta_start_index((const QueueMeta *)ctx);
}

/* CAND-59 items 1+2 (spec v1.1 §3.3), cold half: the NOT_FOUND recovery
 * loop (start_index re-read, explicit header create, 1024-retry cap,
 * ECORRUPT diagnostics, prev_floor). noinline (APPEND-HOTPATH-01 R1):
 * always_inline'd into append, the loop's register pressure and its
 * fprintf stack alignment are paid statically in append's prologue on
 * EVERY call (one extra callee-saved push/pop + sub/add — the 4 Ir/msg
 * CAND-59 regression), although the loop never runs on the success path.
 * C59_HOOK_HEADER_NOT_FOUND_NOTE() (mutation-3 witness) fires once per
 * ANOMALOUS entry only: a below-si jump (the stale lane probed below
 * start_index) or a no-progress/cap failure. A clean frontier create —
 * the ordinary boundary crossing — does NOT count. Entered with the hot
 * half's non-SUCCESS result r: anything but FILE_NOT_FOUND (a mapping
 * timeout, or a permanent open/map failure — WRAP_IO_ERROR) is mapped at
 * once (CAND-41). */
__attribute__((noinline)) static int
header_wrap_frontier_cold(MmapqIndexedAppender *a, WrapResult r)
{
    if (r != WRAP_FILE_NOT_FOUND) return mmapqi_write_wrap_rc(r);
    int noted = 0;
    int64_t prev_floor = -1;
    for (int iter = 0; ; iter++) {
        int64_t si = queue_meta_start_index(a->queue_meta);
        if (a->current_index < si) {
            if (!noted) { C59_HOOK_HEADER_NOT_FOUND_NOTE(); noted = 1; }
            a->current_index = si;
            set_position(&a->current_header_position, header_position(si));
        } else {
            /* create failure (not EEXIST), by cause: MMAPQ_EIO, or
             * MMAPQ_ETIMEDOUT at once for a transient errno
             * (mmapqi_write_errno_rc) */
            int crc = mmapqi_queue_region_accessor_header_create(
                          a->rw_acc, get_position(&a->current_header_position));
            if (crc != 0) return crc;
        }
        r = region_accessor_wrap(a->header_acc,
                                 get_position(&a->current_header_position), &a->header_buf);
        if (r == WRAP_SUCCESS) return 0;
        if (r != WRAP_FILE_NOT_FOUND) return mmapqi_write_wrap_rc(r);
        if (si <= prev_floor) {
            if (!noted) { C59_HOOK_HEADER_NOT_FOUND_NOTE(); noted = 1; }
            fprintf(stderr, "mmapq: commit-path header wrap made no progress "
                            "(floor did not advance) — MMAPQ_ECORRUPT\n");
            return MMAPQ_ECORRUPT;
        }
        if (iter >= 1024) {
            if (!noted) { C59_HOOK_HEADER_NOT_FOUND_NOTE(); noted = 1; }
            fprintf(stderr, "mmapq: commit-path header wrap exceeded the "
                            "1024-retry cap — MMAPQ_ECORRUPT\n");
            return MMAPQ_ECORRUPT;
        }
        prev_floor = si;
    }
}

/* CAND-59 items 1+2 (spec v1.1 §3.3): the commit path's header wrap.
 * In-region identical to a bare region_accessor_wrap (always_inline,
 * CAND-45): the fast path is the wrap + one predicted branch; every
 * non-SUCCESS outcome falls through to the cold half above. On
 * WRAP_FILE_NOT_FOUND — a genuinely missing frontier file or the item-2
 * floor rejection — the cold half re-reads start_index: slot below si →
 * jump to si; at/above si → create the file (O_CREAT|O_EXCL; EEXIST =
 * another lane created it) and re-wrap. A repeat NOT_FOUND whose
 * classifying floor did not advance is a bug, not a timeout: ECORRUPT +
 * a distinct stderr line (the region_ring.c convention); the 1024 cap has
 * a second line. Returns 0 on WRAP_SUCCESS, MMAPQ_ECORRUPT on the two
 * corruption exits, and otherwise the failure by cause: MMAPQ_EIO for a
 * permanent create/open/map failure, MMAPQ_ETIMEDOUT for a mapping timeout
 * or a transient errno (CAND-41). Every non-SUCCESS result goes to the cold
 * half, so the inlined part stays the wrap plus one predicted branch. The
 * code rides the return value instead of an out-parameter
 * (APPEND-HOTPATH-01 R1): an address-taken local lives on the stack,
 * forcing a frame on callers that inline this. */
static __attribute__((always_inline)) inline int
header_wrap_frontier(MmapqIndexedAppender *a)
{
    WrapResult r = region_accessor_wrap(a->header_acc,
                                        get_position(&a->current_header_position),
                                        &a->header_buf);
    if (__builtin_expect(r == WRAP_SUCCESS, 1)) return 0;
    return header_wrap_frontier_cold(a, r);
}

static int move_to_last_header(MmapqIndexedAppender *a)
{
    MTLH_ENTRY();
    /* CAND-59 item 3: one start_index read at entry; jump if behind — no
     * 100-slot below-si probe, no cold wrap into a reclaimed file. */
    int64_t si = queue_meta_start_index(a->queue_meta);
    if (a->current_index < si) a->current_index = si - 1;  /* the loop's ++ lands on si */
    MTLH_CLAMPED(a->current_index + 1);
    int attempts = 0;
    while (attempts < MAX_LINEAR_ATTEMPTS_BEFORE_SEARCH) {
        attempts++;
        a->current_index++;
        set_position(&a->current_header_position, header_position(a->current_index));

        int rc = header_wrap_frontier(a);
        if (rc != 0) return rc;

        _Atomic uint64_t *hp = (_Atomic uint64_t *)a->header_buf.data;
        if (atomic_load_explicit(hp, memory_order_acquire) == HEADER_NULL) {
            return 0;
        }
    }

    /* More than MAX_LINEAR_ATTEMPTS_BEFORE_SEARCH behind. current_index is
     * committed. Search the header regions already mapped for writing first; the
     * read-only search maps on demand, waiting for the runtime thread. */
    int64_t last_index = mmapqi_header_search_prepared(
        a->header_acc, a->current_index, appender_start_index_from_meta, a->queue_meta);
    if (last_index == HEADER_NULL_INDEX) {
        last_index = mmapqi_header_search_last_index(
            a->current_index + 1,
            appender_start_index_from_meta, a->queue_meta,
            a->ro_header, &a->ro_buf,
            a->queue_name);
    }

    if (last_index == HEADER_NULL_INDEX) {
        a->current_index++;
    } else {
        a->current_index = last_index + 1;
    }

    int64_t start_index = queue_meta_start_index(a->queue_meta);
    if (a->current_index < start_index) {
        a->current_index = start_index;
    }

    set_position(&a->current_header_position, header_position(a->current_index));

    int rc = header_wrap_frontier(a);
    if (rc != 0) return rc;

    return 0;
}

/* always_inline (CAND-45): GCC stopped inlining commit_header during the
 * hardening campaign — append went 99 → 137 Ir/msg (reviewer pack
 * audit/claude-hotpath-drift/, callgrind exclusive, release flags). The
 * attribute restores the shipped shape: 102. Same flip mechanism as the
 * CAND-49 anchors on write_payload / write_padding_if_needed above. */
static __attribute__((always_inline)) inline int commit_header(MmapqIndexedAppender *a, int64_t payload_offset, int64_t *out_index)
{
    /* Encoded positions are STARTS — limited to the 56-bit field (2^56−1),
     * one tighter than the start_offset open check (CAND-32 spec §2). */
    if (payload_offset < INITIAL_PAYLOAD_POSITION ||
        payload_offset > (int64_t)HEADER_PAYLOAD_MASK)
        return MMAPQ_ECORRUPT;

    uint64_t header = header_encode(a->appender_id, payload_offset);

    int rc = header_wrap_frontier(a);
    if (rc != 0) return rc;

    _Atomic uint64_t *hp = (_Atomic uint64_t *)a->header_buf.data;
    ASSERT_HEADER_ALIGNED(hp);
    uint64_t expected    = HEADER_NULL;

    while (__builtin_expect(!atomic_compare_exchange_strong_explicit(
               hp, &expected, header,
               memory_order_acq_rel, memory_order_acquire), 0)) {
        int mrc = move_to_last_header(a);
        if (mrc) return mrc;

        rc = header_wrap_frontier(a);
        if (rc != 0) return rc;

        hp       = (_Atomic uint64_t *)a->header_buf.data;
        expected = HEADER_NULL;
    }

    *out_index = a->current_index;
    a->current_index++;
    set_position(&a->current_header_position, header_position(a->current_index));

    return 0;
}

/* ── Initialise append position after (re)start ──────────────────────────── */

/* Walk forward from `from` to the end of the payload stream. CAND-58 (spec
 * §4.1): the walk maps through the WALK accessor — read-only and
 * size-checked — not the writer's RW accessor. The RW wrap was size-checked
 * but created/extended (the CAND-51e shape), and on a reclaimed file it
 * RE-CREATED the file as zeros (CAND-58); the plain RO payload path skips
 * the file-size check (Anti-Pattern E — correct for header-driven readers,
 * wrong for a walk that probes past committed data: a message ending exactly
 * at an in-file region end with the next region never grown SIGBUSed, and a
 * tail padding marker whose skip-target file was never created read as
 * ECORRUPT instead of EOS). The walk accessor's RO + check_file_size=1 wrap
 * preserves both corrections (EOS at the frontier, no SIGBUS) and never
 * creates: a map miss classifies (mmapqi_walk_classify, §4.2) — below the
 * re-read line → MMAPQI_WALK_RESTART (the join recomputes JoinBase);
 * at/above → EOS (positions >= `from` are past everything this walk knows
 * written: the frontier). It never writes at start_offset (CAND-30, I5).
 * The pre-wrap is required: post-D8 the walk maps a missing or too-short
 * file at a wrap site to the map-miss outcome — only this pre-wrap makes
 * "no file" the end of the stream here. */
#ifdef MMAPQ_TEST_HOOKS
static int     appender_walk_site = -1;
static int32_t appender_walk_rc;
static int     appender_walk_fired;
void mmapq_test_hook_set_appender_walk_result(int site, int32_t rc)
{ appender_walk_site = site; appender_walk_rc = rc; appender_walk_fired = 0; }
int mmapq_test_hook_appender_walk_fired(void) { return appender_walk_fired; }
#define WALK_HOOK(site, v) do { if (appender_walk_site == (site)) { (v) = appender_walk_rc; appender_walk_fired++; } } while (0)
#else
#define WALK_HOOK(site, v) do { } while (0)
#endif

/* Classification of a join-walk map miss at `probing` (CAND-58 §4.2):
 * below the re-read line → MMAPQI_WALK_RESTART (the floor recorded in
 * a->walk_ovt_floor); at/above → EOS (0) or, at a known-written position,
 * MMAPQ_ECORRUPT. */
static int join_walk_classify(MmapqIndexedAppender *a, int64_t probing,
                              int64_t known_written_end)
{
    int64_t f;
    MmapqiWalkClass c = mmapqi_walk_classify(probing, known_written_end,
                                             appender_archive_offset_sc, a, &f);
    if (c == MMAPQI_WALK_OVERTAKEN) {
        a->walk_ovt_floor = f;
        return MMAPQI_WALK_RESTART;
    }
    if (c == MMAPQI_WALK_EOS) return 0;
    return MMAPQ_ECORRUPT;
}

static int walk_payload_to_end(MmapqIndexedAppender *a, int64_t from,
                               int64_t *out_end)
{
    RegionAccessor *walk_payload = a->walk_payload;
    int64_t probing = from;
    while (1) {
        C58_HOOK_JOIN_WALK_STEP(probing);
        WrapResult wr = region_accessor_wrap_no_premap(walk_payload, probing,
                                                       &a->payload_buf);
        if (wr == WRAP_FILE_NOT_FOUND || wr == WRAP_BEYOND_FILE_SIZE) {
            int crc = join_walk_classify(a, probing, from);
            if (crc == MMAPQI_WALK_RESTART) return MMAPQI_WALK_RESTART;
            if (crc != 0) return crc;
            break;   /* EOS: the frontier */
        }
        if (wr == WRAP_MAP_TIMED_OUT)
            return MMAPQ_ETIMEDOUT;
        if (wr == WRAP_IO_ERROR)     /* READ-PERM-EOS-01: unreadable, not damage */
            return MMAPQ_EIO;
        if (wr != WRAP_SUCCESS)
            return MMAPQ_ECORRUPT;
        int64_t msg_off = PAYLOAD_ITERATOR_NOT_SET;
        int32_t len = mmapqi_payload_walk_advance(a->queue_name, &probing,
                                                  &msg_off,
                                                  walk_payload, &a->payload_buf);
        WALK_HOOK(0, len);
        if (len == MMAPQI_WALK_MAP_MISS) {
            int crc = join_walk_classify(a, probing, from);
            if (crc == MMAPQI_WALK_RESTART) return MMAPQI_WALK_RESTART;
            if (crc != 0) return crc;
            break;   /* EOS: probing is the failing (padding-adopted) position */
        }
        if (len == 0) break;
        if (len < 0) return len;   /* D8: timeout vs corruption propagates */
    }
    *out_end = probing;
    return 0;
}

/* walk_floor (CAND-58 §4.4): 0 on the first pass; on a restart, the floor
 * that classified the failure — the restart-floor rule: the payload walks
 * begin at or above it (the tail between a below-line last live header and
 * the line is uncommittable by L(i), and the line is always a record
 * boundary, so walking from the line reaches the same EOS). The walks map
 * through the walk accessor (RO, size-checked); a map miss classifies via
 * join_walk_classify — OVERTAKEN returns MMAPQI_WALK_RESTART to the
 * create-time restart loop. */
static int initialise_append_position(MmapqIndexedAppender *a, int64_t start_index,
                                      int64_t walk_floor)
{
    /* CAND-54 ruling 2: the join clears a stale commit intent. A writer
     * killed after its intent store would otherwise pin this lane's
     * reclaim from the intent's file upward forever (the stated liveness
     * cost). Safe here: one lane, one writer — the previous incarnation
     * is gone by the appender-id-pool rule, so nothing in flight owns the
     * slot. Harmless on non-archivable queues (the slot is never set). */
    appender_meta_intent_clear(a->appender_meta);

    /*
     * Step 1: Use the stored RO accessor to find lastIndex via
     *         exponential+binary search. RO accessor allows non-sequential
     *         random access jumps without polluting RW region mapping state.
     */
    RegionAccessor *ro_header = a->ro_header;
    Buffer         *ro_buf   = &a->ro_buf;

    /* START-INDEX-REOPEN-01: the caller's start_index seeds the queue meta
     * of a NEW queue and nothing else ("used ONLY if creating new",
     * indexed_queue.h). The join works from the stored value: searching
     * from a larger argument read as "queue empty" and put current_index
     * there, so the next commit landed above empty header slots, out of
     * pollers' and last_index's reach. For a new queue the two are equal. */
    start_index = queue_meta_start_index(a->queue_meta);

    int64_t last_index = mmapqi_header_search_last_index(
        start_index,
        appender_start_index_from_meta, a->queue_meta,
        ro_header, ro_buf,
        a->queue_name);

    /* I5: never read headers below start_index — those files may have been
     * deleted (P12). One acquire load; a concurrent archive advancing it
     * further is covered by the deletion protocol (doc/design/archiving-design.md). */
    int64_t scan_floor = queue_meta_start_index(a->queue_meta);

    if (last_index == HEADER_NULL_INDEX) {
        /* Queue is empty — start at the stored start_index; walk from
         * the join anchor to the end of stream (no file yet = the
         * offset). */
        a->current_index = start_index;
        int64_t anchor = appender_join_anchor(a->appender_meta);
        if (anchor < walk_floor) anchor = walk_floor;   /* the restart floor */
        int64_t stream_end = get_position(&a->current_payload_position);
        int wrc = walk_payload_to_end(a, anchor, &stream_end);
        set_position(&a->current_payload_position, stream_end);
        if (wrc != 0) return wrc;
    } else {
        a->current_index = last_index + 1;

        /*
         * Step 2: Scan backwards from lastIndex to find this appender's
         *         last committed header, bounded at start_index. Linear
         *         scan — no jumping — since we need to walk the payload
         *         stream forward from that point.
         */
        int64_t committed_payload_pos = PAYLOAD_ITERATOR_NOT_SET;

        for (int64_t i = last_index; i >= scan_floor; i--) {
            uint64_t hdr = mmapqi_header_read(ro_header, ro_buf, i, a->queue_name);
            if (hdr == HEADER_NULL) break;
            if (header_appender_id(hdr) == a->appender_id) {
                committed_payload_pos = header_payload_position(hdr);
                break;
            }
        }

        if (committed_payload_pos == PAYLOAD_ITERATOR_NOT_SET) {
            /* No committed entry in the live range for this appender —
             * walk forward from the join anchor (CAND-54 L(ii)) to the
             * end of the stream */
            int64_t anchor = appender_join_anchor(a->appender_meta);
            if (anchor < walk_floor) anchor = walk_floor;   /* the restart floor */
            int64_t stream_end = get_position(&a->current_payload_position);
            int wrc = walk_payload_to_end(a, anchor, &stream_end);
            set_position(&a->current_payload_position, stream_end);
            if (wrc != 0) return wrc;
        } else {
            /*
             * Step 3: Walk payload forward past the committed message
             *         and any uncommitted tail, to find the true end
             *         of the payload stream. CAND-58: the walk accessor,
             *         like walk_payload_to_end — RO + size-checked, never
             *         creating; a map miss classifies (the committed
             *         record's position is known-written by header
             *         evidence; the tail past its end is the frontier).
             */
            RegionAccessor *walk_payload = a->walk_payload;
            Buffer         *walk_buf     = &a->payload_buf;

            /* The restart-floor rule (§4.4): when the last live header sits
             * below the classifying floor, its record is archived (the line
             * never moves back) — walk from the floor instead. */
            int64_t probing = committed_payload_pos < walk_floor
                              ? walk_floor : committed_payload_pos;
            int64_t msg_off = PAYLOAD_ITERATOR_NOT_SET;
            int64_t tail_known_written = probing;   /* past it: the frontier */

            /* Walk past the committed message itself first (skipped when the
             * restart floored past it — its bytes are legitimately gone) */
            if (probing == committed_payload_pos) {
                C58_HOOK_JOIN_WALK_STEP(probing);
                int32_t len = mmapqi_payload_walk_advance(a->queue_name,
                                                    &probing, &msg_off,
                                                    walk_payload, walk_buf);
                WALK_HOOK(1, len);
                if (len == MMAPQI_WALK_MAP_MISS) {
                    int crc = join_walk_classify(a, committed_payload_pos,
                                                 committed_payload_pos + 1);
                    if (crc != 0) return crc;   /* RESTART or ECORRUPT */
                    /* EOS is impossible here: the committed record is
                     * known-written, so a miss at it classified CORRUPT */
                    return MMAPQ_ECORRUPT;
                }
                if (len < 0) return len;   /* D8: timeout vs corruption propagates */
                if (len == 0) {
                    /* End of stream where a committed message must exist */
                    return MMAPQ_ECORRUPT;
                }
                tail_known_written = probing;   /* the committed record's end */
            }

            /* Walk past any uncommitted tail */
            while (1) {
                int64_t next_probing = probing;
                int64_t next_msg_off = PAYLOAD_ITERATOR_NOT_SET;
                C58_HOOK_JOIN_WALK_STEP(next_probing);
                int32_t next_len = mmapqi_payload_walk_advance(a->queue_name,
                                                          &next_probing,
                                                          &next_msg_off,
                                                          walk_payload, walk_buf);
                WALK_HOOK(2, next_len);
                if (next_len == MMAPQI_WALK_MAP_MISS) {
                    int crc = join_walk_classify(a, next_probing,
                                                 tail_known_written);
                    if (crc == MMAPQI_WALK_RESTART) return MMAPQI_WALK_RESTART;
                    if (crc != 0) return crc;
                    probing = next_probing;   /* EOS: adopt the failing
                        (padding-adopted) position, as the zeros-read EOS
                        adoption did pre-CAND-58 */
                    break;
                }
                /* CAND-51e: adopt the final advance's position at EOS too —
                 * payload_walk sets it past a terminal padding skip (short
                 * or marker), and the walker must apply the writer's rule at
                 * each position: the next write belongs past the padding
                 * (walk_payload_to_end adopts via its direct probing, and
                 * the batch twin's recover/skip adopt likewise). Dropping it
                 * here placed the next write ON a terminal marker when the
                 * rejoin walked from a committed base — the two rejoin paths
                 * disagreed by the skip. */
                if (next_len == 0) { probing = next_probing; break; }
                /* A walk error leaves probing unadvanced; without this the loop
                 * would spin forever on a corrupt tail. D8: the walk's code
                 * propagates verbatim (timeout is retryable, corruption is
                 * not), matching the first walk's propagation above. */
                if (next_len < 0) return next_len;
                probing = next_probing;
            }

            set_position(&a->current_payload_position, probing);
        }
    }

    set_position(&a->current_header_position, header_position(a->current_index));

    /*
     * Step 4: Eager-wrap RW regions to trigger file creation and initial
     *         mapping before the first append. Eliminates first-message
     *         latency spike.
     */
    int join_rc = header_wrap_frontier(a);
    if (join_rc != 0) return join_rc;
    WrapResult pr = region_accessor_wrap(a->payload_acc, get_position(&a->current_payload_position), &a->payload_buf);
    if (pr != WRAP_SUCCESS) return mmapqi_write_wrap_rc(pr);
    return 0;
}

/* ── Internal constructor ────────────────────────────────────────────────── */

/* ALLOC-FAIL-01: a failed allocation before the appender owns the pool
 * still releases the acquired id and closes the pool (it used to keep
 * the id: the next create with that id was MMAPQ_EIDCONFLICT). */
static int create_fail_early(MmapqIndexedAppender *a, AppenderIdPool *pool, uint8_t id)
{
    mmapqi_appender_id_pool_release(pool, id);
    mmapqi_appender_id_pool_close(pool);
    if (a != NULL) {
        free(a->directory);
        free(a->queue_name);
        free(a);
    }
    return MMAPQ_ENOMEM;
}

static int appender_create_internal(
    const char     *directory,
    const char     *queue_name,
    int32_t         region_size,
    int             ring_size,
    int64_t         max_file_size,
    uint64_t        timeout_ns,
    int             archivable,
    MmapqRuntime        *runtime,
    AppenderIdPool *id_pool,
    uint8_t         appender_id,
    int64_t         start_index,
    int             regions_to_map_ahead,
    MmapqIndexedAppender **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;

    MmapqIndexedAppender *a = calloc(1, sizeof(MmapqIndexedAppender));
    if (a == NULL) return create_fail_early(a, id_pool, appender_id);

    a->directory    = strdup(directory);
    if (a->directory == NULL) return create_fail_early(a, id_pool, appender_id);
    a->queue_name   = strdup(queue_name);
    if (a->queue_name == NULL) return create_fail_early(a, id_pool, appender_id);
    a->appender_id  = appender_id;
    a->id_pool      = id_pool;
    a->closed       = 0;

    a->current_index           = MMAPQ_INDEXED_APPENDER_NOT_INITIALISED;
    set_position(&a->current_header_position, MMAPQ_INDEXED_APPENDER_NOT_INITIALISED);
    set_position(&a->current_payload_position, MMAPQ_INDEXED_APPENDER_NOT_INITIALISED);

    /* CAND-49 §3.3: the outstanding-offset set is allocated at create
     * (initial capacity 16 slots = 15 + the standing spare), so the
     * deferred-path adds never allocate. Pure memory — unwind before the
     * queue meta open keeps the existing error paths unchanged. */
    mmapqi_offset_set_init(&a->outstanding);
    a->last_pending_offset = PAYLOAD_ITERATOR_NOT_SET;
    if (mmapqi_offset_set_reserve(&a->outstanding, OFFSET_SET_INITIAL_CAPACITY - 1) != 0) {
        mmapqi_appender_id_pool_release(a->id_pool, a->appender_id);
        mmapqi_appender_id_pool_close(a->id_pool);
        free(a->directory);
        free(a->queue_name);
        free(a);
        return MMAPQ_ENOMEM;
    }

    /*
     * Open (or create) the queue meta file.
     */
    int rc = mmapqi_queue_meta_open_rw(directory, queue_name,
                                 start_index,
                                 region_size, max_file_size,
                                 archivable,
                                 QUEUE_TYPE_NORMAL,
                                 &a->queue_meta);
    if (rc != 0) {
        mmapqi_offset_set_destroy(&a->outstanding);
        mmapqi_appender_id_pool_release(a->id_pool, a->appender_id);
        mmapqi_appender_id_pool_close(a->id_pool);
        free(a->directory);
        free(a->queue_name);
        free(a);
        return rc;
    }

    /* Adopt contractual parameters from meta */
    int32_t reconciled_region_size   = queue_meta_region_size(a->queue_meta);
    int64_t reconciled_max_file_size = queue_meta_max_file_size(a->queue_meta);
    a->archivable = queue_meta_archivable(a->queue_meta);   /* CAND-54: on-disk value, never the argument */
    if (a->archivable) (void)mmapqi_archive_lock_create(directory, queue_name);
    a->max_message_length = reconciled_region_size - PAYLOAD_LENGTH_SIZE;   /* APPEND-HOTPATH-01 R2 */

    /* Open appender meta (creates file if new) */
    rc = mmapqi_appender_meta_open_rw(directory, queue_name, appender_id, &a->appender_meta);
    if (rc != 0) {
        mmapqi_offset_set_destroy(&a->outstanding);
        if (a->queue_meta) mmapqi_queue_meta_close(a->queue_meta);
        mmapqi_appender_id_pool_release(a->id_pool, a->appender_id);
        mmapqi_appender_id_pool_close(a->id_pool);
        free(a->directory);
        free(a->queue_name);
        free(a);
        return rc;
    }

    /* Create RW region accessors */
    rc = mmapqi_queue_region_accessor_create_rw(
        directory, queue_name, reconciled_region_size, ring_size,
        regions_to_map_ahead,
        reconciled_max_file_size, timeout_ns, runtime, appender_id,
        &a->rw_acc);
    if (rc != 0) {
        mmapqi_offset_set_destroy(&a->outstanding);
        mmapqi_appender_meta_close(a->appender_meta);
        if (a->queue_meta) mmapqi_queue_meta_close(a->queue_meta);
        mmapqi_appender_id_pool_release(a->id_pool, a->appender_id);
        mmapqi_appender_id_pool_close(a->id_pool);
        free(a->directory);
        free(a->queue_name);
        free(a);
        return rc;
    }

    a->header_acc  = queue_region_accessor_header(a->rw_acc);
    a->payload_acc = mmapqi_queue_region_accessor_payload(a->rw_acc, appender_id);

    /* CAND-59 items 2+4: install the commit path's adoption-time floor
     * check on the RW header accessor, before the join's eager wrap. */
    mmapqi_queue_region_accessor_set_header_floor(a->rw_acc, commit_header_below_floor, a->queue_meta);

    /* Create RO accessor for header search fallback */
    rc = mmapqi_queue_region_accessor_create_ro(
        directory, queue_name,
        reconciled_region_size, ring_size,
        0,
        reconciled_max_file_size, timeout_ns, runtime,
        &a->ro_acc);
    if (rc != 0) {
        mmapqi_offset_set_destroy(&a->outstanding);
        if (!mmapqi_queue_region_accessor_close_writer(a->rw_acc))
            mmapqi_queue_meta_close(a->queue_meta);   /* else the runtime thread may still read it */
        mmapqi_appender_meta_close(a->appender_meta);
        mmapqi_appender_id_pool_release(a->id_pool, a->appender_id);
        mmapqi_appender_id_pool_close(a->id_pool);
        free(a->directory);
        free(a->queue_name);
        free(a);
        return rc;
    }
    a->ro_header = queue_region_accessor_header(a->ro_acc);

    /* CAND-58: the walk accessor (RO + size-checked) for the walks/scans */
    rc = mmapqi_queue_region_accessor_create_walk(
        directory, queue_name,
        reconciled_region_size, ring_size,
        REGION_RING_ACCESSOR_DEFAULT_REGIONS_AHEAD,
        reconciled_max_file_size, timeout_ns, runtime,
        &a->walk_acc);
    if (rc != 0) {
        mmapqi_offset_set_destroy(&a->outstanding);
        mmapqi_queue_region_accessor_close(a->ro_acc);
        if (!mmapqi_queue_region_accessor_close_writer(a->rw_acc))
            mmapqi_queue_meta_close(a->queue_meta);   /* else the runtime thread may still read it */
        mmapqi_appender_meta_close(a->appender_meta);
        mmapqi_appender_id_pool_release(a->id_pool, a->appender_id);
        mmapqi_appender_id_pool_close(a->id_pool);
        free(a->directory);
        free(a->queue_name);
        free(a);
        return rc;
    }
    a->walk_header  = queue_region_accessor_header(a->walk_acc);
    a->walk_payload = mmapqi_queue_region_accessor_payload(a->walk_acc, appender_id);
    /* ALLOC-FAIL-01: both payload accessors are kept for the appender's
     * life, so a failed one fails the create (the RW one was unchecked) */
    int prc = mmapqi_region_accessor_failed_rc(a->payload_acc);
    if (prc == 0) prc = mmapqi_region_accessor_failed_rc(a->walk_payload);
    if (prc != 0) {
        mmapqi_offset_set_destroy(&a->outstanding);
        mmapqi_queue_region_accessor_close(a->walk_acc);
        mmapqi_queue_region_accessor_close(a->ro_acc);
        if (!mmapqi_queue_region_accessor_close_writer(a->rw_acc))
            mmapqi_queue_meta_close(a->queue_meta);   /* else the runtime thread may still read it */
        mmapqi_appender_meta_close(a->appender_meta);
        mmapqi_appender_id_pool_release(a->id_pool, a->appender_id);
        mmapqi_appender_id_pool_close(a->id_pool);
        free(a->directory);
        free(a->queue_name);
        free(a);
        return prc;   /* ALLOC-FAIL-01: the creation's cause — MMAPQ_ENOMEM
                       * (allocation) or MMAPQ_ETIMEDOUT (runtime registration) */
    }

    /* Find where to resume appending. CAND-58 §4.4: an overtaken join walk
     * recomputes JoinBase — a fresh pass floored at the classifying line —
     * inside the library, never surfaced; bounded by the no-progress
     * detector + the last-resort cap. */
    int64_t walk_floor = 0, last_line_floor = INT64_MIN;
    int     restarts = 0;
    int     init_rc;
    for (;;) {
        init_rc = initialise_append_position(a, start_index, walk_floor);
        if (init_rc != MMAPQI_WALK_RESTART) break;
        if (mmapqi_walk_restart_permitted(a->walk_ovt_floor, &last_line_floor,
                                          &restarts) != 0) {
            init_rc = MMAPQ_ECORRUPT;
            break;
        }
        walk_floor = a->walk_ovt_floor;
    }
    if (init_rc != 0) {
        mmapqi_offset_set_destroy(&a->outstanding);
        mmapqi_queue_region_accessor_close(a->walk_acc);
        mmapqi_queue_region_accessor_close(a->ro_acc);
        if (!mmapqi_queue_region_accessor_close_writer(a->rw_acc))
            mmapqi_queue_meta_close(a->queue_meta);   /* else the runtime thread may still read it */
        mmapqi_appender_meta_close(a->appender_meta);
        mmapqi_appender_id_pool_release(a->id_pool, a->appender_id);
        mmapqi_appender_id_pool_close(a->id_pool);
        free(a->directory);
        free(a->queue_name);
        free(a);
        return init_rc;
    }

    mmapqi_region_ring_accessor_set_retouch(a->header_acc, &a->current_header_position,
                                            MMAPQI_HEADER_BLOCK_BYTES, mmapqi_retouch_min_window(page_size()));
    mmapqi_region_ring_accessor_set_retouch(a->payload_acc, &a->current_payload_position,
                                            page_size(), mmapqi_retouch_min_window(page_size()));

    *out = a;
    return 0;
}

/* ── Factory functions ───────────────────────────────────────────────────── */

int mmapqi_indexed_appender_create_ahead(
    const char *directory,
    const char *queue_name,
    int32_t     region_size,
    int         ring_size,
    int         regions_to_map_ahead,
    int64_t     max_file_size,
    uint64_t    timeout_ns,
    int         archivable,
    MmapqRuntime    *runtime,
    int         appender_id,
    int64_t     start_index,
    MmapqIndexedAppender **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (directory  == NULL) return MMAPQ_EINVAL;
    if (queue_name == NULL) return MMAPQ_EINVAL;

    /* The pool is opened here and owned by the appender */
    AppenderIdPool *pool = NULL;
    int rc = mmapqi_appender_id_pool_open(directory, queue_name, &pool);
    if (rc != 0) return rc;

    int id = appender_id;
    if (id < 0) id = mmapqi_appender_id_pool_acquire(pool);
    else if (!mmapqi_appender_id_pool_try_acquire(pool, (uint8_t)id)) id = -1;
    if (id < 0) {
        mmapqi_appender_id_pool_close(pool);
        return MMAPQ_EIDCONFLICT;
    }

    return appender_create_internal(directory, queue_name, region_size, ring_size,
                                      max_file_size, timeout_ns, archivable, runtime,
                                      pool, (uint8_t)id, start_index, regions_to_map_ahead, out);
}

int mmapq_indexed_appender_create(
    const char *directory,
    const char *queue_name,
    int32_t     region_size,
    int         ring_size,
    int64_t     max_file_size,
    uint64_t    timeout_ns,
    int         archivable,
    MmapqRuntime    *runtime,
    int64_t     start_index,
    MmapqIndexedAppender **out)
{
    return mmapqi_indexed_appender_create_ahead(
        directory, queue_name, region_size, ring_size, mmapqi_default_regions_ahead(ring_size),
        max_file_size, timeout_ns, archivable, runtime, -1, start_index, out);
}

int mmapq_indexed_appender_create_with_id(
    const char *directory,
    const char *queue_name,
    int32_t     region_size,
    int         ring_size,
    int64_t     max_file_size,
    uint64_t    timeout_ns,
    int         archivable,
    MmapqRuntime    *runtime,
    uint8_t     appender_id,
    int64_t     start_index,
    MmapqIndexedAppender **out)
{
    return mmapqi_indexed_appender_create_ahead(
        directory, queue_name, region_size, ring_size, mmapqi_default_regions_ahead(ring_size),
        max_file_size, timeout_ns, archivable, runtime, appender_id, start_index, out);
}

/* ── mmapq_indexed_appender_append ─────────────────────────────────────────────── */

int64_t mmapq_indexed_appender_append(
    MmapqIndexedAppender *a,
    const void      *data,
    int32_t          length)
{
    if (a == NULL || data == NULL || length <= 0) return MMAPQ_EINVAL;
    if (a->closed) return MMAPQ_ECLOSED;
    if (length > a->max_message_length) return MMAPQ_EMSGSIZE;

    int64_t payload_offset;
    int wrc = write_payload(a, data, length, &payload_offset);
    if (wrc != 0) return wrc;

    int64_t committed;
    int crc = commit_header(a, payload_offset, &committed);
    if (crc != 0) return crc;
    return committed;
}

/* ── mmapq_indexed_appender_append_uncommitted ─────────────────────────────────── */

int64_t mmapq_indexed_appender_append_uncommitted(
    MmapqIndexedAppender *a,
    const void      *data,
    int32_t          length)
{
    if (a == NULL || data == NULL || length <= 0) return MMAPQ_EINVAL;
    if (a->closed) return MMAPQ_ECLOSED;
    if (length > a->max_message_length) return MMAPQ_EMSGSIZE;

    /* CAND-49 §3.3: the latest uncommitted offset is flag-tracked; the
     * previous flag-tracked offset (if any) moves into the outstanding set.
     * Ensure the set's spare slot BEFORE the write — ENOMEM means nothing
     * is written (ruling 5). One compare when the spare exists (the normal
     * case), a grow attempt otherwise. */
    int64_t prev = a->last_pending_offset;
    if (prev != PAYLOAD_ITERATOR_NOT_SET &&
        mmapqi_offset_set_reserve(&a->outstanding, 1) != 0)
        return MMAPQ_ENOMEM;

    int64_t payload_offset;
    int wrc = write_payload(a, data, length, &payload_offset);
    if (wrc != 0) return wrc;

    if (prev != PAYLOAD_ITERATOR_NOT_SET)
        (void)mmapqi_offset_set_add(&a->outstanding, prev);  /* cannot allocate: spare ensured above */
    a->last_pending_offset = payload_offset;
    return payload_offset;
}

/* ── mmapq_indexed_appender_commit ─────────────────────────────────────────────── */

#ifdef MMAPQ_TEST_HOOKS
static void (*commit_pre_hook)(void);
void mmapq_test_hook_set_commit_pre(void (*fn)(void)) { commit_pre_hook = fn; }
static void (*commit_min_pre_hook)(void);
void mmapq_test_hook_set_commit_min_pre(void (*fn)(void)) { commit_min_pre_hook = fn; }
static void (*commit_post_cas_hook)(void);
void mmapq_test_hook_set_commit_post_cas(void (*fn)(void)) { commit_post_cas_hook = fn; }
#endif

int64_t mmapq_indexed_appender_commit(
    MmapqIndexedAppender *a,
    int64_t          payload_offset)
{
    if (a == NULL) return MMAPQ_EINVAL;
    if (a->closed) return MMAPQ_ECLOSED;
    if (payload_offset <= 0) return MMAPQ_EINVAL;

    /* Fast path — the flag-tracked tail, no set access, no shared loads.
     * Proof obligation (CAND-49 §3.4): the flag-tracked offset was written
     * by this incarnation's most recent append_uncommitted and is the
     * lane's tail; every committed payload of the lane sits below it, so
     * the archiver's boundary (end of the highest-position ARCHIVED =
     * committed message of the lane) can never reach it. The CAND-30
     * check is unreachable-unnecessary here, not skipped. Keyed on the last
     * APPENDED offset; "greater than the last committed" is not safe under
     * resequencing (a gap-fill payload below the last committed one would
     * skip the check entirely). */
    if (payload_offset == a->last_appended &&
        payload_offset == a->last_pending_offset) {
        int64_t committed;
        int crc = commit_header(a, payload_offset, &committed);
        if (crc != 0) return crc;   /* flag unchanged — retryable */
        a->last_pending_offset = PAYLOAD_ITERATOR_NOT_SET;
        return committed;
    }

    /* Slow path (gap fill / iterated offsets). Membership is the gate
     * (CAND-49 §3.4, supersedes the CAND-32 C3 line, which is REMOVED):
     * above-last-written, double commit, mid-message, never-written are all
     * non-members. Members: the flag-tracked tail or a set offset (staged
     * by append_uncommitted's move or refilled by the uncommitted
     * iterator). */
    int flagged = (payload_offset == a->last_pending_offset);
    if (!flagged &&
        !mmapqi_offset_set_contains(&a->outstanding, payload_offset))
        return MMAPQ_EINVAL;

    /* CAND-54 commit-intent protocol (spec §2.2), archivable queues only.
     * archivable=0: membership gate + overtaken pre-check + CAS — nothing
     * can raise the boundary or delete files, so the intent, fence,
     * re-check and min are skipped (identical error behaviour; the
     * pre-check keeps its single acquire load). The branch is on the flag
     * cached at open from the queue meta — NEVER the factory argument
     * (the mismatched-flag reopen pin). */
    if (a->archivable) {
        /* 1. intent store (seq_cst) — before the pre-check, so the
         *    listing's inflight term covers the whole window */
        appender_meta_intent_store(a->appender_meta, payload_offset);
        /* 2. overtaken pre-check against max(start_offset, archive line)
         *    (L(i): the line floors the pre-check — a commit min can lower
         *    start_offset below the line, so start_offset alone is not
         *    the floor); both loads seq_cst (spec §2.5) */
        int64_t so   = appender_meta_start_offset_sc(a->appender_meta);
        int64_t line = appender_meta_archive_offset_sc(a->appender_meta);
        int64_t floor = so > line ? so : line;
        if (payload_offset < floor) {
            /* overtaken — final. Clear the intent first (release): a
             * refused commit holds no claim, and a lingering intent would
             * pin the lane's reclaim until the next slow commit or a
             * join. */
            appender_meta_intent_clear(a->appender_meta);
            if (flagged) a->last_pending_offset = PAYLOAD_ITERATOR_NOT_SET;
            else mmapqi_offset_set_remove(&a->outstanding, payload_offset);
            return MMAPQ_EOVERTAKEN;
        }
    } else if (payload_offset < appender_meta_start_offset(a->appender_meta)) {
        /* overtaken — final: drop tracking (flag or set) */
        if (flagged) a->last_pending_offset = PAYLOAD_ITERATOR_NOT_SET;
        else mmapqi_offset_set_remove(&a->outstanding, payload_offset);
        return MMAPQ_EOVERTAKEN;
    }
#ifdef MMAPQ_TEST_HOOKS
    if (commit_pre_hook) commit_pre_hook();
#endif
    int64_t committed;
    int crc = commit_header(a, payload_offset, &committed);
    if (crc != 0) {
        /* Publish failure: every failure return in commit_header precedes
         * a successful CAS, so nothing was published — clear the intent
         * (release). Leaving it set would pin the lane's reclaim for the
         * life of a process that abandons the payload after a timeout —
         * new behaviour versus today (ruling 2026-10-25). A retry stores
         * it again. flag and set UNCHANGED — a transient (ETIMEDOUT)
         * failure is retryable (CAND-49 delta-review fix 1: clearing the
         * flag before the CAS would make the retry EINVAL — neither
         * flagged nor a member — and the payload committable again only
         * after a re-scan). */
        if (a->archivable) appender_meta_intent_clear(a->appender_meta);
        return crc;
    }
#ifdef MMAPQ_TEST_HOOKS
    /* CAND-35 pin: kill -9 between the CAS and the fence + re-check */
    if (commit_post_cas_hook) commit_post_cas_hook();
#endif
    if (a->archivable) {
        /* Race with an archive that published a higher boundary between the
         * pre-check and the CAS: the archiver stores start_offset, fences,
         * then reads headers; this commit stored its header, fences, then
         * reads start_offset — with seq_cst fences on both sides at least
         * one side observes the other, so one of them lowers the boundary
         * below this payload. */
        atomic_thread_fence(memory_order_seq_cst);
        if (payload_offset < appender_meta_start_offset(a->appender_meta)) {
#ifdef MMAPQ_TEST_HOOKS
            /* CAND-37 pin: hold the commit between the archiver's snapshot
             * and its publish, just before the lowering min */
            if (commit_min_pre_hook) commit_min_pre_hook();
#endif
            /* lowers start_offset only; never archive_offset (CAND-49 §3.9;
             * CAND-54 L(iv): the min is UNCHANGED — it may lower
             * start_offset below the line; the line is the floor) */
            appender_meta_start_offset_min(a->appender_meta, payload_offset);
        }
        /* clear the intent (release) LAST — after the header is published
         * and the boundary repair is done (spec §2.2) */
        appender_meta_intent_clear(a->appender_meta);
    }
    if (flagged) a->last_pending_offset = PAYLOAD_ITERATOR_NOT_SET;
    else mmapqi_offset_set_remove(&a->outstanding, payload_offset);
    return committed;
}

int mmapq_indexed_appender_uncommitted_iterator_checked(
    MmapqIndexedAppender *a,
    int64_t          start_offset,
    int64_t          end_offset,
    MmapqUncommittedPayloadIterator **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (a == NULL) return MMAPQ_EINVAL;

    /* Create inner iterator with fixed end-of-stream — over the CAND-58
     * walk accessor (RO, size-checked; never creates) */
    if (a->uncommitted_inner == NULL) {
        int rc = mmapqi_payload_iterator_create(
            a->queue_name,
            a->walk_payload,
            appender_start_of_stream,
            appender_end_of_stream,
            a,
            1, /* fix end-of-stream at init time */
            &a->uncommitted_inner);
        if (rc != 0) return rc;
    }

    if (a->uncommitted_iter == NULL) {
        int rc = mmapqi_uncommitted_iterator_create(
            a->queue_name,
            a->appender_id,
            appender_start_of_stream,
            appender_end_of_stream,
            a,
            appender_archive_offset,          /* CAND-49 §3.9: the archive line */
            appender_archive_offset_sc,       /* CAND-58 §4.2: the classification floor */
            a->walk_header,
            a->uncommitted_inner,
            appender_start_index_from_meta,   /* D8/S3: header scan floor */
            a->queue_meta,
            appender_refill_uncommitted,      /* CAND-49 §3.3: refill on yield */
            a,
            &a->uncommitted_iter);
        if (rc != 0) return rc;
    }

    int rc = mmapqi_uncommitted_iterator_init(a->uncommitted_iter, start_offset, end_offset);
    if (rc != 0) return rc;
    *out = a->uncommitted_iter;
    return 0;
}

int mmapq_uncommitted_iterator_next(
    MmapqUncommittedPayloadIterator *it,
    const void **data,
    int32_t     *length,
    int64_t     *offset)
{
    if (it == NULL || data == NULL || length == NULL || offset == NULL)
        return MMAPQ_EINVAL;

    int r = mmapqi_uncommitted_iterator_advance(it);
    if (r != 1) {
        /* Exhausted (0) or a negative MMAPQ_E* — outputs cleared either way. */
        *data   = NULL;
        *length = 0;
        *offset = MMAPQ_PAYLOAD_ITERATOR_NOT_SET;
        return r;
    }

    Buffer *b = mmapqi_uncommitted_iterator_current(it);
    *data   = b->data;
    *length = b->capacity;
    *offset = it->inner->current_message_offset;   /* record start (length-prefix position) */
    return 1;
}

/* ── Metadata ─────────────────────────────────────────────────────────────── */

uint8_t mmapq_indexed_appender_id(const MmapqIndexedAppender *a)
{
    if (a == NULL) return 0;
    return a->appender_id;
}

int64_t mmapq_indexed_appender_current_index(const MmapqIndexedAppender *a)
{
    if (a == NULL) return 0;
    return a->current_index;
}

int64_t mmapq_indexed_appender_start_offset(const MmapqIndexedAppender *a)
{
    if (a == NULL) return 0;
    return appender_meta_start_offset(a->appender_meta);
}

/* ── mmapq_indexed_appender_close ──────────────────────────────────────────────── */

void mmapq_indexed_appender_close(MmapqIndexedAppender *a)
{
    if (a == NULL || a->closed) return;
    a->closed = 1;

    mmapqi_offset_set_destroy(&a->outstanding);

    if (a->uncommitted_iter != NULL) {
        mmapqi_uncommitted_iterator_destroy(a->uncommitted_iter);
        a->uncommitted_iter = NULL;
    }
    if (a->uncommitted_inner != NULL) {
        mmapqi_payload_iterator_destroy(a->uncommitted_inner);
        a->uncommitted_inner = NULL;
    }
    if (a->appender_meta != NULL) {
        mmapqi_appender_meta_close(a->appender_meta);
        a->appender_meta = NULL;
    }

    if (a->walk_acc != NULL) {
        /* walk_header/walk_payload are owned by walk_acc — no separate close */
        mmapqi_queue_region_accessor_close(a->walk_acc);
        a->walk_acc     = NULL;
        a->walk_header  = NULL;
        a->walk_payload = NULL;
    }

    int detached = 0;
    if (a->rw_acc != NULL) {
        detached = mmapqi_queue_region_accessor_close_writer(a->rw_acc);
        a->rw_acc = NULL;
    }

    /* After the rings: their runtime thread reads start_index before it creates
     * a header file. A thread that could not be stopped may still do so: leak. */
    if (a->queue_meta != NULL) {
        if (!detached) mmapqi_queue_meta_close(a->queue_meta);
        a->queue_meta = NULL;
    }

    if (a->ro_acc != NULL) {
        /* ro_header is owned by ro_acc — no separate close */
        mmapqi_queue_region_accessor_close(a->ro_acc);
        a->ro_acc    = NULL;
        a->ro_header = NULL;
    }

    if (a->id_pool != NULL) {
        mmapqi_appender_id_pool_release(a->id_pool, a->appender_id);
        mmapqi_appender_id_pool_close(a->id_pool);
        a->id_pool = NULL;
    }

    free(a->directory);
    free(a->queue_name);
    /* A ring that could not stop its runtime thread leaked its mapping state,
     * and that state points at this struct's positions: leak the struct too. */
    if (!detached) free(a);
}

/* Test-only reach (see internal/test_reach.h). */
RegionAccessor *mmapqi_appender_header_acc(MmapqIndexedAppender *a)
{
    return a == NULL ? NULL : a->header_acc;
}
RegionAccessor *mmapqi_appender_payload_acc(MmapqIndexedAppender *a)
{
    return a == NULL ? NULL : a->payload_acc;
}
