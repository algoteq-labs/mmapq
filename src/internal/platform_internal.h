#ifndef PLATFORM_INTERNAL_H
#define PLATFORM_INTERNAL_H

#include <errno.h>
#include <stdatomic.h>
#include <stddef.h>
#include <unistd.h>
#include <sys/mman.h>

#include "mmap_platform.h"

/**
 * huge_pages_hint — advise the kernel to use huge pages for a mapped region.
 *
 * Linux: uses madvise with MADV_HUGEPAGE. Requires Transparent Huge Pages (THP)
 *        to be enabled in the kernel (typically 'madvise' or 'always' mode).
 * Non-Linux: no-op (not supported via standard madvise).
 */
static inline void huge_pages_hint(void *addr, size_t length)
{
#if defined(__linux__) && defined(MADV_HUGEPAGE)
    madvise(addr, length, MADV_HUGEPAGE);
#else
    (void)addr;
    (void)length;
#endif
}

/* Linux 5.14. Defined here for builds against older C library headers: whether
 * the call works is decided at run time, by the running kernel. */
#if defined(__linux__) && !defined(MADV_POPULATE_WRITE)
#define MADV_POPULATE_WRITE 23
#endif

/**
 * populate_write — make every page of a mapped range present and writable,
 * without reading or changing its contents. The calling thread takes the
 * page faults. Returns 0, or -1 with errno set (EINVAL on a kernel without
 * MADV_POPULATE_WRITE).
 */
static inline int populate_write(void *addr, size_t length)
{
#ifdef MADV_POPULATE_WRITE
    return madvise(addr, length, MADV_POPULATE_WRITE);
#else
    (void)addr; (void)length;
    errno = EINVAL;
    return -1;
#endif
}

/**
 * page_size — OS memory page size in bytes (cached after first call).
 * The cache is atomic because threads may make the first call together; relaxed,
 * because all of them store the same value and nothing else is published by it.
 *
 * Linux: typically 4096 bytes.
 * All mmap region sizes must be multiples of this value.
 */
static inline long page_size(void)
{
    static _Atomic long cached = 0;
    long size = atomic_load_explicit(&cached, memory_order_relaxed);
    if (__builtin_expect(size == 0, 0)) {
        size = sysconf(_SC_PAGESIZE);
        atomic_store_explicit(&cached, size, memory_order_relaxed);
    }
    return size;
}

/**
 * mmapqi_page_size — runtime page size seen by the queue geometry rule
 * (CAND-38): region_size must be a multiple of this so region mmap offsets
 * stay page-aligned on 16/64 KB-page kernels. Defined in platform.c as a
 * real function so the MMAPQ_TEST_HOOKS override (test_hooks.h) is a single
 * process-global. Generic region layers use page_size() above — the rule
 * is a queue geometry rule, not a mapper rule.
 */
long mmapqi_page_size(void);

/**
 * mmapqi_fs_errno_rc — the MMAPQ_* code for a failed open, mkdir, stat,
 * mmap, flock or file-initialiser call on a queue file or directory.
 *
 * Permanent failures are never MMAPQ_ETIMEDOUT ("transient, retry"):
 *   ENOENT                                      -> MMAPQ_ENOENT (does not exist)
 *   ENOMEM                                      -> MMAPQ_ENOMEM
 *   EINTR, EAGAIN, EMFILE, ENFILE, EBUSY, ENOLCK -> MMAPQ_ETIMEDOUT (transient)
 *   anything else — EACCES, EPERM, ENOTDIR, ELOOP, ENAMETOOLONG, EROFS,
 *   EISDIR, ENODEV, ENOSPC, EDQUOT, EFBIG, EIO, …  -> MMAPQ_EIO (fix the cause)
 *
 * Before 0.2.1 every one of these was MMAPQ_ETIMEDOUT: the int-return
 * conversion mapped each failed call to it without looking at errno.
 * Pass errno saved before any close()/flock() cleanup.
 */
static inline int mmapqi_fs_errno_rc(int err)
{
    switch (err) {
    case ENOENT: return MMAPQ_ENOENT;
    case ENOMEM: return MMAPQ_ENOMEM;
    case EINTR: case EAGAIN: case EMFILE: case ENFILE: case EBUSY: case ENOLCK:
        return MMAPQ_ETIMEDOUT;
    default:     return MMAPQ_EIO;
    }
}

/**
 * mmapqi_write_errno_rc — the same rule on the write path, where an
 * appender creates, opens, extends or maps the next header or payload file
 * while it crosses a file boundary: a transient errno (mmapqi_fs_errno_rc
 * says ETIMEDOUT) stays MMAPQ_ETIMEDOUT and anything else is MMAPQ_EIO.
 * Two outcomes only, because the region layer between the mapper and the
 * appender carries a WrapResult, not an errno; a missing directory or an
 * ENOMEM from mmap here means the queue's files were moved, or a system
 * limit was hit, under a live appender — fix the cause (MMAPQ_EIO).
 */
static inline int mmapqi_write_errno_rc(int err)
{
    return mmapqi_fs_errno_rc(err) == MMAPQ_ETIMEDOUT ? MMAPQ_ETIMEDOUT : MMAPQ_EIO;
}

#endif /* PLATFORM_INTERNAL_H */
