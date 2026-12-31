#include "internal/queue_files.h"
#include "mmap_platform.h"
#include <sys/stat.h>
#include <sys/file.h>
#include <dirent.h>
#include <stdlib.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>

/* ── File existence ───────────────────────────────────────────────────────── */

int mmapqi_queue_file_exists(const char *path)
{
    struct stat st;
    return stat(path, &st) == 0;
}

/* Parse exactly the unsigned decimal spelling written by the queue.
 * Check the bound before multiplying, even for arbitrary directory names. */
static int scan_decimal(const char **cursor, int64_t limit, int64_t *out)
{
    const char *p = *cursor;
    if (*p < '0' || *p > '9') return 0;
    if (*p == '0' && p[1] >= '0' && p[1] <= '9') return 0;
    int64_t v = 0;
    do {
        int digit = *p++ - '0';
        if (v > (limit - digit) / 10) return 0;
        v = v * 10 + digit;
    } while (*p >= '0' && *p <= '9');
    *cursor = p;
    *out = v;
    return 1;
}

/* Build <directory>/<queue_name>[/<leaf>] into buf. A path that does not
 * fit is MMAPQ_EIO, the code mmapqi_fs_errno_rc gives the system's own
 * ENAMETOOLONG: a truncated path names some other entry, and a missing one
 * would read as an absent (empty) queue. */
static int queue_path(char *buf, size_t size, const char *directory,
                      const char *queue_name, const char *leaf)
{
    int n = leaf ? snprintf(buf, size, "%s/%s/%s", directory, queue_name, leaf)
                 : snprintf(buf, size, "%s/%s", directory, queue_name);
    return n < 0 || (size_t)n >= size ? MMAPQ_EIO : 0;
}

/* ── Appender ID discovery ───────────────────────────────────────────────── */

int mmapqi_queue_files_get_appender_ids(
    const char *directory,
    const char *queue_name,
    uint8_t    *ids,
    int         max_ids)
{
    char dir_path[4096];
    int prc = queue_path(dir_path, sizeof(dir_path), directory, queue_name, NULL);
    if (prc != 0) return prc;

    DIR *d = opendir(dir_path);
    if (!d) return errno == ENOENT ? 0 : MMAPQ_EIO;

    int count = 0;
    while (count < max_ids) {
        errno = 0;
        struct dirent *entry = readdir(d);
        if (!entry) {
            if (errno) count = MMAPQ_EIO;
            break;
        }
        const char *p = entry->d_name;
        if (strncmp(p, "appender_meta_", 14) != 0) continue;
        p += 14;
        int64_t id;
        if (!scan_decimal(&p, UINT8_MAX, &id) || *p) continue;
        /* Empty: not created yet, or its creation failed (a full disk). No
         * appender has written through it. Opening it would try to create it
         * again, and on a disk that is still full that stopped the listing
         * that could free the space. */
        struct stat st;
        if (fstatat(dirfd(d), entry->d_name, &st, 0) == 0 && st.st_size == 0) continue;
        ids[count++] = (uint8_t)id;
    }
    if (closedir(d) != 0) return MMAPQ_EIO;
    return count;
}

/* ── Payload file listing ─────────────────────────────────────────────────── */

static int cmp_i64(const void *a, const void *b)
{
    int64_t x = *(const int64_t *)a, y = *(const int64_t *)b;
    return (x > y) - (x < y);
}

int mmapqi_queue_files_get_payload_file_indices(
    const char *directory,
    const char *queue_name,
    uint8_t     appender_id,
    int64_t    *indices,
    int         max_indices)
{
    char dir_path[4096];
    int prc = queue_path(dir_path, sizeof(dir_path), directory, queue_name, NULL);
    if (prc != 0) return prc;

    DIR *d = opendir(dir_path);
    if (!d) return errno == ENOENT ? 0 : MMAPQ_EIO;

    /* The listing's parser (scan_decimal): only the exact names the queue
     * writes count, so this display path and the listing agree. */
    int count = 0;
    while (count < max_indices) {
        errno = 0;
        struct dirent *entry = readdir(d);
        if (!entry) {
            if (errno) count = MMAPQ_EIO;
            break;
        }
        const char *p = entry->d_name;
        int64_t id, n;
        if (strncmp(p, "payload_", 8) != 0) continue;
        p += 8;
        if (!scan_decimal(&p, UINT8_MAX, &id) || *p != '_') continue;
        ++p;
        if (!scan_decimal(&p, INT64_MAX, &n) || *p) continue;
        if (id == appender_id) indices[count++] = n;
    }
    if (closedir(d) != 0 && count >= 0) count = MMAPQ_EIO;
    if (count > 1) qsort(indices, (size_t)count, sizeof(int64_t), cmp_i64);
    return count;
}

/* ── Directory scan (listing) ─────────────────────────────────────────────── */

static int cmp_payload_file(const void *a, const void *b)
{
    const QueuePayloadFile *x = a, *y = b;
    if (x->lane != y->lane) return (x->lane > y->lane) - (x->lane < y->lane);
    return (x->index > y->index) - (x->index < y->index);
}

/* Append v to a growing array; 0 or MMAPQ_ENOMEM. */
static int grow_push(void **arr, int *n, int *cap, size_t elem, const void *v)
{
    if (*n == *cap) {
        int ncap = *cap ? *cap * 2 : 64;
        void *na = realloc(*arr, (size_t)ncap * elem);
        if (na == NULL) return MMAPQ_ENOMEM;
        *arr = na;
        *cap = ncap;
    }
    memcpy((char *)*arr + (size_t)*n * elem, v, elem);
    (*n)++;
    return 0;
}

void mmapqi_queue_files_scan_free(QueueFileScan *s)
{
    if (s == NULL) return;
    free(s->headers);
    free(s->payloads);
    memset(s, 0, sizeof *s);
}

int mmapqi_queue_files_scan(const char *directory, const char *queue_name,
                            QueueFileScan *out)
{
    memset(out, 0, sizeof *out);
    char dir_path[4096];
    int prc = queue_path(dir_path, sizeof(dir_path), directory, queue_name, NULL);
    if (prc != 0) return prc;

    DIR *d = opendir(dir_path);
    if (d == NULL) return errno == ENOENT ? 0 : MMAPQ_EIO;

    int hcap = 0, pcap = 0, rc = 0;
    for (;;) {
        errno = 0;
        struct dirent *entry = readdir(d);
        if (!entry) {
            if (errno) rc = MMAPQ_EIO;
            break;
        }
        const char *p = entry->d_name;
        int64_t n, id;
        if (strncmp(p, "header_", 7) == 0) {
            p += 7;
            if (!scan_decimal(&p, INT64_MAX, &n) || *p) continue;
            rc = grow_push((void **)&out->headers, &out->n_headers, &hcap,
                           sizeof n, &n);
        } else if (strncmp(p, "payload_", 8) == 0) {
            p += 8;
            if (!scan_decimal(&p, UINT8_MAX, &id) || *p != '_') continue;
            ++p;
            if (!scan_decimal(&p, INT64_MAX, &n) || *p) continue;
            QueuePayloadFile v = { (uint8_t)id, n };
            rc = grow_push((void **)&out->payloads, &out->n_payloads, &pcap,
                           sizeof v, &v);
        }
        if (rc != 0) break;
    }
    if (closedir(d) != 0 && rc == 0) rc = MMAPQ_EIO;
    if (rc != 0) {
        mmapqi_queue_files_scan_free(out);
        return rc;
    }
    if (out->n_headers > 1)
        qsort(out->headers, (size_t)out->n_headers, sizeof(int64_t), cmp_i64);
    if (out->n_payloads > 1)
        qsort(out->payloads, (size_t)out->n_payloads, sizeof(QueuePayloadFile),
              cmp_payload_file);
    return 0;
}

/* ── Archive lock ─────────────────────────────────────────────────────────── */

/* Opens the lock file, creating it if it is missing. Returns 0 or an MMAPQ_*
 * code. */
static int archive_lock_open(const char *directory, const char *queue_name, int *out_fd)
{
    char path[4096];
    int prc = queue_path(path, sizeof(path), directory, queue_name, "archive.lock");
    if (prc != 0) return prc;

    /* Read-only is enough: the lock is only flock'ed, never written, and
     * flock(2) needs no write access. So every user who can read the file
     * can take the lock — including a lock file an earlier release created
     * 0644 under another user. Created 0664 like the other queue files
     * (filtered by the umask). */
    int fd = open(path, O_RDONLY | O_CREAT, 0664);
    if (fd < 0)
        return (errno == ENOENT) ? MMAPQ_EINVAL : MMAPQ_EIO;
    *out_fd = fd;
    return 0;
}

int mmapqi_archive_lock_create(const char *directory, const char *queue_name)
{
    int fd;
    int rc = archive_lock_open(directory, queue_name, &fd);
    if (rc == 0) close(fd);
    return rc;
}

int mmapqi_archive_lock_acquire(
    const char *directory,
    const char *queue_name,
    int         exclusive,
    int        *out_fd)
{
    int fd;
    int rc = archive_lock_open(directory, queue_name, &fd);
    if (rc != 0) return rc;

    int op = exclusive ? LOCK_EX : LOCK_SH;
    while (flock(fd, op) != 0) {
        if (errno == EINTR) continue;
        close(fd);
        return MMAPQ_EIO;
    }
    *out_fd = fd;
    return 0;
}

/* ── FileIndexSet iteration ───────────────────────────────────────────────── */

int64_t mmapqi_file_index_set_first(const FileIndexSet *s)
{
    if (!s->has_base) return -1;
    for (int w = 0; w < FILE_INDEX_SET_WORDS; w++) {
        if (s->bits[w]) {
            int bit = __builtin_ctz(s->bits[w]);
            return s->base + w * 32 + bit;
        }
    }
    return -1;
}

int64_t mmapqi_file_index_set_next(const FileIndexSet *s, int64_t after)
{
    if (!s->has_base) return -1;
    int64_t start = after - s->base + 1;
    if (start < 0) start = 0;
    if (start >= FILE_INDEX_SET_MAX) return -1;
    int w = (int)(start >> 5);
    int b = (int)(start & 31);

    /* Check remaining bits in the current word */
    uint32_t mask = s->bits[w] >> b;
    if (mask) return s->base + w * 32 + b + __builtin_ctz(mask);

    /* Check subsequent words */
    for (w++; w < FILE_INDEX_SET_WORDS; w++) {
        if (s->bits[w])
            return s->base + w * 32 + __builtin_ctz(s->bits[w]);
    }
    return -1;
}
