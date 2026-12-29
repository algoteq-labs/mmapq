#include "internal/appender_meta.h"
#include "internal/mmap_assert.h"
#include "mmap_platform.h"
#include "internal/header_codec.h"

#include <stdlib.h>
#include <string.h>
#include <stdio.h>

/* ── File path helper ────────────────────────────────────────────────────── */

static void appender_meta_file_path(const char *directory, const char *queue_name,
                                     uint8_t appender_id, char *out, size_t out_size)
{
    snprintf(out, out_size, "%s/%s/appender_meta_%u", directory, queue_name, appender_id);
}

/* ── Contents of a new file ──────────────────────────────────────────────── */

static void appender_meta_encode(uint8_t *file, uint8_t appender_id)
{
    /* The archive line starts where start_offset does (CAND-49 §3.9). */
    int64_t start_offset = INITIAL_PAYLOAD_POSITION;
    int16_t id           = (int16_t)appender_id;

    memset(file, 0, APPENDER_META_ENCODED_LENGTH);
    memcpy(file + APPENDER_META_START_OFFSET_OFFSET,   &start_offset, sizeof(start_offset));
    memcpy(file + APPENDER_META_APPENDER_ID_OFFSET,    &id,           sizeof(id));
    memcpy(file + APPENDER_META_ARCHIVE_OFFSET_OFFSET, &start_offset, sizeof(start_offset));
}

/* ── Internal open helper ────────────────────────────────────────────────── */

/* Takes ownership of region: on failure it is destroyed. */
static int appender_meta_from_region(RegionAccessor *region, uint8_t appender_id, AppenderMeta **out)
{
    Buffer buf = {0};
    WrapResult r = region_accessor_wrap(region, 0, &buf);
    if (r != WRAP_SUCCESS) {
        mmapqi_fixed_size_region_destroy(region);
        return MMAPQ_ENOMEM;
    }

    AppenderMeta *m = calloc(1, sizeof(AppenderMeta));
    if (m == NULL) {
        mmapqi_fixed_size_region_destroy(region);
        return MMAPQ_ENOMEM;
    }

    m->region      = region;
    m->base        = buf.data;
    m->appender_id = appender_id;

    /* start_offset is the END of the last archived message, so 2^56 is a
     * legitimate value (region-boundary end) even though header_encode
     * positions are limited to 56 bits. See CAND-32 spec §2. */
    int64_t so = appender_meta_start_offset(m);
    if (so < INITIAL_PAYLOAD_POSITION ||
        so > (int64_t)HEADER_PAYLOAD_MASK + 1) {
        mmapqi_fixed_size_region_destroy(region);
        free(m);
        return MMAPQ_ECORRUPT;
    }

    *out = m;
    return 0;
}

/* ── mmapqi_appender_meta_open_rw ───────────────────────────────────────────────── */

int mmapqi_appender_meta_open_rw(
    const char *directory,
    const char *queue_name,
    uint8_t     appender_id,
    AppenderMeta **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (directory  == NULL) return MMAPQ_EINVAL;
    if (queue_name == NULL) return MMAPQ_EINVAL;

    char path[4096];
    appender_meta_file_path(directory, queue_name, appender_id, path, sizeof(path));
    uint8_t file[APPENDER_META_ENCODED_LENGTH];
    appender_meta_encode(file, appender_id);

    RegionAccessor *region = NULL;
    int rc = mmapqi_fixed_size_region_create_with_contents(
        path, APPENDER_META_ENCODED_LENGTH, file, &region);
    return rc != 0 ? rc : appender_meta_from_region(region, appender_id, out);
}

/* ── mmapqi_appender_meta_open_ro ───────────────────────────────────────────────── */

int mmapqi_appender_meta_open_ro(
    const char *directory,
    const char *queue_name,
    uint8_t     appender_id,
    AppenderMeta **out)
{
    if (out == NULL) return MMAPQ_EINVAL;
    *out = NULL;
    if (directory  == NULL) return MMAPQ_EINVAL;
    if (queue_name == NULL) return MMAPQ_EINVAL;

    char path[4096];
    appender_meta_file_path(directory, queue_name, appender_id, path, sizeof(path));

    RegionAccessor *region = NULL;
    int rc = mmapqi_fixed_size_region_open_ro(path, APPENDER_META_ENCODED_LENGTH, &region);
    return rc != 0 ? rc : appender_meta_from_region(region, appender_id, out);
}

/* ── mmapqi_appender_meta_close ─────────────────────────────────────────────────── */

void mmapqi_appender_meta_close(AppenderMeta *m)
{
    if (m == NULL) return;
    if (m->region != NULL) {
        mmapqi_fixed_size_region_destroy(m->region);
        m->region = NULL;
    }
    free(m);
}
