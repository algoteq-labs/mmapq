/* Standalone fixture linked with --wrap=readdir by release_controls.py.
 * End of directory preserves errno. A preceding conversion must not turn
 * that into a directory error. */
#include "internal/queue_files.h"
#include "mmap_platform.h"
#include <dirent.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

static const char **names;
static int injected_error;

struct dirent *__wrap_readdir(DIR *dir);
struct dirent *__wrap_readdir(DIR *dir)
{
    static struct dirent entry;
    (void)dir;
    if (!*names) {
        if (injected_error) errno = EIO;
        return NULL;
    }
    strcpy(entry.d_name, *names++);
    return &entry;
}

int main(int argc, char **argv)
{
    if (argc != 2) return 2;
    const char *bad = "header_9999999999999999999999999999999999";
    const char *cases[][10] = {
        {"header_0", bad, NULL},
        {bad, "header_0", NULL},
        {"header_0", "header_01", "header_-1", "header_+1", "header_1x", NULL},
        {"header_0", NULL},
        {"header_0", "payload_256_0", "payload_00_1", "payload_7_9223372036854775808", NULL},
        {"header_0", "payload_255_9223372036854775807", "header_9223372036854775807", NULL}
    };
    for (int i = 0; i < 6; ++i) {
        names = cases[i];
        injected_error = i == 3;
        QueueFileScan s;
        int rc = mmapqi_queue_files_scan(argv[1], "q", &s);
        int ok = injected_error ? rc == MMAPQ_EIO && !s.headers && !s.payloads
            : rc == 0 && s.n_headers == 1 + (i == 5) && s.headers[0] == 0
                && s.n_payloads == (i == 5)
                && (i != 5 || (s.headers[1] == INT64_MAX && s.payloads[0].lane == 255
                               && s.payloads[0].index == INT64_MAX));
        mmapqi_queue_files_scan_free(&s);
        if (!ok) { fprintf(stderr, "scan case %d failed, rc=%d\n", i, rc); return 1; }
    }
    return 0;
}
