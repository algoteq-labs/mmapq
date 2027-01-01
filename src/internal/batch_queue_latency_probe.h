#ifndef BATCH_QUEUE_LATENCY_PROBE_H
#define BATCH_QUEUE_LATENCY_PROBE_H

#include "mmap_platform.h"
#include <stdint.h>
#include "indexed_batch_queue.h"
#include "runtime.h"

typedef struct BatchQueueLatencyProbe BatchQueueLatencyProbe;

int mmapqi_batch_queue_latency_probe_create(
    uint16_t    instance_id,
    const char *directory,
    const char *request_name,
    const char *response_name,
    int32_t     message_size,
    int         validate_on_server,
    int         validate_on_client,
    MmapqRuntime    *write_runtime,
    MmapqRuntime    *read_runtime,
    BatchQueueLatencyProbe **out);

MMAPQ_CHECK_RESULT
int mmapqi_batch_queue_latency_probe_move_to_end(BatchQueueLatencyProbe *p);

uint64_t mmapqi_batch_queue_latency_probe_execute(BatchQueueLatencyProbe *p);

int64_t mmapqi_batch_queue_latency_probe_validation_errors(BatchQueueLatencyProbe *p);

/**
 * Send a shutdown signal to the external/internal server and wait for the echo.
 *
 * Sends a message with sequence=0 (SHUTDOWN_SEQ) and spins until the echoed
 * response is received or a 2-second timeout elapses. Call this before
 * pthread_join() when using an internal server thread, or before
 * mmapqi_batch_queue_latency_probe_close() when using an external server.
 */
void mmapqi_batch_queue_latency_probe_send_shutdown(BatchQueueLatencyProbe *p);

void mmapqi_batch_queue_latency_probe_close(BatchQueueLatencyProbe *p);

#endif /* BATCH_QUEUE_LATENCY_PROBE_H */
