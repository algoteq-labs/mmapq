#include "mmap_platform.h"

const char *mmapq_strerror(int rc)
{
    switch (rc) {
    case MMAPQ_ECALLBACK: return "transfer callback aborted";
    case MMAPQ_ETIMEDOUT:  return "mapping timeout or transient OS condition — retry";
    case MMAPQ_EINVAL:     return "invalid argument (NULL, zero length, etc.)";
    case MMAPQ_ECLOSED:    return "operation on closed handle";
    case MMAPQ_ECORRUPT:   return "on-disk corruption detected";
    case MMAPQ_ESCHEMA:    return "schema version or queue type mismatch, or on-disk geometry not supported by this build/host";
    case MMAPQ_EEXIST:     return "destination queue already exists";
    case MMAPQ_ENOENT:     return "file or queue does not exist";
    case MMAPQ_EIDCONFLICT: return "requested appender ID already in use";
    case MMAPQ_ENOMEM:     return "internal allocation failure — back off, do not retry hot-loop";
    case MMAPQ_EIO:        return "I/O error on a queue file (permission, path, filesystem) — fix the cause, then retry";
    case MMAPQ_ENOTREADY:  return "meta file exists but not yet fully initialised — transient, retry";
    case MMAPQ_EMSGSIZE:   return "message longer than a region allows (region_size - 4 bytes)";
    case MMAPQ_ENOTARCHIVABLE: return "the queue was created without archiving";
    case MMAPQ_EOVERTAKEN: return "committed too late: archiving has passed the message — append it again";
    default:               return "unknown error";
    }
}
