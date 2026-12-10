#include "normfs/event.h"

/* Not proved: gremlin.c 882ff43 emits write-side contracts only for a message
 * whose message fields are of its own file and that has no singular bool,
 * which leaves SentUncompressed alone. tests/test_event.c checks the bytes. */

/* proto/event.rs mirrors these structs and asserts the same sizes. */
typedef char normfs_event_encode_sizes_ok[
    sizeof(normfs_Id) == 24 && sizeof(normfs_Stamp) == 32 &&
    sizeof(normfs_system_File) == 88 && sizeof(normfs_system_InCloud) == 40 &&
    sizeof(normfs_system_UploadFailed) == 56 &&
    sizeof(normfs_system_DiskFileDeleted) == 48 &&
    sizeof(normfs_system_DiskCleanupBlocked) == 40 &&
    sizeof(normfs_system_MemoryWait) == 32 &&
    sizeof(normfs_system_QueueState) == 24 &&
    sizeof(normfs_system_SentUncompressed) == 24 &&
    sizeof(normfs_system_FollowerDropped) == 16 &&
    sizeof(normfs_system_Event) == 120 && sizeof(bool) == 1 ? 1 : -1];

size_t
normfs_event_size(const normfs_system_Event *m)
{
	return normfs_system_Event_size(m);
}

int
normfs_event_encode(const normfs_system_Event *m, uint8_t *buf, size_t len)
{
	if (m->_size != len || len > 0x7fffffffffffffffu)
		return NORMFS_EVENT_ENCODE_ERR_BAD_LENGTH;
	normfs_system_Event_encode_at(m, buf, 0);
	return NORMFS_EVENT_ENCODE_OK;
}
