/*
 * normfs_event_encode has no proof target: gremlin.c emits no write-side
 * contracts for the system messages. The bytes below were written by prost
 * for the same events before it was dropped.
 */
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "normfs/event.h"

static const uint8_t deleted_bytes[] = {
	0x0a, 0x1a, 0x08, 0x95, 0x9a, 0xef, 0x3a, 0x10, 0x80, 0x80, 0xc0, 0xa5,
	0xcd, 0xd5, 0xb1, 0xb6, 0x18, 0x18, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
	0xff, 0xff, 0xff, 0x01, 0x10, 0x03, 0x18, 0x03, 0x22, 0x12, 0x2f, 0x69,
	0x6e, 0x73, 0x74, 0x2f, 0xd0, 0xba, 0xd0, 0xb0, 0xd0, 0xbc, 0xd0, 0xb5,
	0xd1, 0x80, 0xd0, 0xb0, 0x6a, 0x18, 0x08, 0x01, 0x12, 0x08, 0x0a, 0x06,
	0x06, 0x06, 0x06, 0x06, 0x06, 0x06, 0x18, 0xac, 0x02, 0x20, 0x01, 0x28,
	0x80, 0x80, 0x80, 0x80, 0x80, 0x20
};

static const uint8_t wait_bytes[] = {
	0x0a, 0x1a, 0x08, 0x95, 0x9a, 0xef, 0x3a, 0x10, 0x80, 0x80, 0xc0, 0xa5,
	0xcd, 0xd5, 0xb1, 0xb6, 0x18, 0x18, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
	0xff, 0xff, 0xff, 0x01, 0x10, 0x05, 0x18, 0x03, 0x22, 0x12, 0x2f, 0x69,
	0x6e, 0x73, 0x74, 0x2f, 0xd0, 0xba, 0xd0, 0xb0, 0xd0, 0xbc, 0xd0, 0xb5,
	0xd1, 0x80, 0xd0, 0xb0, 0x7a, 0x09, 0x08, 0xac, 0x02, 0x10, 0xf0, 0xa2,
	0x04, 0x18, 0x01
};

static const uint8_t state_bytes[] = {
	0x0a, 0x1a, 0x08, 0x95, 0x9a, 0xef, 0x3a, 0x10, 0x80, 0x80, 0xc0, 0xa5,
	0xcd, 0xd5, 0xb1, 0xb6, 0x18, 0x18, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
	0xff, 0xff, 0xff, 0x01, 0x10, 0x06, 0x18, 0x03, 0x22, 0x12, 0x2f, 0x69,
	0x6e, 0x73, 0x74, 0x2f, 0xd0, 0xba, 0xd0, 0xb0, 0xd0, 0xbc, 0xd0, 0xb5,
	0xd1, 0x80, 0xd0, 0xb0, 0x82, 0x01, 0x14, 0x0a, 0x0a, 0x0a, 0x08, 0x08,
	0x08, 0x08, 0x08, 0x08, 0x08, 0x08, 0x08, 0x10, 0x01, 0x18, 0x01, 0x20,
	0x01, 0x28, 0x01
};

static const uint8_t sparse_bytes[] = {
	0x0a, 0x00, 0x10, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
	0x01, 0x18, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01,
	0x52, 0x0d, 0x30, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
	0x01, 0x48, 0x07, 0x5a, 0x00, 0x62, 0x06, 0x18, 0xff, 0xff, 0xff, 0xff,
	0x0f, 0x6a, 0x02, 0x12, 0x00, 0x72, 0x00, 0x7a, 0x00, 0x82, 0x01, 0x02,
	0x18, 0x01, 0x8a, 0x01, 0x00, 0x92, 0x01, 0x00
};

static const uint8_t queue_name[] = {
	0x2f, 0x69, 0x6e, 0x73, 0x74, 0x2f, 0xd0, 0xba, 0xd0, 0xb0, 0xd0, 0xbc,
	0xd0, 0xb5, 0xd1, 0x80, 0xd0, 0xb0
};

static int
check(const char *name, normfs_system_Event *ev, const uint8_t *want, size_t want_len)
{
	uint8_t out[256];
	struct normfs_event back;
	size_t size = normfs_event_size(ev);

	if (size != want_len || size >= sizeof out) {
		fprintf(stderr, "event: FAIL %s is %lu bytes, want %lu\n", name,
		    (unsigned long)size, (unsigned long)want_len);
		return 0;
	}
	if (normfs_event_encode(ev, out, size + 1) != NORMFS_EVENT_ENCODE_ERR_BAD_LENGTH) {
		fprintf(stderr, "event: FAIL %s accepts a wrong length\n", name);
		return 0;
	}
	if (normfs_event_encode(ev, out, size) != NORMFS_EVENT_ENCODE_OK ||
	    memcmp(out, want, size) != 0) {
		fprintf(stderr, "event: FAIL %s bytes differ\n", name);
		return 0;
	}
	if (normfs_event_decode(out, size, &back) != NORMFS_WIRE_OK ||
	    (uint32_t)back.type != (uint32_t)ev->type ||
	    back.dropped_before != ev->dropped_before ||
	    back.queue.len != ev->queue.len ||
	    (back.stamp.present != 0) != (ev->stamp != NULL) ||
	    (back.disk_file_deleted.present != 0) != (ev->disk_file_deleted != NULL) ||
	    (back.memory_wait.present != 0) != (ev->memory_wait != NULL) ||
	    (back.queue_state.present != 0) != (ev->queue_state != NULL)) {
		fprintf(stderr, "event: FAIL %s does not decode back\n", name);
		return 0;
	}
	return 1;
}

static int
deleted(normfs_system_Event *ev, const normfs_Id *id)
{
	normfs_system_DiskFileDeleted d = {0};
	struct normfs_event back;

	d.kind = normfs_system_FileKind_FK_STORE;
	d.file_id = id;
	d.bytes = 300u;
	d.in_cloud = true;
	d.queue_bytes = (uint64_t)1 << 40;
	ev->type = normfs_system_EventType_ET_DISK_FILE_DELETED;
	ev->disk_file_deleted = &d;
	if (!check("deleted", ev, deleted_bytes, sizeof deleted_bytes))
		return 0;
	ev->disk_file_deleted = NULL;
	if (normfs_event_decode(deleted_bytes, sizeof deleted_bytes, &back) != NORMFS_WIRE_OK ||
	    back.disk_file_deleted.in_cloud != 1 || back.disk_file_deleted.kind != 1 ||
	    back.disk_file_deleted.file_id.raw.len != id->raw.len ||
	    back.disk_file_deleted.queue_bytes != (uint64_t)1 << 40 ||
	    back.stamp.app_start_id != UINT64_MAX) {
		fprintf(stderr, "event: FAIL deleted fields\n");
		return 0;
	}
	return 1;
}

static int
sparse(void)
{
	normfs_Stamp stamp = {0, 0, 0, 0};
	normfs_Id id = {{NULL, 0}, 0};
	normfs_system_File f = {0};
	normfs_system_InCloud c = {0};
	normfs_system_UploadFailed u = {0};
	normfs_system_DiskFileDeleted d = {0};
	normfs_system_DiskCleanupBlocked b = {0};
	normfs_system_MemoryWait w = {0};
	normfs_system_QueueState q = {0};
	normfs_system_SentUncompressed s = {0};
	normfs_system_FollowerDropped fd = {0};
	normfs_system_Event ev;
	struct normfs_event back;

	/* An enum the schema does not name goes out sign-extended. */
	f.compression = (normfs_system_Compression)-1;
	f.signature_type = (normfs_system_SignatureType)7;
	u.http_status = UINT32_MAX;
	d.file_id = &id;
	q.wal = true;
	memset(&ev, 0, sizeof ev);
	ev.stamp = &stamp;
	ev.type = (normfs_system_EventType)-1;
	ev.dropped_before = UINT64_MAX;
	ev.file = &f;
	ev.in_cloud = &c;
	ev.upload_failed = &u;
	ev.disk_file_deleted = &d;
	ev.disk_cleanup_blocked = &b;
	ev.memory_wait = &w;
	ev.queue_state = &q;
	ev.sent_uncompressed = &s;
	ev.follower_dropped = &fd;
	if (!check("sparse", &ev, sparse_bytes, sizeof sparse_bytes))
		return 0;
	if (normfs_event_decode(sparse_bytes, sizeof sparse_bytes, &back) != NORMFS_WIRE_OK ||
	    (uint32_t)back.type != UINT32_MAX || (uint32_t)back.file.compression != UINT32_MAX ||
	    back.file.signature_type != 7 || back.upload_failed.http_status != UINT32_MAX ||
	    !back.disk_file_deleted.file_id.present || !back.queue_state.wal ||
	    back.queue_state.store || !back.follower_dropped.present ||
	    back.follower_dropped.first_missed.present) {
		fprintf(stderr, "event: FAIL sparse fields\n");
		return 0;
	}
	return 1;
}

int
main(void)
{
	static const uint8_t six[] = {6, 6, 6, 6, 6, 6};
	static const uint8_t eight[] = {8, 8, 8, 8, 8, 8, 8, 8};
	normfs_Stamp stamp = {123456789u, 1760000000000000000u, UINT64_MAX, 0};
	normfs_Id id6 = {{six, sizeof six}, 0};
	normfs_Id id8 = {{eight, sizeof eight}, 0};
	normfs_system_MemoryWait w = {300u, 70000u, true, 0};
	normfs_system_QueueState q = {&id8, true, true, true, true, 0};
	normfs_system_Event ev;

	memset(&ev, 0, sizeof ev);
	ev.stamp = &stamp;
	ev.dropped_before = 3u;
	ev.queue.data = queue_name;
	ev.queue.len = sizeof queue_name;
	if (!deleted(&ev, &id6))
		return 1;

	ev.type = normfs_system_EventType_ET_QUEUE_WAITING_FOR_MEMORY;
	ev.memory_wait = &w;
	if (!check("wait", &ev, wait_bytes, sizeof wait_bytes))
		return 1;

	ev.type = normfs_system_EventType_ET_QUEUE_OPENED;
	ev.memory_wait = NULL;
	ev.queue_state = &q;
	if (!check("state", &ev, state_bytes, sizeof state_bytes))
		return 1;

	return sparse() ? 0 : 1;
}
