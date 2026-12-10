#include "normfs/event.h"
#include "wire_read.h"

/* Not proved. With ten optional parts in normfs_event_decode the provers do not
 * settle its postcondition in their time limit, so there are no contracts
 * here to read as claims. tests/test_event.c and proto/event_test.rs, which
 * decodes what prost wrote for the same events, check it instead. */

/* proto/event.rs mirrors the structs and asserts the same sizes. */
typedef char normfs_event_decode_sizes_ok[
    sizeof(struct normfs_event_id) == 24 && sizeof(struct normfs_event_stamp) == 32 &&
    sizeof(struct normfs_event_file) == 128 &&
    sizeof(struct normfs_event_in_cloud) == 56 &&
    sizeof(struct normfs_event_upload_failed) == 80 &&
    sizeof(struct normfs_event_disk_file_deleted) == 56 &&
    sizeof(struct normfs_event_disk_cleanup_blocked) == 56 &&
    sizeof(struct normfs_event_memory_wait) == 24 &&
    sizeof(struct normfs_event_queue_state) == 48 &&
    sizeof(struct normfs_event_sent_uncompressed) == 24 &&
    sizeof(struct normfs_event_follower_dropped) == 32 &&
    sizeof(struct normfs_event) == 568 ? 1 : -1];

static int
normfs_event_decode_id(const uint8_t *buf, size_t len, unsigned has, struct gremlin_bytes m,
    struct normfs_event_id *out)
{
	int status;

	out->raw.off = 0u;
	out->raw.len = 0u;
	out->present = 0;
	if (!has) return NORMFS_WIRE_OK;
	status = normfs_wire_id(buf, len, m, &out->raw);
	if (status != NORMFS_WIRE_OK) return status;
	out->present = 1;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_stamp(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_stamp *out)
{
	normfs_Stamp_reader r;
	struct normfs_event_stamp v = {0};
	enum gremlin_error err;

	(void)buf;
	(void)len;
	err = normfs_Stamp_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	v.monotonic_stamp_ns = normfs_Stamp_reader_get_monotonic_stamp_ns(&r);
	v.local_stamp_ns = normfs_Stamp_reader_get_local_stamp_ns(&r);
	v.app_start_id = normfs_Stamp_reader_get_app_start_id(&r);
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_file(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_file *out)
{
	normfs_system_File_reader r;
	struct normfs_event_file v = {0};
	enum gremlin_error err;
	int status;

	err = normfs_system_File_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(m.data, m.len, 10u) ||
	    normfs_wire_repeats(m.data, m.len, 18u))
		return NORMFS_WIRE_ERR_REPEATED;
	status = normfs_event_decode_id(buf, len, r._has.file_id, r.file_id, &v.file_id);
	if (status != NORMFS_WIRE_OK) return status;
	status = normfs_event_decode_id(buf, len, r._has.first_id, r.first_id, &v.first_id);
	if (status != NORMFS_WIRE_OK) return status;
	v.num_entries = normfs_system_File_reader_get_num_entries(&r);
	v.file_bytes = normfs_system_File_reader_get_file_bytes(&r);
	v.raw_bytes = normfs_system_File_reader_get_raw_bytes(&r);
	v.compression = (int64_t)normfs_system_File_reader_get_compression(&r);
	v.encryption = (int64_t)normfs_system_File_reader_get_encryption(&r);
	if (r._has.content_signature)
		v.content_signature = normfs_wire_span_of(buf, len, r.content_signature);
	v.signature_type = (int64_t)normfs_system_File_reader_get_signature_type(&r);
	v.authentication_version = normfs_system_File_reader_get_authentication_version(&r);
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_in_cloud(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_in_cloud *out)
{
	normfs_system_InCloud_reader r;
	struct normfs_event_in_cloud v = {0};
	enum gremlin_error err;
	int status;

	err = normfs_system_InCloud_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(m.data, m.len, 26u))
		return NORMFS_WIRE_ERR_REPEATED;
	if (r._has.key)
		v.key = normfs_wire_span_of(buf, len, r.key);
	v.upload_ms = normfs_system_InCloud_reader_get_upload_ms(&r);
	status = normfs_event_decode_id(buf, len, r._has.in_cloud_through, r.in_cloud_through,
	    &v.in_cloud_through);
	if (status != NORMFS_WIRE_OK) return status;
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_upload_failed(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_upload_failed *out)
{
	normfs_system_UploadFailed_reader r;
	struct normfs_event_upload_failed v = {0};
	enum gremlin_error err;
	int status;

	err = normfs_system_UploadFailed_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(m.data, m.len, 10u))
		return NORMFS_WIRE_ERR_REPEATED;
	status = normfs_event_decode_id(buf, len, r._has.file_id, r.file_id, &v.file_id);
	if (status != NORMFS_WIRE_OK) return status;
	v.reason = (int64_t)normfs_system_UploadFailed_reader_get_reason(&r);
	v.http_status = normfs_system_UploadFailed_reader_get_http_status(&r);
	v.local_bytes = normfs_system_UploadFailed_reader_get_local_bytes(&r);
	v.remote_bytes = normfs_system_UploadFailed_reader_get_remote_bytes(&r);
	if (r._has.error)
		v.error = normfs_wire_span_of(buf, len, r.error);
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_disk_file_deleted(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_disk_file_deleted *out)
{
	normfs_system_DiskFileDeleted_reader r;
	struct normfs_event_disk_file_deleted v = {0};
	enum gremlin_error err;
	int status;

	err = normfs_system_DiskFileDeleted_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(m.data, m.len, 18u))
		return NORMFS_WIRE_ERR_REPEATED;
	v.kind = (int64_t)normfs_system_DiskFileDeleted_reader_get_kind(&r);
	status = normfs_event_decode_id(buf, len, r._has.file_id, r.file_id, &v.file_id);
	if (status != NORMFS_WIRE_OK) return status;
	v.bytes = normfs_system_DiskFileDeleted_reader_get_bytes(&r);
	v.queue_bytes = normfs_system_DiskFileDeleted_reader_get_queue_bytes(&r);
	v.in_cloud = normfs_system_DiskFileDeleted_reader_get_in_cloud(&r) ? 1 : 0;
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_disk_cleanup_blocked(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_disk_cleanup_blocked *out)
{
	normfs_system_DiskCleanupBlocked_reader r;
	struct normfs_event_disk_cleanup_blocked v = {0};
	enum gremlin_error err;
	int status;

	err = normfs_system_DiskCleanupBlocked_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(m.data, m.len, 18u))
		return NORMFS_WIRE_ERR_REPEATED;
	v.reason = (int64_t)normfs_system_DiskCleanupBlocked_reader_get_reason(&r);
	status = normfs_event_decode_id(buf, len, r._has.held_at, r.held_at, &v.held_at);
	if (status != NORMFS_WIRE_OK) return status;
	v.queue_bytes = normfs_system_DiskCleanupBlocked_reader_get_queue_bytes(&r);
	v.limit_bytes = normfs_system_DiskCleanupBlocked_reader_get_limit_bytes(&r);
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_memory_wait(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_memory_wait *out)
{
	normfs_system_MemoryWait_reader r;
	struct normfs_event_memory_wait v = {0};
	enum gremlin_error err;

	(void)buf;
	(void)len;
	err = normfs_system_MemoryWait_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	v.waits = normfs_system_MemoryWait_reader_get_waits(&r);
	v.waiting_ms = normfs_system_MemoryWait_reader_get_waiting_ms(&r);
	v.resumed = normfs_system_MemoryWait_reader_get_resumed(&r) ? 1 : 0;
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_queue_state(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_queue_state *out)
{
	normfs_system_QueueState_reader r;
	struct normfs_event_queue_state v = {0};
	enum gremlin_error err;
	int status;

	err = normfs_system_QueueState_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(m.data, m.len, 10u))
		return NORMFS_WIRE_ERR_REPEATED;
	status = normfs_event_decode_id(buf, len, r._has.last_id, r.last_id, &v.last_id);
	if (status != NORMFS_WIRE_OK) return status;
	v.readonly = normfs_system_QueueState_reader_get_readonly(&r) ? 1 : 0;
	v.wal = normfs_system_QueueState_reader_get_wal(&r) ? 1 : 0;
	v.store = normfs_system_QueueState_reader_get_store(&r) ? 1 : 0;
	v.cloud = normfs_system_QueueState_reader_get_cloud(&r) ? 1 : 0;
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_sent_uncompressed(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_sent_uncompressed *out)
{
	normfs_system_SentUncompressed_reader r;
	struct normfs_event_sent_uncompressed v = {0};
	enum gremlin_error err;

	(void)buf;
	(void)len;
	err = normfs_system_SentUncompressed_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	v.entries = normfs_system_SentUncompressed_reader_get_entries(&r);
	v.bytes = normfs_system_SentUncompressed_reader_get_bytes(&r);
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_decode_follower_dropped(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_event_follower_dropped *out)
{
	normfs_system_FollowerDropped_reader r;
	struct normfs_event_follower_dropped v = {0};
	enum gremlin_error err;
	int status;

	err = normfs_system_FollowerDropped_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(m.data, m.len, 10u))
		return NORMFS_WIRE_ERR_REPEATED;
	status = normfs_event_decode_id(buf, len, r._has.first_missed, r.first_missed, &v.first_missed);
	if (status != NORMFS_WIRE_OK) return status;
	v.present = 1;
	*out = v;
	return NORMFS_WIRE_OK;
}

static int
normfs_event_repeats(const uint8_t *buf, size_t len)
{
	return normfs_wire_repeats(buf, len, 10u) ||
	    normfs_wire_repeats(buf, len, 82u) ||
	    normfs_wire_repeats(buf, len, 90u) ||
	    normfs_wire_repeats(buf, len, 98u) ||
	    normfs_wire_repeats(buf, len, 106u) ||
	    normfs_wire_repeats(buf, len, 114u) ||
	    normfs_wire_repeats(buf, len, 122u) ||
	    normfs_wire_repeats(buf, len, 130u) ||
	    normfs_wire_repeats(buf, len, 138u) ||
	    normfs_wire_repeats(buf, len, 146u);
}

int
normfs_event_decode(const uint8_t *buf, size_t len, struct normfs_event *ev)
{
	normfs_system_Event_reader r;
	struct normfs_event_stamp stamp = {0};
	struct normfs_event_file file = {0};
	struct normfs_event_in_cloud in_cloud = {0};
	struct normfs_event_upload_failed upload_failed = {0};
	struct normfs_event_disk_file_deleted disk_file_deleted = {0};
	struct normfs_event_disk_cleanup_blocked disk_cleanup_blocked = {0};
	struct normfs_event_memory_wait memory_wait = {0};
	struct normfs_event_queue_state queue_state = {0};
	struct normfs_event_sent_uncompressed sent_uncompressed = {0};
	struct normfs_event_follower_dropped follower_dropped = {0};
	struct normfs_wire_span queue = {0u, 0u};
	enum gremlin_error err;
	int status;

	err = normfs_system_Event_reader_init(&r, buf, len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_event_repeats(buf, len)) return NORMFS_WIRE_ERR_REPEATED;
	if (r._has.queue)
		queue = normfs_wire_span_of(buf, len, r.queue);
	if (r._has.stamp) {
		status = normfs_event_decode_stamp(buf, len, r.stamp, &stamp);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (r._has.file) {
		status = normfs_event_decode_file(buf, len, r.file, &file);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (r._has.in_cloud) {
		status = normfs_event_decode_in_cloud(buf, len, r.in_cloud, &in_cloud);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (r._has.upload_failed) {
		status = normfs_event_decode_upload_failed(buf, len, r.upload_failed,
		    &upload_failed);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (r._has.disk_file_deleted) {
		status = normfs_event_decode_disk_file_deleted(buf, len, r.disk_file_deleted,
		    &disk_file_deleted);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (r._has.disk_cleanup_blocked) {
		status = normfs_event_decode_disk_cleanup_blocked(buf, len, r.disk_cleanup_blocked,
		    &disk_cleanup_blocked);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (r._has.memory_wait) {
		status = normfs_event_decode_memory_wait(buf, len, r.memory_wait, &memory_wait);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (r._has.queue_state) {
		status = normfs_event_decode_queue_state(buf, len, r.queue_state, &queue_state);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (r._has.sent_uncompressed) {
		status = normfs_event_decode_sent_uncompressed(buf, len, r.sent_uncompressed,
		    &sent_uncompressed);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (r._has.follower_dropped) {
		status = normfs_event_decode_follower_dropped(buf, len, r.follower_dropped,
		    &follower_dropped);
		if (status != NORMFS_WIRE_OK) return status;
	}

	ev->stamp = stamp;
	ev->type = (int64_t)normfs_system_Event_reader_get_type(&r);
	ev->dropped_before = normfs_system_Event_reader_get_dropped_before(&r);
	ev->queue = queue;
	ev->file = file;
	ev->in_cloud = in_cloud;
	ev->upload_failed = upload_failed;
	ev->disk_file_deleted = disk_file_deleted;
	ev->disk_cleanup_blocked = disk_cleanup_blocked;
	ev->memory_wait = memory_wait;
	ev->queue_state = queue_state;
	ev->sent_uncompressed = sent_uncompressed;
	ev->follower_dropped = follower_dropped;
	return NORMFS_WIRE_OK;
}
