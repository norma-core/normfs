#ifndef NORMFS_EVENT_H
#define NORMFS_EVENT_H

#include <stddef.h>
#include <stdint.h>

#include "normfs/wire.h"
#include "normfs_system.pb.h"

enum normfs_event_encode_status {
	NORMFS_EVENT_ENCODE_OK = 0,
	NORMFS_EVENT_ENCODE_ERR_BAD_LENGTH = 1
};

/* Encoded size of m; fills the _size caches of m and its children. */
size_t normfs_event_size(const normfs_system_Event *m);

/* Encodes m, sized by normfs_event_size and unchanged since, into buf when len
 * is its size, else BAD_LENGTH. */
int normfs_event_encode(const normfs_system_Event *m, uint8_t *buf, size_t len);

struct normfs_event_id {
	struct normfs_wire_span raw;
	int present;
};

struct normfs_event_stamp {
	uint64_t monotonic_stamp_ns;
	uint64_t local_stamp_ns;
	uint64_t app_start_id;
	int present;
};

struct normfs_event_file {
	struct normfs_event_id file_id;
	struct normfs_event_id first_id;
	uint64_t num_entries;
	uint64_t file_bytes;
	uint64_t raw_bytes;
	int64_t compression;
	int64_t encryption;
	struct normfs_wire_span content_signature;
	int64_t signature_type;
	uint64_t authentication_version;
	int present;
};

struct normfs_event_in_cloud {
	struct normfs_wire_span key;
	uint64_t upload_ms;
	struct normfs_event_id in_cloud_through;
	int present;
};

struct normfs_event_upload_failed {
	struct normfs_event_id file_id;
	int64_t reason;
	uint64_t http_status;
	uint64_t local_bytes;
	uint64_t remote_bytes;
	struct normfs_wire_span error;
	int present;
};

struct normfs_event_disk_file_deleted {
	int64_t kind;
	struct normfs_event_id file_id;
	uint64_t bytes;
	uint64_t queue_bytes;
	int in_cloud;
	int present;
};

struct normfs_event_disk_cleanup_blocked {
	int64_t reason;
	struct normfs_event_id held_at;
	uint64_t queue_bytes;
	uint64_t limit_bytes;
	int present;
};

struct normfs_event_memory_wait {
	uint64_t waits;
	uint64_t waiting_ms;
	int resumed;
	int present;
};

struct normfs_event_queue_state {
	struct normfs_event_id last_id;
	int readonly;
	int wal;
	int store;
	int cloud;
	int present;
};

struct normfs_event_sent_uncompressed {
	uint64_t entries;
	uint64_t bytes;
	int present;
};

struct normfs_event_follower_dropped {
	struct normfs_event_id first_missed;
	int present;
};

/* Event from proto/normfs_system.proto, with bytes and strings left in the buffer.
 * An enum field holds its 32-bit pattern, so a negative value reads as 2^32 + v. */
struct normfs_event {
	struct normfs_event_stamp stamp;
	int64_t type;
	uint64_t dropped_before;
	struct normfs_wire_span queue;
	struct normfs_event_file file;
	struct normfs_event_in_cloud in_cloud;
	struct normfs_event_upload_failed upload_failed;
	struct normfs_event_disk_file_deleted disk_file_deleted;
	struct normfs_event_disk_cleanup_blocked disk_cleanup_blocked;
	struct normfs_event_memory_wait memory_wait;
	struct normfs_event_queue_state queue_state;
	struct normfs_event_sent_uncompressed sent_uncompressed;
	struct normfs_event_follower_dropped follower_dropped;
};

/* Decodes an Event. A message field given twice is REPEATED, as in
 * normfs_request_decode. */
int normfs_event_decode(const uint8_t *buf, size_t len, struct normfs_event *ev);

#endif /* NORMFS_EVENT_H */
