#ifndef NORMFS_RESPONSE_DECODE_H
#define NORMFS_RESPONSE_DECODE_H

#include <stddef.h>
#include <stdint.h>

#include "normfs/wire.h"

struct normfs_response_setup {
	uint64_t version;
	struct normfs_wire_span instance_id_bytes;
	struct normfs_wire_span instance_id;
	struct normfs_wire_span mesh_peer_id;
	struct normfs_wire_span mesh_invite;
	int mesh_status;
	int present;
};

struct normfs_response_ping {
	uint64_t local_stamp_ns;
	uint64_t monotonic_stamp_ns;
	uint64_t request_sequence;
	uint64_t request_client_timestamp_ns;
	int has_request;
	int present;
};

struct normfs_response_write {
	uint64_t id;
	int64_t result;
	size_t ids;
	int present;
};

struct normfs_response_read {
	uint64_t id;
	int64_t result;
	struct normfs_wire_span entry_id_raw;
	struct normfs_wire_span data;
	int64_t data_source;
	int64_t encoding;
	int has_entry_id;
	int present;
};

/* ServerResponse from proto/normfs.proto, with bytes and strings left in the buffer.
 * An enum field holds its 32-bit pattern, so a negative value reads as 2^32 + v. */
struct normfs_response {
	struct normfs_response_setup setup;
	struct normfs_response_ping ping;
	struct normfs_response_write write;
	struct normfs_response_read read;
};

/*
 * Decodes a ServerResponse. ids receives the raw bytes of WriteResponse.ids;
 * with more of them than ids_cap the status is NO_SPACE and resp still
 * carries the full count. A message field given twice (setup, ping, write,
 * read, a ping's request or a read's id) is REPEATED, as in
 * normfs_request_decode.
 */
int normfs_response_decode(const uint8_t *buf, size_t len,
    struct normfs_response *resp,
    struct normfs_wire_span *ids, size_t ids_cap);

#endif /* NORMFS_RESPONSE_DECODE_H */
