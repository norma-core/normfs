#ifndef NORMFS_CONNECTION_H
#define NORMFS_CONNECTION_H

#include <stddef.h>
#include <stdint.h>

#include "normfs/wire.h"
#include "normfs_connections.pb.h"

enum normfs_connection_encode_status {
	NORMFS_CONNECTION_OK = 0,
	NORMFS_CONNECTION_BAD_LENGTH = 1
};

size_t normfs_connection_size(const normfs_connections_Event *m);
int normfs_connection_encode(const normfs_connections_Event *m, uint8_t *buf, size_t len);

/* A reader keeps offsets into the original record. */
struct normfs_connection {
	uint64_t monotonic_stamp_ns;
	uint64_t local_stamp_ns;
	uint64_t app_start_id;
	int64_t kind;
	struct normfs_wire_span connection_id;
	uint64_t duration_ns;
	int64_t service;
	int64_t transport;
	struct normfs_wire_span remote;
	struct normfs_wire_span local;
	struct normfs_wire_span peer_id;
	struct normfs_wire_span local_id;
	uint64_t stream_id;
	uint32_t virtual_port;
	struct normfs_wire_span via;
	uint32_t tcp_mask;
	int64_t client_transport;
	int64_t probe;
	uint64_t rtt_ms;
	uint32_t loss_bp;
	int64_t close_reason;
	uint32_t peer_code;
	uint32_t active_count;
	struct normfs_wire_span startup_offset;
};

int normfs_connection_decode(const uint8_t *buf, size_t len, struct normfs_connection *out);

#endif /* NORMFS_CONNECTION_H */
