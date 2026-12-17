#include "normfs/connection.h"
#include "wire_read.h"

/* proto/connections.rs mirrors these sizes. */
typedef char normfs_connection_sizes_ok[
    sizeof(normfs_connections_Event) == 136 &&
    sizeof(normfs_connections_Path) == 104 &&
    sizeof(normfs_connections_CloseReason) == 4 &&
    sizeof(normfs_connections_Measurement) == 32 &&
    sizeof(struct normfs_connection) == 240 &&
    sizeof(normfs_connections_ClientTransport) == 4 &&
    sizeof(normfs_connections_Probe) == 4 &&
    sizeof(normfs_connections_Kind) == 4 &&
    sizeof(normfs_connections_Service) == 4 &&
    sizeof(normfs_connections_Transport) == 4 ? 1 : -1];

/*@ requires normfs_connections_Event_valid(m);
    requires normfs_connections_Event_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size, m->path->_size, m->measurement->_size;
    ensures \result == \old(normfs_connections_Event_tsize(m));
    ensures normfs_connections_Event_sized(m);
    ensures normfs_connections_Event_dsame{Pre,Post}(m);
*/
size_t
normfs_connection_size(const normfs_connections_Event *m)
{
	return normfs_connections_Event_size(m);
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires len == 0 || \valid(buf + (0 .. len - 1));
    requires normfs_connections_Event_bufsep(m, buf, 0, len - 1);
    assigns buf[0 .. len - 1];
    ensures \result == NORMFS_CONNECTION_OK || \result == NORMFS_CONNECTION_BAD_LENGTH;
    ensures \result == NORMFS_CONNECTION_OK <==>
              m->_size == len && len <= 0x7fffffffffffffff;
    ensures \result != NORMFS_CONNECTION_OK ==>
              \forall integer i; 0 <= i < len ==> buf[i] == \old(buf[i]);
*/
int
normfs_connection_encode(const normfs_connections_Event *m, uint8_t *buf, size_t len)
{
	if (m->_size != len || len > 0x7fffffffffffffffu)
		return NORMFS_CONNECTION_BAD_LENGTH;
	normfs_connections_Event_encode_at(m, buf, 0);
	return NORMFS_CONNECTION_OK;
}

/*@ requires len == 0 || \valid_read(buf + (0 .. len - 1));
    requires \valid(out);
    assigns *out;
    ensures normfs_wire_status(\result);
    ensures \result == NORMFS_WIRE_OK ==>
      normfs_wire_span_in(out->connection_id, len) &&
      normfs_wire_span_in(out->startup_offset, len) &&
      normfs_wire_span_in(out->remote, len) &&
      normfs_wire_span_in(out->local, len) &&
      normfs_wire_span_in(out->peer_id, len) &&
      normfs_wire_span_in(out->local_id, len) &&
      normfs_wire_span_in(out->via, len);
*/
int
normfs_connection_decode(const uint8_t *buf, size_t len, struct normfs_connection *out)
{
	normfs_connections_Event_reader r;
	struct normfs_connection ev = {0};
	enum gremlin_error err = normfs_connections_Event_reader_init(&r, buf, len);
	if (err != GREMLIN_OK) return (int)err;
	if (r._has.measurement) {
		normfs_connections_Measurement_reader sample;
		if (normfs_wire_repeats(buf, len, 138u)) return NORMFS_WIRE_ERR_REPEATED;
		err = normfs_connections_Measurement_reader_init(&sample,
		    r.measurement.data, r.measurement.len);
		if (err != GREMLIN_OK) return (int)err;
		ev.probe = normfs_connections_Measurement_reader_get_probe(&sample);
		ev.rtt_ms = normfs_connections_Measurement_reader_get_rtt_ms(&sample);
		ev.loss_bp = normfs_connections_Measurement_reader_get_loss_bp(&sample);
	}
	ev.monotonic_stamp_ns = normfs_connections_Event_reader_get_monotonic_stamp_ns(&r);
	ev.local_stamp_ns = normfs_connections_Event_reader_get_local_stamp_ns(&r);
	ev.app_start_id = normfs_connections_Event_reader_get_app_start_id(&r);
	ev.kind = normfs_connections_Event_reader_get_kind(&r);
	ev.duration_ns = normfs_connections_Event_reader_get_duration_ns(&r);
	ev.service = normfs_connections_Event_reader_get_service(&r);
	ev.stream_id = normfs_connections_Event_reader_get_stream_id(&r);
	ev.virtual_port = normfs_connections_Event_reader_get_virtual_port(&r);
	ev.close_reason = normfs_connections_Event_reader_get_close_reason(&r);
	ev.peer_code = normfs_connections_Event_reader_get_peer_code(&r);
	ev.active_count = normfs_connections_Event_reader_get_active_count(&r);
	if (r._has.startup_offset)
		ev.startup_offset = normfs_wire_span_of(buf, len, r.startup_offset);
	if (r._has.connection_id)
		ev.connection_id = normfs_wire_span_of(buf, len, r.connection_id);
	if (r._has.path) {
		normfs_connections_Path_reader path;
		if (normfs_wire_repeats(buf, len, 130u)) return NORMFS_WIRE_ERR_REPEATED;
		err = normfs_connections_Path_reader_init(&path, r.path.data, r.path.len);
		if (err != GREMLIN_OK) return (int)err;
		ev.transport = normfs_connections_Path_reader_get_transport(&path);
		ev.tcp_mask = normfs_connections_Path_reader_get_tcp_mask(&path);
		ev.client_transport = normfs_connections_Path_reader_get_client_transport(&path);
		if (path._has.remote)
			ev.remote = normfs_wire_span_of(buf, len, path.remote);
		if (path._has.local)
			ev.local = normfs_wire_span_of(buf, len, path.local);
		if (path._has.peer_id)
			ev.peer_id = normfs_wire_span_of(buf, len, path.peer_id);
		if (path._has.local_id)
			ev.local_id = normfs_wire_span_of(buf, len, path.local_id);
		if (path._has.via)
			ev.via = normfs_wire_span_of(buf, len, path.via);
	}
	*out = ev;
	return NORMFS_WIRE_OK;
}
