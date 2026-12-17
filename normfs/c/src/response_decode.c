#include "normfs/response_decode.h"
#include "wire_read.h"

/* proto/response_decode.rs mirrors the structs and asserts the same sizes. */
typedef char normfs_response_decode_sizes_ok[
    sizeof(struct normfs_wire_span) == 16 &&
    sizeof(struct normfs_response_setup) == 80 &&
    sizeof(struct normfs_response_ping) == 40 &&
    sizeof(struct normfs_response_write) == 32 &&
    sizeof(struct normfs_response_read) == 72 &&
    sizeof(struct normfs_response) == 224 ? 1 : -1];

/*@ predicate normfs_response_setup_in(struct normfs_response_setup s, integer n) =
      normfs_wire_span_in(s.instance_id_bytes, n) &&
      normfs_wire_span_in(s.instance_id, n) &&
      normfs_wire_span_in(s.mesh_peer_id, n) &&
      normfs_wire_span_in(s.mesh_invite, n);

    predicate normfs_response_read_in(struct normfs_response_read r, integer n) =
      normfs_wire_span_in(r.entry_id_raw, n) && normfs_wire_span_in(r.data, n);

    predicate normfs_response_in{L}(struct normfs_response *resp, integer n) =
      normfs_response_setup_in(resp->setup, n) &&
      normfs_response_read_in(resp->read, n);

    predicate normfs_response_ids_in{L}(struct normfs_wire_span *ids,
                                       integer count, integer cap, integer n) =
      \forall integer i; 0 <= i < count && i < cap ==> normfs_wire_span_in(ids[i], n);
*/

/*@ requires len == 0 || \valid_read(buf + (0 .. len - 1));
    requires gremlin_span_in(m, (uint8_t *)buf, len);
    requires \valid(out);
    assigns *out;
    ensures normfs_wire_status(\result);
    ensures \result == NORMFS_WIRE_OK ==> normfs_response_setup_in(*out, len);
*/
static int
normfs_response_decode_setup(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_response_setup *out)
{
	normfs_SetupResponse_reader r;
	struct normfs_response_setup s = {0};
	enum gremlin_error err;

	err = normfs_SetupResponse_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	s.version = normfs_SetupResponse_reader_get_version(&r);
	s.mesh_status = normfs_SetupResponse_reader_get_mesh_status(&r);
	if (r._has.instance_id_bytes)
		s.instance_id_bytes = normfs_wire_span_of(buf, len, r.instance_id_bytes);
	if (r._has.instance_id)
		s.instance_id = normfs_wire_span_of(buf, len, r.instance_id);
	if (r._has.mesh_peer_id)
		s.mesh_peer_id = normfs_wire_span_of(buf, len, r.mesh_peer_id);
	if (r._has.mesh_invite)
		s.mesh_invite = normfs_wire_span_of(buf, len, r.mesh_invite);
	s.present = 1;
	*out = s;
	return NORMFS_WIRE_OK;
}

/*@ requires len == 0 || \valid_read(buf + (0 .. len - 1));
    requires gremlin_span_in(m, (uint8_t *)buf, len);
    requires \valid(out);
    assigns *out;
    ensures normfs_wire_status(\result);
*/
static int
normfs_response_decode_ping(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_response_ping *out)
{
	normfs_PingResponse_reader r;
	normfs_PingRequest_reader q;
	struct normfs_response_ping p = {0};
	enum gremlin_error err;

	(void)buf;
	(void)len;
	err = normfs_PingResponse_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(m.data, m.len, 34u)) return NORMFS_WIRE_ERR_REPEATED;
	p.local_stamp_ns = normfs_PingResponse_reader_get_local_stamp_ns(&r);
	p.monotonic_stamp_ns = normfs_PingResponse_reader_get_monotonic_stamp_ns(&r);
	if (r._has.request) {
		err = normfs_PingRequest_reader_init(&q, r.request.data, r.request.len);
		if (err != GREMLIN_OK) return (int)err;
		p.request_sequence = normfs_PingRequest_reader_get_sequence(&q);
		p.request_client_timestamp_ns =
			normfs_PingRequest_reader_get_client_timestamp_ns(&q);
		p.has_request = 1;
	}
	p.present = 1;
	*out = p;
	return NORMFS_WIRE_OK;
}

/* The generated ids iterator does not say where an element lies in the
 * buffer, so the message is walked here with the runtime's decoders. */
/*@ requires len == 0 || \valid_read(buf + (0 .. len - 1));
    requires gremlin_span_in(m, (uint8_t *)buf, len);
    requires \valid(out);
    requires ids_cap == 0 || \valid(ids + (0 .. ids_cap - 1));
    requires \separated(out, ids + (0 .. ids_cap - 1));
    assigns *out, ids[0 .. ids_cap - 1];
    ensures normfs_wire_status(\result);
    ensures \result == NORMFS_WIRE_OK ==>
              normfs_response_ids_in(ids, out->ids, ids_cap, len);
*/
static int
normfs_response_decode_write(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_response_write *out, struct normfs_wire_span *ids, size_t ids_cap)
{
	normfs_WriteResponse_reader r;
	struct normfs_response_write w = {0};
	struct normfs_wire_span raw;
	enum gremlin_error err;
	size_t offset = 0u, count = 0u;
	int status;

	err = normfs_WriteResponse_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	w.id = normfs_WriteResponse_reader_get_write_id(&r);
	w.result = (int64_t)normfs_WriteResponse_reader_get_result(&r);
	/*@ loop invariant 0 <= offset <= m.len;
	    loop invariant 0 <= count <= offset;
	    loop invariant normfs_response_ids_in(ids, count, ids_cap, len);
	    loop assigns offset, count, raw, status, ids[0 .. ids_cap - 1];
	    loop variant m.len - offset;
	*/
	while (offset < m.len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(m.data + offset, m.len - offset);
		if (t.error != GREMLIN_OK) return (int)t.error;
		offset += t.consumed;
		if (t.value == 82u) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(m.data, offset, m.len);
			if (d.error != GREMLIN_OK) return (int)d.error;
			offset += d.consumed;
			status = normfs_wire_id(buf, len, d.bytes, &raw);
			if (status != NORMFS_WIRE_OK) return status;
			if (count < ids_cap)
				ids[count] = raw;
			count++;
			continue;
		}
		unsigned wt = (unsigned)(t.value % 8u);
		if (wt == 6u || wt == 7u) return NORMFS_WIRE_ERR_BAD_WIRE_TYPE;
		struct gremlin_skip_result sk =
			gremlin_skip_data(m.data + offset, m.len - offset, (enum gremlin_wire_type)wt);
		if (sk.error != GREMLIN_OK) return (int)sk.error;
		offset += sk.consumed;
	}
	w.ids = count;
	w.present = 1;
	*out = w;
	return NORMFS_WIRE_OK;
}

/*@ requires len == 0 || \valid_read(buf + (0 .. len - 1));
    requires gremlin_span_in(m, (uint8_t *)buf, len);
    requires \valid(out);
    assigns *out;
    ensures normfs_wire_status(\result);
    ensures \result == NORMFS_WIRE_OK ==> normfs_response_read_in(*out, len);
*/
static int
normfs_response_decode_read(const uint8_t *buf, size_t len, struct gremlin_bytes m,
    struct normfs_response_read *out)
{
	normfs_ReadResponse_reader r;
	struct normfs_response_read rd = {0};
	enum gremlin_error err;
	int status;

	err = normfs_ReadResponse_reader_init(&r, m.data, m.len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(m.data, m.len, 82u)) return NORMFS_WIRE_ERR_REPEATED;
	rd.id = normfs_ReadResponse_reader_get_read_id(&r);
	rd.result = (int64_t)normfs_ReadResponse_reader_get_result(&r);
	rd.data_source = (int64_t)normfs_ReadResponse_reader_get_data_source(&r);
	rd.encoding = (int64_t)normfs_ReadResponse_reader_get_encoding(&r);
	if (r._has.data)
		rd.data = normfs_wire_span_of(buf, len, r.data);
	if (r._has.id) {
		status = normfs_wire_id(buf, len, r.id, &rd.entry_id_raw);
		if (status != NORMFS_WIRE_OK) return status;
		rd.has_entry_id = 1;
	}
	rd.present = 1;
	*out = rd;
	return NORMFS_WIRE_OK;
}

/*@ requires len == 0 || \valid_read(buf + (0 .. len - 1));
    requires \valid(resp);
    requires ids_cap == 0 || \valid(ids + (0 .. ids_cap - 1));
    requires \separated(resp, ids + (0 .. ids_cap - 1));
    assigns *resp, ids[0 .. ids_cap - 1];
    ensures normfs_wire_status(\result) || \result == NORMFS_WIRE_ERR_NO_SPACE;
    ensures \result == NORMFS_WIRE_OK || \result == NORMFS_WIRE_ERR_NO_SPACE ==>
              normfs_response_in(resp, len) &&
              normfs_response_ids_in(ids, resp->write.ids, ids_cap, len);
    ensures \result == NORMFS_WIRE_OK ==> resp->write.ids <= ids_cap;
    ensures \result == NORMFS_WIRE_ERR_NO_SPACE ==> resp->write.ids > ids_cap;
*/
int
normfs_response_decode(const uint8_t *buf, size_t len,
    struct normfs_response *resp,
    struct normfs_wire_span *ids, size_t ids_cap)
{
	normfs_ServerResponse_reader r;
	struct normfs_response_setup setup = {0};
	struct normfs_response_ping ping = {0};
	struct normfs_response_write write = {0};
	struct normfs_response_read read = {0};
	struct gremlin_bytes setup_m, ping_m, write_m, read_m;
	unsigned has_setup, has_ping, has_write, has_read;
	enum gremlin_error err;
	int status;

	err = normfs_ServerResponse_reader_init(&r, buf, len);
	if (err != GREMLIN_OK) return (int)err;
	if (normfs_wire_repeats(buf, len, 10u) || normfs_wire_repeats(buf, len, 18u) ||
	    normfs_wire_repeats(buf, len, 82u) || normfs_wire_repeats(buf, len, 90u))
		return NORMFS_WIRE_ERR_REPEATED;
	has_setup = r._has.setup;
	has_ping = r._has.ping;
	has_write = r._has.write;
	has_read = r._has.read;
	setup_m = r.setup;
	ping_m = r.ping;
	write_m = r.write;
	read_m = r.read;
	if (has_setup) {
		status = normfs_response_decode_setup(buf, len, setup_m, &setup);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (has_ping) {
		status = normfs_response_decode_ping(buf, len, ping_m, &ping);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (has_read) {
		status = normfs_response_decode_read(buf, len, read_m, &read);
		if (status != NORMFS_WIRE_OK) return status;
	}
	if (has_write) {
		status = normfs_response_decode_write(buf, len, write_m, &write, ids, ids_cap);
		if (status != NORMFS_WIRE_OK) return status;
	}

	resp->setup = setup;
	resp->ping = ping;
	resp->write = write;
	resp->read = read;
	if (write.ids > ids_cap)
		return NORMFS_WIRE_ERR_NO_SPACE;
	return NORMFS_WIRE_OK;
}
