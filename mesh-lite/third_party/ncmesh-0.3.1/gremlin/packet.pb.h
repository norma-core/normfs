#ifndef _PACKET_PROTO_PB_H_
#define _PACKET_PROTO_PB_H_

#include <stdbool.h>
#include "gremlin.h"
#include "session.pb.h"
#include "relay.pb.h"
#include "control.pb.h"

typedef struct wire_Packet {
	uint32_t	version;
	const wire_Probe *	probe;
	const wire_Cookie *	cookie;
	const wire_Fragment *	fragment;
	const wire_Record *	record;
	const wire_Hello *	hello;
	const wire_Challenge *	challenge;
	const wire_Bind *	bind;
	const wire_Peers *	peers;
	const wire_Forward *	forward;
	const wire_Trunk *	trunk;
	const wire_EnrollProbe *	enroll_probe;
	const wire_EnrollCookie *	enroll_cookie;
	const wire_EnrollPush *	enroll_push;
	const wire_NeighborHello *	neighbor_hello;
	const wire_NeighborCookie *	neighbor_cookie;
	const wire_AuthInit *	auth_init;
	const wire_AuthReply *	auth_reply;
	const wire_Authenticated *	authenticated;
	size_t	_size;
} wire_Packet;

static inline size_t
wire_Packet_cached_size(const wire_Packet *m)
{
	return m->_size;
}

__attribute__((noinline, unused)) static size_t
wire_Packet_size(const wire_Packet *m)
{
	size_t s = 0;
	if (m->version != 0) {
		s += 1 + gremlin_varint32_size(m->version);
	}
	if (m->probe != NULL) {
		size_t _child_size = wire_Probe_size(m->probe);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->cookie != NULL) {
		size_t _child_size = wire_Cookie_size(m->cookie);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->fragment != NULL) {
		size_t _child_size = wire_Fragment_size(m->fragment);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->record != NULL) {
		size_t _child_size = wire_Record_size(m->record);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->hello != NULL) {
		size_t _child_size = wire_Hello_size(m->hello);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->challenge != NULL) {
		size_t _child_size = wire_Challenge_size(m->challenge);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->bind != NULL) {
		size_t _child_size = wire_Bind_size(m->bind);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->peers != NULL) {
		size_t _child_size = wire_Peers_size(m->peers);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->forward != NULL) {
		size_t _child_size = wire_Forward_size(m->forward);
		s += 1
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->trunk != NULL) {
		size_t _child_size = wire_Trunk_size(m->trunk);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->enroll_probe != NULL) {
		size_t _child_size = wire_EnrollProbe_size(m->enroll_probe);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->enroll_cookie != NULL) {
		size_t _child_size = wire_EnrollCookie_size(m->enroll_cookie);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->enroll_push != NULL) {
		size_t _child_size = wire_EnrollPush_size(m->enroll_push);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->neighbor_hello != NULL) {
		size_t _child_size = wire_NeighborHello_size(m->neighbor_hello);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->neighbor_cookie != NULL) {
		size_t _child_size = wire_NeighborCookie_size(m->neighbor_cookie);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->auth_init != NULL) {
		size_t _child_size = wire_AuthInit_size(m->auth_init);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->auth_reply != NULL) {
		size_t _child_size = wire_AuthReply_size(m->auth_reply);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	if (m->authenticated != NULL) {
		size_t _child_size = wire_Authenticated_size(m->authenticated);
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	((wire_Packet *)m)->_size = s;
	return s;
}

__attribute__((unused)) static size_t
wire_Packet_encode_at(const wire_Packet *m, uint8_t * __restrict__ _buf, size_t _off)
{
	if (m->version != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->version);
	}
	if (m->probe != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Probe_cached_size(m->probe));
		_off = wire_Probe_encode_at(m->probe, _buf, _off);
	}
	if (m->cookie != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Cookie_cached_size(m->cookie));
		_off = wire_Cookie_encode_at(m->cookie, _buf, _off);
	}
	if (m->fragment != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Fragment_cached_size(m->fragment));
		_off = wire_Fragment_encode_at(m->fragment, _buf, _off);
	}
	if (m->record != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Record_cached_size(m->record));
		_off = wire_Record_encode_at(m->record, _buf, _off);
	}
	if (m->hello != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 90u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Hello_cached_size(m->hello));
		_off = wire_Hello_encode_at(m->hello, _buf, _off);
	}
	if (m->challenge != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 98u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Challenge_cached_size(m->challenge));
		_off = wire_Challenge_encode_at(m->challenge, _buf, _off);
	}
	if (m->bind != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 106u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Bind_cached_size(m->bind));
		_off = wire_Bind_encode_at(m->bind, _buf, _off);
	}
	if (m->peers != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 114u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Peers_cached_size(m->peers));
		_off = wire_Peers_encode_at(m->peers, _buf, _off);
	}
	if (m->forward != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 122u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Forward_cached_size(m->forward));
		_off = wire_Forward_encode_at(m->forward, _buf, _off);
	}
	if (m->trunk != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 130u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Trunk_cached_size(m->trunk));
		_off = wire_Trunk_encode_at(m->trunk, _buf, _off);
	}
	if (m->enroll_probe != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 170u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_EnrollProbe_cached_size(m->enroll_probe));
		_off = wire_EnrollProbe_encode_at(m->enroll_probe, _buf, _off);
	}
	if (m->enroll_cookie != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 178u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_EnrollCookie_cached_size(m->enroll_cookie));
		_off = wire_EnrollCookie_encode_at(m->enroll_cookie, _buf, _off);
	}
	if (m->enroll_push != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 186u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_EnrollPush_cached_size(m->enroll_push));
		_off = wire_EnrollPush_encode_at(m->enroll_push, _buf, _off);
	}
	if (m->neighbor_hello != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 250u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_NeighborHello_cached_size(m->neighbor_hello));
		_off = wire_NeighborHello_encode_at(m->neighbor_hello, _buf, _off);
	}
	if (m->neighbor_cookie != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 258u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_NeighborCookie_cached_size(m->neighbor_cookie));
		_off = wire_NeighborCookie_encode_at(m->neighbor_cookie, _buf, _off);
	}
	if (m->auth_init != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 266u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_AuthInit_cached_size(m->auth_init));
		_off = wire_AuthInit_encode_at(m->auth_init, _buf, _off);
	}
	if (m->auth_reply != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 274u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_AuthReply_cached_size(m->auth_reply));
		_off = wire_AuthReply_encode_at(m->auth_reply, _buf, _off);
	}
	if (m->authenticated != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 322u);
		_off = gremlin_varint_encode_at(_buf, _off, wire_Authenticated_cached_size(m->authenticated));
		_off = wire_Authenticated_encode_at(m->authenticated, _buf, _off);
	}
	return _off;
}

__attribute__((unused)) static void
wire_Packet_encode(const wire_Packet *m, struct gremlin_writer *w)
{
	w->offset = wire_Packet_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Packet_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	version : 1;
		unsigned	probe : 1;
		unsigned	cookie : 1;
		unsigned	fragment : 1;
		unsigned	record : 1;
		unsigned	hello : 1;
		unsigned	challenge : 1;
		unsigned	bind : 1;
		unsigned	peers : 1;
		unsigned	forward : 1;
		unsigned	trunk : 1;
		unsigned	enroll_probe : 1;
		unsigned	enroll_cookie : 1;
		unsigned	enroll_push : 1;
		unsigned	neighbor_hello : 1;
		unsigned	neighbor_cookie : 1;
		unsigned	auth_init : 1;
		unsigned	auth_reply : 1;
		unsigned	authenticated : 1;
	} _has;
	uint32_t	version;
	struct gremlin_bytes	probe;
	struct gremlin_bytes	cookie;
	struct gremlin_bytes	fragment;
	struct gremlin_bytes	record;
	struct gremlin_bytes	hello;
	struct gremlin_bytes	challenge;
	struct gremlin_bytes	bind;
	struct gremlin_bytes	peers;
	struct gremlin_bytes	forward;
	struct gremlin_bytes	trunk;
	struct gremlin_bytes	enroll_probe;
	struct gremlin_bytes	enroll_cookie;
	struct gremlin_bytes	enroll_push;
	struct gremlin_bytes	neighbor_hello;
	struct gremlin_bytes	neighbor_cookie;
	struct gremlin_bytes	auth_init;
	struct gremlin_bytes	auth_reply;
	struct gremlin_bytes	authenticated;
} wire_Packet_reader;

/*@ predicate wire_Packet_reader_spans_0{L}(wire_Packet_reader *r, uint8_t *s, integer n) =
      (r->_has.probe ==> gremlin_span_at((uint8_t *)r->probe.data, r->probe.len, s, n)) &&
      (r->_has.cookie ==> gremlin_span_at((uint8_t *)r->cookie.data, r->cookie.len, s, n)) &&
      (r->_has.fragment ==> gremlin_span_at((uint8_t *)r->fragment.data, r->fragment.len, s, n)) &&
      (r->_has.record ==> gremlin_span_at((uint8_t *)r->record.data, r->record.len, s, n)) &&
      (r->_has.hello ==> gremlin_span_at((uint8_t *)r->hello.data, r->hello.len, s, n)) &&
      (r->_has.challenge ==> gremlin_span_at((uint8_t *)r->challenge.data, r->challenge.len, s, n));
*/

/*@ predicate wire_Packet_reader_spans_1{L}(wire_Packet_reader *r, uint8_t *s, integer n) =
      (r->_has.bind ==> gremlin_span_at((uint8_t *)r->bind.data, r->bind.len, s, n)) &&
      (r->_has.peers ==> gremlin_span_at((uint8_t *)r->peers.data, r->peers.len, s, n)) &&
      (r->_has.forward ==> gremlin_span_at((uint8_t *)r->forward.data, r->forward.len, s, n)) &&
      (r->_has.trunk ==> gremlin_span_at((uint8_t *)r->trunk.data, r->trunk.len, s, n)) &&
      (r->_has.enroll_probe ==> gremlin_span_at((uint8_t *)r->enroll_probe.data, r->enroll_probe.len, s, n)) &&
      (r->_has.enroll_cookie ==> gremlin_span_at((uint8_t *)r->enroll_cookie.data, r->enroll_cookie.len, s, n));
*/

/*@ predicate wire_Packet_reader_spans_2{L}(wire_Packet_reader *r, uint8_t *s, integer n) =
      (r->_has.enroll_push ==> gremlin_span_at((uint8_t *)r->enroll_push.data, r->enroll_push.len, s, n)) &&
      (r->_has.neighbor_hello ==> gremlin_span_at((uint8_t *)r->neighbor_hello.data, r->neighbor_hello.len, s, n)) &&
      (r->_has.neighbor_cookie ==> gremlin_span_at((uint8_t *)r->neighbor_cookie.data, r->neighbor_cookie.len, s, n)) &&
      (r->_has.auth_init ==> gremlin_span_at((uint8_t *)r->auth_init.data, r->auth_init.len, s, n)) &&
      (r->_has.auth_reply ==> gremlin_span_at((uint8_t *)r->auth_reply.data, r->auth_reply.len, s, n)) &&
      (r->_has.authenticated ==> gremlin_span_at((uint8_t *)r->authenticated.data, r->authenticated.len, s, n));
*/

/*@ predicate wire_Packet_reader_ok{L}(wire_Packet_reader *r, integer n) =
      r->src_len >= n &&
      wire_Packet_reader_spans_0(r, (uint8_t *)r->src, n) &&
      wire_Packet_reader_spans_1(r, (uint8_t *)r->src, n) &&
      wire_Packet_reader_spans_2(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Packet_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_init(wire_Packet_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Packet_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Packet_reader_spans_0: wire_Packet_reader_spans_0(r, (uint8_t *)src, len);
	    loop invariant wire_Packet_reader_spans_1: wire_Packet_reader_spans_1(r, (uint8_t *)src, len);
	    loop invariant wire_Packet_reader_spans_2: wire_Packet_reader_spans_2(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 8u /* field 1, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->version = d.value;
			r->_has.version = true;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->probe.data = d.bytes.data;
			r->probe.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->probe.data, r->probe.len, (uint8_t *)src, len); */
			r->_has.probe = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->cookie.data = d.bytes.data;
			r->cookie.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->cookie.data, r->cookie.len, (uint8_t *)src, len); */
			r->_has.cookie = 1;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->fragment.data = d.bytes.data;
			r->fragment.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->fragment.data, r->fragment.len, (uint8_t *)src, len); */
			r->_has.fragment = 1;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->record.data = d.bytes.data;
			r->record.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->record.data, r->record.len, (uint8_t *)src, len); */
			r->_has.record = 1;
			continue;
		}
		if (t.value == 90u /* field 11, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->hello.data = d.bytes.data;
			r->hello.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->hello.data, r->hello.len, (uint8_t *)src, len); */
			r->_has.hello = 1;
			continue;
		}
		if (t.value == 98u /* field 12, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->challenge.data = d.bytes.data;
			r->challenge.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->challenge.data, r->challenge.len, (uint8_t *)src, len); */
			r->_has.challenge = 1;
			continue;
		}
		if (t.value == 106u /* field 13, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->bind.data = d.bytes.data;
			r->bind.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->bind.data, r->bind.len, (uint8_t *)src, len); */
			r->_has.bind = 1;
			continue;
		}
		if (t.value == 114u /* field 14, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->peers.data = d.bytes.data;
			r->peers.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->peers.data, r->peers.len, (uint8_t *)src, len); */
			r->_has.peers = 1;
			continue;
		}
		if (t.value == 122u /* field 15, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->forward.data = d.bytes.data;
			r->forward.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->forward.data, r->forward.len, (uint8_t *)src, len); */
			r->_has.forward = 1;
			continue;
		}
		if (t.value == 130u /* field 16, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->trunk.data = d.bytes.data;
			r->trunk.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->trunk.data, r->trunk.len, (uint8_t *)src, len); */
			r->_has.trunk = 1;
			continue;
		}
		if (t.value == 170u /* field 21, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->enroll_probe.data = d.bytes.data;
			r->enroll_probe.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->enroll_probe.data, r->enroll_probe.len, (uint8_t *)src, len); */
			r->_has.enroll_probe = 1;
			continue;
		}
		if (t.value == 178u /* field 22, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->enroll_cookie.data = d.bytes.data;
			r->enroll_cookie.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->enroll_cookie.data, r->enroll_cookie.len, (uint8_t *)src, len); */
			r->_has.enroll_cookie = 1;
			continue;
		}
		if (t.value == 186u /* field 23, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->enroll_push.data = d.bytes.data;
			r->enroll_push.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->enroll_push.data, r->enroll_push.len, (uint8_t *)src, len); */
			r->_has.enroll_push = 1;
			continue;
		}
		if (t.value == 250u /* field 31, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->neighbor_hello.data = d.bytes.data;
			r->neighbor_hello.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->neighbor_hello.data, r->neighbor_hello.len, (uint8_t *)src, len); */
			r->_has.neighbor_hello = 1;
			continue;
		}
		if (t.value == 258u /* field 32, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->neighbor_cookie.data = d.bytes.data;
			r->neighbor_cookie.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->neighbor_cookie.data, r->neighbor_cookie.len, (uint8_t *)src, len); */
			r->_has.neighbor_cookie = 1;
			continue;
		}
		if (t.value == 266u /* field 33, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->auth_init.data = d.bytes.data;
			r->auth_init.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->auth_init.data, r->auth_init.len, (uint8_t *)src, len); */
			r->_has.auth_init = 1;
			continue;
		}
		if (t.value == 274u /* field 34, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->auth_reply.data = d.bytes.data;
			r->auth_reply.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->auth_reply.data, r->auth_reply.len, (uint8_t *)src, len); */
			r->_has.auth_reply = 1;
			continue;
		}
		if (t.value == 322u /* field 40, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->authenticated.data = d.bytes.data;
			r->authenticated.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->authenticated.data, r->authenticated.len, (uint8_t *)src, len); */
			r->_has.authenticated = 1;
			continue;
		}
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		if (t.value / 8u == 0u) return GREMLIN_ERROR_INVALID_FIELD_NUM;
		struct gremlin_skip_result sk =
			gremlin_skip_data(src + offset, len - offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		offset += sk.consumed;
	}
	return GREMLIN_OK;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.version ==> \result == r->version;
    ensures !(r != \null && r->_has.version) ==> \result == 0;
*/
static inline uint32_t
wire_Packet_reader_get_version(const wire_Packet_reader *r)
{
	if (r == NULL || !r->_has.version) return 0;
	return r->version;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.probe ==>
              out->src == r->probe.data && out->src_len == r->probe.len;
    ensures r == \null || !r->_has.probe ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Probe_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_probe(const wire_Packet_reader *r, wire_Probe_reader *out)
{
	if (r == NULL || !r->_has.probe) {
		return wire_Probe_reader_init(out, NULL, 0);
	}
	return wire_Probe_reader_init(out, r->probe.data, r->probe.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.cookie ==>
              out->src == r->cookie.data && out->src_len == r->cookie.len;
    ensures r == \null || !r->_has.cookie ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Cookie_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_cookie(const wire_Packet_reader *r, wire_Cookie_reader *out)
{
	if (r == NULL || !r->_has.cookie) {
		return wire_Cookie_reader_init(out, NULL, 0);
	}
	return wire_Cookie_reader_init(out, r->cookie.data, r->cookie.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.fragment ==>
              out->src == r->fragment.data && out->src_len == r->fragment.len;
    ensures r == \null || !r->_has.fragment ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Fragment_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_fragment(const wire_Packet_reader *r, wire_Fragment_reader *out)
{
	if (r == NULL || !r->_has.fragment) {
		return wire_Fragment_reader_init(out, NULL, 0);
	}
	return wire_Fragment_reader_init(out, r->fragment.data, r->fragment.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.record ==>
              out->src == r->record.data && out->src_len == r->record.len;
    ensures r == \null || !r->_has.record ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Record_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_record(const wire_Packet_reader *r, wire_Record_reader *out)
{
	if (r == NULL || !r->_has.record) {
		return wire_Record_reader_init(out, NULL, 0);
	}
	return wire_Record_reader_init(out, r->record.data, r->record.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.hello ==>
              out->src == r->hello.data && out->src_len == r->hello.len;
    ensures r == \null || !r->_has.hello ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Hello_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_hello(const wire_Packet_reader *r, wire_Hello_reader *out)
{
	if (r == NULL || !r->_has.hello) {
		return wire_Hello_reader_init(out, NULL, 0);
	}
	return wire_Hello_reader_init(out, r->hello.data, r->hello.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.challenge ==>
              out->src == r->challenge.data && out->src_len == r->challenge.len;
    ensures r == \null || !r->_has.challenge ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Challenge_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_challenge(const wire_Packet_reader *r, wire_Challenge_reader *out)
{
	if (r == NULL || !r->_has.challenge) {
		return wire_Challenge_reader_init(out, NULL, 0);
	}
	return wire_Challenge_reader_init(out, r->challenge.data, r->challenge.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.bind ==>
              out->src == r->bind.data && out->src_len == r->bind.len;
    ensures r == \null || !r->_has.bind ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Bind_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_bind(const wire_Packet_reader *r, wire_Bind_reader *out)
{
	if (r == NULL || !r->_has.bind) {
		return wire_Bind_reader_init(out, NULL, 0);
	}
	return wire_Bind_reader_init(out, r->bind.data, r->bind.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.peers ==>
              out->src == r->peers.data && out->src_len == r->peers.len;
    ensures r == \null || !r->_has.peers ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Peers_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_peers(const wire_Packet_reader *r, wire_Peers_reader *out)
{
	if (r == NULL || !r->_has.peers) {
		return wire_Peers_reader_init(out, NULL, 0);
	}
	return wire_Peers_reader_init(out, r->peers.data, r->peers.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.forward ==>
              out->src == r->forward.data && out->src_len == r->forward.len;
    ensures r == \null || !r->_has.forward ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Forward_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_forward(const wire_Packet_reader *r, wire_Forward_reader *out)
{
	if (r == NULL || !r->_has.forward) {
		return wire_Forward_reader_init(out, NULL, 0);
	}
	return wire_Forward_reader_init(out, r->forward.data, r->forward.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.trunk ==>
              out->src == r->trunk.data && out->src_len == r->trunk.len;
    ensures r == \null || !r->_has.trunk ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Trunk_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_trunk(const wire_Packet_reader *r, wire_Trunk_reader *out)
{
	if (r == NULL || !r->_has.trunk) {
		return wire_Trunk_reader_init(out, NULL, 0);
	}
	return wire_Trunk_reader_init(out, r->trunk.data, r->trunk.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.enroll_probe ==>
              out->src == r->enroll_probe.data && out->src_len == r->enroll_probe.len;
    ensures r == \null || !r->_has.enroll_probe ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_EnrollProbe_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_enroll_probe(const wire_Packet_reader *r, wire_EnrollProbe_reader *out)
{
	if (r == NULL || !r->_has.enroll_probe) {
		return wire_EnrollProbe_reader_init(out, NULL, 0);
	}
	return wire_EnrollProbe_reader_init(out, r->enroll_probe.data, r->enroll_probe.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.enroll_cookie ==>
              out->src == r->enroll_cookie.data && out->src_len == r->enroll_cookie.len;
    ensures r == \null || !r->_has.enroll_cookie ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_EnrollCookie_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_enroll_cookie(const wire_Packet_reader *r, wire_EnrollCookie_reader *out)
{
	if (r == NULL || !r->_has.enroll_cookie) {
		return wire_EnrollCookie_reader_init(out, NULL, 0);
	}
	return wire_EnrollCookie_reader_init(out, r->enroll_cookie.data, r->enroll_cookie.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.enroll_push ==>
              out->src == r->enroll_push.data && out->src_len == r->enroll_push.len;
    ensures r == \null || !r->_has.enroll_push ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_EnrollPush_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_enroll_push(const wire_Packet_reader *r, wire_EnrollPush_reader *out)
{
	if (r == NULL || !r->_has.enroll_push) {
		return wire_EnrollPush_reader_init(out, NULL, 0);
	}
	return wire_EnrollPush_reader_init(out, r->enroll_push.data, r->enroll_push.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.neighbor_hello ==>
              out->src == r->neighbor_hello.data && out->src_len == r->neighbor_hello.len;
    ensures r == \null || !r->_has.neighbor_hello ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_NeighborHello_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_neighbor_hello(const wire_Packet_reader *r, wire_NeighborHello_reader *out)
{
	if (r == NULL || !r->_has.neighbor_hello) {
		return wire_NeighborHello_reader_init(out, NULL, 0);
	}
	return wire_NeighborHello_reader_init(out, r->neighbor_hello.data, r->neighbor_hello.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.neighbor_cookie ==>
              out->src == r->neighbor_cookie.data && out->src_len == r->neighbor_cookie.len;
    ensures r == \null || !r->_has.neighbor_cookie ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_NeighborCookie_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_neighbor_cookie(const wire_Packet_reader *r, wire_NeighborCookie_reader *out)
{
	if (r == NULL || !r->_has.neighbor_cookie) {
		return wire_NeighborCookie_reader_init(out, NULL, 0);
	}
	return wire_NeighborCookie_reader_init(out, r->neighbor_cookie.data, r->neighbor_cookie.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.auth_init ==>
              out->src == r->auth_init.data && out->src_len == r->auth_init.len;
    ensures r == \null || !r->_has.auth_init ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_AuthInit_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_auth_init(const wire_Packet_reader *r, wire_AuthInit_reader *out)
{
	if (r == NULL || !r->_has.auth_init) {
		return wire_AuthInit_reader_init(out, NULL, 0);
	}
	return wire_AuthInit_reader_init(out, r->auth_init.data, r->auth_init.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.auth_reply ==>
              out->src == r->auth_reply.data && out->src_len == r->auth_reply.len;
    ensures r == \null || !r->_has.auth_reply ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_AuthReply_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_auth_reply(const wire_Packet_reader *r, wire_AuthReply_reader *out)
{
	if (r == NULL || !r->_has.auth_reply) {
		return wire_AuthReply_reader_init(out, NULL, 0);
	}
	return wire_AuthReply_reader_init(out, r->auth_reply.data, r->auth_reply.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && wire_Packet_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.authenticated ==>
              out->src == r->authenticated.data && out->src_len == r->authenticated.len;
    ensures r == \null || !r->_has.authenticated ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              wire_Authenticated_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Packet_reader_get_authenticated(const wire_Packet_reader *r, wire_Authenticated_reader *out)
{
	if (r == NULL || !r->_has.authenticated) {
		return wire_Authenticated_reader_init(out, NULL, 0);
	}
	return wire_Authenticated_reader_init(out, r->authenticated.data, r->authenticated.len);
}

#endif
