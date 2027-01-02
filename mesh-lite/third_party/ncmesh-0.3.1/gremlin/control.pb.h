#ifndef _CONTROL_PROTO_PB_H_
#define _CONTROL_PROTO_PB_H_

#include <stdbool.h>
#include "gremlin.h"
#include "session.pb.h"

typedef enum wire_ControlKind {
	wire_ControlKind_CONTROL_UNSPECIFIED = 0,
	wire_ControlKind_CONTROL_PING = 1,
	wire_ControlKind_CONTROL_PONG = 2,
	wire_ControlKind_CONTROL_GOSSIP = 3,
	wire_ControlKind_CONTROL_PUBLIC_KEY = 4,
	wire_ControlKind_CONTROL_LINK_STATE = 5,
	wire_ControlKind_CONTROL_PRESENCE = 6,
	wire_ControlKind_CONTROL_QUERY = 7,
	wire_ControlKind_CONTROL_TRUNK = 8,
	wire_ControlKind_CONTROL_TRUNK_HEAD = 9,
	wire_ControlKind_CONTROL_TRUNK_TAIL = 10,
} wire_ControlKind;

typedef struct wire_PathSample {
	wire_Channel	channel;
	struct gremlin_bytes	nonce;
	size_t	_size;
} wire_PathSample;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_PathSample_cached_size(const wire_PathSample *m)
{
	return m->_size;
}

/*@ axiomatic wire_PathSample_tsize_ax {
    logic integer wire_PathSample_channel_size{L}(wire_PathSample *m) =
      m->channel != 0 ? 1 + varint_size(enum_wire(m->channel)) : 0;

    logic integer wire_PathSample_nonce_size{L}(wire_PathSample *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_PathSample_tsize{L}(wire_PathSample *m) =
      wire_PathSample_channel_size(m) +
      wire_PathSample_nonce_size(m);

    predicate wire_PathSample_own{L1,L2}(wire_PathSample *m) =
      \at(m->channel, L1) == \at(m->channel, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2);

    predicate wire_PathSample_nown{L1,L2}(wire_PathSample *m) =
      \at(m->channel, L1) == \at(m->channel, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2);

    predicate wire_PathSample_dsame{L1,L2}(wire_PathSample *m) =
      wire_PathSample_own{L1,L2}(m);

    predicate wire_PathSample_csame{L1,L2}(wire_PathSample *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_PathSample_sized{L}(wire_PathSample *m) =
      m->_size == wire_PathSample_tsize(m);

    predicate wire_PathSample_valid{L}(wire_PathSample *m) =
      \valid(m) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1)));

    predicate wire_PathSample_bufsep{L}(wire_PathSample *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))));

    lemma wire_PathSample_channel_size_frame{L1,L2}: \forall wire_PathSample *m;
      wire_PathSample_dsame{L1,L2}(m) ==> \at(wire_PathSample_channel_size(m), L1) == \at(wire_PathSample_channel_size(m), L2);

    lemma wire_PathSample_nonce_size_frame{L1,L2}: \forall wire_PathSample *m;
      wire_PathSample_dsame{L1,L2}(m) ==> \at(wire_PathSample_nonce_size(m), L1) == \at(wire_PathSample_nonce_size(m), L2);

    lemma wire_PathSample_tsize_frame{L1,L2}: \forall wire_PathSample *m;
      wire_PathSample_dsame{L1,L2}(m) ==> \at(wire_PathSample_tsize(m), L1) == \at(wire_PathSample_tsize(m), L2);

    lemma wire_PathSample_sized_frame{L1,L2}: \forall wire_PathSample *m;
      wire_PathSample_dsame{L1,L2}(m) ==> wire_PathSample_csame{L1,L2}(m) ==> wire_PathSample_sized{L1}(m) ==> wire_PathSample_sized{L2}(m);

    lemma wire_PathSample_dsame_trans{L1,L2,L3}: \forall wire_PathSample *m;
      wire_PathSample_dsame{L1,L2}(m) ==> wire_PathSample_dsame{L2,L3}(m) ==> wire_PathSample_dsame{L1,L3}(m);

    lemma wire_PathSample_bufsep_sub{L}: \forall wire_PathSample *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_PathSample_bufsep(m, b, lo, hi) ==> wire_PathSample_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_PathSample_valid(m);
     assigns \nothing;
     ensures wire_PathSample_channel_size(m) >= 0;
     ensures wire_PathSample_nonce_size(m) >= 0;
     ensures wire_PathSample_tsize(m) >= 0;
  @/
  void wire_PathSample_tsize_nonneg(wire_PathSample *m)
  {
    /@ assert wire_PathSample_channel_size(m) >= 0; @/
    /@ assert wire_PathSample_nonce_size(m) >= 0; @/
  }
*/

/*@ requires wire_PathSample_valid(m);
    requires wire_PathSample_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_PathSample_tsize(m));
    ensures wire_PathSample_sized(m);
    ensures wire_PathSample_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_PathSample_size(const wire_PathSample *m)
{
	size_t s = 0;
	/*@ ghost wire_PathSample_tsize_nonneg((wire_PathSample *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_PathSample_channel_size(m), Pre) <= \at(wire_PathSample_tsize(m), Pre); */
	if (m->channel != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->channel));
	}
	/*@ assert s == \at(s, _A0) + \at(wire_PathSample_channel_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_PathSample_nonce_size(m), Pre) <= \at(wire_PathSample_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_PathSample_nonce_size(m), Pre); */
	/*@ assert s == \at(wire_PathSample_tsize(m), Pre); */
	/*@ assert wire_PathSample_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_PathSample *)m)->_size = s;
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert wire_PathSample_nown{_Aw,Here}((wire_PathSample *)m); */
	/*@ assert wire_PathSample_own{_Aw,Here}((wire_PathSample *)m); */
	/*@ assert wire_PathSample_dsame{_Aw,Here}(m); */
	/*@ assert wire_PathSample_dsame{Pre,Here}(m); */
	/*@ assert wire_PathSample_tsize(m) == \at(wire_PathSample_tsize(m), Pre); */
	return s;
}

/*@ requires wire_PathSample_valid(m) && wire_PathSample_sized(m);
    requires _off + wire_PathSample_channel_size(m) <= 0x7fffffffffffffff;
    requires wire_PathSample_channel_size(m) == 0 || \valid(_buf + (_off .. _off + wire_PathSample_channel_size(m) - 1));
    requires wire_PathSample_bufsep(m, _buf, _off, _off + wire_PathSample_channel_size(m) - 1);
    assigns _buf[_off .. _off + wire_PathSample_channel_size(m) - 1];
    ensures \result == \old(_off + wire_PathSample_channel_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_PathSample_encode_channel_at(const wire_PathSample *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_PathSample_tsize_nonneg((wire_PathSample *)m); */
	/*@ ghost _A0: ; */
	if (m->channel != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->channel));
	}
	return _off;
}

/*@ requires wire_PathSample_valid(m) && wire_PathSample_sized(m);
    requires _off + wire_PathSample_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_PathSample_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_PathSample_nonce_size(m) - 1));
    requires wire_PathSample_bufsep(m, _buf, _off, _off + wire_PathSample_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_PathSample_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_PathSample_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_PathSample_encode_nonce_at(const wire_PathSample *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_PathSample_tsize_nonneg((wire_PathSample *)m); */
	/*@ ghost _A1: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_PathSample_valid(m) && wire_PathSample_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_PathSample_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_PathSample_encode_at(const wire_PathSample *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_PathSample_tsize_nonneg((wire_PathSample *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_PathSample_channel_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_PathSample_encode_channel_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_PathSample_channel_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_PathSample_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_PathSample_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_PathSample_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_PathSample_nonce_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_PathSample_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_PathSample_valid(m) && wire_PathSample_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_PathSample_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_PathSample_encode(const wire_PathSample *m, struct gremlin_writer *w)
{
	w->offset = wire_PathSample_encode_at(m, w->buf, w->offset);
}

typedef struct wire_PathSample_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	channel : 1;
		unsigned	nonce : 1;
	} _has;
	wire_Channel	channel;
	struct gremlin_bytes	nonce;
} wire_PathSample_reader;

/*@ predicate wire_PathSample_reader_spans{L}(wire_PathSample_reader *r, uint8_t *s, integer n) =
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n));
*/

/*@ predicate wire_PathSample_reader_ok{L}(wire_PathSample_reader *r, integer n) =
      r->src_len >= n &&
      wire_PathSample_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_PathSample_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_PathSample_reader_init(wire_PathSample_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_PathSample_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_PathSample_reader_spans: wire_PathSample_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 8u /* field 1, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->channel = (wire_Channel)(int32_t)(uint32_t)d.value;
			r->_has.channel = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->nonce.data = d.bytes.data;
			r->nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, (uint8_t *)src, len); */
			r->_has.nonce = 1;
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
    ensures r != \null && r->_has.channel ==> \result == r->channel;
    ensures !(r != \null && r->_has.channel) ==> \result == 0;
*/
static inline wire_Channel
wire_PathSample_reader_get_channel(const wire_PathSample_reader *r)
{
	if (r == NULL || !r->_has.channel) return 0;
	return r->channel;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_PathSample_reader_get_nonce(const wire_PathSample_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

typedef struct wire_Endpoint {
	struct gremlin_bytes	ip;
	uint32_t	port;
	size_t	_size;
} wire_Endpoint;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Endpoint_cached_size(const wire_Endpoint *m)
{
	return m->_size;
}

/*@ axiomatic wire_Endpoint_tsize_ax {
    logic integer wire_Endpoint_ip_size{L}(wire_Endpoint *m) =
      m->ip.len > 0 ? 1 + varint_size(m->ip.len) + m->ip.len : 0;

    logic integer wire_Endpoint_port_size{L}(wire_Endpoint *m) =
      m->port != 0 ? 1 + varint_size(m->port) : 0;

    logic integer wire_Endpoint_tsize{L}(wire_Endpoint *m) =
      wire_Endpoint_ip_size(m) +
      wire_Endpoint_port_size(m);

    predicate wire_Endpoint_own{L1,L2}(wire_Endpoint *m) =
      \at(m->ip.len, L1) == \at(m->ip.len, L2) &&
      \at(m->ip.data, L1) == \at(m->ip.data, L2) &&
      \at(m->port, L1) == \at(m->port, L2);

    predicate wire_Endpoint_nown{L1,L2}(wire_Endpoint *m) =
      \at(m->ip.len, L1) == \at(m->ip.len, L2) &&
      \at(m->ip.data, L1) == \at(m->ip.data, L2) &&
      \at(m->port, L1) == \at(m->port, L2);

    predicate wire_Endpoint_dsame{L1,L2}(wire_Endpoint *m) =
      wire_Endpoint_own{L1,L2}(m);

    predicate wire_Endpoint_csame{L1,L2}(wire_Endpoint *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Endpoint_sized{L}(wire_Endpoint *m) =
      m->_size == wire_Endpoint_tsize(m);

    predicate wire_Endpoint_valid{L}(wire_Endpoint *m) =
      \valid(m) &&
      (m->ip.len == 0 || \valid_read(m->ip.data + (0 .. m->ip.len - 1)));

    predicate wire_Endpoint_bufsep{L}(wire_Endpoint *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->ip.len == 0 || \separated(b + (lo .. hi), m->ip.data + (0 .. m->ip.len - 1))));

    lemma wire_Endpoint_ip_size_frame{L1,L2}: \forall wire_Endpoint *m;
      wire_Endpoint_dsame{L1,L2}(m) ==> \at(wire_Endpoint_ip_size(m), L1) == \at(wire_Endpoint_ip_size(m), L2);

    lemma wire_Endpoint_port_size_frame{L1,L2}: \forall wire_Endpoint *m;
      wire_Endpoint_dsame{L1,L2}(m) ==> \at(wire_Endpoint_port_size(m), L1) == \at(wire_Endpoint_port_size(m), L2);

    lemma wire_Endpoint_tsize_frame{L1,L2}: \forall wire_Endpoint *m;
      wire_Endpoint_dsame{L1,L2}(m) ==> \at(wire_Endpoint_tsize(m), L1) == \at(wire_Endpoint_tsize(m), L2);

    lemma wire_Endpoint_sized_frame{L1,L2}: \forall wire_Endpoint *m;
      wire_Endpoint_dsame{L1,L2}(m) ==> wire_Endpoint_csame{L1,L2}(m) ==> wire_Endpoint_sized{L1}(m) ==> wire_Endpoint_sized{L2}(m);

    lemma wire_Endpoint_dsame_trans{L1,L2,L3}: \forall wire_Endpoint *m;
      wire_Endpoint_dsame{L1,L2}(m) ==> wire_Endpoint_dsame{L2,L3}(m) ==> wire_Endpoint_dsame{L1,L3}(m);

    lemma wire_Endpoint_bufsep_sub{L}: \forall wire_Endpoint *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Endpoint_bufsep(m, b, lo, hi) ==> wire_Endpoint_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Endpoint_valid(m);
     assigns \nothing;
     ensures wire_Endpoint_ip_size(m) >= 0;
     ensures wire_Endpoint_port_size(m) >= 0;
     ensures wire_Endpoint_tsize(m) >= 0;
  @/
  void wire_Endpoint_tsize_nonneg(wire_Endpoint *m)
  {
    /@ assert wire_Endpoint_ip_size(m) >= 0; @/
    /@ assert wire_Endpoint_port_size(m) >= 0; @/
  }
*/

/*@ requires wire_Endpoint_valid(m);
    requires wire_Endpoint_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Endpoint_tsize(m));
    ensures wire_Endpoint_sized(m);
    ensures wire_Endpoint_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Endpoint_size(const wire_Endpoint *m)
{
	size_t s = 0;
	/*@ ghost wire_Endpoint_tsize_nonneg((wire_Endpoint *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Endpoint_ip_size(m), Pre) <= \at(wire_Endpoint_tsize(m), Pre); */
	if (m->ip.len > 0) {
		s += 1
		   + gremlin_varint_size(m->ip.len)
		   + m->ip.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Endpoint_ip_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Endpoint_port_size(m), Pre) <= \at(wire_Endpoint_tsize(m), Pre); */
	if (m->port != 0) {
		s += 1 + gremlin_varint32_size(m->port);
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Endpoint_port_size(m), Pre); */
	/*@ assert s == \at(wire_Endpoint_tsize(m), Pre); */
	/*@ assert wire_Endpoint_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Endpoint *)m)->_size = s;
	/*@ assert \at(m->ip.len, _Aw) == m->ip.len; */
	/*@ assert wire_Endpoint_nown{_Aw,Here}((wire_Endpoint *)m); */
	/*@ assert wire_Endpoint_own{_Aw,Here}((wire_Endpoint *)m); */
	/*@ assert wire_Endpoint_dsame{_Aw,Here}(m); */
	/*@ assert wire_Endpoint_dsame{Pre,Here}(m); */
	/*@ assert wire_Endpoint_tsize(m) == \at(wire_Endpoint_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Endpoint_valid(m) && wire_Endpoint_sized(m);
    requires _off + wire_Endpoint_ip_size(m) <= 0x7fffffffffffffff;
    requires wire_Endpoint_ip_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Endpoint_ip_size(m) - 1));
    requires wire_Endpoint_bufsep(m, _buf, _off, _off + wire_Endpoint_ip_size(m) - 1);
    assigns _buf[_off .. _off + wire_Endpoint_ip_size(m) - 1];
    ensures \result == \old(_off + wire_Endpoint_ip_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Endpoint_encode_ip_at(const wire_Endpoint *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Endpoint_tsize_nonneg((wire_Endpoint *)m); */
	/*@ ghost _A0: ; */
	if (m->ip.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->ip.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->ip.data, m->ip.len);
	}
	return _off;
}

/*@ requires wire_Endpoint_valid(m) && wire_Endpoint_sized(m);
    requires _off + wire_Endpoint_port_size(m) <= 0x7fffffffffffffff;
    requires wire_Endpoint_port_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Endpoint_port_size(m) - 1));
    requires wire_Endpoint_bufsep(m, _buf, _off, _off + wire_Endpoint_port_size(m) - 1);
    assigns _buf[_off .. _off + wire_Endpoint_port_size(m) - 1];
    ensures \result == \old(_off + wire_Endpoint_port_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Endpoint_encode_port_at(const wire_Endpoint *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Endpoint_tsize_nonneg((wire_Endpoint *)m); */
	/*@ ghost _A1: ; */
	if (m->port != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->port);
	}
	return _off;
}

/*@ requires wire_Endpoint_valid(m) && wire_Endpoint_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Endpoint_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Endpoint_encode_at(const wire_Endpoint *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Endpoint_tsize_nonneg((wire_Endpoint *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Endpoint_ip_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Endpoint_encode_ip_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Endpoint_ip_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Endpoint_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Endpoint_port_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Endpoint_encode_port_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Endpoint_port_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Endpoint_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Endpoint_valid(m) && wire_Endpoint_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Endpoint_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Endpoint_encode(const wire_Endpoint *m, struct gremlin_writer *w)
{
	w->offset = wire_Endpoint_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Endpoint_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	ip : 1;
		unsigned	port : 1;
	} _has;
	struct gremlin_bytes	ip;
	uint32_t	port;
} wire_Endpoint_reader;

/*@ predicate wire_Endpoint_reader_spans{L}(wire_Endpoint_reader *r, uint8_t *s, integer n) =
      (r->_has.ip ==> gremlin_span_at((uint8_t *)r->ip.data, r->ip.len, s, n));
*/

/*@ predicate wire_Endpoint_reader_ok{L}(wire_Endpoint_reader *r, integer n) =
      r->src_len >= n &&
      wire_Endpoint_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Endpoint_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Endpoint_reader_init(wire_Endpoint_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Endpoint_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Endpoint_reader_spans: wire_Endpoint_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->ip.data = d.bytes.data;
			r->ip.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->ip.data, r->ip.len, (uint8_t *)src, len); */
			r->_has.ip = 1;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->port = d.value;
			r->_has.port = true;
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
    ensures r != \null && r->_has.ip ==> \result == r->ip;
    ensures !(r != \null && r->_has.ip) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Endpoint_reader_get_ip(const wire_Endpoint_reader *r)
{
	if (r == NULL || !r->_has.ip) return (struct gremlin_bytes){ NULL, 0 };
	return r->ip;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.port ==> \result == r->port;
    ensures !(r != \null && r->_has.port) ==> \result == 0;
*/
static inline uint32_t
wire_Endpoint_reader_get_port(const wire_Endpoint_reader *r)
{
	if (r == NULL || !r->_has.port) return 0;
	return r->port;
}

typedef struct wire_Hints {
	wire_Channel	channel;
	uint32_t	flags;
	struct gremlin_bytes	*direct;
	size_t	direct_count;
	struct gremlin_bytes	*udp;
	size_t	udp_count;
	struct gremlin_bytes	*tcp;
	size_t	tcp_count;
	size_t	_size;
} wire_Hints;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Hints_cached_size(const wire_Hints *m)
{
	return m->_size;
}

/*@ axiomatic wire_Hints_direct_sum_ax {
    logic integer wire_Hints_direct_sum{L}(wire_Hints *m, integer n) =
      n <= 0 ? 0 :
      wire_Hints_direct_sum(m, n - 1) + 1 + varint_size(m->direct[n - 1].len) + m->direct[n - 1].len;

    lemma wire_Hints_direct_sum_frame{L1,L2}: \forall wire_Hints *m, integer n; 0 <= n ==>
      \at(m->direct, L1) == \at(m->direct, L2) ==>
      (\forall integer k; 0 <= k < n ==> \at(m->direct[k].len, L1) == \at(m->direct[k].len, L2)) ==>
      \at(wire_Hints_direct_sum(m, n), L1) == \at(wire_Hints_direct_sum(m, n), L2);
  }
*/
/*@ \wp::strategy wire_Hints_direct_sum_ind: \tactic("Wp.induction", \pattern(0 <= n), \select(n)); */
/*@ \wp::proof wire_Hints_direct_sum_ind: wire_Hints_direct_sum_frame; */

/*@ axiomatic wire_Hints_udp_sum_ax {
    logic integer wire_Hints_udp_sum{L}(wire_Hints *m, integer n) =
      n <= 0 ? 0 :
      wire_Hints_udp_sum(m, n - 1) + 1 + varint_size(m->udp[n - 1].len) + m->udp[n - 1].len;

    lemma wire_Hints_udp_sum_frame{L1,L2}: \forall wire_Hints *m, integer n; 0 <= n ==>
      \at(m->udp, L1) == \at(m->udp, L2) ==>
      (\forall integer k; 0 <= k < n ==> \at(m->udp[k].len, L1) == \at(m->udp[k].len, L2)) ==>
      \at(wire_Hints_udp_sum(m, n), L1) == \at(wire_Hints_udp_sum(m, n), L2);
  }
*/
/*@ \wp::strategy wire_Hints_udp_sum_ind: \tactic("Wp.induction", \pattern(0 <= n), \select(n)); */
/*@ \wp::proof wire_Hints_udp_sum_ind: wire_Hints_udp_sum_frame; */

/*@ axiomatic wire_Hints_tcp_sum_ax {
    logic integer wire_Hints_tcp_sum{L}(wire_Hints *m, integer n) =
      n <= 0 ? 0 :
      wire_Hints_tcp_sum(m, n - 1) + 1 + varint_size(m->tcp[n - 1].len) + m->tcp[n - 1].len;

    lemma wire_Hints_tcp_sum_frame{L1,L2}: \forall wire_Hints *m, integer n; 0 <= n ==>
      \at(m->tcp, L1) == \at(m->tcp, L2) ==>
      (\forall integer k; 0 <= k < n ==> \at(m->tcp[k].len, L1) == \at(m->tcp[k].len, L2)) ==>
      \at(wire_Hints_tcp_sum(m, n), L1) == \at(wire_Hints_tcp_sum(m, n), L2);
  }
*/
/*@ \wp::strategy wire_Hints_tcp_sum_ind: \tactic("Wp.induction", \pattern(0 <= n), \select(n)); */
/*@ \wp::proof wire_Hints_tcp_sum_ind: wire_Hints_tcp_sum_frame; */

/*@ axiomatic wire_Hints_tsize_ax {
    logic integer wire_Hints_channel_size{L}(wire_Hints *m) =
      m->channel != 0 ? 1 + varint_size(enum_wire(m->channel)) : 0;

    logic integer wire_Hints_flags_size{L}(wire_Hints *m) =
      m->flags != 0 ? 1 + varint_size(m->flags) : 0;

    logic integer wire_Hints_direct_size{L}(wire_Hints *m) =
      wire_Hints_direct_sum(m, m->direct_count);

    logic integer wire_Hints_udp_size{L}(wire_Hints *m) =
      wire_Hints_udp_sum(m, m->udp_count);

    logic integer wire_Hints_tcp_size{L}(wire_Hints *m) =
      wire_Hints_tcp_sum(m, m->tcp_count);

    logic integer wire_Hints_tsize{L}(wire_Hints *m) =
      wire_Hints_channel_size(m) +
      wire_Hints_flags_size(m) +
      wire_Hints_direct_size(m) +
      wire_Hints_udp_size(m) +
      wire_Hints_tcp_size(m);

    predicate wire_Hints_own{L1,L2}(wire_Hints *m) =
      \at(m->channel, L1) == \at(m->channel, L2) &&
      \at(m->flags, L1) == \at(m->flags, L2) &&
      \at(m->direct, L1) == \at(m->direct, L2) && \at(m->direct_count, L1) == \at(m->direct_count, L2) &&
      (\forall integer k; 0 <= k < \at(m->direct_count, L1) ==>
         \at(m->direct[k].len, L1) == \at(m->direct[k].len, L2) && \at(m->direct[k].data, L1) == \at(m->direct[k].data, L2)) &&
      \at(m->udp, L1) == \at(m->udp, L2) && \at(m->udp_count, L1) == \at(m->udp_count, L2) &&
      (\forall integer k; 0 <= k < \at(m->udp_count, L1) ==>
         \at(m->udp[k].len, L1) == \at(m->udp[k].len, L2) && \at(m->udp[k].data, L1) == \at(m->udp[k].data, L2)) &&
      \at(m->tcp, L1) == \at(m->tcp, L2) && \at(m->tcp_count, L1) == \at(m->tcp_count, L2) &&
      (\forall integer k; 0 <= k < \at(m->tcp_count, L1) ==>
         \at(m->tcp[k].len, L1) == \at(m->tcp[k].len, L2) && \at(m->tcp[k].data, L1) == \at(m->tcp[k].data, L2));

    predicate wire_Hints_nown{L1,L2}(wire_Hints *m) =
      \at(m->channel, L1) == \at(m->channel, L2) &&
      \at(m->flags, L1) == \at(m->flags, L2) &&
      \at(m->direct, L1) == \at(m->direct, L2) && \at(m->direct_count, L1) == \at(m->direct_count, L2) &&
      \at(m->udp, L1) == \at(m->udp, L2) && \at(m->udp_count, L1) == \at(m->udp_count, L2) &&
      \at(m->tcp, L1) == \at(m->tcp, L2) && \at(m->tcp_count, L1) == \at(m->tcp_count, L2);

    predicate wire_Hints_dsame{L1,L2}(wire_Hints *m) =
      wire_Hints_own{L1,L2}(m);

    predicate wire_Hints_csame{L1,L2}(wire_Hints *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Hints_sized{L}(wire_Hints *m) =
      m->_size == wire_Hints_tsize(m);

    predicate wire_Hints_valid{L}(wire_Hints *m) =
      \valid(m) &&
      (m->direct_count == 0 || \valid_read(m->direct + (0 .. m->direct_count - 1))) &&
      (\forall integer k; 0 <= k < m->direct_count ==>
         m->direct[k].len == 0 || \valid_read(m->direct[k].data + (0 .. m->direct[k].len - 1))) &&
      (m->direct_count == 0 || \separated(m, m->direct + (0 .. m->direct_count - 1))) &&
      (m->direct_count == 0 || m->udp_count == 0 ||
       \separated(m->direct + (0 .. m->direct_count - 1), m->udp + (0 .. m->udp_count - 1))) &&
      (m->direct_count == 0 || m->tcp_count == 0 ||
       \separated(m->direct + (0 .. m->direct_count - 1), m->tcp + (0 .. m->tcp_count - 1))) &&
      (m->udp_count == 0 || \valid_read(m->udp + (0 .. m->udp_count - 1))) &&
      (\forall integer k; 0 <= k < m->udp_count ==>
         m->udp[k].len == 0 || \valid_read(m->udp[k].data + (0 .. m->udp[k].len - 1))) &&
      (m->udp_count == 0 || \separated(m, m->udp + (0 .. m->udp_count - 1))) &&
      (m->udp_count == 0 || m->tcp_count == 0 ||
       \separated(m->udp + (0 .. m->udp_count - 1), m->tcp + (0 .. m->tcp_count - 1))) &&
      (m->tcp_count == 0 || \valid_read(m->tcp + (0 .. m->tcp_count - 1))) &&
      (\forall integer k; 0 <= k < m->tcp_count ==>
         m->tcp[k].len == 0 || \valid_read(m->tcp[k].data + (0 .. m->tcp[k].len - 1))) &&
      (m->tcp_count == 0 || \separated(m, m->tcp + (0 .. m->tcp_count - 1)));

    predicate wire_Hints_bufsep{L}(wire_Hints *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->direct_count == 0 || \separated(b + (lo .. hi), m->direct + (0 .. m->direct_count - 1))) &&
      (\forall integer i; 0 <= i < m->direct_count ==> m->direct[i].len == 0 ||
         \separated(b + (lo .. hi), m->direct[i].data + (0 .. m->direct[i].len - 1))) &&
      (m->udp_count == 0 || \separated(b + (lo .. hi), m->udp + (0 .. m->udp_count - 1))) &&
      (\forall integer i; 0 <= i < m->udp_count ==> m->udp[i].len == 0 ||
         \separated(b + (lo .. hi), m->udp[i].data + (0 .. m->udp[i].len - 1))) &&
      (m->tcp_count == 0 || \separated(b + (lo .. hi), m->tcp + (0 .. m->tcp_count - 1))) &&
      (\forall integer i; 0 <= i < m->tcp_count ==> m->tcp[i].len == 0 ||
         \separated(b + (lo .. hi), m->tcp[i].data + (0 .. m->tcp[i].len - 1))));

    lemma wire_Hints_channel_size_frame{L1,L2}: \forall wire_Hints *m;
      wire_Hints_dsame{L1,L2}(m) ==> \at(wire_Hints_channel_size(m), L1) == \at(wire_Hints_channel_size(m), L2);

    lemma wire_Hints_flags_size_frame{L1,L2}: \forall wire_Hints *m;
      wire_Hints_dsame{L1,L2}(m) ==> \at(wire_Hints_flags_size(m), L1) == \at(wire_Hints_flags_size(m), L2);

    lemma wire_Hints_direct_size_frame{L1,L2}: \forall wire_Hints *m;
      wire_Hints_dsame{L1,L2}(m) ==> \at(wire_Hints_direct_size(m), L1) == \at(wire_Hints_direct_size(m), L2);

    lemma wire_Hints_udp_size_frame{L1,L2}: \forall wire_Hints *m;
      wire_Hints_dsame{L1,L2}(m) ==> \at(wire_Hints_udp_size(m), L1) == \at(wire_Hints_udp_size(m), L2);

    lemma wire_Hints_tcp_size_frame{L1,L2}: \forall wire_Hints *m;
      wire_Hints_dsame{L1,L2}(m) ==> \at(wire_Hints_tcp_size(m), L1) == \at(wire_Hints_tcp_size(m), L2);

    lemma wire_Hints_tsize_frame{L1,L2}: \forall wire_Hints *m;
      wire_Hints_dsame{L1,L2}(m) ==> \at(wire_Hints_tsize(m), L1) == \at(wire_Hints_tsize(m), L2);

    lemma wire_Hints_sized_frame{L1,L2}: \forall wire_Hints *m;
      wire_Hints_dsame{L1,L2}(m) ==> wire_Hints_csame{L1,L2}(m) ==> wire_Hints_sized{L1}(m) ==> wire_Hints_sized{L2}(m);

    lemma wire_Hints_dsame_trans{L1,L2,L3}: \forall wire_Hints *m;
      wire_Hints_dsame{L1,L2}(m) ==> wire_Hints_dsame{L2,L3}(m) ==> wire_Hints_dsame{L1,L3}(m);

    lemma wire_Hints_bufsep_sub{L}: \forall wire_Hints *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Hints_bufsep(m, b, lo, hi) ==> wire_Hints_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Hints_valid(m);
     assigns \nothing;
     ensures \forall integer j; 0 <= j <= m->direct_count ==>
               0 <= wire_Hints_direct_sum(m, j) <= wire_Hints_direct_sum(m, m->direct_count);
  @/
  void wire_Hints_direct_mono(wire_Hints *m)
  {
    size_t i = 0;
    /@ loop invariant 0 <= i <= m->direct_count;
       loop invariant \forall integer j; 0 <= j <= i ==> 0 <= wire_Hints_direct_sum(m, j) <= wire_Hints_direct_sum(m, i);
       loop assigns i;
       loop variant m->direct_count - i;
    @/
    while (i < m->direct_count) {
      i++;
    }
  }
*/

/*@ ghost
  /@ requires wire_Hints_valid(m);
     assigns \nothing;
     ensures \forall integer j; 0 <= j <= m->udp_count ==>
               0 <= wire_Hints_udp_sum(m, j) <= wire_Hints_udp_sum(m, m->udp_count);
  @/
  void wire_Hints_udp_mono(wire_Hints *m)
  {
    size_t i = 0;
    /@ loop invariant 0 <= i <= m->udp_count;
       loop invariant \forall integer j; 0 <= j <= i ==> 0 <= wire_Hints_udp_sum(m, j) <= wire_Hints_udp_sum(m, i);
       loop assigns i;
       loop variant m->udp_count - i;
    @/
    while (i < m->udp_count) {
      i++;
    }
  }
*/

/*@ ghost
  /@ requires wire_Hints_valid(m);
     assigns \nothing;
     ensures \forall integer j; 0 <= j <= m->tcp_count ==>
               0 <= wire_Hints_tcp_sum(m, j) <= wire_Hints_tcp_sum(m, m->tcp_count);
  @/
  void wire_Hints_tcp_mono(wire_Hints *m)
  {
    size_t i = 0;
    /@ loop invariant 0 <= i <= m->tcp_count;
       loop invariant \forall integer j; 0 <= j <= i ==> 0 <= wire_Hints_tcp_sum(m, j) <= wire_Hints_tcp_sum(m, i);
       loop assigns i;
       loop variant m->tcp_count - i;
    @/
    while (i < m->tcp_count) {
      i++;
    }
  }
*/

/*@ ghost
  /@ requires wire_Hints_valid(m);
     assigns \nothing;
     ensures wire_Hints_channel_size(m) >= 0;
     ensures wire_Hints_flags_size(m) >= 0;
     ensures wire_Hints_direct_size(m) >= 0;
     ensures wire_Hints_udp_size(m) >= 0;
     ensures wire_Hints_tcp_size(m) >= 0;
     ensures \forall integer j; 0 <= j <= m->direct_count ==>
               0 <= wire_Hints_direct_sum(m, j) <= wire_Hints_direct_sum(m, m->direct_count);
     ensures \forall integer j; 0 <= j <= m->udp_count ==>
               0 <= wire_Hints_udp_sum(m, j) <= wire_Hints_udp_sum(m, m->udp_count);
     ensures \forall integer j; 0 <= j <= m->tcp_count ==>
               0 <= wire_Hints_tcp_sum(m, j) <= wire_Hints_tcp_sum(m, m->tcp_count);
     ensures wire_Hints_tsize(m) >= 0;
  @/
  void wire_Hints_tsize_nonneg(wire_Hints *m)
  {
    wire_Hints_direct_mono(m);
    wire_Hints_udp_mono(m);
    wire_Hints_tcp_mono(m);
    /@ assert wire_Hints_channel_size(m) >= 0; @/
    /@ assert wire_Hints_flags_size(m) >= 0; @/
    /@ assert wire_Hints_direct_size(m) >= 0; @/
    /@ assert wire_Hints_udp_size(m) >= 0; @/
    /@ assert wire_Hints_tcp_size(m) >= 0; @/
  }
*/

/*@ requires wire_Hints_valid(m);
    requires wire_Hints_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Hints_tsize(m));
    ensures wire_Hints_sized(m);
    ensures wire_Hints_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Hints_size(const wire_Hints *m)
{
	size_t s = 0;
	/*@ ghost wire_Hints_tsize_nonneg((wire_Hints *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Hints_channel_size(m), Pre) <= \at(wire_Hints_tsize(m), Pre); */
	if (m->channel != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->channel));
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Hints_channel_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Hints_flags_size(m), Pre) <= \at(wire_Hints_tsize(m), Pre); */
	if (m->flags != 0) {
		s += 1 + gremlin_varint32_size(m->flags);
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Hints_flags_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Hints_direct_size(m), Pre) <= \at(wire_Hints_tsize(m), Pre); */
	/*@ loop invariant 0 <= _i <= m->direct_count;
	    loop invariant \forall integer k; k == _i ==> s == \at(s, _A2) + \at(wire_Hints_direct_sum(m, k), Pre);
	    loop assigns _i, s;
	    loop variant m->direct_count - _i;
	*/
	for (size_t _i = 0; _i < m->direct_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->direct[k].len == \at(m->direct[k].len, Pre) &&
		      \at(wire_Hints_direct_sum(m, k + 1), Pre) == \at(wire_Hints_direct_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->direct[k].len, Pre)) + \at(m->direct[k].len, Pre) &&
		      \at(wire_Hints_direct_sum(m, k + 1), Pre) <= \at(wire_Hints_direct_sum(m, m->direct_count), Pre); */
		s += 1
		   + gremlin_varint_size(m->direct[_i].len)
		   + m->direct[_i].len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Hints_direct_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Hints_udp_size(m), Pre) <= \at(wire_Hints_tsize(m), Pre); */
	/*@ loop invariant 0 <= _i <= m->udp_count;
	    loop invariant \forall integer k; k == _i ==> s == \at(s, _A3) + \at(wire_Hints_udp_sum(m, k), Pre);
	    loop assigns _i, s;
	    loop variant m->udp_count - _i;
	*/
	for (size_t _i = 0; _i < m->udp_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->udp[k].len == \at(m->udp[k].len, Pre) &&
		      \at(wire_Hints_udp_sum(m, k + 1), Pre) == \at(wire_Hints_udp_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->udp[k].len, Pre)) + \at(m->udp[k].len, Pre) &&
		      \at(wire_Hints_udp_sum(m, k + 1), Pre) <= \at(wire_Hints_udp_sum(m, m->udp_count), Pre); */
		s += 1
		   + gremlin_varint_size(m->udp[_i].len)
		   + m->udp[_i].len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Hints_udp_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Hints_tcp_size(m), Pre) <= \at(wire_Hints_tsize(m), Pre); */
	/*@ loop invariant 0 <= _i <= m->tcp_count;
	    loop invariant \forall integer k; k == _i ==> s == \at(s, _A4) + \at(wire_Hints_tcp_sum(m, k), Pre);
	    loop assigns _i, s;
	    loop variant m->tcp_count - _i;
	*/
	for (size_t _i = 0; _i < m->tcp_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->tcp[k].len == \at(m->tcp[k].len, Pre) &&
		      \at(wire_Hints_tcp_sum(m, k + 1), Pre) == \at(wire_Hints_tcp_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->tcp[k].len, Pre)) + \at(m->tcp[k].len, Pre) &&
		      \at(wire_Hints_tcp_sum(m, k + 1), Pre) <= \at(wire_Hints_tcp_sum(m, m->tcp_count), Pre); */
		s += 1
		   + gremlin_varint_size(m->tcp[_i].len)
		   + m->tcp[_i].len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Hints_tcp_size(m), Pre); */
	/*@ assert s == \at(wire_Hints_tsize(m), Pre); */
	/*@ assert wire_Hints_dsame{Pre,Here}(m); */
	/*@ assert \forall integer q; 0 <= q < m->direct_count ==> &m->_size != &m->direct[q].len; */
	/*@ assert \forall integer q; 0 <= q < m->udp_count ==> &m->_size != &m->udp[q].len; */
	/*@ assert \forall integer q; 0 <= q < m->tcp_count ==> &m->_size != &m->tcp[q].len; */
	/*@ ghost _Aw: ; */
	((wire_Hints *)m)->_size = s;
	/*@ assert \at(m->direct_count, _Aw) == m->direct_count; */
	/*@ assert \at(m->udp_count, _Aw) == m->udp_count; */
	/*@ assert \at(m->tcp_count, _Aw) == m->tcp_count; */
	/*@ assert wire_Hints_nown{_Aw,Here}((wire_Hints *)m); */
	/*@ assert \forall integer q; 0 <= q < \at(m->direct_count, _Aw) ==>
	      \at(m->direct[q].len, _Aw) == m->direct[q].len && \at(m->direct[q].data, _Aw) == m->direct[q].data; */
	/*@ assert \forall integer q; 0 <= q < \at(m->udp_count, _Aw) ==>
	      \at(m->udp[q].len, _Aw) == m->udp[q].len && \at(m->udp[q].data, _Aw) == m->udp[q].data; */
	/*@ assert \forall integer q; 0 <= q < \at(m->tcp_count, _Aw) ==>
	      \at(m->tcp[q].len, _Aw) == m->tcp[q].len && \at(m->tcp[q].data, _Aw) == m->tcp[q].data; */
	/*@ assert wire_Hints_own{_Aw,Here}((wire_Hints *)m); */
	/*@ assert wire_Hints_dsame{_Aw,Here}(m); */
	/*@ assert wire_Hints_dsame{Pre,Here}(m); */
	/*@ assert wire_Hints_tsize(m) == \at(wire_Hints_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Hints_valid(m) && wire_Hints_sized(m);
    requires _off + wire_Hints_channel_size(m) <= 0x7fffffffffffffff;
    requires wire_Hints_channel_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Hints_channel_size(m) - 1));
    requires wire_Hints_bufsep(m, _buf, _off, _off + wire_Hints_channel_size(m) - 1);
    assigns _buf[_off .. _off + wire_Hints_channel_size(m) - 1];
    ensures \result == \old(_off + wire_Hints_channel_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Hints_encode_channel_at(const wire_Hints *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hints_tsize_nonneg((wire_Hints *)m); */
	/*@ ghost _A0: ; */
	if (m->channel != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->channel));
	}
	return _off;
}

/*@ requires wire_Hints_valid(m) && wire_Hints_sized(m);
    requires _off + wire_Hints_flags_size(m) <= 0x7fffffffffffffff;
    requires wire_Hints_flags_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Hints_flags_size(m) - 1));
    requires wire_Hints_bufsep(m, _buf, _off, _off + wire_Hints_flags_size(m) - 1);
    assigns _buf[_off .. _off + wire_Hints_flags_size(m) - 1];
    ensures \result == \old(_off + wire_Hints_flags_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Hints_encode_flags_at(const wire_Hints *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hints_tsize_nonneg((wire_Hints *)m); */
	/*@ ghost _A1: ; */
	if (m->flags != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->flags);
	}
	return _off;
}

/*@ requires wire_Hints_valid(m) && wire_Hints_sized(m);
    requires _off + wire_Hints_direct_size(m) <= 0x7fffffffffffffff;
    requires wire_Hints_direct_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Hints_direct_size(m) - 1));
    requires wire_Hints_bufsep(m, _buf, _off, _off + wire_Hints_direct_size(m) - 1);
    assigns _buf[_off .. _off + wire_Hints_direct_size(m) - 1];
    ensures \result == \old(_off + wire_Hints_direct_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Hints_encode_direct_at(const wire_Hints *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hints_tsize_nonneg((wire_Hints *)m); */
	/*@ ghost _A2: ; */
	/*@ loop invariant 0 <= _i <= m->direct_count;
	    loop invariant \forall integer k; k == _i ==> _off == \at(_off, _A2) + \at(wire_Hints_direct_sum(m, k), Pre);
	    loop assigns _i, _off, _buf[\at(_off, _A2) .. \at(_off, _A2) + \at(wire_Hints_direct_size(m), Pre) - 1];
	    loop variant m->direct_count - _i;
	*/
	for (size_t _i = 0; _i < m->direct_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->direct[k].len == \at(m->direct[k].len, Pre) &&
		      \at(wire_Hints_direct_sum(m, k + 1), Pre) == \at(wire_Hints_direct_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->direct[k].len, Pre)) + \at(m->direct[k].len, Pre) &&
		      \at(wire_Hints_direct_sum(m, k + 1), Pre) <= \at(wire_Hints_direct_sum(m, m->direct_count), Pre); */
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->direct[_i].len);
		_off = gremlin_write_bytes_at(_buf, _off, m->direct[_i].data, m->direct[_i].len);
	}
	return _off;
}

/*@ requires wire_Hints_valid(m) && wire_Hints_sized(m);
    requires _off + wire_Hints_udp_size(m) <= 0x7fffffffffffffff;
    requires wire_Hints_udp_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Hints_udp_size(m) - 1));
    requires wire_Hints_bufsep(m, _buf, _off, _off + wire_Hints_udp_size(m) - 1);
    assigns _buf[_off .. _off + wire_Hints_udp_size(m) - 1];
    ensures \result == \old(_off + wire_Hints_udp_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Hints_encode_udp_at(const wire_Hints *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hints_tsize_nonneg((wire_Hints *)m); */
	/*@ ghost _A3: ; */
	/*@ loop invariant 0 <= _i <= m->udp_count;
	    loop invariant \forall integer k; k == _i ==> _off == \at(_off, _A3) + \at(wire_Hints_udp_sum(m, k), Pre);
	    loop assigns _i, _off, _buf[\at(_off, _A3) .. \at(_off, _A3) + \at(wire_Hints_udp_size(m), Pre) - 1];
	    loop variant m->udp_count - _i;
	*/
	for (size_t _i = 0; _i < m->udp_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->udp[k].len == \at(m->udp[k].len, Pre) &&
		      \at(wire_Hints_udp_sum(m, k + 1), Pre) == \at(wire_Hints_udp_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->udp[k].len, Pre)) + \at(m->udp[k].len, Pre) &&
		      \at(wire_Hints_udp_sum(m, k + 1), Pre) <= \at(wire_Hints_udp_sum(m, m->udp_count), Pre); */
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->udp[_i].len);
		_off = gremlin_write_bytes_at(_buf, _off, m->udp[_i].data, m->udp[_i].len);
	}
	return _off;
}

/*@ requires wire_Hints_valid(m) && wire_Hints_sized(m);
    requires _off + wire_Hints_tcp_size(m) <= 0x7fffffffffffffff;
    requires wire_Hints_tcp_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Hints_tcp_size(m) - 1));
    requires wire_Hints_bufsep(m, _buf, _off, _off + wire_Hints_tcp_size(m) - 1);
    assigns _buf[_off .. _off + wire_Hints_tcp_size(m) - 1];
    ensures \result == \old(_off + wire_Hints_tcp_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Hints_encode_tcp_at(const wire_Hints *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hints_tsize_nonneg((wire_Hints *)m); */
	/*@ ghost _A4: ; */
	/*@ loop invariant 0 <= _i <= m->tcp_count;
	    loop invariant \forall integer k; k == _i ==> _off == \at(_off, _A4) + \at(wire_Hints_tcp_sum(m, k), Pre);
	    loop assigns _i, _off, _buf[\at(_off, _A4) .. \at(_off, _A4) + \at(wire_Hints_tcp_size(m), Pre) - 1];
	    loop variant m->tcp_count - _i;
	*/
	for (size_t _i = 0; _i < m->tcp_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->tcp[k].len == \at(m->tcp[k].len, Pre) &&
		      \at(wire_Hints_tcp_sum(m, k + 1), Pre) == \at(wire_Hints_tcp_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->tcp[k].len, Pre)) + \at(m->tcp[k].len, Pre) &&
		      \at(wire_Hints_tcp_sum(m, k + 1), Pre) <= \at(wire_Hints_tcp_sum(m, m->tcp_count), Pre); */
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->tcp[_i].len);
		_off = gremlin_write_bytes_at(_buf, _off, m->tcp[_i].data, m->tcp[_i].len);
	}
	return _off;
}

/*@ requires wire_Hints_valid(m) && wire_Hints_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Hints_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Hints_encode_at(const wire_Hints *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hints_tsize_nonneg((wire_Hints *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Hints_channel_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Hints_encode_channel_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Hints_channel_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Hints_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Hints_flags_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Hints_encode_flags_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Hints_flags_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Hints_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Hints_direct_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Hints_encode_direct_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Hints_direct_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Hints_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Hints_udp_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Hints_encode_udp_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Hints_udp_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Hints_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Hints_tcp_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Hints_encode_tcp_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Hints_tcp_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Hints_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Hints_valid(m) && wire_Hints_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Hints_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Hints_encode(const wire_Hints *m, struct gremlin_writer *w)
{
	w->offset = wire_Hints_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Hints_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	channel : 1;
		unsigned	flags : 1;
		unsigned	direct : 1;
		unsigned	udp : 1;
		unsigned	tcp : 1;
	} _has;
	wire_Channel	channel;
	uint32_t	flags;
	size_t	direct_count;
	size_t	direct_first_offset;
	size_t	udp_count;
	size_t	udp_first_offset;
	size_t	tcp_count;
	size_t	tcp_first_offset;
} wire_Hints_reader;

/*@ predicate wire_Hints_reader_ok{L}(wire_Hints_reader *r, integer n) =
      r->src_len >= n &&
      r->direct_count <= n &&
      (r->direct_count > 0 ==> r->direct_first_offset < n) &&
      r->udp_count <= n &&
      (r->udp_count > 0 ==> r->udp_first_offset < n) &&
      r->tcp_count <= n &&
      (r->tcp_count > 0 ==> r->tcp_first_offset < n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Hints_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Hints_reader_init(wire_Hints_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Hints_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant count_direct: r->direct_count <= offset && (r->direct_count > 0 ==> r->direct_first_offset < offset);
	    loop invariant count_udp: r->udp_count <= offset && (r->udp_count > 0 ==> r->udp_first_offset < offset);
	    loop invariant count_tcp: r->tcp_count <= offset && (r->tcp_count > 0 ==> r->tcp_first_offset < offset);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 8u /* field 1, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->channel = (wire_Channel)(int32_t)(uint32_t)d.value;
			r->_has.channel = 1;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->flags = d.value;
			r->_has.flags = true;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX, repeated */) {
			if (r->direct_count == 0) {
				r->direct_first_offset = offset;
			}
			r->direct_count++;
			r->_has.direct = 1;
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX, repeated */) {
			if (r->udp_count == 0) {
				r->udp_first_offset = offset;
			}
			r->udp_count++;
			r->_has.udp = 1;
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX, repeated */) {
			if (r->tcp_count == 0) {
				r->tcp_first_offset = offset;
			}
			r->tcp_count++;
			r->_has.tcp = 1;
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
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
    ensures r != \null && r->_has.channel ==> \result == r->channel;
    ensures !(r != \null && r->_has.channel) ==> \result == 0;
*/
static inline wire_Channel
wire_Hints_reader_get_channel(const wire_Hints_reader *r)
{
	if (r == NULL || !r->_has.channel) return 0;
	return r->channel;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.flags ==> \result == r->flags;
    ensures !(r != \null && r->_has.flags) ==> \result == 0;
*/
static inline uint32_t
wire_Hints_reader_get_flags(const wire_Hints_reader *r)
{
	if (r == NULL || !r->_has.flags) return 0;
	return r->flags;
}

typedef struct wire_Hints_reader_direct_iter {
	const uint8_t	*src;
	size_t		 src_len;
	size_t		 offset;
	size_t		 count_remaining;
} wire_Hints_reader_direct_iter;

/*@ predicate wire_Hints_reader_direct_iter_ok(wire_Hints_reader_direct_iter it) =
      it.offset <= it.src_len &&
      (it.src_len == 0 || \valid_read(it.src + (0 .. it.src_len - 1)));
*/

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null ==> \result == r->direct_count;
    ensures r == \null ==> \result == 0;
*/
static inline size_t
wire_Hints_reader_direct_count(const wire_Hints_reader *r)
{
	if (r == NULL) return 0;
	return r->direct_count;
}

/*@ requires r == \null || (\valid_read(r) && wire_Hints_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))));
    assigns \nothing;
    ensures wire_Hints_reader_direct_iter_ok(\result);
    ensures r != \null && r->direct_count > 0 ==>
              \result.src == r->src && \result.src_len == r->src_len &&
              \result.count_remaining == r->direct_count;
    ensures r == \null || r->direct_count == 0 ==>
              \result.src_len == 0 && \result.count_remaining == 0;
*/
static inline wire_Hints_reader_direct_iter
wire_Hints_reader_direct_begin(const wire_Hints_reader *r)
{
	wire_Hints_reader_direct_iter it = {0};
	if (r == NULL || r->direct_count == 0) return it;
	it.src = r->src;
	it.src_len = r->src_len;
	it.offset = r->direct_first_offset;
	it.count_remaining = r->direct_count;
	return it;
}

/*@ requires \valid(it) && \valid(out);
    requires wire_Hints_reader_direct_iter_ok(*it);
    requires \separated(it, out, it->src + (0 .. it->src_len - 1));
    assigns *it, *out;
    ensures wire_Hints_reader_direct_iter_ok(*it);
    ensures it->src == \old(it->src) && it->src_len == \old(it->src_len);
    ensures \old(it->count_remaining) > 0 && \result == GREMLIN_OK ==>
              it->count_remaining == \old(it->count_remaining) - 1;
    ensures \result == GREMLIN_OK ==>
              out->len == 0 || gremlin_span_in(*out, (uint8_t *)it->src, it->src_len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Hints_reader_direct_next(wire_Hints_reader_direct_iter *it, struct gremlin_bytes *out)
{
	if (it->count_remaining == 0) {
		out->data = NULL; out->len = 0;
		return GREMLIN_OK;
	}
	struct gremlin_bytes_decode_result d =
		gremlin_bytes_decode(it->src + it->offset, it->src_len - it->offset);
	if (d.error != GREMLIN_OK) return d.error;
	*out = d.bytes;
	it->offset += d.consumed;
	it->count_remaining--;
	/*@ loop invariant it->offset <= it->src_len;
	    loop assigns it->offset;
	    loop variant it->src_len - it->offset;
	*/
	while (it->count_remaining > 0 && it->offset < it->src_len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(it->src + it->offset, it->src_len - it->offset);
		if (t.error != GREMLIN_OK) return t.error;
		it->offset += t.consumed;
		if (t.value == 26u) break;
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		struct gremlin_skip_result sk =
			gremlin_skip_data(it->src + it->offset, it->src_len - it->offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		it->offset += sk.consumed;
	}
	return GREMLIN_OK;
}

typedef struct wire_Hints_reader_udp_iter {
	const uint8_t	*src;
	size_t		 src_len;
	size_t		 offset;
	size_t		 count_remaining;
} wire_Hints_reader_udp_iter;

/*@ predicate wire_Hints_reader_udp_iter_ok(wire_Hints_reader_udp_iter it) =
      it.offset <= it.src_len &&
      (it.src_len == 0 || \valid_read(it.src + (0 .. it.src_len - 1)));
*/

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null ==> \result == r->udp_count;
    ensures r == \null ==> \result == 0;
*/
static inline size_t
wire_Hints_reader_udp_count(const wire_Hints_reader *r)
{
	if (r == NULL) return 0;
	return r->udp_count;
}

/*@ requires r == \null || (\valid_read(r) && wire_Hints_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))));
    assigns \nothing;
    ensures wire_Hints_reader_udp_iter_ok(\result);
    ensures r != \null && r->udp_count > 0 ==>
              \result.src == r->src && \result.src_len == r->src_len &&
              \result.count_remaining == r->udp_count;
    ensures r == \null || r->udp_count == 0 ==>
              \result.src_len == 0 && \result.count_remaining == 0;
*/
static inline wire_Hints_reader_udp_iter
wire_Hints_reader_udp_begin(const wire_Hints_reader *r)
{
	wire_Hints_reader_udp_iter it = {0};
	if (r == NULL || r->udp_count == 0) return it;
	it.src = r->src;
	it.src_len = r->src_len;
	it.offset = r->udp_first_offset;
	it.count_remaining = r->udp_count;
	return it;
}

/*@ requires \valid(it) && \valid(out);
    requires wire_Hints_reader_udp_iter_ok(*it);
    requires \separated(it, out, it->src + (0 .. it->src_len - 1));
    assigns *it, *out;
    ensures wire_Hints_reader_udp_iter_ok(*it);
    ensures it->src == \old(it->src) && it->src_len == \old(it->src_len);
    ensures \old(it->count_remaining) > 0 && \result == GREMLIN_OK ==>
              it->count_remaining == \old(it->count_remaining) - 1;
    ensures \result == GREMLIN_OK ==>
              out->len == 0 || gremlin_span_in(*out, (uint8_t *)it->src, it->src_len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Hints_reader_udp_next(wire_Hints_reader_udp_iter *it, struct gremlin_bytes *out)
{
	if (it->count_remaining == 0) {
		out->data = NULL; out->len = 0;
		return GREMLIN_OK;
	}
	struct gremlin_bytes_decode_result d =
		gremlin_bytes_decode(it->src + it->offset, it->src_len - it->offset);
	if (d.error != GREMLIN_OK) return d.error;
	*out = d.bytes;
	it->offset += d.consumed;
	it->count_remaining--;
	/*@ loop invariant it->offset <= it->src_len;
	    loop assigns it->offset;
	    loop variant it->src_len - it->offset;
	*/
	while (it->count_remaining > 0 && it->offset < it->src_len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(it->src + it->offset, it->src_len - it->offset);
		if (t.error != GREMLIN_OK) return t.error;
		it->offset += t.consumed;
		if (t.value == 34u) break;
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		struct gremlin_skip_result sk =
			gremlin_skip_data(it->src + it->offset, it->src_len - it->offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		it->offset += sk.consumed;
	}
	return GREMLIN_OK;
}

typedef struct wire_Hints_reader_tcp_iter {
	const uint8_t	*src;
	size_t		 src_len;
	size_t		 offset;
	size_t		 count_remaining;
} wire_Hints_reader_tcp_iter;

/*@ predicate wire_Hints_reader_tcp_iter_ok(wire_Hints_reader_tcp_iter it) =
      it.offset <= it.src_len &&
      (it.src_len == 0 || \valid_read(it.src + (0 .. it.src_len - 1)));
*/

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null ==> \result == r->tcp_count;
    ensures r == \null ==> \result == 0;
*/
static inline size_t
wire_Hints_reader_tcp_count(const wire_Hints_reader *r)
{
	if (r == NULL) return 0;
	return r->tcp_count;
}

/*@ requires r == \null || (\valid_read(r) && wire_Hints_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))));
    assigns \nothing;
    ensures wire_Hints_reader_tcp_iter_ok(\result);
    ensures r != \null && r->tcp_count > 0 ==>
              \result.src == r->src && \result.src_len == r->src_len &&
              \result.count_remaining == r->tcp_count;
    ensures r == \null || r->tcp_count == 0 ==>
              \result.src_len == 0 && \result.count_remaining == 0;
*/
static inline wire_Hints_reader_tcp_iter
wire_Hints_reader_tcp_begin(const wire_Hints_reader *r)
{
	wire_Hints_reader_tcp_iter it = {0};
	if (r == NULL || r->tcp_count == 0) return it;
	it.src = r->src;
	it.src_len = r->src_len;
	it.offset = r->tcp_first_offset;
	it.count_remaining = r->tcp_count;
	return it;
}

/*@ requires \valid(it) && \valid(out);
    requires wire_Hints_reader_tcp_iter_ok(*it);
    requires \separated(it, out, it->src + (0 .. it->src_len - 1));
    assigns *it, *out;
    ensures wire_Hints_reader_tcp_iter_ok(*it);
    ensures it->src == \old(it->src) && it->src_len == \old(it->src_len);
    ensures \old(it->count_remaining) > 0 && \result == GREMLIN_OK ==>
              it->count_remaining == \old(it->count_remaining) - 1;
    ensures \result == GREMLIN_OK ==>
              out->len == 0 || gremlin_span_in(*out, (uint8_t *)it->src, it->src_len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Hints_reader_tcp_next(wire_Hints_reader_tcp_iter *it, struct gremlin_bytes *out)
{
	if (it->count_remaining == 0) {
		out->data = NULL; out->len = 0;
		return GREMLIN_OK;
	}
	struct gremlin_bytes_decode_result d =
		gremlin_bytes_decode(it->src + it->offset, it->src_len - it->offset);
	if (d.error != GREMLIN_OK) return d.error;
	*out = d.bytes;
	it->offset += d.consumed;
	it->count_remaining--;
	/*@ loop invariant it->offset <= it->src_len;
	    loop assigns it->offset;
	    loop variant it->src_len - it->offset;
	*/
	while (it->count_remaining > 0 && it->offset < it->src_len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(it->src + it->offset, it->src_len - it->offset);
		if (t.error != GREMLIN_OK) return t.error;
		it->offset += t.consumed;
		if (t.value == 42u) break;
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		struct gremlin_skip_result sk =
			gremlin_skip_data(it->src + it->offset, it->src_len - it->offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		it->offset += sk.consumed;
	}
	return GREMLIN_OK;
}

typedef struct wire_NeighborHello {
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	padding;
	size_t	_size;
} wire_NeighborHello;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_NeighborHello_cached_size(const wire_NeighborHello *m)
{
	return m->_size;
}

/*@ axiomatic wire_NeighborHello_tsize_ax {
    logic integer wire_NeighborHello_node_size{L}(wire_NeighborHello *m) =
      m->node.len > 0 ? 1 + varint_size(m->node.len) + m->node.len : 0;

    logic integer wire_NeighborHello_nonce_size{L}(wire_NeighborHello *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_NeighborHello_padding_size{L}(wire_NeighborHello *m) =
      m->padding.len > 0 ? 1 + varint_size(m->padding.len) + m->padding.len : 0;

    logic integer wire_NeighborHello_tsize{L}(wire_NeighborHello *m) =
      wire_NeighborHello_node_size(m) +
      wire_NeighborHello_nonce_size(m) +
      wire_NeighborHello_padding_size(m);

    predicate wire_NeighborHello_own{L1,L2}(wire_NeighborHello *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_NeighborHello_nown{L1,L2}(wire_NeighborHello *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_NeighborHello_dsame{L1,L2}(wire_NeighborHello *m) =
      wire_NeighborHello_own{L1,L2}(m);

    predicate wire_NeighborHello_csame{L1,L2}(wire_NeighborHello *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_NeighborHello_sized{L}(wire_NeighborHello *m) =
      m->_size == wire_NeighborHello_tsize(m);

    predicate wire_NeighborHello_valid{L}(wire_NeighborHello *m) =
      \valid(m) &&
      (m->node.len == 0 || \valid_read(m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->padding.len == 0 || \valid_read(m->padding.data + (0 .. m->padding.len - 1)));

    predicate wire_NeighborHello_bufsep{L}(wire_NeighborHello *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->node.len == 0 || \separated(b + (lo .. hi), m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->padding.len == 0 || \separated(b + (lo .. hi), m->padding.data + (0 .. m->padding.len - 1))));

    lemma wire_NeighborHello_node_size_frame{L1,L2}: \forall wire_NeighborHello *m;
      wire_NeighborHello_dsame{L1,L2}(m) ==> \at(wire_NeighborHello_node_size(m), L1) == \at(wire_NeighborHello_node_size(m), L2);

    lemma wire_NeighborHello_nonce_size_frame{L1,L2}: \forall wire_NeighborHello *m;
      wire_NeighborHello_dsame{L1,L2}(m) ==> \at(wire_NeighborHello_nonce_size(m), L1) == \at(wire_NeighborHello_nonce_size(m), L2);

    lemma wire_NeighborHello_padding_size_frame{L1,L2}: \forall wire_NeighborHello *m;
      wire_NeighborHello_dsame{L1,L2}(m) ==> \at(wire_NeighborHello_padding_size(m), L1) == \at(wire_NeighborHello_padding_size(m), L2);

    lemma wire_NeighborHello_tsize_frame{L1,L2}: \forall wire_NeighborHello *m;
      wire_NeighborHello_dsame{L1,L2}(m) ==> \at(wire_NeighborHello_tsize(m), L1) == \at(wire_NeighborHello_tsize(m), L2);

    lemma wire_NeighborHello_sized_frame{L1,L2}: \forall wire_NeighborHello *m;
      wire_NeighborHello_dsame{L1,L2}(m) ==> wire_NeighborHello_csame{L1,L2}(m) ==> wire_NeighborHello_sized{L1}(m) ==> wire_NeighborHello_sized{L2}(m);

    lemma wire_NeighborHello_dsame_trans{L1,L2,L3}: \forall wire_NeighborHello *m;
      wire_NeighborHello_dsame{L1,L2}(m) ==> wire_NeighborHello_dsame{L2,L3}(m) ==> wire_NeighborHello_dsame{L1,L3}(m);

    lemma wire_NeighborHello_bufsep_sub{L}: \forall wire_NeighborHello *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_NeighborHello_bufsep(m, b, lo, hi) ==> wire_NeighborHello_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_NeighborHello_valid(m);
     assigns \nothing;
     ensures wire_NeighborHello_node_size(m) >= 0;
     ensures wire_NeighborHello_nonce_size(m) >= 0;
     ensures wire_NeighborHello_padding_size(m) >= 0;
     ensures wire_NeighborHello_tsize(m) >= 0;
  @/
  void wire_NeighborHello_tsize_nonneg(wire_NeighborHello *m)
  {
    /@ assert wire_NeighborHello_node_size(m) >= 0; @/
    /@ assert wire_NeighborHello_nonce_size(m) >= 0; @/
    /@ assert wire_NeighborHello_padding_size(m) >= 0; @/
  }
*/

/*@ requires wire_NeighborHello_valid(m);
    requires wire_NeighborHello_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_NeighborHello_tsize(m));
    ensures wire_NeighborHello_sized(m);
    ensures wire_NeighborHello_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_NeighborHello_size(const wire_NeighborHello *m)
{
	size_t s = 0;
	/*@ ghost wire_NeighborHello_tsize_nonneg((wire_NeighborHello *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_NeighborHello_node_size(m), Pre) <= \at(wire_NeighborHello_tsize(m), Pre); */
	if (m->node.len > 0) {
		s += 1
		   + gremlin_varint_size(m->node.len)
		   + m->node.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_NeighborHello_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_NeighborHello_nonce_size(m), Pre) <= \at(wire_NeighborHello_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_NeighborHello_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_NeighborHello_padding_size(m), Pre) <= \at(wire_NeighborHello_tsize(m), Pre); */
	if (m->padding.len > 0) {
		s += 1
		   + gremlin_varint_size(m->padding.len)
		   + m->padding.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_NeighborHello_padding_size(m), Pre); */
	/*@ assert s == \at(wire_NeighborHello_tsize(m), Pre); */
	/*@ assert wire_NeighborHello_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_NeighborHello *)m)->_size = s;
	/*@ assert \at(m->node.len, _Aw) == m->node.len; */
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->padding.len, _Aw) == m->padding.len; */
	/*@ assert wire_NeighborHello_nown{_Aw,Here}((wire_NeighborHello *)m); */
	/*@ assert wire_NeighborHello_own{_Aw,Here}((wire_NeighborHello *)m); */
	/*@ assert wire_NeighborHello_dsame{_Aw,Here}(m); */
	/*@ assert wire_NeighborHello_dsame{Pre,Here}(m); */
	/*@ assert wire_NeighborHello_tsize(m) == \at(wire_NeighborHello_tsize(m), Pre); */
	return s;
}

/*@ requires wire_NeighborHello_valid(m) && wire_NeighborHello_sized(m);
    requires _off + wire_NeighborHello_node_size(m) <= 0x7fffffffffffffff;
    requires wire_NeighborHello_node_size(m) == 0 || \valid(_buf + (_off .. _off + wire_NeighborHello_node_size(m) - 1));
    requires wire_NeighborHello_bufsep(m, _buf, _off, _off + wire_NeighborHello_node_size(m) - 1);
    assigns _buf[_off .. _off + wire_NeighborHello_node_size(m) - 1];
    ensures \result == \old(_off + wire_NeighborHello_node_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_NeighborHello_encode_node_at(const wire_NeighborHello *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_NeighborHello_tsize_nonneg((wire_NeighborHello *)m); */
	/*@ ghost _A0: ; */
	if (m->node.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->node.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->node.data, m->node.len);
	}
	return _off;
}

/*@ requires wire_NeighborHello_valid(m) && wire_NeighborHello_sized(m);
    requires _off + wire_NeighborHello_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_NeighborHello_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_NeighborHello_nonce_size(m) - 1));
    requires wire_NeighborHello_bufsep(m, _buf, _off, _off + wire_NeighborHello_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_NeighborHello_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_NeighborHello_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_NeighborHello_encode_nonce_at(const wire_NeighborHello *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_NeighborHello_tsize_nonneg((wire_NeighborHello *)m); */
	/*@ ghost _A1: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_NeighborHello_valid(m) && wire_NeighborHello_sized(m);
    requires _off + wire_NeighborHello_padding_size(m) <= 0x7fffffffffffffff;
    requires wire_NeighborHello_padding_size(m) == 0 || \valid(_buf + (_off .. _off + wire_NeighborHello_padding_size(m) - 1));
    requires wire_NeighborHello_bufsep(m, _buf, _off, _off + wire_NeighborHello_padding_size(m) - 1);
    assigns _buf[_off .. _off + wire_NeighborHello_padding_size(m) - 1];
    ensures \result == \old(_off + wire_NeighborHello_padding_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_NeighborHello_encode_padding_at(const wire_NeighborHello *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_NeighborHello_tsize_nonneg((wire_NeighborHello *)m); */
	/*@ ghost _A2: ; */
	if (m->padding.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->padding.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->padding.data, m->padding.len);
	}
	return _off;
}

/*@ requires wire_NeighborHello_valid(m) && wire_NeighborHello_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_NeighborHello_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_NeighborHello_encode_at(const wire_NeighborHello *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_NeighborHello_tsize_nonneg((wire_NeighborHello *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_NeighborHello_node_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_NeighborHello_encode_node_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_NeighborHello_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_NeighborHello_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_NeighborHello_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_NeighborHello_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_NeighborHello_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_NeighborHello_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_NeighborHello_padding_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_NeighborHello_encode_padding_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_NeighborHello_padding_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_NeighborHello_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_NeighborHello_valid(m) && wire_NeighborHello_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_NeighborHello_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_NeighborHello_encode(const wire_NeighborHello *m, struct gremlin_writer *w)
{
	w->offset = wire_NeighborHello_encode_at(m, w->buf, w->offset);
}

typedef struct wire_NeighborHello_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	node : 1;
		unsigned	nonce : 1;
		unsigned	padding : 1;
	} _has;
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	padding;
} wire_NeighborHello_reader;

/*@ predicate wire_NeighborHello_reader_spans{L}(wire_NeighborHello_reader *r, uint8_t *s, integer n) =
      (r->_has.node ==> gremlin_span_at((uint8_t *)r->node.data, r->node.len, s, n)) &&
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.padding ==> gremlin_span_at((uint8_t *)r->padding.data, r->padding.len, s, n));
*/

/*@ predicate wire_NeighborHello_reader_ok{L}(wire_NeighborHello_reader *r, integer n) =
      r->src_len >= n &&
      wire_NeighborHello_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_NeighborHello_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_NeighborHello_reader_init(wire_NeighborHello_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_NeighborHello_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_NeighborHello_reader_spans: wire_NeighborHello_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->node.data = d.bytes.data;
			r->node.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->node.data, r->node.len, (uint8_t *)src, len); */
			r->_has.node = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->nonce.data = d.bytes.data;
			r->nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, (uint8_t *)src, len); */
			r->_has.nonce = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->padding.data = d.bytes.data;
			r->padding.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->padding.data, r->padding.len, (uint8_t *)src, len); */
			r->_has.padding = 1;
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
    ensures r != \null && r->_has.node ==> \result == r->node;
    ensures !(r != \null && r->_has.node) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_NeighborHello_reader_get_node(const wire_NeighborHello_reader *r)
{
	if (r == NULL || !r->_has.node) return (struct gremlin_bytes){ NULL, 0 };
	return r->node;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_NeighborHello_reader_get_nonce(const wire_NeighborHello_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.padding ==> \result == r->padding;
    ensures !(r != \null && r->_has.padding) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_NeighborHello_reader_get_padding(const wire_NeighborHello_reader *r)
{
	if (r == NULL || !r->_has.padding) return (struct gremlin_bytes){ NULL, 0 };
	return r->padding;
}

typedef struct wire_NeighborCookie {
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	uint64_t	bucket;
	struct gremlin_bytes	cookie;
	size_t	_size;
} wire_NeighborCookie;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_NeighborCookie_cached_size(const wire_NeighborCookie *m)
{
	return m->_size;
}

/*@ axiomatic wire_NeighborCookie_tsize_ax {
    logic integer wire_NeighborCookie_node_size{L}(wire_NeighborCookie *m) =
      m->node.len > 0 ? 1 + varint_size(m->node.len) + m->node.len : 0;

    logic integer wire_NeighborCookie_nonce_size{L}(wire_NeighborCookie *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_NeighborCookie_bucket_size{L}(wire_NeighborCookie *m) =
      m->bucket != 0 ? 1 + 8 : 0;

    logic integer wire_NeighborCookie_cookie_size{L}(wire_NeighborCookie *m) =
      m->cookie.len > 0 ? 1 + varint_size(m->cookie.len) + m->cookie.len : 0;

    logic integer wire_NeighborCookie_tsize{L}(wire_NeighborCookie *m) =
      wire_NeighborCookie_node_size(m) +
      wire_NeighborCookie_nonce_size(m) +
      wire_NeighborCookie_bucket_size(m) +
      wire_NeighborCookie_cookie_size(m);

    predicate wire_NeighborCookie_own{L1,L2}(wire_NeighborCookie *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->bucket, L1) == \at(m->bucket, L2) &&
      \at(m->cookie.len, L1) == \at(m->cookie.len, L2) &&
      \at(m->cookie.data, L1) == \at(m->cookie.data, L2);

    predicate wire_NeighborCookie_nown{L1,L2}(wire_NeighborCookie *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->bucket, L1) == \at(m->bucket, L2) &&
      \at(m->cookie.len, L1) == \at(m->cookie.len, L2) &&
      \at(m->cookie.data, L1) == \at(m->cookie.data, L2);

    predicate wire_NeighborCookie_dsame{L1,L2}(wire_NeighborCookie *m) =
      wire_NeighborCookie_own{L1,L2}(m);

    predicate wire_NeighborCookie_csame{L1,L2}(wire_NeighborCookie *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_NeighborCookie_sized{L}(wire_NeighborCookie *m) =
      m->_size == wire_NeighborCookie_tsize(m);

    predicate wire_NeighborCookie_valid{L}(wire_NeighborCookie *m) =
      \valid(m) &&
      (m->node.len == 0 || \valid_read(m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->cookie.len == 0 || \valid_read(m->cookie.data + (0 .. m->cookie.len - 1)));

    predicate wire_NeighborCookie_bufsep{L}(wire_NeighborCookie *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->node.len == 0 || \separated(b + (lo .. hi), m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->cookie.len == 0 || \separated(b + (lo .. hi), m->cookie.data + (0 .. m->cookie.len - 1))));

    lemma wire_NeighborCookie_node_size_frame{L1,L2}: \forall wire_NeighborCookie *m;
      wire_NeighborCookie_dsame{L1,L2}(m) ==> \at(wire_NeighborCookie_node_size(m), L1) == \at(wire_NeighborCookie_node_size(m), L2);

    lemma wire_NeighborCookie_nonce_size_frame{L1,L2}: \forall wire_NeighborCookie *m;
      wire_NeighborCookie_dsame{L1,L2}(m) ==> \at(wire_NeighborCookie_nonce_size(m), L1) == \at(wire_NeighborCookie_nonce_size(m), L2);

    lemma wire_NeighborCookie_bucket_size_frame{L1,L2}: \forall wire_NeighborCookie *m;
      wire_NeighborCookie_dsame{L1,L2}(m) ==> \at(wire_NeighborCookie_bucket_size(m), L1) == \at(wire_NeighborCookie_bucket_size(m), L2);

    lemma wire_NeighborCookie_cookie_size_frame{L1,L2}: \forall wire_NeighborCookie *m;
      wire_NeighborCookie_dsame{L1,L2}(m) ==> \at(wire_NeighborCookie_cookie_size(m), L1) == \at(wire_NeighborCookie_cookie_size(m), L2);

    lemma wire_NeighborCookie_tsize_frame{L1,L2}: \forall wire_NeighborCookie *m;
      wire_NeighborCookie_dsame{L1,L2}(m) ==> \at(wire_NeighborCookie_tsize(m), L1) == \at(wire_NeighborCookie_tsize(m), L2);

    lemma wire_NeighborCookie_sized_frame{L1,L2}: \forall wire_NeighborCookie *m;
      wire_NeighborCookie_dsame{L1,L2}(m) ==> wire_NeighborCookie_csame{L1,L2}(m) ==> wire_NeighborCookie_sized{L1}(m) ==> wire_NeighborCookie_sized{L2}(m);

    lemma wire_NeighborCookie_dsame_trans{L1,L2,L3}: \forall wire_NeighborCookie *m;
      wire_NeighborCookie_dsame{L1,L2}(m) ==> wire_NeighborCookie_dsame{L2,L3}(m) ==> wire_NeighborCookie_dsame{L1,L3}(m);

    lemma wire_NeighborCookie_bufsep_sub{L}: \forall wire_NeighborCookie *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_NeighborCookie_bufsep(m, b, lo, hi) ==> wire_NeighborCookie_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_NeighborCookie_valid(m);
     assigns \nothing;
     ensures wire_NeighborCookie_node_size(m) >= 0;
     ensures wire_NeighborCookie_nonce_size(m) >= 0;
     ensures wire_NeighborCookie_bucket_size(m) >= 0;
     ensures wire_NeighborCookie_cookie_size(m) >= 0;
     ensures wire_NeighborCookie_tsize(m) >= 0;
  @/
  void wire_NeighborCookie_tsize_nonneg(wire_NeighborCookie *m)
  {
    /@ assert wire_NeighborCookie_node_size(m) >= 0; @/
    /@ assert wire_NeighborCookie_nonce_size(m) >= 0; @/
    /@ assert wire_NeighborCookie_bucket_size(m) >= 0; @/
    /@ assert wire_NeighborCookie_cookie_size(m) >= 0; @/
  }
*/

/*@ requires wire_NeighborCookie_valid(m);
    requires wire_NeighborCookie_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_NeighborCookie_tsize(m));
    ensures wire_NeighborCookie_sized(m);
    ensures wire_NeighborCookie_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_NeighborCookie_size(const wire_NeighborCookie *m)
{
	size_t s = 0;
	/*@ ghost wire_NeighborCookie_tsize_nonneg((wire_NeighborCookie *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_NeighborCookie_node_size(m), Pre) <= \at(wire_NeighborCookie_tsize(m), Pre); */
	if (m->node.len > 0) {
		s += 1
		   + gremlin_varint_size(m->node.len)
		   + m->node.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_NeighborCookie_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_NeighborCookie_nonce_size(m), Pre) <= \at(wire_NeighborCookie_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_NeighborCookie_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_NeighborCookie_bucket_size(m), Pre) <= \at(wire_NeighborCookie_tsize(m), Pre); */
	if (m->bucket != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_NeighborCookie_bucket_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_NeighborCookie_cookie_size(m), Pre) <= \at(wire_NeighborCookie_tsize(m), Pre); */
	if (m->cookie.len > 0) {
		s += 1
		   + gremlin_varint_size(m->cookie.len)
		   + m->cookie.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_NeighborCookie_cookie_size(m), Pre); */
	/*@ assert s == \at(wire_NeighborCookie_tsize(m), Pre); */
	/*@ assert wire_NeighborCookie_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_NeighborCookie *)m)->_size = s;
	/*@ assert \at(m->node.len, _Aw) == m->node.len; */
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->bucket, _Aw) == m->bucket; */
	/*@ assert \at(m->cookie.len, _Aw) == m->cookie.len; */
	/*@ assert wire_NeighborCookie_nown{_Aw,Here}((wire_NeighborCookie *)m); */
	/*@ assert wire_NeighborCookie_own{_Aw,Here}((wire_NeighborCookie *)m); */
	/*@ assert wire_NeighborCookie_dsame{_Aw,Here}(m); */
	/*@ assert wire_NeighborCookie_dsame{Pre,Here}(m); */
	/*@ assert wire_NeighborCookie_tsize(m) == \at(wire_NeighborCookie_tsize(m), Pre); */
	return s;
}

/*@ requires wire_NeighborCookie_valid(m) && wire_NeighborCookie_sized(m);
    requires _off + wire_NeighborCookie_node_size(m) <= 0x7fffffffffffffff;
    requires wire_NeighborCookie_node_size(m) == 0 || \valid(_buf + (_off .. _off + wire_NeighborCookie_node_size(m) - 1));
    requires wire_NeighborCookie_bufsep(m, _buf, _off, _off + wire_NeighborCookie_node_size(m) - 1);
    assigns _buf[_off .. _off + wire_NeighborCookie_node_size(m) - 1];
    ensures \result == \old(_off + wire_NeighborCookie_node_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_NeighborCookie_encode_node_at(const wire_NeighborCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_NeighborCookie_tsize_nonneg((wire_NeighborCookie *)m); */
	/*@ ghost _A0: ; */
	if (m->node.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->node.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->node.data, m->node.len);
	}
	return _off;
}

/*@ requires wire_NeighborCookie_valid(m) && wire_NeighborCookie_sized(m);
    requires _off + wire_NeighborCookie_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_NeighborCookie_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_NeighborCookie_nonce_size(m) - 1));
    requires wire_NeighborCookie_bufsep(m, _buf, _off, _off + wire_NeighborCookie_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_NeighborCookie_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_NeighborCookie_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_NeighborCookie_encode_nonce_at(const wire_NeighborCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_NeighborCookie_tsize_nonneg((wire_NeighborCookie *)m); */
	/*@ ghost _A1: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_NeighborCookie_valid(m) && wire_NeighborCookie_sized(m);
    requires _off + wire_NeighborCookie_bucket_size(m) <= 0x7fffffffffffffff;
    requires wire_NeighborCookie_bucket_size(m) == 0 || \valid(_buf + (_off .. _off + wire_NeighborCookie_bucket_size(m) - 1));
    requires wire_NeighborCookie_bufsep(m, _buf, _off, _off + wire_NeighborCookie_bucket_size(m) - 1);
    assigns _buf[_off .. _off + wire_NeighborCookie_bucket_size(m) - 1];
    ensures \result == \old(_off + wire_NeighborCookie_bucket_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_NeighborCookie_encode_bucket_at(const wire_NeighborCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_NeighborCookie_tsize_nonneg((wire_NeighborCookie *)m); */
	/*@ ghost _A2: ; */
	if (m->bucket != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 25u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->bucket);
	}
	return _off;
}

/*@ requires wire_NeighborCookie_valid(m) && wire_NeighborCookie_sized(m);
    requires _off + wire_NeighborCookie_cookie_size(m) <= 0x7fffffffffffffff;
    requires wire_NeighborCookie_cookie_size(m) == 0 || \valid(_buf + (_off .. _off + wire_NeighborCookie_cookie_size(m) - 1));
    requires wire_NeighborCookie_bufsep(m, _buf, _off, _off + wire_NeighborCookie_cookie_size(m) - 1);
    assigns _buf[_off .. _off + wire_NeighborCookie_cookie_size(m) - 1];
    ensures \result == \old(_off + wire_NeighborCookie_cookie_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_NeighborCookie_encode_cookie_at(const wire_NeighborCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_NeighborCookie_tsize_nonneg((wire_NeighborCookie *)m); */
	/*@ ghost _A3: ; */
	if (m->cookie.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->cookie.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->cookie.data, m->cookie.len);
	}
	return _off;
}

/*@ requires wire_NeighborCookie_valid(m) && wire_NeighborCookie_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_NeighborCookie_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_NeighborCookie_encode_at(const wire_NeighborCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_NeighborCookie_tsize_nonneg((wire_NeighborCookie *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_NeighborCookie_node_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_NeighborCookie_encode_node_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_NeighborCookie_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_NeighborCookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_NeighborCookie_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_NeighborCookie_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_NeighborCookie_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_NeighborCookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_NeighborCookie_bucket_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_NeighborCookie_encode_bucket_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_NeighborCookie_bucket_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_NeighborCookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_NeighborCookie_cookie_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_NeighborCookie_encode_cookie_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_NeighborCookie_cookie_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_NeighborCookie_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_NeighborCookie_valid(m) && wire_NeighborCookie_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_NeighborCookie_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_NeighborCookie_encode(const wire_NeighborCookie *m, struct gremlin_writer *w)
{
	w->offset = wire_NeighborCookie_encode_at(m, w->buf, w->offset);
}

typedef struct wire_NeighborCookie_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	node : 1;
		unsigned	nonce : 1;
		unsigned	bucket : 1;
		unsigned	cookie : 1;
	} _has;
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	uint64_t	bucket;
	struct gremlin_bytes	cookie;
} wire_NeighborCookie_reader;

/*@ predicate wire_NeighborCookie_reader_spans{L}(wire_NeighborCookie_reader *r, uint8_t *s, integer n) =
      (r->_has.node ==> gremlin_span_at((uint8_t *)r->node.data, r->node.len, s, n)) &&
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.cookie ==> gremlin_span_at((uint8_t *)r->cookie.data, r->cookie.len, s, n));
*/

/*@ predicate wire_NeighborCookie_reader_ok{L}(wire_NeighborCookie_reader *r, integer n) =
      r->src_len >= n &&
      wire_NeighborCookie_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_NeighborCookie_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_NeighborCookie_reader_init(wire_NeighborCookie_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_NeighborCookie_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_NeighborCookie_reader_spans: wire_NeighborCookie_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->node.data = d.bytes.data;
			r->node.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->node.data, r->node.len, (uint8_t *)src, len); */
			r->_has.node = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->nonce.data = d.bytes.data;
			r->nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, (uint8_t *)src, len); */
			r->_has.nonce = 1;
			continue;
		}
		if (t.value == 25u /* field 3, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->bucket = d.value;
			r->_has.bucket = true;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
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
    ensures r != \null && r->_has.node ==> \result == r->node;
    ensures !(r != \null && r->_has.node) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_NeighborCookie_reader_get_node(const wire_NeighborCookie_reader *r)
{
	if (r == NULL || !r->_has.node) return (struct gremlin_bytes){ NULL, 0 };
	return r->node;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_NeighborCookie_reader_get_nonce(const wire_NeighborCookie_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.bucket ==> \result == r->bucket;
    ensures !(r != \null && r->_has.bucket) ==> \result == 0;
*/
static inline uint64_t
wire_NeighborCookie_reader_get_bucket(const wire_NeighborCookie_reader *r)
{
	if (r == NULL || !r->_has.bucket) return 0;
	return r->bucket;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.cookie ==> \result == r->cookie;
    ensures !(r != \null && r->_has.cookie) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_NeighborCookie_reader_get_cookie(const wire_NeighborCookie_reader *r)
{
	if (r == NULL || !r->_has.cookie) return (struct gremlin_bytes){ NULL, 0 };
	return r->cookie;
}

typedef struct wire_AuthInit {
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	uint64_t	bucket;
	struct gremlin_bytes	cookie;
	uint32_t	index;
	struct gremlin_bytes	payload;
	size_t	_size;
} wire_AuthInit;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_AuthInit_cached_size(const wire_AuthInit *m)
{
	return m->_size;
}

/*@ axiomatic wire_AuthInit_tsize_ax {
    logic integer wire_AuthInit_node_size{L}(wire_AuthInit *m) =
      m->node.len > 0 ? 1 + varint_size(m->node.len) + m->node.len : 0;

    logic integer wire_AuthInit_nonce_size{L}(wire_AuthInit *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_AuthInit_bucket_size{L}(wire_AuthInit *m) =
      m->bucket != 0 ? 1 + 8 : 0;

    logic integer wire_AuthInit_cookie_size{L}(wire_AuthInit *m) =
      m->cookie.len > 0 ? 1 + varint_size(m->cookie.len) + m->cookie.len : 0;

    logic integer wire_AuthInit_index_size{L}(wire_AuthInit *m) =
      m->index != 0 ? 1 + varint_size(m->index) : 0;

    logic integer wire_AuthInit_payload_size{L}(wire_AuthInit *m) =
      m->payload.len > 0 ? 1 + varint_size(m->payload.len) + m->payload.len : 0;

    logic integer wire_AuthInit_tsize{L}(wire_AuthInit *m) =
      wire_AuthInit_node_size(m) +
      wire_AuthInit_nonce_size(m) +
      wire_AuthInit_bucket_size(m) +
      wire_AuthInit_cookie_size(m) +
      wire_AuthInit_index_size(m) +
      wire_AuthInit_payload_size(m);

    predicate wire_AuthInit_own{L1,L2}(wire_AuthInit *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->bucket, L1) == \at(m->bucket, L2) &&
      \at(m->cookie.len, L1) == \at(m->cookie.len, L2) &&
      \at(m->cookie.data, L1) == \at(m->cookie.data, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_AuthInit_nown{L1,L2}(wire_AuthInit *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->bucket, L1) == \at(m->bucket, L2) &&
      \at(m->cookie.len, L1) == \at(m->cookie.len, L2) &&
      \at(m->cookie.data, L1) == \at(m->cookie.data, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_AuthInit_dsame{L1,L2}(wire_AuthInit *m) =
      wire_AuthInit_own{L1,L2}(m);

    predicate wire_AuthInit_csame{L1,L2}(wire_AuthInit *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_AuthInit_sized{L}(wire_AuthInit *m) =
      m->_size == wire_AuthInit_tsize(m);

    predicate wire_AuthInit_valid{L}(wire_AuthInit *m) =
      \valid(m) &&
      (m->node.len == 0 || \valid_read(m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->cookie.len == 0 || \valid_read(m->cookie.data + (0 .. m->cookie.len - 1))) &&
      (m->payload.len == 0 || \valid_read(m->payload.data + (0 .. m->payload.len - 1)));

    predicate wire_AuthInit_bufsep{L}(wire_AuthInit *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->node.len == 0 || \separated(b + (lo .. hi), m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->cookie.len == 0 || \separated(b + (lo .. hi), m->cookie.data + (0 .. m->cookie.len - 1))) &&
      (m->payload.len == 0 || \separated(b + (lo .. hi), m->payload.data + (0 .. m->payload.len - 1))));

    lemma wire_AuthInit_node_size_frame{L1,L2}: \forall wire_AuthInit *m;
      wire_AuthInit_dsame{L1,L2}(m) ==> \at(wire_AuthInit_node_size(m), L1) == \at(wire_AuthInit_node_size(m), L2);

    lemma wire_AuthInit_nonce_size_frame{L1,L2}: \forall wire_AuthInit *m;
      wire_AuthInit_dsame{L1,L2}(m) ==> \at(wire_AuthInit_nonce_size(m), L1) == \at(wire_AuthInit_nonce_size(m), L2);

    lemma wire_AuthInit_bucket_size_frame{L1,L2}: \forall wire_AuthInit *m;
      wire_AuthInit_dsame{L1,L2}(m) ==> \at(wire_AuthInit_bucket_size(m), L1) == \at(wire_AuthInit_bucket_size(m), L2);

    lemma wire_AuthInit_cookie_size_frame{L1,L2}: \forall wire_AuthInit *m;
      wire_AuthInit_dsame{L1,L2}(m) ==> \at(wire_AuthInit_cookie_size(m), L1) == \at(wire_AuthInit_cookie_size(m), L2);

    lemma wire_AuthInit_index_size_frame{L1,L2}: \forall wire_AuthInit *m;
      wire_AuthInit_dsame{L1,L2}(m) ==> \at(wire_AuthInit_index_size(m), L1) == \at(wire_AuthInit_index_size(m), L2);

    lemma wire_AuthInit_payload_size_frame{L1,L2}: \forall wire_AuthInit *m;
      wire_AuthInit_dsame{L1,L2}(m) ==> \at(wire_AuthInit_payload_size(m), L1) == \at(wire_AuthInit_payload_size(m), L2);

    lemma wire_AuthInit_tsize_frame{L1,L2}: \forall wire_AuthInit *m;
      wire_AuthInit_dsame{L1,L2}(m) ==> \at(wire_AuthInit_tsize(m), L1) == \at(wire_AuthInit_tsize(m), L2);

    lemma wire_AuthInit_sized_frame{L1,L2}: \forall wire_AuthInit *m;
      wire_AuthInit_dsame{L1,L2}(m) ==> wire_AuthInit_csame{L1,L2}(m) ==> wire_AuthInit_sized{L1}(m) ==> wire_AuthInit_sized{L2}(m);

    lemma wire_AuthInit_dsame_trans{L1,L2,L3}: \forall wire_AuthInit *m;
      wire_AuthInit_dsame{L1,L2}(m) ==> wire_AuthInit_dsame{L2,L3}(m) ==> wire_AuthInit_dsame{L1,L3}(m);

    lemma wire_AuthInit_bufsep_sub{L}: \forall wire_AuthInit *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_AuthInit_bufsep(m, b, lo, hi) ==> wire_AuthInit_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_AuthInit_valid(m);
     assigns \nothing;
     ensures wire_AuthInit_node_size(m) >= 0;
     ensures wire_AuthInit_nonce_size(m) >= 0;
     ensures wire_AuthInit_bucket_size(m) >= 0;
     ensures wire_AuthInit_cookie_size(m) >= 0;
     ensures wire_AuthInit_index_size(m) >= 0;
     ensures wire_AuthInit_payload_size(m) >= 0;
     ensures wire_AuthInit_tsize(m) >= 0;
  @/
  void wire_AuthInit_tsize_nonneg(wire_AuthInit *m)
  {
    /@ assert wire_AuthInit_node_size(m) >= 0; @/
    /@ assert wire_AuthInit_nonce_size(m) >= 0; @/
    /@ assert wire_AuthInit_bucket_size(m) >= 0; @/
    /@ assert wire_AuthInit_cookie_size(m) >= 0; @/
    /@ assert wire_AuthInit_index_size(m) >= 0; @/
    /@ assert wire_AuthInit_payload_size(m) >= 0; @/
  }
*/

/*@ requires wire_AuthInit_valid(m);
    requires wire_AuthInit_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_AuthInit_tsize(m));
    ensures wire_AuthInit_sized(m);
    ensures wire_AuthInit_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_AuthInit_size(const wire_AuthInit *m)
{
	size_t s = 0;
	/*@ ghost wire_AuthInit_tsize_nonneg((wire_AuthInit *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_AuthInit_node_size(m), Pre) <= \at(wire_AuthInit_tsize(m), Pre); */
	if (m->node.len > 0) {
		s += 1
		   + gremlin_varint_size(m->node.len)
		   + m->node.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_AuthInit_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_AuthInit_nonce_size(m), Pre) <= \at(wire_AuthInit_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_AuthInit_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_AuthInit_bucket_size(m), Pre) <= \at(wire_AuthInit_tsize(m), Pre); */
	if (m->bucket != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_AuthInit_bucket_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_AuthInit_cookie_size(m), Pre) <= \at(wire_AuthInit_tsize(m), Pre); */
	if (m->cookie.len > 0) {
		s += 1
		   + gremlin_varint_size(m->cookie.len)
		   + m->cookie.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_AuthInit_cookie_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_AuthInit_index_size(m), Pre) <= \at(wire_AuthInit_tsize(m), Pre); */
	if (m->index != 0) {
		s += 1 + gremlin_varint32_size(m->index);
	}
	/*@ assert s == \at(s, _A4) + \at(wire_AuthInit_index_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_AuthInit_payload_size(m), Pre) <= \at(wire_AuthInit_tsize(m), Pre); */
	if (m->payload.len > 0) {
		s += 1
		   + gremlin_varint_size(m->payload.len)
		   + m->payload.len;
	}
	/*@ assert s == \at(s, _A5) + \at(wire_AuthInit_payload_size(m), Pre); */
	/*@ assert s == \at(wire_AuthInit_tsize(m), Pre); */
	/*@ assert wire_AuthInit_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_AuthInit *)m)->_size = s;
	/*@ assert \at(m->node.len, _Aw) == m->node.len; */
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->bucket, _Aw) == m->bucket; */
	/*@ assert \at(m->cookie.len, _Aw) == m->cookie.len; */
	/*@ assert \at(m->payload.len, _Aw) == m->payload.len; */
	/*@ assert wire_AuthInit_nown{_Aw,Here}((wire_AuthInit *)m); */
	/*@ assert wire_AuthInit_own{_Aw,Here}((wire_AuthInit *)m); */
	/*@ assert wire_AuthInit_dsame{_Aw,Here}(m); */
	/*@ assert wire_AuthInit_dsame{Pre,Here}(m); */
	/*@ assert wire_AuthInit_tsize(m) == \at(wire_AuthInit_tsize(m), Pre); */
	return s;
}

/*@ requires wire_AuthInit_valid(m) && wire_AuthInit_sized(m);
    requires _off + wire_AuthInit_node_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthInit_node_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthInit_node_size(m) - 1));
    requires wire_AuthInit_bufsep(m, _buf, _off, _off + wire_AuthInit_node_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthInit_node_size(m) - 1];
    ensures \result == \old(_off + wire_AuthInit_node_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthInit_encode_node_at(const wire_AuthInit *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthInit_tsize_nonneg((wire_AuthInit *)m); */
	/*@ ghost _A0: ; */
	if (m->node.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->node.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->node.data, m->node.len);
	}
	return _off;
}

/*@ requires wire_AuthInit_valid(m) && wire_AuthInit_sized(m);
    requires _off + wire_AuthInit_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthInit_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthInit_nonce_size(m) - 1));
    requires wire_AuthInit_bufsep(m, _buf, _off, _off + wire_AuthInit_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthInit_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_AuthInit_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthInit_encode_nonce_at(const wire_AuthInit *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthInit_tsize_nonneg((wire_AuthInit *)m); */
	/*@ ghost _A1: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_AuthInit_valid(m) && wire_AuthInit_sized(m);
    requires _off + wire_AuthInit_bucket_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthInit_bucket_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthInit_bucket_size(m) - 1));
    requires wire_AuthInit_bufsep(m, _buf, _off, _off + wire_AuthInit_bucket_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthInit_bucket_size(m) - 1];
    ensures \result == \old(_off + wire_AuthInit_bucket_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthInit_encode_bucket_at(const wire_AuthInit *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthInit_tsize_nonneg((wire_AuthInit *)m); */
	/*@ ghost _A2: ; */
	if (m->bucket != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 25u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->bucket);
	}
	return _off;
}

/*@ requires wire_AuthInit_valid(m) && wire_AuthInit_sized(m);
    requires _off + wire_AuthInit_cookie_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthInit_cookie_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthInit_cookie_size(m) - 1));
    requires wire_AuthInit_bufsep(m, _buf, _off, _off + wire_AuthInit_cookie_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthInit_cookie_size(m) - 1];
    ensures \result == \old(_off + wire_AuthInit_cookie_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthInit_encode_cookie_at(const wire_AuthInit *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthInit_tsize_nonneg((wire_AuthInit *)m); */
	/*@ ghost _A3: ; */
	if (m->cookie.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->cookie.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->cookie.data, m->cookie.len);
	}
	return _off;
}

/*@ requires wire_AuthInit_valid(m) && wire_AuthInit_sized(m);
    requires _off + wire_AuthInit_index_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthInit_index_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthInit_index_size(m) - 1));
    requires wire_AuthInit_bufsep(m, _buf, _off, _off + wire_AuthInit_index_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthInit_index_size(m) - 1];
    ensures \result == \old(_off + wire_AuthInit_index_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthInit_encode_index_at(const wire_AuthInit *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthInit_tsize_nonneg((wire_AuthInit *)m); */
	/*@ ghost _A4: ; */
	if (m->index != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 40u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->index);
	}
	return _off;
}

/*@ requires wire_AuthInit_valid(m) && wire_AuthInit_sized(m);
    requires _off + wire_AuthInit_payload_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthInit_payload_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthInit_payload_size(m) - 1));
    requires wire_AuthInit_bufsep(m, _buf, _off, _off + wire_AuthInit_payload_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthInit_payload_size(m) - 1];
    ensures \result == \old(_off + wire_AuthInit_payload_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthInit_encode_payload_at(const wire_AuthInit *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthInit_tsize_nonneg((wire_AuthInit *)m); */
	/*@ ghost _A5: ; */
	if (m->payload.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->payload.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->payload.data, m->payload.len);
	}
	return _off;
}

/*@ requires wire_AuthInit_valid(m) && wire_AuthInit_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_AuthInit_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_AuthInit_encode_at(const wire_AuthInit *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthInit_tsize_nonneg((wire_AuthInit *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_AuthInit_node_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthInit_encode_node_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_AuthInit_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_AuthInit_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_AuthInit_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthInit_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_AuthInit_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_AuthInit_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_AuthInit_bucket_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthInit_encode_bucket_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_AuthInit_bucket_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_AuthInit_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_AuthInit_cookie_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthInit_encode_cookie_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_AuthInit_cookie_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_AuthInit_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_AuthInit_index_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthInit_encode_index_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_AuthInit_index_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_AuthInit_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_AuthInit_payload_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthInit_encode_payload_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_AuthInit_payload_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_AuthInit_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_AuthInit_valid(m) && wire_AuthInit_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_AuthInit_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_AuthInit_encode(const wire_AuthInit *m, struct gremlin_writer *w)
{
	w->offset = wire_AuthInit_encode_at(m, w->buf, w->offset);
}

typedef struct wire_AuthInit_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	node : 1;
		unsigned	nonce : 1;
		unsigned	bucket : 1;
		unsigned	cookie : 1;
		unsigned	index : 1;
		unsigned	payload : 1;
	} _has;
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	uint64_t	bucket;
	struct gremlin_bytes	cookie;
	uint32_t	index;
	struct gremlin_bytes	payload;
} wire_AuthInit_reader;

/*@ predicate wire_AuthInit_reader_spans{L}(wire_AuthInit_reader *r, uint8_t *s, integer n) =
      (r->_has.node ==> gremlin_span_at((uint8_t *)r->node.data, r->node.len, s, n)) &&
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.cookie ==> gremlin_span_at((uint8_t *)r->cookie.data, r->cookie.len, s, n)) &&
      (r->_has.payload ==> gremlin_span_at((uint8_t *)r->payload.data, r->payload.len, s, n));
*/

/*@ predicate wire_AuthInit_reader_ok{L}(wire_AuthInit_reader *r, integer n) =
      r->src_len >= n &&
      wire_AuthInit_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_AuthInit_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_AuthInit_reader_init(wire_AuthInit_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_AuthInit_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_AuthInit_reader_spans: wire_AuthInit_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->node.data = d.bytes.data;
			r->node.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->node.data, r->node.len, (uint8_t *)src, len); */
			r->_has.node = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->nonce.data = d.bytes.data;
			r->nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, (uint8_t *)src, len); */
			r->_has.nonce = 1;
			continue;
		}
		if (t.value == 25u /* field 3, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->bucket = d.value;
			r->_has.bucket = true;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 40u /* field 5, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->index = d.value;
			r->_has.index = true;
			continue;
		}
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->payload.data = d.bytes.data;
			r->payload.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->payload.data, r->payload.len, (uint8_t *)src, len); */
			r->_has.payload = 1;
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
    ensures r != \null && r->_has.node ==> \result == r->node;
    ensures !(r != \null && r->_has.node) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_AuthInit_reader_get_node(const wire_AuthInit_reader *r)
{
	if (r == NULL || !r->_has.node) return (struct gremlin_bytes){ NULL, 0 };
	return r->node;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_AuthInit_reader_get_nonce(const wire_AuthInit_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.bucket ==> \result == r->bucket;
    ensures !(r != \null && r->_has.bucket) ==> \result == 0;
*/
static inline uint64_t
wire_AuthInit_reader_get_bucket(const wire_AuthInit_reader *r)
{
	if (r == NULL || !r->_has.bucket) return 0;
	return r->bucket;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.cookie ==> \result == r->cookie;
    ensures !(r != \null && r->_has.cookie) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_AuthInit_reader_get_cookie(const wire_AuthInit_reader *r)
{
	if (r == NULL || !r->_has.cookie) return (struct gremlin_bytes){ NULL, 0 };
	return r->cookie;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.index ==> \result == r->index;
    ensures !(r != \null && r->_has.index) ==> \result == 0;
*/
static inline uint32_t
wire_AuthInit_reader_get_index(const wire_AuthInit_reader *r)
{
	if (r == NULL || !r->_has.index) return 0;
	return r->index;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.payload ==> \result == r->payload;
    ensures !(r != \null && r->_has.payload) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_AuthInit_reader_get_payload(const wire_AuthInit_reader *r)
{
	if (r == NULL || !r->_has.payload) return (struct gremlin_bytes){ NULL, 0 };
	return r->payload;
}

typedef struct wire_AuthReply {
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	responder_nonce;
	uint32_t	index;
	struct gremlin_bytes	payload;
	size_t	_size;
} wire_AuthReply;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_AuthReply_cached_size(const wire_AuthReply *m)
{
	return m->_size;
}

/*@ axiomatic wire_AuthReply_tsize_ax {
    logic integer wire_AuthReply_node_size{L}(wire_AuthReply *m) =
      m->node.len > 0 ? 1 + varint_size(m->node.len) + m->node.len : 0;

    logic integer wire_AuthReply_nonce_size{L}(wire_AuthReply *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_AuthReply_responder_nonce_size{L}(wire_AuthReply *m) =
      m->responder_nonce.len > 0 ? 1 + varint_size(m->responder_nonce.len) + m->responder_nonce.len : 0;

    logic integer wire_AuthReply_index_size{L}(wire_AuthReply *m) =
      m->index != 0 ? 1 + varint_size(m->index) : 0;

    logic integer wire_AuthReply_payload_size{L}(wire_AuthReply *m) =
      m->payload.len > 0 ? 1 + varint_size(m->payload.len) + m->payload.len : 0;

    logic integer wire_AuthReply_tsize{L}(wire_AuthReply *m) =
      wire_AuthReply_node_size(m) +
      wire_AuthReply_nonce_size(m) +
      wire_AuthReply_responder_nonce_size(m) +
      wire_AuthReply_index_size(m) +
      wire_AuthReply_payload_size(m);

    predicate wire_AuthReply_own{L1,L2}(wire_AuthReply *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->responder_nonce.len, L1) == \at(m->responder_nonce.len, L2) &&
      \at(m->responder_nonce.data, L1) == \at(m->responder_nonce.data, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_AuthReply_nown{L1,L2}(wire_AuthReply *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->responder_nonce.len, L1) == \at(m->responder_nonce.len, L2) &&
      \at(m->responder_nonce.data, L1) == \at(m->responder_nonce.data, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_AuthReply_dsame{L1,L2}(wire_AuthReply *m) =
      wire_AuthReply_own{L1,L2}(m);

    predicate wire_AuthReply_csame{L1,L2}(wire_AuthReply *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_AuthReply_sized{L}(wire_AuthReply *m) =
      m->_size == wire_AuthReply_tsize(m);

    predicate wire_AuthReply_valid{L}(wire_AuthReply *m) =
      \valid(m) &&
      (m->node.len == 0 || \valid_read(m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->responder_nonce.len == 0 || \valid_read(m->responder_nonce.data + (0 .. m->responder_nonce.len - 1))) &&
      (m->payload.len == 0 || \valid_read(m->payload.data + (0 .. m->payload.len - 1)));

    predicate wire_AuthReply_bufsep{L}(wire_AuthReply *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->node.len == 0 || \separated(b + (lo .. hi), m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->responder_nonce.len == 0 || \separated(b + (lo .. hi), m->responder_nonce.data + (0 .. m->responder_nonce.len - 1))) &&
      (m->payload.len == 0 || \separated(b + (lo .. hi), m->payload.data + (0 .. m->payload.len - 1))));

    lemma wire_AuthReply_node_size_frame{L1,L2}: \forall wire_AuthReply *m;
      wire_AuthReply_dsame{L1,L2}(m) ==> \at(wire_AuthReply_node_size(m), L1) == \at(wire_AuthReply_node_size(m), L2);

    lemma wire_AuthReply_nonce_size_frame{L1,L2}: \forall wire_AuthReply *m;
      wire_AuthReply_dsame{L1,L2}(m) ==> \at(wire_AuthReply_nonce_size(m), L1) == \at(wire_AuthReply_nonce_size(m), L2);

    lemma wire_AuthReply_responder_nonce_size_frame{L1,L2}: \forall wire_AuthReply *m;
      wire_AuthReply_dsame{L1,L2}(m) ==> \at(wire_AuthReply_responder_nonce_size(m), L1) == \at(wire_AuthReply_responder_nonce_size(m), L2);

    lemma wire_AuthReply_index_size_frame{L1,L2}: \forall wire_AuthReply *m;
      wire_AuthReply_dsame{L1,L2}(m) ==> \at(wire_AuthReply_index_size(m), L1) == \at(wire_AuthReply_index_size(m), L2);

    lemma wire_AuthReply_payload_size_frame{L1,L2}: \forall wire_AuthReply *m;
      wire_AuthReply_dsame{L1,L2}(m) ==> \at(wire_AuthReply_payload_size(m), L1) == \at(wire_AuthReply_payload_size(m), L2);

    lemma wire_AuthReply_tsize_frame{L1,L2}: \forall wire_AuthReply *m;
      wire_AuthReply_dsame{L1,L2}(m) ==> \at(wire_AuthReply_tsize(m), L1) == \at(wire_AuthReply_tsize(m), L2);

    lemma wire_AuthReply_sized_frame{L1,L2}: \forall wire_AuthReply *m;
      wire_AuthReply_dsame{L1,L2}(m) ==> wire_AuthReply_csame{L1,L2}(m) ==> wire_AuthReply_sized{L1}(m) ==> wire_AuthReply_sized{L2}(m);

    lemma wire_AuthReply_dsame_trans{L1,L2,L3}: \forall wire_AuthReply *m;
      wire_AuthReply_dsame{L1,L2}(m) ==> wire_AuthReply_dsame{L2,L3}(m) ==> wire_AuthReply_dsame{L1,L3}(m);

    lemma wire_AuthReply_bufsep_sub{L}: \forall wire_AuthReply *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_AuthReply_bufsep(m, b, lo, hi) ==> wire_AuthReply_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_AuthReply_valid(m);
     assigns \nothing;
     ensures wire_AuthReply_node_size(m) >= 0;
     ensures wire_AuthReply_nonce_size(m) >= 0;
     ensures wire_AuthReply_responder_nonce_size(m) >= 0;
     ensures wire_AuthReply_index_size(m) >= 0;
     ensures wire_AuthReply_payload_size(m) >= 0;
     ensures wire_AuthReply_tsize(m) >= 0;
  @/
  void wire_AuthReply_tsize_nonneg(wire_AuthReply *m)
  {
    /@ assert wire_AuthReply_node_size(m) >= 0; @/
    /@ assert wire_AuthReply_nonce_size(m) >= 0; @/
    /@ assert wire_AuthReply_responder_nonce_size(m) >= 0; @/
    /@ assert wire_AuthReply_index_size(m) >= 0; @/
    /@ assert wire_AuthReply_payload_size(m) >= 0; @/
  }
*/

/*@ requires wire_AuthReply_valid(m);
    requires wire_AuthReply_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_AuthReply_tsize(m));
    ensures wire_AuthReply_sized(m);
    ensures wire_AuthReply_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_AuthReply_size(const wire_AuthReply *m)
{
	size_t s = 0;
	/*@ ghost wire_AuthReply_tsize_nonneg((wire_AuthReply *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_AuthReply_node_size(m), Pre) <= \at(wire_AuthReply_tsize(m), Pre); */
	if (m->node.len > 0) {
		s += 1
		   + gremlin_varint_size(m->node.len)
		   + m->node.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_AuthReply_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_AuthReply_nonce_size(m), Pre) <= \at(wire_AuthReply_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_AuthReply_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_AuthReply_responder_nonce_size(m), Pre) <= \at(wire_AuthReply_tsize(m), Pre); */
	if (m->responder_nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->responder_nonce.len)
		   + m->responder_nonce.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_AuthReply_responder_nonce_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_AuthReply_index_size(m), Pre) <= \at(wire_AuthReply_tsize(m), Pre); */
	if (m->index != 0) {
		s += 1 + gremlin_varint32_size(m->index);
	}
	/*@ assert s == \at(s, _A3) + \at(wire_AuthReply_index_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_AuthReply_payload_size(m), Pre) <= \at(wire_AuthReply_tsize(m), Pre); */
	if (m->payload.len > 0) {
		s += 1
		   + gremlin_varint_size(m->payload.len)
		   + m->payload.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_AuthReply_payload_size(m), Pre); */
	/*@ assert s == \at(wire_AuthReply_tsize(m), Pre); */
	/*@ assert wire_AuthReply_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_AuthReply *)m)->_size = s;
	/*@ assert \at(m->node.len, _Aw) == m->node.len; */
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->responder_nonce.len, _Aw) == m->responder_nonce.len; */
	/*@ assert \at(m->payload.len, _Aw) == m->payload.len; */
	/*@ assert wire_AuthReply_nown{_Aw,Here}((wire_AuthReply *)m); */
	/*@ assert wire_AuthReply_own{_Aw,Here}((wire_AuthReply *)m); */
	/*@ assert wire_AuthReply_dsame{_Aw,Here}(m); */
	/*@ assert wire_AuthReply_dsame{Pre,Here}(m); */
	/*@ assert wire_AuthReply_tsize(m) == \at(wire_AuthReply_tsize(m), Pre); */
	return s;
}

/*@ requires wire_AuthReply_valid(m) && wire_AuthReply_sized(m);
    requires _off + wire_AuthReply_node_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthReply_node_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthReply_node_size(m) - 1));
    requires wire_AuthReply_bufsep(m, _buf, _off, _off + wire_AuthReply_node_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthReply_node_size(m) - 1];
    ensures \result == \old(_off + wire_AuthReply_node_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthReply_encode_node_at(const wire_AuthReply *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthReply_tsize_nonneg((wire_AuthReply *)m); */
	/*@ ghost _A0: ; */
	if (m->node.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->node.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->node.data, m->node.len);
	}
	return _off;
}

/*@ requires wire_AuthReply_valid(m) && wire_AuthReply_sized(m);
    requires _off + wire_AuthReply_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthReply_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthReply_nonce_size(m) - 1));
    requires wire_AuthReply_bufsep(m, _buf, _off, _off + wire_AuthReply_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthReply_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_AuthReply_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthReply_encode_nonce_at(const wire_AuthReply *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthReply_tsize_nonneg((wire_AuthReply *)m); */
	/*@ ghost _A1: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_AuthReply_valid(m) && wire_AuthReply_sized(m);
    requires _off + wire_AuthReply_responder_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthReply_responder_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthReply_responder_nonce_size(m) - 1));
    requires wire_AuthReply_bufsep(m, _buf, _off, _off + wire_AuthReply_responder_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthReply_responder_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_AuthReply_responder_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthReply_encode_responder_nonce_at(const wire_AuthReply *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthReply_tsize_nonneg((wire_AuthReply *)m); */
	/*@ ghost _A2: ; */
	if (m->responder_nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->responder_nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->responder_nonce.data, m->responder_nonce.len);
	}
	return _off;
}

/*@ requires wire_AuthReply_valid(m) && wire_AuthReply_sized(m);
    requires _off + wire_AuthReply_index_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthReply_index_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthReply_index_size(m) - 1));
    requires wire_AuthReply_bufsep(m, _buf, _off, _off + wire_AuthReply_index_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthReply_index_size(m) - 1];
    ensures \result == \old(_off + wire_AuthReply_index_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthReply_encode_index_at(const wire_AuthReply *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthReply_tsize_nonneg((wire_AuthReply *)m); */
	/*@ ghost _A3: ; */
	if (m->index != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->index);
	}
	return _off;
}

/*@ requires wire_AuthReply_valid(m) && wire_AuthReply_sized(m);
    requires _off + wire_AuthReply_payload_size(m) <= 0x7fffffffffffffff;
    requires wire_AuthReply_payload_size(m) == 0 || \valid(_buf + (_off .. _off + wire_AuthReply_payload_size(m) - 1));
    requires wire_AuthReply_bufsep(m, _buf, _off, _off + wire_AuthReply_payload_size(m) - 1);
    assigns _buf[_off .. _off + wire_AuthReply_payload_size(m) - 1];
    ensures \result == \old(_off + wire_AuthReply_payload_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_AuthReply_encode_payload_at(const wire_AuthReply *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthReply_tsize_nonneg((wire_AuthReply *)m); */
	/*@ ghost _A4: ; */
	if (m->payload.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->payload.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->payload.data, m->payload.len);
	}
	return _off;
}

/*@ requires wire_AuthReply_valid(m) && wire_AuthReply_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_AuthReply_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_AuthReply_encode_at(const wire_AuthReply *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_AuthReply_tsize_nonneg((wire_AuthReply *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_AuthReply_node_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthReply_encode_node_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_AuthReply_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_AuthReply_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_AuthReply_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthReply_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_AuthReply_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_AuthReply_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_AuthReply_responder_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthReply_encode_responder_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_AuthReply_responder_nonce_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_AuthReply_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_AuthReply_index_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthReply_encode_index_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_AuthReply_index_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_AuthReply_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_AuthReply_payload_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_AuthReply_encode_payload_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_AuthReply_payload_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_AuthReply_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_AuthReply_valid(m) && wire_AuthReply_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_AuthReply_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_AuthReply_encode(const wire_AuthReply *m, struct gremlin_writer *w)
{
	w->offset = wire_AuthReply_encode_at(m, w->buf, w->offset);
}

typedef struct wire_AuthReply_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	node : 1;
		unsigned	nonce : 1;
		unsigned	responder_nonce : 1;
		unsigned	index : 1;
		unsigned	payload : 1;
	} _has;
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	responder_nonce;
	uint32_t	index;
	struct gremlin_bytes	payload;
} wire_AuthReply_reader;

/*@ predicate wire_AuthReply_reader_spans{L}(wire_AuthReply_reader *r, uint8_t *s, integer n) =
      (r->_has.node ==> gremlin_span_at((uint8_t *)r->node.data, r->node.len, s, n)) &&
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.responder_nonce ==> gremlin_span_at((uint8_t *)r->responder_nonce.data, r->responder_nonce.len, s, n)) &&
      (r->_has.payload ==> gremlin_span_at((uint8_t *)r->payload.data, r->payload.len, s, n));
*/

/*@ predicate wire_AuthReply_reader_ok{L}(wire_AuthReply_reader *r, integer n) =
      r->src_len >= n &&
      wire_AuthReply_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_AuthReply_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_AuthReply_reader_init(wire_AuthReply_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_AuthReply_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_AuthReply_reader_spans: wire_AuthReply_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->node.data = d.bytes.data;
			r->node.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->node.data, r->node.len, (uint8_t *)src, len); */
			r->_has.node = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->nonce.data = d.bytes.data;
			r->nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, (uint8_t *)src, len); */
			r->_has.nonce = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->responder_nonce.data = d.bytes.data;
			r->responder_nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->responder_nonce.data, r->responder_nonce.len, (uint8_t *)src, len); */
			r->_has.responder_nonce = 1;
			continue;
		}
		if (t.value == 32u /* field 4, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->index = d.value;
			r->_has.index = true;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->payload.data = d.bytes.data;
			r->payload.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->payload.data, r->payload.len, (uint8_t *)src, len); */
			r->_has.payload = 1;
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
    ensures r != \null && r->_has.node ==> \result == r->node;
    ensures !(r != \null && r->_has.node) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_AuthReply_reader_get_node(const wire_AuthReply_reader *r)
{
	if (r == NULL || !r->_has.node) return (struct gremlin_bytes){ NULL, 0 };
	return r->node;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_AuthReply_reader_get_nonce(const wire_AuthReply_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.responder_nonce ==> \result == r->responder_nonce;
    ensures !(r != \null && r->_has.responder_nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_AuthReply_reader_get_responder_nonce(const wire_AuthReply_reader *r)
{
	if (r == NULL || !r->_has.responder_nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->responder_nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.index ==> \result == r->index;
    ensures !(r != \null && r->_has.index) ==> \result == 0;
*/
static inline uint32_t
wire_AuthReply_reader_get_index(const wire_AuthReply_reader *r)
{
	if (r == NULL || !r->_has.index) return 0;
	return r->index;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.payload ==> \result == r->payload;
    ensures !(r != \null && r->_has.payload) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_AuthReply_reader_get_payload(const wire_AuthReply_reader *r)
{
	if (r == NULL || !r->_has.payload) return (struct gremlin_bytes){ NULL, 0 };
	return r->payload;
}

typedef struct wire_Auth {
	struct gremlin_bytes	domain;
	struct gremlin_bytes	signer;
	struct gremlin_bytes	peer;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	responder_nonce;
	struct gremlin_bytes	kem;
	struct gremlin_bytes	udp;
	struct gremlin_bytes	tcp;
	size_t	_size;
} wire_Auth;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Auth_cached_size(const wire_Auth *m)
{
	return m->_size;
}

/*@ axiomatic wire_Auth_tsize_ax {
    logic integer wire_Auth_domain_size{L}(wire_Auth *m) =
      m->domain.len > 0 ? 1 + varint_size(m->domain.len) + m->domain.len : 0;

    logic integer wire_Auth_signer_size{L}(wire_Auth *m) =
      m->signer.len > 0 ? 1 + varint_size(m->signer.len) + m->signer.len : 0;

    logic integer wire_Auth_peer_size{L}(wire_Auth *m) =
      m->peer.len > 0 ? 1 + varint_size(m->peer.len) + m->peer.len : 0;

    logic integer wire_Auth_nonce_size{L}(wire_Auth *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_Auth_responder_nonce_size{L}(wire_Auth *m) =
      m->responder_nonce.len > 0 ? 1 + varint_size(m->responder_nonce.len) + m->responder_nonce.len : 0;

    logic integer wire_Auth_kem_size{L}(wire_Auth *m) =
      m->kem.len > 0 ? 1 + varint_size(m->kem.len) + m->kem.len : 0;

    logic integer wire_Auth_udp_size{L}(wire_Auth *m) =
      m->udp.len > 0 ? 1 + varint_size(m->udp.len) + m->udp.len : 0;

    logic integer wire_Auth_tcp_size{L}(wire_Auth *m) =
      m->tcp.len > 0 ? 1 + varint_size(m->tcp.len) + m->tcp.len : 0;

    logic integer wire_Auth_tsize{L}(wire_Auth *m) =
      wire_Auth_domain_size(m) +
      wire_Auth_signer_size(m) +
      wire_Auth_peer_size(m) +
      wire_Auth_nonce_size(m) +
      wire_Auth_responder_nonce_size(m) +
      wire_Auth_kem_size(m) +
      wire_Auth_udp_size(m) +
      wire_Auth_tcp_size(m);

    predicate wire_Auth_own{L1,L2}(wire_Auth *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->signer.len, L1) == \at(m->signer.len, L2) &&
      \at(m->signer.data, L1) == \at(m->signer.data, L2) &&
      \at(m->peer.len, L1) == \at(m->peer.len, L2) &&
      \at(m->peer.data, L1) == \at(m->peer.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->responder_nonce.len, L1) == \at(m->responder_nonce.len, L2) &&
      \at(m->responder_nonce.data, L1) == \at(m->responder_nonce.data, L2) &&
      \at(m->kem.len, L1) == \at(m->kem.len, L2) &&
      \at(m->kem.data, L1) == \at(m->kem.data, L2) &&
      \at(m->udp.len, L1) == \at(m->udp.len, L2) &&
      \at(m->udp.data, L1) == \at(m->udp.data, L2) &&
      \at(m->tcp.len, L1) == \at(m->tcp.len, L2) &&
      \at(m->tcp.data, L1) == \at(m->tcp.data, L2);

    predicate wire_Auth_nown{L1,L2}(wire_Auth *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->signer.len, L1) == \at(m->signer.len, L2) &&
      \at(m->signer.data, L1) == \at(m->signer.data, L2) &&
      \at(m->peer.len, L1) == \at(m->peer.len, L2) &&
      \at(m->peer.data, L1) == \at(m->peer.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->responder_nonce.len, L1) == \at(m->responder_nonce.len, L2) &&
      \at(m->responder_nonce.data, L1) == \at(m->responder_nonce.data, L2) &&
      \at(m->kem.len, L1) == \at(m->kem.len, L2) &&
      \at(m->kem.data, L1) == \at(m->kem.data, L2) &&
      \at(m->udp.len, L1) == \at(m->udp.len, L2) &&
      \at(m->udp.data, L1) == \at(m->udp.data, L2) &&
      \at(m->tcp.len, L1) == \at(m->tcp.len, L2) &&
      \at(m->tcp.data, L1) == \at(m->tcp.data, L2);

    predicate wire_Auth_dsame{L1,L2}(wire_Auth *m) =
      wire_Auth_own{L1,L2}(m);

    predicate wire_Auth_csame{L1,L2}(wire_Auth *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Auth_sized{L}(wire_Auth *m) =
      m->_size == wire_Auth_tsize(m);

    predicate wire_Auth_valid{L}(wire_Auth *m) =
      \valid(m) &&
      (m->domain.len == 0 || \valid_read(m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->signer.len == 0 || \valid_read(m->signer.data + (0 .. m->signer.len - 1))) &&
      (m->peer.len == 0 || \valid_read(m->peer.data + (0 .. m->peer.len - 1))) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->responder_nonce.len == 0 || \valid_read(m->responder_nonce.data + (0 .. m->responder_nonce.len - 1))) &&
      (m->kem.len == 0 || \valid_read(m->kem.data + (0 .. m->kem.len - 1))) &&
      (m->udp.len == 0 || \valid_read(m->udp.data + (0 .. m->udp.len - 1))) &&
      (m->tcp.len == 0 || \valid_read(m->tcp.data + (0 .. m->tcp.len - 1)));

    predicate wire_Auth_bufsep{L}(wire_Auth *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->domain.len == 0 || \separated(b + (lo .. hi), m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->signer.len == 0 || \separated(b + (lo .. hi), m->signer.data + (0 .. m->signer.len - 1))) &&
      (m->peer.len == 0 || \separated(b + (lo .. hi), m->peer.data + (0 .. m->peer.len - 1))) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->responder_nonce.len == 0 || \separated(b + (lo .. hi), m->responder_nonce.data + (0 .. m->responder_nonce.len - 1))) &&
      (m->kem.len == 0 || \separated(b + (lo .. hi), m->kem.data + (0 .. m->kem.len - 1))) &&
      (m->udp.len == 0 || \separated(b + (lo .. hi), m->udp.data + (0 .. m->udp.len - 1))) &&
      (m->tcp.len == 0 || \separated(b + (lo .. hi), m->tcp.data + (0 .. m->tcp.len - 1))));

    lemma wire_Auth_domain_size_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> \at(wire_Auth_domain_size(m), L1) == \at(wire_Auth_domain_size(m), L2);

    lemma wire_Auth_signer_size_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> \at(wire_Auth_signer_size(m), L1) == \at(wire_Auth_signer_size(m), L2);

    lemma wire_Auth_peer_size_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> \at(wire_Auth_peer_size(m), L1) == \at(wire_Auth_peer_size(m), L2);

    lemma wire_Auth_nonce_size_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> \at(wire_Auth_nonce_size(m), L1) == \at(wire_Auth_nonce_size(m), L2);

    lemma wire_Auth_responder_nonce_size_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> \at(wire_Auth_responder_nonce_size(m), L1) == \at(wire_Auth_responder_nonce_size(m), L2);

    lemma wire_Auth_kem_size_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> \at(wire_Auth_kem_size(m), L1) == \at(wire_Auth_kem_size(m), L2);

    lemma wire_Auth_udp_size_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> \at(wire_Auth_udp_size(m), L1) == \at(wire_Auth_udp_size(m), L2);

    lemma wire_Auth_tcp_size_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> \at(wire_Auth_tcp_size(m), L1) == \at(wire_Auth_tcp_size(m), L2);

    lemma wire_Auth_tsize_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> \at(wire_Auth_tsize(m), L1) == \at(wire_Auth_tsize(m), L2);

    lemma wire_Auth_sized_frame{L1,L2}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> wire_Auth_csame{L1,L2}(m) ==> wire_Auth_sized{L1}(m) ==> wire_Auth_sized{L2}(m);

    lemma wire_Auth_dsame_trans{L1,L2,L3}: \forall wire_Auth *m;
      wire_Auth_dsame{L1,L2}(m) ==> wire_Auth_dsame{L2,L3}(m) ==> wire_Auth_dsame{L1,L3}(m);

    lemma wire_Auth_bufsep_sub{L}: \forall wire_Auth *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Auth_bufsep(m, b, lo, hi) ==> wire_Auth_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Auth_valid(m);
     assigns \nothing;
     ensures wire_Auth_domain_size(m) >= 0;
     ensures wire_Auth_signer_size(m) >= 0;
     ensures wire_Auth_peer_size(m) >= 0;
     ensures wire_Auth_nonce_size(m) >= 0;
     ensures wire_Auth_responder_nonce_size(m) >= 0;
     ensures wire_Auth_kem_size(m) >= 0;
     ensures wire_Auth_udp_size(m) >= 0;
     ensures wire_Auth_tcp_size(m) >= 0;
     ensures wire_Auth_tsize(m) >= 0;
  @/
  void wire_Auth_tsize_nonneg(wire_Auth *m)
  {
    /@ assert wire_Auth_domain_size(m) >= 0; @/
    /@ assert wire_Auth_signer_size(m) >= 0; @/
    /@ assert wire_Auth_peer_size(m) >= 0; @/
    /@ assert wire_Auth_nonce_size(m) >= 0; @/
    /@ assert wire_Auth_responder_nonce_size(m) >= 0; @/
    /@ assert wire_Auth_kem_size(m) >= 0; @/
    /@ assert wire_Auth_udp_size(m) >= 0; @/
    /@ assert wire_Auth_tcp_size(m) >= 0; @/
  }
*/

/*@ requires wire_Auth_valid(m);
    requires wire_Auth_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Auth_tsize(m));
    ensures wire_Auth_sized(m);
    ensures wire_Auth_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Auth_size(const wire_Auth *m)
{
	size_t s = 0;
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Auth_domain_size(m), Pre) <= \at(wire_Auth_tsize(m), Pre); */
	if (m->domain.len > 0) {
		s += 1
		   + gremlin_varint_size(m->domain.len)
		   + m->domain.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Auth_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Auth_signer_size(m), Pre) <= \at(wire_Auth_tsize(m), Pre); */
	if (m->signer.len > 0) {
		s += 1
		   + gremlin_varint_size(m->signer.len)
		   + m->signer.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Auth_signer_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Auth_peer_size(m), Pre) <= \at(wire_Auth_tsize(m), Pre); */
	if (m->peer.len > 0) {
		s += 1
		   + gremlin_varint_size(m->peer.len)
		   + m->peer.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Auth_peer_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Auth_nonce_size(m), Pre) <= \at(wire_Auth_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Auth_nonce_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Auth_responder_nonce_size(m), Pre) <= \at(wire_Auth_tsize(m), Pre); */
	if (m->responder_nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->responder_nonce.len)
		   + m->responder_nonce.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Auth_responder_nonce_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_Auth_kem_size(m), Pre) <= \at(wire_Auth_tsize(m), Pre); */
	if (m->kem.len > 0) {
		s += 1
		   + gremlin_varint_size(m->kem.len)
		   + m->kem.len;
	}
	/*@ assert s == \at(s, _A5) + \at(wire_Auth_kem_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(wire_Auth_udp_size(m), Pre) <= \at(wire_Auth_tsize(m), Pre); */
	if (m->udp.len > 0) {
		s += 1
		   + gremlin_varint_size(m->udp.len)
		   + m->udp.len;
	}
	/*@ assert s == \at(s, _A6) + \at(wire_Auth_udp_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert s + \at(wire_Auth_tcp_size(m), Pre) <= \at(wire_Auth_tsize(m), Pre); */
	if (m->tcp.len > 0) {
		s += 1
		   + gremlin_varint_size(m->tcp.len)
		   + m->tcp.len;
	}
	/*@ assert s == \at(s, _A7) + \at(wire_Auth_tcp_size(m), Pre); */
	/*@ assert s == \at(wire_Auth_tsize(m), Pre); */
	/*@ assert wire_Auth_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Auth *)m)->_size = s;
	/*@ assert \at(m->domain.len, _Aw) == m->domain.len; */
	/*@ assert \at(m->signer.len, _Aw) == m->signer.len; */
	/*@ assert \at(m->peer.len, _Aw) == m->peer.len; */
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->responder_nonce.len, _Aw) == m->responder_nonce.len; */
	/*@ assert \at(m->kem.len, _Aw) == m->kem.len; */
	/*@ assert \at(m->udp.len, _Aw) == m->udp.len; */
	/*@ assert \at(m->tcp.len, _Aw) == m->tcp.len; */
	/*@ assert wire_Auth_nown{_Aw,Here}((wire_Auth *)m); */
	/*@ assert wire_Auth_own{_Aw,Here}((wire_Auth *)m); */
	/*@ assert wire_Auth_dsame{_Aw,Here}(m); */
	/*@ assert wire_Auth_dsame{Pre,Here}(m); */
	/*@ assert wire_Auth_tsize(m) == \at(wire_Auth_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires _off + wire_Auth_domain_size(m) <= 0x7fffffffffffffff;
    requires wire_Auth_domain_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Auth_domain_size(m) - 1));
    requires wire_Auth_bufsep(m, _buf, _off, _off + wire_Auth_domain_size(m) - 1);
    assigns _buf[_off .. _off + wire_Auth_domain_size(m) - 1];
    ensures \result == \old(_off + wire_Auth_domain_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Auth_encode_domain_at(const wire_Auth *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A0: ; */
	if (m->domain.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->domain.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->domain.data, m->domain.len);
	}
	return _off;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires _off + wire_Auth_signer_size(m) <= 0x7fffffffffffffff;
    requires wire_Auth_signer_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Auth_signer_size(m) - 1));
    requires wire_Auth_bufsep(m, _buf, _off, _off + wire_Auth_signer_size(m) - 1);
    assigns _buf[_off .. _off + wire_Auth_signer_size(m) - 1];
    ensures \result == \old(_off + wire_Auth_signer_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Auth_encode_signer_at(const wire_Auth *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A1: ; */
	if (m->signer.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->signer.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->signer.data, m->signer.len);
	}
	return _off;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires _off + wire_Auth_peer_size(m) <= 0x7fffffffffffffff;
    requires wire_Auth_peer_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Auth_peer_size(m) - 1));
    requires wire_Auth_bufsep(m, _buf, _off, _off + wire_Auth_peer_size(m) - 1);
    assigns _buf[_off .. _off + wire_Auth_peer_size(m) - 1];
    ensures \result == \old(_off + wire_Auth_peer_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Auth_encode_peer_at(const wire_Auth *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A2: ; */
	if (m->peer.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->peer.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->peer.data, m->peer.len);
	}
	return _off;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires _off + wire_Auth_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Auth_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Auth_nonce_size(m) - 1));
    requires wire_Auth_bufsep(m, _buf, _off, _off + wire_Auth_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Auth_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Auth_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Auth_encode_nonce_at(const wire_Auth *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A3: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires _off + wire_Auth_responder_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Auth_responder_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Auth_responder_nonce_size(m) - 1));
    requires wire_Auth_bufsep(m, _buf, _off, _off + wire_Auth_responder_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Auth_responder_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Auth_responder_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Auth_encode_responder_nonce_at(const wire_Auth *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A4: ; */
	if (m->responder_nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->responder_nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->responder_nonce.data, m->responder_nonce.len);
	}
	return _off;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires _off + wire_Auth_kem_size(m) <= 0x7fffffffffffffff;
    requires wire_Auth_kem_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Auth_kem_size(m) - 1));
    requires wire_Auth_bufsep(m, _buf, _off, _off + wire_Auth_kem_size(m) - 1);
    assigns _buf[_off .. _off + wire_Auth_kem_size(m) - 1];
    ensures \result == \old(_off + wire_Auth_kem_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Auth_encode_kem_at(const wire_Auth *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A5: ; */
	if (m->kem.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->kem.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->kem.data, m->kem.len);
	}
	return _off;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires _off + wire_Auth_udp_size(m) <= 0x7fffffffffffffff;
    requires wire_Auth_udp_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Auth_udp_size(m) - 1));
    requires wire_Auth_bufsep(m, _buf, _off, _off + wire_Auth_udp_size(m) - 1);
    assigns _buf[_off .. _off + wire_Auth_udp_size(m) - 1];
    ensures \result == \old(_off + wire_Auth_udp_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Auth_encode_udp_at(const wire_Auth *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A6: ; */
	if (m->udp.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 58u);
		_off = gremlin_varint_encode_at(_buf, _off, m->udp.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->udp.data, m->udp.len);
	}
	return _off;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires _off + wire_Auth_tcp_size(m) <= 0x7fffffffffffffff;
    requires wire_Auth_tcp_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Auth_tcp_size(m) - 1));
    requires wire_Auth_bufsep(m, _buf, _off, _off + wire_Auth_tcp_size(m) - 1);
    assigns _buf[_off .. _off + wire_Auth_tcp_size(m) - 1];
    ensures \result == \old(_off + wire_Auth_tcp_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Auth_encode_tcp_at(const wire_Auth *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A7: ; */
	if (m->tcp.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 66u);
		_off = gremlin_varint_encode_at(_buf, _off, m->tcp.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->tcp.data, m->tcp.len);
	}
	return _off;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Auth_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Auth_encode_at(const wire_Auth *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Auth_tsize_nonneg((wire_Auth *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Auth_domain_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Auth_encode_domain_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Auth_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Auth_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Auth_signer_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Auth_encode_signer_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Auth_signer_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Auth_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Auth_peer_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Auth_encode_peer_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Auth_peer_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Auth_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Auth_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Auth_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Auth_nonce_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Auth_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Auth_responder_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Auth_encode_responder_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Auth_responder_nonce_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_Auth_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Auth_kem_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Auth_encode_kem_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_Auth_kem_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert wire_Auth_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Auth_udp_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Auth_encode_udp_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(wire_Auth_udp_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert wire_Auth_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Auth_tcp_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Auth_encode_tcp_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A7) + \at(wire_Auth_tcp_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Auth_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Auth_valid(m) && wire_Auth_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Auth_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Auth_encode(const wire_Auth *m, struct gremlin_writer *w)
{
	w->offset = wire_Auth_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Auth_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	domain : 1;
		unsigned	signer : 1;
		unsigned	peer : 1;
		unsigned	nonce : 1;
		unsigned	responder_nonce : 1;
		unsigned	kem : 1;
		unsigned	udp : 1;
		unsigned	tcp : 1;
	} _has;
	struct gremlin_bytes	domain;
	struct gremlin_bytes	signer;
	struct gremlin_bytes	peer;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	responder_nonce;
	struct gremlin_bytes	kem;
	struct gremlin_bytes	udp;
	struct gremlin_bytes	tcp;
} wire_Auth_reader;

/*@ predicate wire_Auth_reader_spans{L}(wire_Auth_reader *r, uint8_t *s, integer n) =
      (r->_has.domain ==> gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, s, n)) &&
      (r->_has.signer ==> gremlin_span_at((uint8_t *)r->signer.data, r->signer.len, s, n)) &&
      (r->_has.peer ==> gremlin_span_at((uint8_t *)r->peer.data, r->peer.len, s, n)) &&
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.responder_nonce ==> gremlin_span_at((uint8_t *)r->responder_nonce.data, r->responder_nonce.len, s, n)) &&
      (r->_has.kem ==> gremlin_span_at((uint8_t *)r->kem.data, r->kem.len, s, n)) &&
      (r->_has.udp ==> gremlin_span_at((uint8_t *)r->udp.data, r->udp.len, s, n)) &&
      (r->_has.tcp ==> gremlin_span_at((uint8_t *)r->tcp.data, r->tcp.len, s, n));
*/

/*@ predicate wire_Auth_reader_ok{L}(wire_Auth_reader *r, integer n) =
      r->src_len >= n &&
      wire_Auth_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Auth_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Auth_reader_init(wire_Auth_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Auth_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Auth_reader_spans: wire_Auth_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->domain.data = d.bytes.data;
			r->domain.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, (uint8_t *)src, len); */
			r->_has.domain = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->signer.data = d.bytes.data;
			r->signer.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->signer.data, r->signer.len, (uint8_t *)src, len); */
			r->_has.signer = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->peer.data = d.bytes.data;
			r->peer.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->peer.data, r->peer.len, (uint8_t *)src, len); */
			r->_has.peer = 1;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->nonce.data = d.bytes.data;
			r->nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, (uint8_t *)src, len); */
			r->_has.nonce = 1;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->responder_nonce.data = d.bytes.data;
			r->responder_nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->responder_nonce.data, r->responder_nonce.len, (uint8_t *)src, len); */
			r->_has.responder_nonce = 1;
			continue;
		}
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->kem.data = d.bytes.data;
			r->kem.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->kem.data, r->kem.len, (uint8_t *)src, len); */
			r->_has.kem = 1;
			continue;
		}
		if (t.value == 58u /* field 7, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->udp.data = d.bytes.data;
			r->udp.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->udp.data, r->udp.len, (uint8_t *)src, len); */
			r->_has.udp = 1;
			continue;
		}
		if (t.value == 66u /* field 8, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->tcp.data = d.bytes.data;
			r->tcp.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->tcp.data, r->tcp.len, (uint8_t *)src, len); */
			r->_has.tcp = 1;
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
    ensures r != \null && r->_has.domain ==> \result == r->domain;
    ensures !(r != \null && r->_has.domain) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Auth_reader_get_domain(const wire_Auth_reader *r)
{
	if (r == NULL || !r->_has.domain) return (struct gremlin_bytes){ NULL, 0 };
	return r->domain;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.signer ==> \result == r->signer;
    ensures !(r != \null && r->_has.signer) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Auth_reader_get_signer(const wire_Auth_reader *r)
{
	if (r == NULL || !r->_has.signer) return (struct gremlin_bytes){ NULL, 0 };
	return r->signer;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.peer ==> \result == r->peer;
    ensures !(r != \null && r->_has.peer) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Auth_reader_get_peer(const wire_Auth_reader *r)
{
	if (r == NULL || !r->_has.peer) return (struct gremlin_bytes){ NULL, 0 };
	return r->peer;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Auth_reader_get_nonce(const wire_Auth_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.responder_nonce ==> \result == r->responder_nonce;
    ensures !(r != \null && r->_has.responder_nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Auth_reader_get_responder_nonce(const wire_Auth_reader *r)
{
	if (r == NULL || !r->_has.responder_nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->responder_nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.kem ==> \result == r->kem;
    ensures !(r != \null && r->_has.kem) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Auth_reader_get_kem(const wire_Auth_reader *r)
{
	if (r == NULL || !r->_has.kem) return (struct gremlin_bytes){ NULL, 0 };
	return r->kem;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.udp ==> \result == r->udp;
    ensures !(r != \null && r->_has.udp) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Auth_reader_get_udp(const wire_Auth_reader *r)
{
	if (r == NULL || !r->_has.udp) return (struct gremlin_bytes){ NULL, 0 };
	return r->udp;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.tcp ==> \result == r->tcp;
    ensures !(r != \null && r->_has.tcp) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Auth_reader_get_tcp(const wire_Auth_reader *r)
{
	if (r == NULL || !r->_has.tcp) return (struct gremlin_bytes){ NULL, 0 };
	return r->tcp;
}

typedef struct wire_Signed {
	struct gremlin_bytes	message;
	struct gremlin_bytes	signature;
	struct gremlin_bytes	public_key;
	size_t	_size;
} wire_Signed;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Signed_cached_size(const wire_Signed *m)
{
	return m->_size;
}

/*@ axiomatic wire_Signed_tsize_ax {
    logic integer wire_Signed_message_size{L}(wire_Signed *m) =
      m->message.len > 0 ? 1 + varint_size(m->message.len) + m->message.len : 0;

    logic integer wire_Signed_signature_size{L}(wire_Signed *m) =
      m->signature.len > 0 ? 1 + varint_size(m->signature.len) + m->signature.len : 0;

    logic integer wire_Signed_public_key_size{L}(wire_Signed *m) =
      m->public_key.len > 0 ? 1 + varint_size(m->public_key.len) + m->public_key.len : 0;

    logic integer wire_Signed_tsize{L}(wire_Signed *m) =
      wire_Signed_message_size(m) +
      wire_Signed_signature_size(m) +
      wire_Signed_public_key_size(m);

    predicate wire_Signed_own{L1,L2}(wire_Signed *m) =
      \at(m->message.len, L1) == \at(m->message.len, L2) &&
      \at(m->message.data, L1) == \at(m->message.data, L2) &&
      \at(m->signature.len, L1) == \at(m->signature.len, L2) &&
      \at(m->signature.data, L1) == \at(m->signature.data, L2) &&
      \at(m->public_key.len, L1) == \at(m->public_key.len, L2) &&
      \at(m->public_key.data, L1) == \at(m->public_key.data, L2);

    predicate wire_Signed_nown{L1,L2}(wire_Signed *m) =
      \at(m->message.len, L1) == \at(m->message.len, L2) &&
      \at(m->message.data, L1) == \at(m->message.data, L2) &&
      \at(m->signature.len, L1) == \at(m->signature.len, L2) &&
      \at(m->signature.data, L1) == \at(m->signature.data, L2) &&
      \at(m->public_key.len, L1) == \at(m->public_key.len, L2) &&
      \at(m->public_key.data, L1) == \at(m->public_key.data, L2);

    predicate wire_Signed_dsame{L1,L2}(wire_Signed *m) =
      wire_Signed_own{L1,L2}(m);

    predicate wire_Signed_csame{L1,L2}(wire_Signed *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Signed_sized{L}(wire_Signed *m) =
      m->_size == wire_Signed_tsize(m);

    predicate wire_Signed_valid{L}(wire_Signed *m) =
      \valid(m) &&
      (m->message.len == 0 || \valid_read(m->message.data + (0 .. m->message.len - 1))) &&
      (m->signature.len == 0 || \valid_read(m->signature.data + (0 .. m->signature.len - 1))) &&
      (m->public_key.len == 0 || \valid_read(m->public_key.data + (0 .. m->public_key.len - 1)));

    predicate wire_Signed_bufsep{L}(wire_Signed *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->message.len == 0 || \separated(b + (lo .. hi), m->message.data + (0 .. m->message.len - 1))) &&
      (m->signature.len == 0 || \separated(b + (lo .. hi), m->signature.data + (0 .. m->signature.len - 1))) &&
      (m->public_key.len == 0 || \separated(b + (lo .. hi), m->public_key.data + (0 .. m->public_key.len - 1))));

    lemma wire_Signed_message_size_frame{L1,L2}: \forall wire_Signed *m;
      wire_Signed_dsame{L1,L2}(m) ==> \at(wire_Signed_message_size(m), L1) == \at(wire_Signed_message_size(m), L2);

    lemma wire_Signed_signature_size_frame{L1,L2}: \forall wire_Signed *m;
      wire_Signed_dsame{L1,L2}(m) ==> \at(wire_Signed_signature_size(m), L1) == \at(wire_Signed_signature_size(m), L2);

    lemma wire_Signed_public_key_size_frame{L1,L2}: \forall wire_Signed *m;
      wire_Signed_dsame{L1,L2}(m) ==> \at(wire_Signed_public_key_size(m), L1) == \at(wire_Signed_public_key_size(m), L2);

    lemma wire_Signed_tsize_frame{L1,L2}: \forall wire_Signed *m;
      wire_Signed_dsame{L1,L2}(m) ==> \at(wire_Signed_tsize(m), L1) == \at(wire_Signed_tsize(m), L2);

    lemma wire_Signed_sized_frame{L1,L2}: \forall wire_Signed *m;
      wire_Signed_dsame{L1,L2}(m) ==> wire_Signed_csame{L1,L2}(m) ==> wire_Signed_sized{L1}(m) ==> wire_Signed_sized{L2}(m);

    lemma wire_Signed_dsame_trans{L1,L2,L3}: \forall wire_Signed *m;
      wire_Signed_dsame{L1,L2}(m) ==> wire_Signed_dsame{L2,L3}(m) ==> wire_Signed_dsame{L1,L3}(m);

    lemma wire_Signed_bufsep_sub{L}: \forall wire_Signed *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Signed_bufsep(m, b, lo, hi) ==> wire_Signed_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Signed_valid(m);
     assigns \nothing;
     ensures wire_Signed_message_size(m) >= 0;
     ensures wire_Signed_signature_size(m) >= 0;
     ensures wire_Signed_public_key_size(m) >= 0;
     ensures wire_Signed_tsize(m) >= 0;
  @/
  void wire_Signed_tsize_nonneg(wire_Signed *m)
  {
    /@ assert wire_Signed_message_size(m) >= 0; @/
    /@ assert wire_Signed_signature_size(m) >= 0; @/
    /@ assert wire_Signed_public_key_size(m) >= 0; @/
  }
*/

/*@ requires wire_Signed_valid(m);
    requires wire_Signed_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Signed_tsize(m));
    ensures wire_Signed_sized(m);
    ensures wire_Signed_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Signed_size(const wire_Signed *m)
{
	size_t s = 0;
	/*@ ghost wire_Signed_tsize_nonneg((wire_Signed *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Signed_message_size(m), Pre) <= \at(wire_Signed_tsize(m), Pre); */
	if (m->message.len > 0) {
		s += 1
		   + gremlin_varint_size(m->message.len)
		   + m->message.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Signed_message_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Signed_signature_size(m), Pre) <= \at(wire_Signed_tsize(m), Pre); */
	if (m->signature.len > 0) {
		s += 1
		   + gremlin_varint_size(m->signature.len)
		   + m->signature.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Signed_signature_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Signed_public_key_size(m), Pre) <= \at(wire_Signed_tsize(m), Pre); */
	if (m->public_key.len > 0) {
		s += 1
		   + gremlin_varint_size(m->public_key.len)
		   + m->public_key.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Signed_public_key_size(m), Pre); */
	/*@ assert s == \at(wire_Signed_tsize(m), Pre); */
	/*@ assert wire_Signed_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Signed *)m)->_size = s;
	/*@ assert \at(m->message.len, _Aw) == m->message.len; */
	/*@ assert \at(m->signature.len, _Aw) == m->signature.len; */
	/*@ assert \at(m->public_key.len, _Aw) == m->public_key.len; */
	/*@ assert wire_Signed_nown{_Aw,Here}((wire_Signed *)m); */
	/*@ assert wire_Signed_own{_Aw,Here}((wire_Signed *)m); */
	/*@ assert wire_Signed_dsame{_Aw,Here}(m); */
	/*@ assert wire_Signed_dsame{Pre,Here}(m); */
	/*@ assert wire_Signed_tsize(m) == \at(wire_Signed_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Signed_valid(m) && wire_Signed_sized(m);
    requires _off + wire_Signed_message_size(m) <= 0x7fffffffffffffff;
    requires wire_Signed_message_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Signed_message_size(m) - 1));
    requires wire_Signed_bufsep(m, _buf, _off, _off + wire_Signed_message_size(m) - 1);
    assigns _buf[_off .. _off + wire_Signed_message_size(m) - 1];
    ensures \result == \old(_off + wire_Signed_message_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Signed_encode_message_at(const wire_Signed *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Signed_tsize_nonneg((wire_Signed *)m); */
	/*@ ghost _A0: ; */
	if (m->message.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->message.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->message.data, m->message.len);
	}
	return _off;
}

/*@ requires wire_Signed_valid(m) && wire_Signed_sized(m);
    requires _off + wire_Signed_signature_size(m) <= 0x7fffffffffffffff;
    requires wire_Signed_signature_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Signed_signature_size(m) - 1));
    requires wire_Signed_bufsep(m, _buf, _off, _off + wire_Signed_signature_size(m) - 1);
    assigns _buf[_off .. _off + wire_Signed_signature_size(m) - 1];
    ensures \result == \old(_off + wire_Signed_signature_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Signed_encode_signature_at(const wire_Signed *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Signed_tsize_nonneg((wire_Signed *)m); */
	/*@ ghost _A1: ; */
	if (m->signature.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->signature.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->signature.data, m->signature.len);
	}
	return _off;
}

/*@ requires wire_Signed_valid(m) && wire_Signed_sized(m);
    requires _off + wire_Signed_public_key_size(m) <= 0x7fffffffffffffff;
    requires wire_Signed_public_key_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Signed_public_key_size(m) - 1));
    requires wire_Signed_bufsep(m, _buf, _off, _off + wire_Signed_public_key_size(m) - 1);
    assigns _buf[_off .. _off + wire_Signed_public_key_size(m) - 1];
    ensures \result == \old(_off + wire_Signed_public_key_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Signed_encode_public_key_at(const wire_Signed *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Signed_tsize_nonneg((wire_Signed *)m); */
	/*@ ghost _A2: ; */
	if (m->public_key.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->public_key.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->public_key.data, m->public_key.len);
	}
	return _off;
}

/*@ requires wire_Signed_valid(m) && wire_Signed_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Signed_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Signed_encode_at(const wire_Signed *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Signed_tsize_nonneg((wire_Signed *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Signed_message_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Signed_encode_message_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Signed_message_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Signed_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Signed_signature_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Signed_encode_signature_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Signed_signature_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Signed_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Signed_public_key_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Signed_encode_public_key_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Signed_public_key_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Signed_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Signed_valid(m) && wire_Signed_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Signed_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Signed_encode(const wire_Signed *m, struct gremlin_writer *w)
{
	w->offset = wire_Signed_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Signed_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	message : 1;
		unsigned	signature : 1;
		unsigned	public_key : 1;
	} _has;
	struct gremlin_bytes	message;
	struct gremlin_bytes	signature;
	struct gremlin_bytes	public_key;
} wire_Signed_reader;

/*@ predicate wire_Signed_reader_spans{L}(wire_Signed_reader *r, uint8_t *s, integer n) =
      (r->_has.message ==> gremlin_span_at((uint8_t *)r->message.data, r->message.len, s, n)) &&
      (r->_has.signature ==> gremlin_span_at((uint8_t *)r->signature.data, r->signature.len, s, n)) &&
      (r->_has.public_key ==> gremlin_span_at((uint8_t *)r->public_key.data, r->public_key.len, s, n));
*/

/*@ predicate wire_Signed_reader_ok{L}(wire_Signed_reader *r, integer n) =
      r->src_len >= n &&
      wire_Signed_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Signed_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Signed_reader_init(wire_Signed_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Signed_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Signed_reader_spans: wire_Signed_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->message.data = d.bytes.data;
			r->message.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->message.data, r->message.len, (uint8_t *)src, len); */
			r->_has.message = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->signature.data = d.bytes.data;
			r->signature.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->signature.data, r->signature.len, (uint8_t *)src, len); */
			r->_has.signature = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->public_key.data = d.bytes.data;
			r->public_key.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->public_key.data, r->public_key.len, (uint8_t *)src, len); */
			r->_has.public_key = 1;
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
    ensures r != \null && r->_has.message ==> \result == r->message;
    ensures !(r != \null && r->_has.message) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Signed_reader_get_message(const wire_Signed_reader *r)
{
	if (r == NULL || !r->_has.message) return (struct gremlin_bytes){ NULL, 0 };
	return r->message;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.signature ==> \result == r->signature;
    ensures !(r != \null && r->_has.signature) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Signed_reader_get_signature(const wire_Signed_reader *r)
{
	if (r == NULL || !r->_has.signature) return (struct gremlin_bytes){ NULL, 0 };
	return r->signature;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.public_key ==> \result == r->public_key;
    ensures !(r != \null && r->_has.public_key) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Signed_reader_get_public_key(const wire_Signed_reader *r)
{
	if (r == NULL || !r->_has.public_key) return (struct gremlin_bytes){ NULL, 0 };
	return r->public_key;
}

typedef struct wire_Authenticated {
	struct gremlin_bytes	message;
	struct gremlin_bytes	mac;
	size_t	_size;
} wire_Authenticated;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Authenticated_cached_size(const wire_Authenticated *m)
{
	return m->_size;
}

/*@ axiomatic wire_Authenticated_tsize_ax {
    logic integer wire_Authenticated_message_size{L}(wire_Authenticated *m) =
      m->message.len > 0 ? 1 + varint_size(m->message.len) + m->message.len : 0;

    logic integer wire_Authenticated_mac_size{L}(wire_Authenticated *m) =
      m->mac.len > 0 ? 1 + varint_size(m->mac.len) + m->mac.len : 0;

    logic integer wire_Authenticated_tsize{L}(wire_Authenticated *m) =
      wire_Authenticated_message_size(m) +
      wire_Authenticated_mac_size(m);

    predicate wire_Authenticated_own{L1,L2}(wire_Authenticated *m) =
      \at(m->message.len, L1) == \at(m->message.len, L2) &&
      \at(m->message.data, L1) == \at(m->message.data, L2) &&
      \at(m->mac.len, L1) == \at(m->mac.len, L2) &&
      \at(m->mac.data, L1) == \at(m->mac.data, L2);

    predicate wire_Authenticated_nown{L1,L2}(wire_Authenticated *m) =
      \at(m->message.len, L1) == \at(m->message.len, L2) &&
      \at(m->message.data, L1) == \at(m->message.data, L2) &&
      \at(m->mac.len, L1) == \at(m->mac.len, L2) &&
      \at(m->mac.data, L1) == \at(m->mac.data, L2);

    predicate wire_Authenticated_dsame{L1,L2}(wire_Authenticated *m) =
      wire_Authenticated_own{L1,L2}(m);

    predicate wire_Authenticated_csame{L1,L2}(wire_Authenticated *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Authenticated_sized{L}(wire_Authenticated *m) =
      m->_size == wire_Authenticated_tsize(m);

    predicate wire_Authenticated_valid{L}(wire_Authenticated *m) =
      \valid(m) &&
      (m->message.len == 0 || \valid_read(m->message.data + (0 .. m->message.len - 1))) &&
      (m->mac.len == 0 || \valid_read(m->mac.data + (0 .. m->mac.len - 1)));

    predicate wire_Authenticated_bufsep{L}(wire_Authenticated *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->message.len == 0 || \separated(b + (lo .. hi), m->message.data + (0 .. m->message.len - 1))) &&
      (m->mac.len == 0 || \separated(b + (lo .. hi), m->mac.data + (0 .. m->mac.len - 1))));

    lemma wire_Authenticated_message_size_frame{L1,L2}: \forall wire_Authenticated *m;
      wire_Authenticated_dsame{L1,L2}(m) ==> \at(wire_Authenticated_message_size(m), L1) == \at(wire_Authenticated_message_size(m), L2);

    lemma wire_Authenticated_mac_size_frame{L1,L2}: \forall wire_Authenticated *m;
      wire_Authenticated_dsame{L1,L2}(m) ==> \at(wire_Authenticated_mac_size(m), L1) == \at(wire_Authenticated_mac_size(m), L2);

    lemma wire_Authenticated_tsize_frame{L1,L2}: \forall wire_Authenticated *m;
      wire_Authenticated_dsame{L1,L2}(m) ==> \at(wire_Authenticated_tsize(m), L1) == \at(wire_Authenticated_tsize(m), L2);

    lemma wire_Authenticated_sized_frame{L1,L2}: \forall wire_Authenticated *m;
      wire_Authenticated_dsame{L1,L2}(m) ==> wire_Authenticated_csame{L1,L2}(m) ==> wire_Authenticated_sized{L1}(m) ==> wire_Authenticated_sized{L2}(m);

    lemma wire_Authenticated_dsame_trans{L1,L2,L3}: \forall wire_Authenticated *m;
      wire_Authenticated_dsame{L1,L2}(m) ==> wire_Authenticated_dsame{L2,L3}(m) ==> wire_Authenticated_dsame{L1,L3}(m);

    lemma wire_Authenticated_bufsep_sub{L}: \forall wire_Authenticated *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Authenticated_bufsep(m, b, lo, hi) ==> wire_Authenticated_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Authenticated_valid(m);
     assigns \nothing;
     ensures wire_Authenticated_message_size(m) >= 0;
     ensures wire_Authenticated_mac_size(m) >= 0;
     ensures wire_Authenticated_tsize(m) >= 0;
  @/
  void wire_Authenticated_tsize_nonneg(wire_Authenticated *m)
  {
    /@ assert wire_Authenticated_message_size(m) >= 0; @/
    /@ assert wire_Authenticated_mac_size(m) >= 0; @/
  }
*/

/*@ requires wire_Authenticated_valid(m);
    requires wire_Authenticated_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Authenticated_tsize(m));
    ensures wire_Authenticated_sized(m);
    ensures wire_Authenticated_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Authenticated_size(const wire_Authenticated *m)
{
	size_t s = 0;
	/*@ ghost wire_Authenticated_tsize_nonneg((wire_Authenticated *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Authenticated_message_size(m), Pre) <= \at(wire_Authenticated_tsize(m), Pre); */
	if (m->message.len > 0) {
		s += 1
		   + gremlin_varint_size(m->message.len)
		   + m->message.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Authenticated_message_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Authenticated_mac_size(m), Pre) <= \at(wire_Authenticated_tsize(m), Pre); */
	if (m->mac.len > 0) {
		s += 1
		   + gremlin_varint_size(m->mac.len)
		   + m->mac.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Authenticated_mac_size(m), Pre); */
	/*@ assert s == \at(wire_Authenticated_tsize(m), Pre); */
	/*@ assert wire_Authenticated_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Authenticated *)m)->_size = s;
	/*@ assert \at(m->message.len, _Aw) == m->message.len; */
	/*@ assert \at(m->mac.len, _Aw) == m->mac.len; */
	/*@ assert wire_Authenticated_nown{_Aw,Here}((wire_Authenticated *)m); */
	/*@ assert wire_Authenticated_own{_Aw,Here}((wire_Authenticated *)m); */
	/*@ assert wire_Authenticated_dsame{_Aw,Here}(m); */
	/*@ assert wire_Authenticated_dsame{Pre,Here}(m); */
	/*@ assert wire_Authenticated_tsize(m) == \at(wire_Authenticated_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Authenticated_valid(m) && wire_Authenticated_sized(m);
    requires _off + wire_Authenticated_message_size(m) <= 0x7fffffffffffffff;
    requires wire_Authenticated_message_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Authenticated_message_size(m) - 1));
    requires wire_Authenticated_bufsep(m, _buf, _off, _off + wire_Authenticated_message_size(m) - 1);
    assigns _buf[_off .. _off + wire_Authenticated_message_size(m) - 1];
    ensures \result == \old(_off + wire_Authenticated_message_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Authenticated_encode_message_at(const wire_Authenticated *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Authenticated_tsize_nonneg((wire_Authenticated *)m); */
	/*@ ghost _A0: ; */
	if (m->message.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->message.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->message.data, m->message.len);
	}
	return _off;
}

/*@ requires wire_Authenticated_valid(m) && wire_Authenticated_sized(m);
    requires _off + wire_Authenticated_mac_size(m) <= 0x7fffffffffffffff;
    requires wire_Authenticated_mac_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Authenticated_mac_size(m) - 1));
    requires wire_Authenticated_bufsep(m, _buf, _off, _off + wire_Authenticated_mac_size(m) - 1);
    assigns _buf[_off .. _off + wire_Authenticated_mac_size(m) - 1];
    ensures \result == \old(_off + wire_Authenticated_mac_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Authenticated_encode_mac_at(const wire_Authenticated *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Authenticated_tsize_nonneg((wire_Authenticated *)m); */
	/*@ ghost _A1: ; */
	if (m->mac.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->mac.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->mac.data, m->mac.len);
	}
	return _off;
}

/*@ requires wire_Authenticated_valid(m) && wire_Authenticated_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Authenticated_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Authenticated_encode_at(const wire_Authenticated *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Authenticated_tsize_nonneg((wire_Authenticated *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Authenticated_message_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Authenticated_encode_message_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Authenticated_message_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Authenticated_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Authenticated_mac_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Authenticated_encode_mac_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Authenticated_mac_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Authenticated_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Authenticated_valid(m) && wire_Authenticated_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Authenticated_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Authenticated_encode(const wire_Authenticated *m, struct gremlin_writer *w)
{
	w->offset = wire_Authenticated_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Authenticated_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	message : 1;
		unsigned	mac : 1;
	} _has;
	struct gremlin_bytes	message;
	struct gremlin_bytes	mac;
} wire_Authenticated_reader;

/*@ predicate wire_Authenticated_reader_spans{L}(wire_Authenticated_reader *r, uint8_t *s, integer n) =
      (r->_has.message ==> gremlin_span_at((uint8_t *)r->message.data, r->message.len, s, n)) &&
      (r->_has.mac ==> gremlin_span_at((uint8_t *)r->mac.data, r->mac.len, s, n));
*/

/*@ predicate wire_Authenticated_reader_ok{L}(wire_Authenticated_reader *r, integer n) =
      r->src_len >= n &&
      wire_Authenticated_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Authenticated_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Authenticated_reader_init(wire_Authenticated_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Authenticated_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Authenticated_reader_spans: wire_Authenticated_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->message.data = d.bytes.data;
			r->message.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->message.data, r->message.len, (uint8_t *)src, len); */
			r->_has.message = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->mac.data = d.bytes.data;
			r->mac.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->mac.data, r->mac.len, (uint8_t *)src, len); */
			r->_has.mac = 1;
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
    ensures r != \null && r->_has.message ==> \result == r->message;
    ensures !(r != \null && r->_has.message) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Authenticated_reader_get_message(const wire_Authenticated_reader *r)
{
	if (r == NULL || !r->_has.message) return (struct gremlin_bytes){ NULL, 0 };
	return r->message;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.mac ==> \result == r->mac;
    ensures !(r != \null && r->_has.mac) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Authenticated_reader_get_mac(const wire_Authenticated_reader *r)
{
	if (r == NULL || !r->_has.mac) return (struct gremlin_bytes){ NULL, 0 };
	return r->mac;
}

typedef struct wire_Control {
	wire_ControlKind	kind;
	struct gremlin_bytes	source;
	uint64_t	sequence;
	struct gremlin_bytes	body;
	size_t	_size;
} wire_Control;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Control_cached_size(const wire_Control *m)
{
	return m->_size;
}

/*@ axiomatic wire_Control_tsize_ax {
    logic integer wire_Control_kind_size{L}(wire_Control *m) =
      m->kind != 0 ? 1 + varint_size(enum_wire(m->kind)) : 0;

    logic integer wire_Control_source_size{L}(wire_Control *m) =
      m->source.len > 0 ? 1 + varint_size(m->source.len) + m->source.len : 0;

    logic integer wire_Control_sequence_size{L}(wire_Control *m) =
      m->sequence != 0 ? 1 + 8 : 0;

    logic integer wire_Control_body_size{L}(wire_Control *m) =
      m->body.len > 0 ? 1 + varint_size(m->body.len) + m->body.len : 0;

    logic integer wire_Control_tsize{L}(wire_Control *m) =
      wire_Control_kind_size(m) +
      wire_Control_source_size(m) +
      wire_Control_sequence_size(m) +
      wire_Control_body_size(m);

    predicate wire_Control_own{L1,L2}(wire_Control *m) =
      \at(m->kind, L1) == \at(m->kind, L2) &&
      \at(m->source.len, L1) == \at(m->source.len, L2) &&
      \at(m->source.data, L1) == \at(m->source.data, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2) &&
      \at(m->body.len, L1) == \at(m->body.len, L2) &&
      \at(m->body.data, L1) == \at(m->body.data, L2);

    predicate wire_Control_nown{L1,L2}(wire_Control *m) =
      \at(m->kind, L1) == \at(m->kind, L2) &&
      \at(m->source.len, L1) == \at(m->source.len, L2) &&
      \at(m->source.data, L1) == \at(m->source.data, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2) &&
      \at(m->body.len, L1) == \at(m->body.len, L2) &&
      \at(m->body.data, L1) == \at(m->body.data, L2);

    predicate wire_Control_dsame{L1,L2}(wire_Control *m) =
      wire_Control_own{L1,L2}(m);

    predicate wire_Control_csame{L1,L2}(wire_Control *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Control_sized{L}(wire_Control *m) =
      m->_size == wire_Control_tsize(m);

    predicate wire_Control_valid{L}(wire_Control *m) =
      \valid(m) &&
      (m->source.len == 0 || \valid_read(m->source.data + (0 .. m->source.len - 1))) &&
      (m->body.len == 0 || \valid_read(m->body.data + (0 .. m->body.len - 1)));

    predicate wire_Control_bufsep{L}(wire_Control *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->source.len == 0 || \separated(b + (lo .. hi), m->source.data + (0 .. m->source.len - 1))) &&
      (m->body.len == 0 || \separated(b + (lo .. hi), m->body.data + (0 .. m->body.len - 1))));

    lemma wire_Control_kind_size_frame{L1,L2}: \forall wire_Control *m;
      wire_Control_dsame{L1,L2}(m) ==> \at(wire_Control_kind_size(m), L1) == \at(wire_Control_kind_size(m), L2);

    lemma wire_Control_source_size_frame{L1,L2}: \forall wire_Control *m;
      wire_Control_dsame{L1,L2}(m) ==> \at(wire_Control_source_size(m), L1) == \at(wire_Control_source_size(m), L2);

    lemma wire_Control_sequence_size_frame{L1,L2}: \forall wire_Control *m;
      wire_Control_dsame{L1,L2}(m) ==> \at(wire_Control_sequence_size(m), L1) == \at(wire_Control_sequence_size(m), L2);

    lemma wire_Control_body_size_frame{L1,L2}: \forall wire_Control *m;
      wire_Control_dsame{L1,L2}(m) ==> \at(wire_Control_body_size(m), L1) == \at(wire_Control_body_size(m), L2);

    lemma wire_Control_tsize_frame{L1,L2}: \forall wire_Control *m;
      wire_Control_dsame{L1,L2}(m) ==> \at(wire_Control_tsize(m), L1) == \at(wire_Control_tsize(m), L2);

    lemma wire_Control_sized_frame{L1,L2}: \forall wire_Control *m;
      wire_Control_dsame{L1,L2}(m) ==> wire_Control_csame{L1,L2}(m) ==> wire_Control_sized{L1}(m) ==> wire_Control_sized{L2}(m);

    lemma wire_Control_dsame_trans{L1,L2,L3}: \forall wire_Control *m;
      wire_Control_dsame{L1,L2}(m) ==> wire_Control_dsame{L2,L3}(m) ==> wire_Control_dsame{L1,L3}(m);

    lemma wire_Control_bufsep_sub{L}: \forall wire_Control *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Control_bufsep(m, b, lo, hi) ==> wire_Control_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Control_valid(m);
     assigns \nothing;
     ensures wire_Control_kind_size(m) >= 0;
     ensures wire_Control_source_size(m) >= 0;
     ensures wire_Control_sequence_size(m) >= 0;
     ensures wire_Control_body_size(m) >= 0;
     ensures wire_Control_tsize(m) >= 0;
  @/
  void wire_Control_tsize_nonneg(wire_Control *m)
  {
    /@ assert wire_Control_kind_size(m) >= 0; @/
    /@ assert wire_Control_source_size(m) >= 0; @/
    /@ assert wire_Control_sequence_size(m) >= 0; @/
    /@ assert wire_Control_body_size(m) >= 0; @/
  }
*/

/*@ requires wire_Control_valid(m);
    requires wire_Control_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Control_tsize(m));
    ensures wire_Control_sized(m);
    ensures wire_Control_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Control_size(const wire_Control *m)
{
	size_t s = 0;
	/*@ ghost wire_Control_tsize_nonneg((wire_Control *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Control_kind_size(m), Pre) <= \at(wire_Control_tsize(m), Pre); */
	if (m->kind != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->kind));
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Control_kind_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Control_source_size(m), Pre) <= \at(wire_Control_tsize(m), Pre); */
	if (m->source.len > 0) {
		s += 1
		   + gremlin_varint_size(m->source.len)
		   + m->source.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Control_source_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Control_sequence_size(m), Pre) <= \at(wire_Control_tsize(m), Pre); */
	if (m->sequence != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Control_sequence_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Control_body_size(m), Pre) <= \at(wire_Control_tsize(m), Pre); */
	if (m->body.len > 0) {
		s += 1
		   + gremlin_varint_size(m->body.len)
		   + m->body.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Control_body_size(m), Pre); */
	/*@ assert s == \at(wire_Control_tsize(m), Pre); */
	/*@ assert wire_Control_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Control *)m)->_size = s;
	/*@ assert \at(m->source.len, _Aw) == m->source.len; */
	/*@ assert \at(m->sequence, _Aw) == m->sequence; */
	/*@ assert \at(m->body.len, _Aw) == m->body.len; */
	/*@ assert wire_Control_nown{_Aw,Here}((wire_Control *)m); */
	/*@ assert wire_Control_own{_Aw,Here}((wire_Control *)m); */
	/*@ assert wire_Control_dsame{_Aw,Here}(m); */
	/*@ assert wire_Control_dsame{Pre,Here}(m); */
	/*@ assert wire_Control_tsize(m) == \at(wire_Control_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Control_valid(m) && wire_Control_sized(m);
    requires _off + wire_Control_kind_size(m) <= 0x7fffffffffffffff;
    requires wire_Control_kind_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Control_kind_size(m) - 1));
    requires wire_Control_bufsep(m, _buf, _off, _off + wire_Control_kind_size(m) - 1);
    assigns _buf[_off .. _off + wire_Control_kind_size(m) - 1];
    ensures \result == \old(_off + wire_Control_kind_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Control_encode_kind_at(const wire_Control *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Control_tsize_nonneg((wire_Control *)m); */
	/*@ ghost _A0: ; */
	if (m->kind != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->kind));
	}
	return _off;
}

/*@ requires wire_Control_valid(m) && wire_Control_sized(m);
    requires _off + wire_Control_source_size(m) <= 0x7fffffffffffffff;
    requires wire_Control_source_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Control_source_size(m) - 1));
    requires wire_Control_bufsep(m, _buf, _off, _off + wire_Control_source_size(m) - 1);
    assigns _buf[_off .. _off + wire_Control_source_size(m) - 1];
    ensures \result == \old(_off + wire_Control_source_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Control_encode_source_at(const wire_Control *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Control_tsize_nonneg((wire_Control *)m); */
	/*@ ghost _A1: ; */
	if (m->source.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->source.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->source.data, m->source.len);
	}
	return _off;
}

/*@ requires wire_Control_valid(m) && wire_Control_sized(m);
    requires _off + wire_Control_sequence_size(m) <= 0x7fffffffffffffff;
    requires wire_Control_sequence_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Control_sequence_size(m) - 1));
    requires wire_Control_bufsep(m, _buf, _off, _off + wire_Control_sequence_size(m) - 1);
    assigns _buf[_off .. _off + wire_Control_sequence_size(m) - 1];
    ensures \result == \old(_off + wire_Control_sequence_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Control_encode_sequence_at(const wire_Control *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Control_tsize_nonneg((wire_Control *)m); */
	/*@ ghost _A2: ; */
	if (m->sequence != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 25u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->sequence);
	}
	return _off;
}

/*@ requires wire_Control_valid(m) && wire_Control_sized(m);
    requires _off + wire_Control_body_size(m) <= 0x7fffffffffffffff;
    requires wire_Control_body_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Control_body_size(m) - 1));
    requires wire_Control_bufsep(m, _buf, _off, _off + wire_Control_body_size(m) - 1);
    assigns _buf[_off .. _off + wire_Control_body_size(m) - 1];
    ensures \result == \old(_off + wire_Control_body_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Control_encode_body_at(const wire_Control *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Control_tsize_nonneg((wire_Control *)m); */
	/*@ ghost _A3: ; */
	if (m->body.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->body.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->body.data, m->body.len);
	}
	return _off;
}

/*@ requires wire_Control_valid(m) && wire_Control_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Control_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Control_encode_at(const wire_Control *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Control_tsize_nonneg((wire_Control *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Control_kind_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Control_encode_kind_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Control_kind_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Control_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Control_source_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Control_encode_source_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Control_source_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Control_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Control_sequence_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Control_encode_sequence_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Control_sequence_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Control_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Control_body_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Control_encode_body_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Control_body_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Control_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Control_valid(m) && wire_Control_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Control_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Control_encode(const wire_Control *m, struct gremlin_writer *w)
{
	w->offset = wire_Control_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Control_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	kind : 1;
		unsigned	source : 1;
		unsigned	sequence : 1;
		unsigned	body : 1;
	} _has;
	wire_ControlKind	kind;
	struct gremlin_bytes	source;
	uint64_t	sequence;
	struct gremlin_bytes	body;
} wire_Control_reader;

/*@ predicate wire_Control_reader_spans{L}(wire_Control_reader *r, uint8_t *s, integer n) =
      (r->_has.source ==> gremlin_span_at((uint8_t *)r->source.data, r->source.len, s, n)) &&
      (r->_has.body ==> gremlin_span_at((uint8_t *)r->body.data, r->body.len, s, n));
*/

/*@ predicate wire_Control_reader_ok{L}(wire_Control_reader *r, integer n) =
      r->src_len >= n &&
      wire_Control_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Control_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Control_reader_init(wire_Control_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Control_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Control_reader_spans: wire_Control_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 8u /* field 1, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->kind = (wire_ControlKind)(int32_t)(uint32_t)d.value;
			r->_has.kind = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->source.data = d.bytes.data;
			r->source.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->source.data, r->source.len, (uint8_t *)src, len); */
			r->_has.source = 1;
			continue;
		}
		if (t.value == 25u /* field 3, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->sequence = d.value;
			r->_has.sequence = true;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->body.data = d.bytes.data;
			r->body.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->body.data, r->body.len, (uint8_t *)src, len); */
			r->_has.body = 1;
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
    ensures r != \null && r->_has.kind ==> \result == r->kind;
    ensures !(r != \null && r->_has.kind) ==> \result == 0;
*/
static inline wire_ControlKind
wire_Control_reader_get_kind(const wire_Control_reader *r)
{
	if (r == NULL || !r->_has.kind) return 0;
	return r->kind;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.source ==> \result == r->source;
    ensures !(r != \null && r->_has.source) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Control_reader_get_source(const wire_Control_reader *r)
{
	if (r == NULL || !r->_has.source) return (struct gremlin_bytes){ NULL, 0 };
	return r->source;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sequence ==> \result == r->sequence;
    ensures !(r != \null && r->_has.sequence) ==> \result == 0;
*/
static inline uint64_t
wire_Control_reader_get_sequence(const wire_Control_reader *r)
{
	if (r == NULL || !r->_has.sequence) return 0;
	return r->sequence;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.body ==> \result == r->body;
    ensures !(r != \null && r->_has.body) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Control_reader_get_body(const wire_Control_reader *r)
{
	if (r == NULL || !r->_has.body) return (struct gremlin_bytes){ NULL, 0 };
	return r->body;
}

typedef struct wire_Ping {
	uint64_t	sent_ms;
	size_t	_size;
} wire_Ping;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Ping_cached_size(const wire_Ping *m)
{
	return m->_size;
}

/*@ axiomatic wire_Ping_tsize_ax {
    logic integer wire_Ping_sent_ms_size{L}(wire_Ping *m) =
      m->sent_ms != 0 ? 1 + 8 : 0;

    logic integer wire_Ping_tsize{L}(wire_Ping *m) =
      wire_Ping_sent_ms_size(m);

    predicate wire_Ping_own{L1,L2}(wire_Ping *m) =
      \at(m->sent_ms, L1) == \at(m->sent_ms, L2);

    predicate wire_Ping_nown{L1,L2}(wire_Ping *m) =
      \at(m->sent_ms, L1) == \at(m->sent_ms, L2);

    predicate wire_Ping_dsame{L1,L2}(wire_Ping *m) =
      wire_Ping_own{L1,L2}(m);

    predicate wire_Ping_csame{L1,L2}(wire_Ping *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Ping_sized{L}(wire_Ping *m) =
      m->_size == wire_Ping_tsize(m);

    predicate wire_Ping_valid{L}(wire_Ping *m) =
      \valid(m);

    predicate wire_Ping_bufsep{L}(wire_Ping *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m));

    lemma wire_Ping_sent_ms_size_frame{L1,L2}: \forall wire_Ping *m;
      wire_Ping_dsame{L1,L2}(m) ==> \at(wire_Ping_sent_ms_size(m), L1) == \at(wire_Ping_sent_ms_size(m), L2);

    lemma wire_Ping_tsize_frame{L1,L2}: \forall wire_Ping *m;
      wire_Ping_dsame{L1,L2}(m) ==> \at(wire_Ping_tsize(m), L1) == \at(wire_Ping_tsize(m), L2);

    lemma wire_Ping_sized_frame{L1,L2}: \forall wire_Ping *m;
      wire_Ping_dsame{L1,L2}(m) ==> wire_Ping_csame{L1,L2}(m) ==> wire_Ping_sized{L1}(m) ==> wire_Ping_sized{L2}(m);

    lemma wire_Ping_dsame_trans{L1,L2,L3}: \forall wire_Ping *m;
      wire_Ping_dsame{L1,L2}(m) ==> wire_Ping_dsame{L2,L3}(m) ==> wire_Ping_dsame{L1,L3}(m);

    lemma wire_Ping_bufsep_sub{L}: \forall wire_Ping *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Ping_bufsep(m, b, lo, hi) ==> wire_Ping_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Ping_valid(m);
     assigns \nothing;
     ensures wire_Ping_sent_ms_size(m) >= 0;
     ensures wire_Ping_tsize(m) >= 0;
  @/
  void wire_Ping_tsize_nonneg(wire_Ping *m)
  {
    /@ assert wire_Ping_sent_ms_size(m) >= 0; @/
  }
*/

/*@ requires wire_Ping_valid(m);
    requires wire_Ping_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Ping_tsize(m));
    ensures wire_Ping_sized(m);
    ensures wire_Ping_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Ping_size(const wire_Ping *m)
{
	size_t s = 0;
	/*@ ghost wire_Ping_tsize_nonneg((wire_Ping *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Ping_sent_ms_size(m), Pre) <= \at(wire_Ping_tsize(m), Pre); */
	if (m->sent_ms != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Ping_sent_ms_size(m), Pre); */
	/*@ assert s == \at(wire_Ping_tsize(m), Pre); */
	/*@ assert wire_Ping_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Ping *)m)->_size = s;
	/*@ assert \at(m->sent_ms, _Aw) == m->sent_ms; */
	/*@ assert wire_Ping_nown{_Aw,Here}((wire_Ping *)m); */
	/*@ assert wire_Ping_own{_Aw,Here}((wire_Ping *)m); */
	/*@ assert wire_Ping_dsame{_Aw,Here}(m); */
	/*@ assert wire_Ping_dsame{Pre,Here}(m); */
	/*@ assert wire_Ping_tsize(m) == \at(wire_Ping_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Ping_valid(m) && wire_Ping_sized(m);
    requires _off + wire_Ping_sent_ms_size(m) <= 0x7fffffffffffffff;
    requires wire_Ping_sent_ms_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Ping_sent_ms_size(m) - 1));
    requires wire_Ping_bufsep(m, _buf, _off, _off + wire_Ping_sent_ms_size(m) - 1);
    assigns _buf[_off .. _off + wire_Ping_sent_ms_size(m) - 1];
    ensures \result == \old(_off + wire_Ping_sent_ms_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Ping_encode_sent_ms_at(const wire_Ping *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Ping_tsize_nonneg((wire_Ping *)m); */
	/*@ ghost _A0: ; */
	if (m->sent_ms != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 9u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->sent_ms);
	}
	return _off;
}

/*@ requires wire_Ping_valid(m) && wire_Ping_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Ping_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Ping_encode_at(const wire_Ping *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Ping_tsize_nonneg((wire_Ping *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Ping_sent_ms_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Ping_encode_sent_ms_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Ping_sent_ms_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Ping_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Ping_valid(m) && wire_Ping_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Ping_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Ping_encode(const wire_Ping *m, struct gremlin_writer *w)
{
	w->offset = wire_Ping_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Ping_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	sent_ms : 1;
	} _has;
	uint64_t	sent_ms;
} wire_Ping_reader;

/*@ predicate wire_Ping_reader_ok{L}(wire_Ping_reader *r, integer n) =
      r->src_len >= n;
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Ping_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Ping_reader_init(wire_Ping_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Ping_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 9u /* field 1, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->sent_ms = d.value;
			r->_has.sent_ms = true;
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
    ensures r != \null && r->_has.sent_ms ==> \result == r->sent_ms;
    ensures !(r != \null && r->_has.sent_ms) ==> \result == 0;
*/
static inline uint64_t
wire_Ping_reader_get_sent_ms(const wire_Ping_reader *r)
{
	if (r == NULL || !r->_has.sent_ms) return 0;
	return r->sent_ms;
}

typedef struct wire_Advertisement {
	struct gremlin_bytes	relay;
	struct gremlin_bytes	udp;
	struct gremlin_bytes	tcp;
	size_t	_size;
} wire_Advertisement;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Advertisement_cached_size(const wire_Advertisement *m)
{
	return m->_size;
}

/*@ axiomatic wire_Advertisement_tsize_ax {
    logic integer wire_Advertisement_relay_size{L}(wire_Advertisement *m) =
      m->relay.len > 0 ? 1 + varint_size(m->relay.len) + m->relay.len : 0;

    logic integer wire_Advertisement_udp_size{L}(wire_Advertisement *m) =
      m->udp.len > 0 ? 1 + varint_size(m->udp.len) + m->udp.len : 0;

    logic integer wire_Advertisement_tcp_size{L}(wire_Advertisement *m) =
      m->tcp.len > 0 ? 1 + varint_size(m->tcp.len) + m->tcp.len : 0;

    logic integer wire_Advertisement_tsize{L}(wire_Advertisement *m) =
      wire_Advertisement_relay_size(m) +
      wire_Advertisement_udp_size(m) +
      wire_Advertisement_tcp_size(m);

    predicate wire_Advertisement_own{L1,L2}(wire_Advertisement *m) =
      \at(m->relay.len, L1) == \at(m->relay.len, L2) &&
      \at(m->relay.data, L1) == \at(m->relay.data, L2) &&
      \at(m->udp.len, L1) == \at(m->udp.len, L2) &&
      \at(m->udp.data, L1) == \at(m->udp.data, L2) &&
      \at(m->tcp.len, L1) == \at(m->tcp.len, L2) &&
      \at(m->tcp.data, L1) == \at(m->tcp.data, L2);

    predicate wire_Advertisement_nown{L1,L2}(wire_Advertisement *m) =
      \at(m->relay.len, L1) == \at(m->relay.len, L2) &&
      \at(m->relay.data, L1) == \at(m->relay.data, L2) &&
      \at(m->udp.len, L1) == \at(m->udp.len, L2) &&
      \at(m->udp.data, L1) == \at(m->udp.data, L2) &&
      \at(m->tcp.len, L1) == \at(m->tcp.len, L2) &&
      \at(m->tcp.data, L1) == \at(m->tcp.data, L2);

    predicate wire_Advertisement_dsame{L1,L2}(wire_Advertisement *m) =
      wire_Advertisement_own{L1,L2}(m);

    predicate wire_Advertisement_csame{L1,L2}(wire_Advertisement *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Advertisement_sized{L}(wire_Advertisement *m) =
      m->_size == wire_Advertisement_tsize(m);

    predicate wire_Advertisement_valid{L}(wire_Advertisement *m) =
      \valid(m) &&
      (m->relay.len == 0 || \valid_read(m->relay.data + (0 .. m->relay.len - 1))) &&
      (m->udp.len == 0 || \valid_read(m->udp.data + (0 .. m->udp.len - 1))) &&
      (m->tcp.len == 0 || \valid_read(m->tcp.data + (0 .. m->tcp.len - 1)));

    predicate wire_Advertisement_bufsep{L}(wire_Advertisement *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->relay.len == 0 || \separated(b + (lo .. hi), m->relay.data + (0 .. m->relay.len - 1))) &&
      (m->udp.len == 0 || \separated(b + (lo .. hi), m->udp.data + (0 .. m->udp.len - 1))) &&
      (m->tcp.len == 0 || \separated(b + (lo .. hi), m->tcp.data + (0 .. m->tcp.len - 1))));

    lemma wire_Advertisement_relay_size_frame{L1,L2}: \forall wire_Advertisement *m;
      wire_Advertisement_dsame{L1,L2}(m) ==> \at(wire_Advertisement_relay_size(m), L1) == \at(wire_Advertisement_relay_size(m), L2);

    lemma wire_Advertisement_udp_size_frame{L1,L2}: \forall wire_Advertisement *m;
      wire_Advertisement_dsame{L1,L2}(m) ==> \at(wire_Advertisement_udp_size(m), L1) == \at(wire_Advertisement_udp_size(m), L2);

    lemma wire_Advertisement_tcp_size_frame{L1,L2}: \forall wire_Advertisement *m;
      wire_Advertisement_dsame{L1,L2}(m) ==> \at(wire_Advertisement_tcp_size(m), L1) == \at(wire_Advertisement_tcp_size(m), L2);

    lemma wire_Advertisement_tsize_frame{L1,L2}: \forall wire_Advertisement *m;
      wire_Advertisement_dsame{L1,L2}(m) ==> \at(wire_Advertisement_tsize(m), L1) == \at(wire_Advertisement_tsize(m), L2);

    lemma wire_Advertisement_sized_frame{L1,L2}: \forall wire_Advertisement *m;
      wire_Advertisement_dsame{L1,L2}(m) ==> wire_Advertisement_csame{L1,L2}(m) ==> wire_Advertisement_sized{L1}(m) ==> wire_Advertisement_sized{L2}(m);

    lemma wire_Advertisement_dsame_trans{L1,L2,L3}: \forall wire_Advertisement *m;
      wire_Advertisement_dsame{L1,L2}(m) ==> wire_Advertisement_dsame{L2,L3}(m) ==> wire_Advertisement_dsame{L1,L3}(m);

    lemma wire_Advertisement_bufsep_sub{L}: \forall wire_Advertisement *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Advertisement_bufsep(m, b, lo, hi) ==> wire_Advertisement_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Advertisement_valid(m);
     assigns \nothing;
     ensures wire_Advertisement_relay_size(m) >= 0;
     ensures wire_Advertisement_udp_size(m) >= 0;
     ensures wire_Advertisement_tcp_size(m) >= 0;
     ensures wire_Advertisement_tsize(m) >= 0;
  @/
  void wire_Advertisement_tsize_nonneg(wire_Advertisement *m)
  {
    /@ assert wire_Advertisement_relay_size(m) >= 0; @/
    /@ assert wire_Advertisement_udp_size(m) >= 0; @/
    /@ assert wire_Advertisement_tcp_size(m) >= 0; @/
  }
*/

/*@ requires wire_Advertisement_valid(m);
    requires wire_Advertisement_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Advertisement_tsize(m));
    ensures wire_Advertisement_sized(m);
    ensures wire_Advertisement_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Advertisement_size(const wire_Advertisement *m)
{
	size_t s = 0;
	/*@ ghost wire_Advertisement_tsize_nonneg((wire_Advertisement *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Advertisement_relay_size(m), Pre) <= \at(wire_Advertisement_tsize(m), Pre); */
	if (m->relay.len > 0) {
		s += 1
		   + gremlin_varint_size(m->relay.len)
		   + m->relay.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Advertisement_relay_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Advertisement_udp_size(m), Pre) <= \at(wire_Advertisement_tsize(m), Pre); */
	if (m->udp.len > 0) {
		s += 1
		   + gremlin_varint_size(m->udp.len)
		   + m->udp.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Advertisement_udp_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Advertisement_tcp_size(m), Pre) <= \at(wire_Advertisement_tsize(m), Pre); */
	if (m->tcp.len > 0) {
		s += 1
		   + gremlin_varint_size(m->tcp.len)
		   + m->tcp.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Advertisement_tcp_size(m), Pre); */
	/*@ assert s == \at(wire_Advertisement_tsize(m), Pre); */
	/*@ assert wire_Advertisement_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Advertisement *)m)->_size = s;
	/*@ assert \at(m->relay.len, _Aw) == m->relay.len; */
	/*@ assert \at(m->udp.len, _Aw) == m->udp.len; */
	/*@ assert \at(m->tcp.len, _Aw) == m->tcp.len; */
	/*@ assert wire_Advertisement_nown{_Aw,Here}((wire_Advertisement *)m); */
	/*@ assert wire_Advertisement_own{_Aw,Here}((wire_Advertisement *)m); */
	/*@ assert wire_Advertisement_dsame{_Aw,Here}(m); */
	/*@ assert wire_Advertisement_dsame{Pre,Here}(m); */
	/*@ assert wire_Advertisement_tsize(m) == \at(wire_Advertisement_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Advertisement_valid(m) && wire_Advertisement_sized(m);
    requires _off + wire_Advertisement_relay_size(m) <= 0x7fffffffffffffff;
    requires wire_Advertisement_relay_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Advertisement_relay_size(m) - 1));
    requires wire_Advertisement_bufsep(m, _buf, _off, _off + wire_Advertisement_relay_size(m) - 1);
    assigns _buf[_off .. _off + wire_Advertisement_relay_size(m) - 1];
    ensures \result == \old(_off + wire_Advertisement_relay_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Advertisement_encode_relay_at(const wire_Advertisement *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Advertisement_tsize_nonneg((wire_Advertisement *)m); */
	/*@ ghost _A0: ; */
	if (m->relay.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->relay.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->relay.data, m->relay.len);
	}
	return _off;
}

/*@ requires wire_Advertisement_valid(m) && wire_Advertisement_sized(m);
    requires _off + wire_Advertisement_udp_size(m) <= 0x7fffffffffffffff;
    requires wire_Advertisement_udp_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Advertisement_udp_size(m) - 1));
    requires wire_Advertisement_bufsep(m, _buf, _off, _off + wire_Advertisement_udp_size(m) - 1);
    assigns _buf[_off .. _off + wire_Advertisement_udp_size(m) - 1];
    ensures \result == \old(_off + wire_Advertisement_udp_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Advertisement_encode_udp_at(const wire_Advertisement *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Advertisement_tsize_nonneg((wire_Advertisement *)m); */
	/*@ ghost _A1: ; */
	if (m->udp.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->udp.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->udp.data, m->udp.len);
	}
	return _off;
}

/*@ requires wire_Advertisement_valid(m) && wire_Advertisement_sized(m);
    requires _off + wire_Advertisement_tcp_size(m) <= 0x7fffffffffffffff;
    requires wire_Advertisement_tcp_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Advertisement_tcp_size(m) - 1));
    requires wire_Advertisement_bufsep(m, _buf, _off, _off + wire_Advertisement_tcp_size(m) - 1);
    assigns _buf[_off .. _off + wire_Advertisement_tcp_size(m) - 1];
    ensures \result == \old(_off + wire_Advertisement_tcp_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Advertisement_encode_tcp_at(const wire_Advertisement *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Advertisement_tsize_nonneg((wire_Advertisement *)m); */
	/*@ ghost _A2: ; */
	if (m->tcp.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->tcp.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->tcp.data, m->tcp.len);
	}
	return _off;
}

/*@ requires wire_Advertisement_valid(m) && wire_Advertisement_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Advertisement_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Advertisement_encode_at(const wire_Advertisement *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Advertisement_tsize_nonneg((wire_Advertisement *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Advertisement_relay_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Advertisement_encode_relay_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Advertisement_relay_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Advertisement_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Advertisement_udp_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Advertisement_encode_udp_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Advertisement_udp_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Advertisement_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Advertisement_tcp_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Advertisement_encode_tcp_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Advertisement_tcp_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Advertisement_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Advertisement_valid(m) && wire_Advertisement_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Advertisement_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Advertisement_encode(const wire_Advertisement *m, struct gremlin_writer *w)
{
	w->offset = wire_Advertisement_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Advertisement_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	relay : 1;
		unsigned	udp : 1;
		unsigned	tcp : 1;
	} _has;
	struct gremlin_bytes	relay;
	struct gremlin_bytes	udp;
	struct gremlin_bytes	tcp;
} wire_Advertisement_reader;

/*@ predicate wire_Advertisement_reader_spans{L}(wire_Advertisement_reader *r, uint8_t *s, integer n) =
      (r->_has.relay ==> gremlin_span_at((uint8_t *)r->relay.data, r->relay.len, s, n)) &&
      (r->_has.udp ==> gremlin_span_at((uint8_t *)r->udp.data, r->udp.len, s, n)) &&
      (r->_has.tcp ==> gremlin_span_at((uint8_t *)r->tcp.data, r->tcp.len, s, n));
*/

/*@ predicate wire_Advertisement_reader_ok{L}(wire_Advertisement_reader *r, integer n) =
      r->src_len >= n &&
      wire_Advertisement_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Advertisement_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Advertisement_reader_init(wire_Advertisement_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Advertisement_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Advertisement_reader_spans: wire_Advertisement_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->relay.data = d.bytes.data;
			r->relay.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->relay.data, r->relay.len, (uint8_t *)src, len); */
			r->_has.relay = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->udp.data = d.bytes.data;
			r->udp.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->udp.data, r->udp.len, (uint8_t *)src, len); */
			r->_has.udp = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->tcp.data = d.bytes.data;
			r->tcp.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->tcp.data, r->tcp.len, (uint8_t *)src, len); */
			r->_has.tcp = 1;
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
    ensures r != \null && r->_has.relay ==> \result == r->relay;
    ensures !(r != \null && r->_has.relay) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Advertisement_reader_get_relay(const wire_Advertisement_reader *r)
{
	if (r == NULL || !r->_has.relay) return (struct gremlin_bytes){ NULL, 0 };
	return r->relay;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.udp ==> \result == r->udp;
    ensures !(r != \null && r->_has.udp) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Advertisement_reader_get_udp(const wire_Advertisement_reader *r)
{
	if (r == NULL || !r->_has.udp) return (struct gremlin_bytes){ NULL, 0 };
	return r->udp;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.tcp ==> \result == r->tcp;
    ensures !(r != \null && r->_has.tcp) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Advertisement_reader_get_tcp(const wire_Advertisement_reader *r)
{
	if (r == NULL || !r->_has.tcp) return (struct gremlin_bytes){ NULL, 0 };
	return r->tcp;
}

typedef struct wire_Gossip {
	struct gremlin_bytes	*entries;
	size_t	entries_count;
	size_t	_size;
} wire_Gossip;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Gossip_cached_size(const wire_Gossip *m)
{
	return m->_size;
}

/*@ axiomatic wire_Gossip_entries_sum_ax {
    logic integer wire_Gossip_entries_sum{L}(wire_Gossip *m, integer n) =
      n <= 0 ? 0 :
      wire_Gossip_entries_sum(m, n - 1) + 1 + varint_size(m->entries[n - 1].len) + m->entries[n - 1].len;

    lemma wire_Gossip_entries_sum_frame{L1,L2}: \forall wire_Gossip *m, integer n; 0 <= n ==>
      \at(m->entries, L1) == \at(m->entries, L2) ==>
      (\forall integer k; 0 <= k < n ==> \at(m->entries[k].len, L1) == \at(m->entries[k].len, L2)) ==>
      \at(wire_Gossip_entries_sum(m, n), L1) == \at(wire_Gossip_entries_sum(m, n), L2);
  }
*/
/*@ \wp::strategy wire_Gossip_entries_sum_ind: \tactic("Wp.induction", \pattern(0 <= n), \select(n)); */
/*@ \wp::proof wire_Gossip_entries_sum_ind: wire_Gossip_entries_sum_frame; */

/*@ axiomatic wire_Gossip_tsize_ax {
    logic integer wire_Gossip_entries_size{L}(wire_Gossip *m) =
      wire_Gossip_entries_sum(m, m->entries_count);

    logic integer wire_Gossip_tsize{L}(wire_Gossip *m) =
      wire_Gossip_entries_size(m);

    predicate wire_Gossip_own{L1,L2}(wire_Gossip *m) =
      \at(m->entries, L1) == \at(m->entries, L2) && \at(m->entries_count, L1) == \at(m->entries_count, L2) &&
      (\forall integer k; 0 <= k < \at(m->entries_count, L1) ==>
         \at(m->entries[k].len, L1) == \at(m->entries[k].len, L2) && \at(m->entries[k].data, L1) == \at(m->entries[k].data, L2));

    predicate wire_Gossip_nown{L1,L2}(wire_Gossip *m) =
      \at(m->entries, L1) == \at(m->entries, L2) && \at(m->entries_count, L1) == \at(m->entries_count, L2);

    predicate wire_Gossip_dsame{L1,L2}(wire_Gossip *m) =
      wire_Gossip_own{L1,L2}(m);

    predicate wire_Gossip_csame{L1,L2}(wire_Gossip *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Gossip_sized{L}(wire_Gossip *m) =
      m->_size == wire_Gossip_tsize(m);

    predicate wire_Gossip_valid{L}(wire_Gossip *m) =
      \valid(m) &&
      (m->entries_count == 0 || \valid_read(m->entries + (0 .. m->entries_count - 1))) &&
      (\forall integer k; 0 <= k < m->entries_count ==>
         m->entries[k].len == 0 || \valid_read(m->entries[k].data + (0 .. m->entries[k].len - 1))) &&
      (m->entries_count == 0 || \separated(m, m->entries + (0 .. m->entries_count - 1)));

    predicate wire_Gossip_bufsep{L}(wire_Gossip *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->entries_count == 0 || \separated(b + (lo .. hi), m->entries + (0 .. m->entries_count - 1))) &&
      (\forall integer i; 0 <= i < m->entries_count ==> m->entries[i].len == 0 ||
         \separated(b + (lo .. hi), m->entries[i].data + (0 .. m->entries[i].len - 1))));

    lemma wire_Gossip_entries_size_frame{L1,L2}: \forall wire_Gossip *m;
      wire_Gossip_dsame{L1,L2}(m) ==> \at(wire_Gossip_entries_size(m), L1) == \at(wire_Gossip_entries_size(m), L2);

    lemma wire_Gossip_tsize_frame{L1,L2}: \forall wire_Gossip *m;
      wire_Gossip_dsame{L1,L2}(m) ==> \at(wire_Gossip_tsize(m), L1) == \at(wire_Gossip_tsize(m), L2);

    lemma wire_Gossip_sized_frame{L1,L2}: \forall wire_Gossip *m;
      wire_Gossip_dsame{L1,L2}(m) ==> wire_Gossip_csame{L1,L2}(m) ==> wire_Gossip_sized{L1}(m) ==> wire_Gossip_sized{L2}(m);

    lemma wire_Gossip_dsame_trans{L1,L2,L3}: \forall wire_Gossip *m;
      wire_Gossip_dsame{L1,L2}(m) ==> wire_Gossip_dsame{L2,L3}(m) ==> wire_Gossip_dsame{L1,L3}(m);

    lemma wire_Gossip_bufsep_sub{L}: \forall wire_Gossip *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Gossip_bufsep(m, b, lo, hi) ==> wire_Gossip_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Gossip_valid(m);
     assigns \nothing;
     ensures \forall integer j; 0 <= j <= m->entries_count ==>
               0 <= wire_Gossip_entries_sum(m, j) <= wire_Gossip_entries_sum(m, m->entries_count);
  @/
  void wire_Gossip_entries_mono(wire_Gossip *m)
  {
    size_t i = 0;
    /@ loop invariant 0 <= i <= m->entries_count;
       loop invariant \forall integer j; 0 <= j <= i ==> 0 <= wire_Gossip_entries_sum(m, j) <= wire_Gossip_entries_sum(m, i);
       loop assigns i;
       loop variant m->entries_count - i;
    @/
    while (i < m->entries_count) {
      i++;
    }
  }
*/

/*@ ghost
  /@ requires wire_Gossip_valid(m);
     assigns \nothing;
     ensures wire_Gossip_entries_size(m) >= 0;
     ensures \forall integer j; 0 <= j <= m->entries_count ==>
               0 <= wire_Gossip_entries_sum(m, j) <= wire_Gossip_entries_sum(m, m->entries_count);
     ensures wire_Gossip_tsize(m) >= 0;
  @/
  void wire_Gossip_tsize_nonneg(wire_Gossip *m)
  {
    wire_Gossip_entries_mono(m);
    /@ assert wire_Gossip_entries_size(m) >= 0; @/
  }
*/

/*@ requires wire_Gossip_valid(m);
    requires wire_Gossip_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Gossip_tsize(m));
    ensures wire_Gossip_sized(m);
    ensures wire_Gossip_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Gossip_size(const wire_Gossip *m)
{
	size_t s = 0;
	/*@ ghost wire_Gossip_tsize_nonneg((wire_Gossip *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Gossip_entries_size(m), Pre) <= \at(wire_Gossip_tsize(m), Pre); */
	/*@ loop invariant 0 <= _i <= m->entries_count;
	    loop invariant \forall integer k; k == _i ==> s == \at(s, _A0) + \at(wire_Gossip_entries_sum(m, k), Pre);
	    loop assigns _i, s;
	    loop variant m->entries_count - _i;
	*/
	for (size_t _i = 0; _i < m->entries_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->entries[k].len == \at(m->entries[k].len, Pre) &&
		      \at(wire_Gossip_entries_sum(m, k + 1), Pre) == \at(wire_Gossip_entries_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->entries[k].len, Pre)) + \at(m->entries[k].len, Pre) &&
		      \at(wire_Gossip_entries_sum(m, k + 1), Pre) <= \at(wire_Gossip_entries_sum(m, m->entries_count), Pre); */
		s += 1
		   + gremlin_varint_size(m->entries[_i].len)
		   + m->entries[_i].len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Gossip_entries_size(m), Pre); */
	/*@ assert s == \at(wire_Gossip_tsize(m), Pre); */
	/*@ assert wire_Gossip_dsame{Pre,Here}(m); */
	/*@ assert \forall integer q; 0 <= q < m->entries_count ==> &m->_size != &m->entries[q].len; */
	/*@ ghost _Aw: ; */
	((wire_Gossip *)m)->_size = s;
	/*@ assert \at(m->entries_count, _Aw) == m->entries_count; */
	/*@ assert wire_Gossip_nown{_Aw,Here}((wire_Gossip *)m); */
	/*@ assert \forall integer q; 0 <= q < \at(m->entries_count, _Aw) ==>
	      \at(m->entries[q].len, _Aw) == m->entries[q].len && \at(m->entries[q].data, _Aw) == m->entries[q].data; */
	/*@ assert wire_Gossip_own{_Aw,Here}((wire_Gossip *)m); */
	/*@ assert wire_Gossip_dsame{_Aw,Here}(m); */
	/*@ assert wire_Gossip_dsame{Pre,Here}(m); */
	/*@ assert wire_Gossip_tsize(m) == \at(wire_Gossip_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Gossip_valid(m) && wire_Gossip_sized(m);
    requires _off + wire_Gossip_entries_size(m) <= 0x7fffffffffffffff;
    requires wire_Gossip_entries_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Gossip_entries_size(m) - 1));
    requires wire_Gossip_bufsep(m, _buf, _off, _off + wire_Gossip_entries_size(m) - 1);
    assigns _buf[_off .. _off + wire_Gossip_entries_size(m) - 1];
    ensures \result == \old(_off + wire_Gossip_entries_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Gossip_encode_entries_at(const wire_Gossip *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Gossip_tsize_nonneg((wire_Gossip *)m); */
	/*@ ghost _A0: ; */
	/*@ loop invariant 0 <= _i <= m->entries_count;
	    loop invariant \forall integer k; k == _i ==> _off == \at(_off, _A0) + \at(wire_Gossip_entries_sum(m, k), Pre);
	    loop assigns _i, _off, _buf[\at(_off, _A0) .. \at(_off, _A0) + \at(wire_Gossip_entries_size(m), Pre) - 1];
	    loop variant m->entries_count - _i;
	*/
	for (size_t _i = 0; _i < m->entries_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->entries[k].len == \at(m->entries[k].len, Pre) &&
		      \at(wire_Gossip_entries_sum(m, k + 1), Pre) == \at(wire_Gossip_entries_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->entries[k].len, Pre)) + \at(m->entries[k].len, Pre) &&
		      \at(wire_Gossip_entries_sum(m, k + 1), Pre) <= \at(wire_Gossip_entries_sum(m, m->entries_count), Pre); */
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->entries[_i].len);
		_off = gremlin_write_bytes_at(_buf, _off, m->entries[_i].data, m->entries[_i].len);
	}
	return _off;
}

/*@ requires wire_Gossip_valid(m) && wire_Gossip_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Gossip_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Gossip_encode_at(const wire_Gossip *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Gossip_tsize_nonneg((wire_Gossip *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Gossip_entries_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Gossip_encode_entries_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Gossip_entries_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Gossip_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Gossip_valid(m) && wire_Gossip_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Gossip_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Gossip_encode(const wire_Gossip *m, struct gremlin_writer *w)
{
	w->offset = wire_Gossip_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Gossip_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	entries : 1;
	} _has;
	size_t	entries_count;
	size_t	entries_first_offset;
} wire_Gossip_reader;

/*@ predicate wire_Gossip_reader_ok{L}(wire_Gossip_reader *r, integer n) =
      r->src_len >= n &&
      r->entries_count <= n &&
      (r->entries_count > 0 ==> r->entries_first_offset < n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Gossip_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Gossip_reader_init(wire_Gossip_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Gossip_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant count_entries: r->entries_count <= offset && (r->entries_count > 0 ==> r->entries_first_offset < offset);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX, repeated */) {
			if (r->entries_count == 0) {
				r->entries_first_offset = offset;
			}
			r->entries_count++;
			r->_has.entries = 1;
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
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

typedef struct wire_Gossip_reader_entries_iter {
	const uint8_t	*src;
	size_t		 src_len;
	size_t		 offset;
	size_t		 count_remaining;
} wire_Gossip_reader_entries_iter;

/*@ predicate wire_Gossip_reader_entries_iter_ok(wire_Gossip_reader_entries_iter it) =
      it.offset <= it.src_len &&
      (it.src_len == 0 || \valid_read(it.src + (0 .. it.src_len - 1)));
*/

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null ==> \result == r->entries_count;
    ensures r == \null ==> \result == 0;
*/
static inline size_t
wire_Gossip_reader_entries_count(const wire_Gossip_reader *r)
{
	if (r == NULL) return 0;
	return r->entries_count;
}

/*@ requires r == \null || (\valid_read(r) && wire_Gossip_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))));
    assigns \nothing;
    ensures wire_Gossip_reader_entries_iter_ok(\result);
    ensures r != \null && r->entries_count > 0 ==>
              \result.src == r->src && \result.src_len == r->src_len &&
              \result.count_remaining == r->entries_count;
    ensures r == \null || r->entries_count == 0 ==>
              \result.src_len == 0 && \result.count_remaining == 0;
*/
static inline wire_Gossip_reader_entries_iter
wire_Gossip_reader_entries_begin(const wire_Gossip_reader *r)
{
	wire_Gossip_reader_entries_iter it = {0};
	if (r == NULL || r->entries_count == 0) return it;
	it.src = r->src;
	it.src_len = r->src_len;
	it.offset = r->entries_first_offset;
	it.count_remaining = r->entries_count;
	return it;
}

/*@ requires \valid(it) && \valid(out);
    requires wire_Gossip_reader_entries_iter_ok(*it);
    requires \separated(it, out, it->src + (0 .. it->src_len - 1));
    assigns *it, *out;
    ensures wire_Gossip_reader_entries_iter_ok(*it);
    ensures it->src == \old(it->src) && it->src_len == \old(it->src_len);
    ensures \old(it->count_remaining) > 0 && \result == GREMLIN_OK ==>
              it->count_remaining == \old(it->count_remaining) - 1;
    ensures \result == GREMLIN_OK ==>
              out->len == 0 || gremlin_span_in(*out, (uint8_t *)it->src, it->src_len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Gossip_reader_entries_next(wire_Gossip_reader_entries_iter *it, struct gremlin_bytes *out)
{
	if (it->count_remaining == 0) {
		out->data = NULL; out->len = 0;
		return GREMLIN_OK;
	}
	struct gremlin_bytes_decode_result d =
		gremlin_bytes_decode(it->src + it->offset, it->src_len - it->offset);
	if (d.error != GREMLIN_OK) return d.error;
	*out = d.bytes;
	it->offset += d.consumed;
	it->count_remaining--;
	/*@ loop invariant it->offset <= it->src_len;
	    loop assigns it->offset;
	    loop variant it->src_len - it->offset;
	*/
	while (it->count_remaining > 0 && it->offset < it->src_len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(it->src + it->offset, it->src_len - it->offset);
		if (t.error != GREMLIN_OK) return t.error;
		it->offset += t.consumed;
		if (t.value == 10u) break;
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		struct gremlin_skip_result sk =
			gremlin_skip_data(it->src + it->offset, it->src_len - it->offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		it->offset += sk.consumed;
	}
	return GREMLIN_OK;
}

typedef struct wire_Part {
	uint64_t	id;
	uint32_t	index;
	uint32_t	total;
	struct gremlin_bytes	owner;
	uint32_t	ttl;
	struct gremlin_bytes	destination;
	struct gremlin_bytes	payload;
	size_t	_size;
} wire_Part;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Part_cached_size(const wire_Part *m)
{
	return m->_size;
}

/*@ axiomatic wire_Part_tsize_ax {
    logic integer wire_Part_id_size{L}(wire_Part *m) =
      m->id != 0 ? 1 + 8 : 0;

    logic integer wire_Part_index_size{L}(wire_Part *m) =
      m->index != 0 ? 1 + varint_size(m->index) : 0;

    logic integer wire_Part_total_size{L}(wire_Part *m) =
      m->total != 0 ? 1 + varint_size(m->total) : 0;

    logic integer wire_Part_owner_size{L}(wire_Part *m) =
      m->owner.len > 0 ? 1 + varint_size(m->owner.len) + m->owner.len : 0;

    logic integer wire_Part_ttl_size{L}(wire_Part *m) =
      m->ttl != 0 ? 1 + varint_size(m->ttl) : 0;

    logic integer wire_Part_destination_size{L}(wire_Part *m) =
      m->destination.len > 0 ? 1 + varint_size(m->destination.len) + m->destination.len : 0;

    logic integer wire_Part_payload_size{L}(wire_Part *m) =
      m->payload.len > 0 ? 1 + varint_size(m->payload.len) + m->payload.len : 0;

    logic integer wire_Part_tsize{L}(wire_Part *m) =
      wire_Part_id_size(m) +
      wire_Part_index_size(m) +
      wire_Part_total_size(m) +
      wire_Part_owner_size(m) +
      wire_Part_ttl_size(m) +
      wire_Part_destination_size(m) +
      wire_Part_payload_size(m);

    predicate wire_Part_own{L1,L2}(wire_Part *m) =
      \at(m->id, L1) == \at(m->id, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->total, L1) == \at(m->total, L2) &&
      \at(m->owner.len, L1) == \at(m->owner.len, L2) &&
      \at(m->owner.data, L1) == \at(m->owner.data, L2) &&
      \at(m->ttl, L1) == \at(m->ttl, L2) &&
      \at(m->destination.len, L1) == \at(m->destination.len, L2) &&
      \at(m->destination.data, L1) == \at(m->destination.data, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_Part_nown{L1,L2}(wire_Part *m) =
      \at(m->id, L1) == \at(m->id, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->total, L1) == \at(m->total, L2) &&
      \at(m->owner.len, L1) == \at(m->owner.len, L2) &&
      \at(m->owner.data, L1) == \at(m->owner.data, L2) &&
      \at(m->ttl, L1) == \at(m->ttl, L2) &&
      \at(m->destination.len, L1) == \at(m->destination.len, L2) &&
      \at(m->destination.data, L1) == \at(m->destination.data, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_Part_dsame{L1,L2}(wire_Part *m) =
      wire_Part_own{L1,L2}(m);

    predicate wire_Part_csame{L1,L2}(wire_Part *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Part_sized{L}(wire_Part *m) =
      m->_size == wire_Part_tsize(m);

    predicate wire_Part_valid{L}(wire_Part *m) =
      \valid(m) &&
      (m->owner.len == 0 || \valid_read(m->owner.data + (0 .. m->owner.len - 1))) &&
      (m->destination.len == 0 || \valid_read(m->destination.data + (0 .. m->destination.len - 1))) &&
      (m->payload.len == 0 || \valid_read(m->payload.data + (0 .. m->payload.len - 1)));

    predicate wire_Part_bufsep{L}(wire_Part *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->owner.len == 0 || \separated(b + (lo .. hi), m->owner.data + (0 .. m->owner.len - 1))) &&
      (m->destination.len == 0 || \separated(b + (lo .. hi), m->destination.data + (0 .. m->destination.len - 1))) &&
      (m->payload.len == 0 || \separated(b + (lo .. hi), m->payload.data + (0 .. m->payload.len - 1))));

    lemma wire_Part_id_size_frame{L1,L2}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> \at(wire_Part_id_size(m), L1) == \at(wire_Part_id_size(m), L2);

    lemma wire_Part_index_size_frame{L1,L2}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> \at(wire_Part_index_size(m), L1) == \at(wire_Part_index_size(m), L2);

    lemma wire_Part_total_size_frame{L1,L2}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> \at(wire_Part_total_size(m), L1) == \at(wire_Part_total_size(m), L2);

    lemma wire_Part_owner_size_frame{L1,L2}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> \at(wire_Part_owner_size(m), L1) == \at(wire_Part_owner_size(m), L2);

    lemma wire_Part_ttl_size_frame{L1,L2}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> \at(wire_Part_ttl_size(m), L1) == \at(wire_Part_ttl_size(m), L2);

    lemma wire_Part_destination_size_frame{L1,L2}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> \at(wire_Part_destination_size(m), L1) == \at(wire_Part_destination_size(m), L2);

    lemma wire_Part_payload_size_frame{L1,L2}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> \at(wire_Part_payload_size(m), L1) == \at(wire_Part_payload_size(m), L2);

    lemma wire_Part_tsize_frame{L1,L2}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> \at(wire_Part_tsize(m), L1) == \at(wire_Part_tsize(m), L2);

    lemma wire_Part_sized_frame{L1,L2}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> wire_Part_csame{L1,L2}(m) ==> wire_Part_sized{L1}(m) ==> wire_Part_sized{L2}(m);

    lemma wire_Part_dsame_trans{L1,L2,L3}: \forall wire_Part *m;
      wire_Part_dsame{L1,L2}(m) ==> wire_Part_dsame{L2,L3}(m) ==> wire_Part_dsame{L1,L3}(m);

    lemma wire_Part_bufsep_sub{L}: \forall wire_Part *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Part_bufsep(m, b, lo, hi) ==> wire_Part_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Part_valid(m);
     assigns \nothing;
     ensures wire_Part_id_size(m) >= 0;
     ensures wire_Part_index_size(m) >= 0;
     ensures wire_Part_total_size(m) >= 0;
     ensures wire_Part_owner_size(m) >= 0;
     ensures wire_Part_ttl_size(m) >= 0;
     ensures wire_Part_destination_size(m) >= 0;
     ensures wire_Part_payload_size(m) >= 0;
     ensures wire_Part_tsize(m) >= 0;
  @/
  void wire_Part_tsize_nonneg(wire_Part *m)
  {
    /@ assert wire_Part_id_size(m) >= 0; @/
    /@ assert wire_Part_index_size(m) >= 0; @/
    /@ assert wire_Part_total_size(m) >= 0; @/
    /@ assert wire_Part_owner_size(m) >= 0; @/
    /@ assert wire_Part_ttl_size(m) >= 0; @/
    /@ assert wire_Part_destination_size(m) >= 0; @/
    /@ assert wire_Part_payload_size(m) >= 0; @/
  }
*/

/*@ requires wire_Part_valid(m);
    requires wire_Part_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Part_tsize(m));
    ensures wire_Part_sized(m);
    ensures wire_Part_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Part_size(const wire_Part *m)
{
	size_t s = 0;
	/*@ ghost wire_Part_tsize_nonneg((wire_Part *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Part_id_size(m), Pre) <= \at(wire_Part_tsize(m), Pre); */
	if (m->id != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Part_id_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Part_index_size(m), Pre) <= \at(wire_Part_tsize(m), Pre); */
	if (m->index != 0) {
		s += 1 + gremlin_varint32_size(m->index);
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Part_index_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Part_total_size(m), Pre) <= \at(wire_Part_tsize(m), Pre); */
	if (m->total != 0) {
		s += 1 + gremlin_varint32_size(m->total);
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Part_total_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Part_owner_size(m), Pre) <= \at(wire_Part_tsize(m), Pre); */
	if (m->owner.len > 0) {
		s += 1
		   + gremlin_varint_size(m->owner.len)
		   + m->owner.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Part_owner_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Part_ttl_size(m), Pre) <= \at(wire_Part_tsize(m), Pre); */
	if (m->ttl != 0) {
		s += 1 + gremlin_varint32_size(m->ttl);
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Part_ttl_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_Part_destination_size(m), Pre) <= \at(wire_Part_tsize(m), Pre); */
	if (m->destination.len > 0) {
		s += 1
		   + gremlin_varint_size(m->destination.len)
		   + m->destination.len;
	}
	/*@ assert s == \at(s, _A5) + \at(wire_Part_destination_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(wire_Part_payload_size(m), Pre) <= \at(wire_Part_tsize(m), Pre); */
	if (m->payload.len > 0) {
		s += 1
		   + gremlin_varint_size(m->payload.len)
		   + m->payload.len;
	}
	/*@ assert s == \at(s, _A6) + \at(wire_Part_payload_size(m), Pre); */
	/*@ assert s == \at(wire_Part_tsize(m), Pre); */
	/*@ assert wire_Part_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Part *)m)->_size = s;
	/*@ assert \at(m->id, _Aw) == m->id; */
	/*@ assert \at(m->owner.len, _Aw) == m->owner.len; */
	/*@ assert \at(m->destination.len, _Aw) == m->destination.len; */
	/*@ assert \at(m->payload.len, _Aw) == m->payload.len; */
	/*@ assert wire_Part_nown{_Aw,Here}((wire_Part *)m); */
	/*@ assert wire_Part_own{_Aw,Here}((wire_Part *)m); */
	/*@ assert wire_Part_dsame{_Aw,Here}(m); */
	/*@ assert wire_Part_dsame{Pre,Here}(m); */
	/*@ assert wire_Part_tsize(m) == \at(wire_Part_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Part_valid(m) && wire_Part_sized(m);
    requires _off + wire_Part_id_size(m) <= 0x7fffffffffffffff;
    requires wire_Part_id_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Part_id_size(m) - 1));
    requires wire_Part_bufsep(m, _buf, _off, _off + wire_Part_id_size(m) - 1);
    assigns _buf[_off .. _off + wire_Part_id_size(m) - 1];
    ensures \result == \old(_off + wire_Part_id_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Part_encode_id_at(const wire_Part *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Part_tsize_nonneg((wire_Part *)m); */
	/*@ ghost _A0: ; */
	if (m->id != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 9u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->id);
	}
	return _off;
}

/*@ requires wire_Part_valid(m) && wire_Part_sized(m);
    requires _off + wire_Part_index_size(m) <= 0x7fffffffffffffff;
    requires wire_Part_index_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Part_index_size(m) - 1));
    requires wire_Part_bufsep(m, _buf, _off, _off + wire_Part_index_size(m) - 1);
    assigns _buf[_off .. _off + wire_Part_index_size(m) - 1];
    ensures \result == \old(_off + wire_Part_index_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Part_encode_index_at(const wire_Part *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Part_tsize_nonneg((wire_Part *)m); */
	/*@ ghost _A1: ; */
	if (m->index != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->index);
	}
	return _off;
}

/*@ requires wire_Part_valid(m) && wire_Part_sized(m);
    requires _off + wire_Part_total_size(m) <= 0x7fffffffffffffff;
    requires wire_Part_total_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Part_total_size(m) - 1));
    requires wire_Part_bufsep(m, _buf, _off, _off + wire_Part_total_size(m) - 1);
    assigns _buf[_off .. _off + wire_Part_total_size(m) - 1];
    ensures \result == \old(_off + wire_Part_total_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Part_encode_total_at(const wire_Part *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Part_tsize_nonneg((wire_Part *)m); */
	/*@ ghost _A2: ; */
	if (m->total != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->total);
	}
	return _off;
}

/*@ requires wire_Part_valid(m) && wire_Part_sized(m);
    requires _off + wire_Part_owner_size(m) <= 0x7fffffffffffffff;
    requires wire_Part_owner_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Part_owner_size(m) - 1));
    requires wire_Part_bufsep(m, _buf, _off, _off + wire_Part_owner_size(m) - 1);
    assigns _buf[_off .. _off + wire_Part_owner_size(m) - 1];
    ensures \result == \old(_off + wire_Part_owner_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Part_encode_owner_at(const wire_Part *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Part_tsize_nonneg((wire_Part *)m); */
	/*@ ghost _A3: ; */
	if (m->owner.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->owner.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->owner.data, m->owner.len);
	}
	return _off;
}

/*@ requires wire_Part_valid(m) && wire_Part_sized(m);
    requires _off + wire_Part_ttl_size(m) <= 0x7fffffffffffffff;
    requires wire_Part_ttl_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Part_ttl_size(m) - 1));
    requires wire_Part_bufsep(m, _buf, _off, _off + wire_Part_ttl_size(m) - 1);
    assigns _buf[_off .. _off + wire_Part_ttl_size(m) - 1];
    ensures \result == \old(_off + wire_Part_ttl_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Part_encode_ttl_at(const wire_Part *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Part_tsize_nonneg((wire_Part *)m); */
	/*@ ghost _A4: ; */
	if (m->ttl != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 40u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->ttl);
	}
	return _off;
}

/*@ requires wire_Part_valid(m) && wire_Part_sized(m);
    requires _off + wire_Part_destination_size(m) <= 0x7fffffffffffffff;
    requires wire_Part_destination_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Part_destination_size(m) - 1));
    requires wire_Part_bufsep(m, _buf, _off, _off + wire_Part_destination_size(m) - 1);
    assigns _buf[_off .. _off + wire_Part_destination_size(m) - 1];
    ensures \result == \old(_off + wire_Part_destination_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Part_encode_destination_at(const wire_Part *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Part_tsize_nonneg((wire_Part *)m); */
	/*@ ghost _A5: ; */
	if (m->destination.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->destination.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->destination.data, m->destination.len);
	}
	return _off;
}

/*@ requires wire_Part_valid(m) && wire_Part_sized(m);
    requires _off + wire_Part_payload_size(m) <= 0x7fffffffffffffff;
    requires wire_Part_payload_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Part_payload_size(m) - 1));
    requires wire_Part_bufsep(m, _buf, _off, _off + wire_Part_payload_size(m) - 1);
    assigns _buf[_off .. _off + wire_Part_payload_size(m) - 1];
    ensures \result == \old(_off + wire_Part_payload_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Part_encode_payload_at(const wire_Part *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Part_tsize_nonneg((wire_Part *)m); */
	/*@ ghost _A6: ; */
	if (m->payload.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 58u);
		_off = gremlin_varint_encode_at(_buf, _off, m->payload.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->payload.data, m->payload.len);
	}
	return _off;
}

/*@ requires wire_Part_valid(m) && wire_Part_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Part_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Part_encode_at(const wire_Part *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Part_tsize_nonneg((wire_Part *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Part_id_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Part_encode_id_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Part_id_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Part_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Part_index_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Part_encode_index_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Part_index_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Part_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Part_total_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Part_encode_total_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Part_total_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Part_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Part_owner_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Part_encode_owner_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Part_owner_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Part_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Part_ttl_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Part_encode_ttl_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Part_ttl_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_Part_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Part_destination_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Part_encode_destination_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_Part_destination_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert wire_Part_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Part_payload_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Part_encode_payload_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(wire_Part_payload_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Part_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Part_valid(m) && wire_Part_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Part_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Part_encode(const wire_Part *m, struct gremlin_writer *w)
{
	w->offset = wire_Part_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Part_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	id : 1;
		unsigned	index : 1;
		unsigned	total : 1;
		unsigned	owner : 1;
		unsigned	ttl : 1;
		unsigned	destination : 1;
		unsigned	payload : 1;
	} _has;
	uint64_t	id;
	uint32_t	index;
	uint32_t	total;
	struct gremlin_bytes	owner;
	uint32_t	ttl;
	struct gremlin_bytes	destination;
	struct gremlin_bytes	payload;
} wire_Part_reader;

/*@ predicate wire_Part_reader_spans{L}(wire_Part_reader *r, uint8_t *s, integer n) =
      (r->_has.owner ==> gremlin_span_at((uint8_t *)r->owner.data, r->owner.len, s, n)) &&
      (r->_has.destination ==> gremlin_span_at((uint8_t *)r->destination.data, r->destination.len, s, n)) &&
      (r->_has.payload ==> gremlin_span_at((uint8_t *)r->payload.data, r->payload.len, s, n));
*/

/*@ predicate wire_Part_reader_ok{L}(wire_Part_reader *r, integer n) =
      r->src_len >= n &&
      wire_Part_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Part_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Part_reader_init(wire_Part_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Part_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Part_reader_spans: wire_Part_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 9u /* field 1, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->id = d.value;
			r->_has.id = true;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->index = d.value;
			r->_has.index = true;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->total = d.value;
			r->_has.total = true;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->owner.data = d.bytes.data;
			r->owner.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->owner.data, r->owner.len, (uint8_t *)src, len); */
			r->_has.owner = 1;
			continue;
		}
		if (t.value == 40u /* field 5, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->ttl = d.value;
			r->_has.ttl = true;
			continue;
		}
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->destination.data = d.bytes.data;
			r->destination.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->destination.data, r->destination.len, (uint8_t *)src, len); */
			r->_has.destination = 1;
			continue;
		}
		if (t.value == 58u /* field 7, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->payload.data = d.bytes.data;
			r->payload.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->payload.data, r->payload.len, (uint8_t *)src, len); */
			r->_has.payload = 1;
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
    ensures r != \null && r->_has.id ==> \result == r->id;
    ensures !(r != \null && r->_has.id) ==> \result == 0;
*/
static inline uint64_t
wire_Part_reader_get_id(const wire_Part_reader *r)
{
	if (r == NULL || !r->_has.id) return 0;
	return r->id;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.index ==> \result == r->index;
    ensures !(r != \null && r->_has.index) ==> \result == 0;
*/
static inline uint32_t
wire_Part_reader_get_index(const wire_Part_reader *r)
{
	if (r == NULL || !r->_has.index) return 0;
	return r->index;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.total ==> \result == r->total;
    ensures !(r != \null && r->_has.total) ==> \result == 0;
*/
static inline uint32_t
wire_Part_reader_get_total(const wire_Part_reader *r)
{
	if (r == NULL || !r->_has.total) return 0;
	return r->total;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.owner ==> \result == r->owner;
    ensures !(r != \null && r->_has.owner) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Part_reader_get_owner(const wire_Part_reader *r)
{
	if (r == NULL || !r->_has.owner) return (struct gremlin_bytes){ NULL, 0 };
	return r->owner;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.ttl ==> \result == r->ttl;
    ensures !(r != \null && r->_has.ttl) ==> \result == 0;
*/
static inline uint32_t
wire_Part_reader_get_ttl(const wire_Part_reader *r)
{
	if (r == NULL || !r->_has.ttl) return 0;
	return r->ttl;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.destination ==> \result == r->destination;
    ensures !(r != \null && r->_has.destination) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Part_reader_get_destination(const wire_Part_reader *r)
{
	if (r == NULL || !r->_has.destination) return (struct gremlin_bytes){ NULL, 0 };
	return r->destination;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.payload ==> \result == r->payload;
    ensures !(r != \null && r->_has.payload) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Part_reader_get_payload(const wire_Part_reader *r)
{
	if (r == NULL || !r->_has.payload) return (struct gremlin_bytes){ NULL, 0 };
	return r->payload;
}

typedef struct wire_Edge {
	struct gremlin_bytes	relay;
	uint32_t	cost;
	size_t	_size;
} wire_Edge;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Edge_cached_size(const wire_Edge *m)
{
	return m->_size;
}

/*@ axiomatic wire_Edge_tsize_ax {
    logic integer wire_Edge_relay_size{L}(wire_Edge *m) =
      m->relay.len > 0 ? 1 + varint_size(m->relay.len) + m->relay.len : 0;

    logic integer wire_Edge_cost_size{L}(wire_Edge *m) =
      m->cost != 0 ? 1 + varint_size(m->cost) : 0;

    logic integer wire_Edge_tsize{L}(wire_Edge *m) =
      wire_Edge_relay_size(m) +
      wire_Edge_cost_size(m);

    predicate wire_Edge_own{L1,L2}(wire_Edge *m) =
      \at(m->relay.len, L1) == \at(m->relay.len, L2) &&
      \at(m->relay.data, L1) == \at(m->relay.data, L2) &&
      \at(m->cost, L1) == \at(m->cost, L2);

    predicate wire_Edge_nown{L1,L2}(wire_Edge *m) =
      \at(m->relay.len, L1) == \at(m->relay.len, L2) &&
      \at(m->relay.data, L1) == \at(m->relay.data, L2) &&
      \at(m->cost, L1) == \at(m->cost, L2);

    predicate wire_Edge_dsame{L1,L2}(wire_Edge *m) =
      wire_Edge_own{L1,L2}(m);

    predicate wire_Edge_csame{L1,L2}(wire_Edge *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Edge_sized{L}(wire_Edge *m) =
      m->_size == wire_Edge_tsize(m);

    predicate wire_Edge_valid{L}(wire_Edge *m) =
      \valid(m) &&
      (m->relay.len == 0 || \valid_read(m->relay.data + (0 .. m->relay.len - 1)));

    predicate wire_Edge_bufsep{L}(wire_Edge *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->relay.len == 0 || \separated(b + (lo .. hi), m->relay.data + (0 .. m->relay.len - 1))));

    lemma wire_Edge_relay_size_frame{L1,L2}: \forall wire_Edge *m;
      wire_Edge_dsame{L1,L2}(m) ==> \at(wire_Edge_relay_size(m), L1) == \at(wire_Edge_relay_size(m), L2);

    lemma wire_Edge_cost_size_frame{L1,L2}: \forall wire_Edge *m;
      wire_Edge_dsame{L1,L2}(m) ==> \at(wire_Edge_cost_size(m), L1) == \at(wire_Edge_cost_size(m), L2);

    lemma wire_Edge_tsize_frame{L1,L2}: \forall wire_Edge *m;
      wire_Edge_dsame{L1,L2}(m) ==> \at(wire_Edge_tsize(m), L1) == \at(wire_Edge_tsize(m), L2);

    lemma wire_Edge_sized_frame{L1,L2}: \forall wire_Edge *m;
      wire_Edge_dsame{L1,L2}(m) ==> wire_Edge_csame{L1,L2}(m) ==> wire_Edge_sized{L1}(m) ==> wire_Edge_sized{L2}(m);

    lemma wire_Edge_dsame_trans{L1,L2,L3}: \forall wire_Edge *m;
      wire_Edge_dsame{L1,L2}(m) ==> wire_Edge_dsame{L2,L3}(m) ==> wire_Edge_dsame{L1,L3}(m);

    lemma wire_Edge_bufsep_sub{L}: \forall wire_Edge *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Edge_bufsep(m, b, lo, hi) ==> wire_Edge_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Edge_valid(m);
     assigns \nothing;
     ensures wire_Edge_relay_size(m) >= 0;
     ensures wire_Edge_cost_size(m) >= 0;
     ensures wire_Edge_tsize(m) >= 0;
  @/
  void wire_Edge_tsize_nonneg(wire_Edge *m)
  {
    /@ assert wire_Edge_relay_size(m) >= 0; @/
    /@ assert wire_Edge_cost_size(m) >= 0; @/
  }
*/

/*@ requires wire_Edge_valid(m);
    requires wire_Edge_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Edge_tsize(m));
    ensures wire_Edge_sized(m);
    ensures wire_Edge_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Edge_size(const wire_Edge *m)
{
	size_t s = 0;
	/*@ ghost wire_Edge_tsize_nonneg((wire_Edge *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Edge_relay_size(m), Pre) <= \at(wire_Edge_tsize(m), Pre); */
	if (m->relay.len > 0) {
		s += 1
		   + gremlin_varint_size(m->relay.len)
		   + m->relay.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Edge_relay_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Edge_cost_size(m), Pre) <= \at(wire_Edge_tsize(m), Pre); */
	if (m->cost != 0) {
		s += 1 + gremlin_varint32_size(m->cost);
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Edge_cost_size(m), Pre); */
	/*@ assert s == \at(wire_Edge_tsize(m), Pre); */
	/*@ assert wire_Edge_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Edge *)m)->_size = s;
	/*@ assert \at(m->relay.len, _Aw) == m->relay.len; */
	/*@ assert wire_Edge_nown{_Aw,Here}((wire_Edge *)m); */
	/*@ assert wire_Edge_own{_Aw,Here}((wire_Edge *)m); */
	/*@ assert wire_Edge_dsame{_Aw,Here}(m); */
	/*@ assert wire_Edge_dsame{Pre,Here}(m); */
	/*@ assert wire_Edge_tsize(m) == \at(wire_Edge_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Edge_valid(m) && wire_Edge_sized(m);
    requires _off + wire_Edge_relay_size(m) <= 0x7fffffffffffffff;
    requires wire_Edge_relay_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Edge_relay_size(m) - 1));
    requires wire_Edge_bufsep(m, _buf, _off, _off + wire_Edge_relay_size(m) - 1);
    assigns _buf[_off .. _off + wire_Edge_relay_size(m) - 1];
    ensures \result == \old(_off + wire_Edge_relay_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Edge_encode_relay_at(const wire_Edge *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Edge_tsize_nonneg((wire_Edge *)m); */
	/*@ ghost _A0: ; */
	if (m->relay.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->relay.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->relay.data, m->relay.len);
	}
	return _off;
}

/*@ requires wire_Edge_valid(m) && wire_Edge_sized(m);
    requires _off + wire_Edge_cost_size(m) <= 0x7fffffffffffffff;
    requires wire_Edge_cost_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Edge_cost_size(m) - 1));
    requires wire_Edge_bufsep(m, _buf, _off, _off + wire_Edge_cost_size(m) - 1);
    assigns _buf[_off .. _off + wire_Edge_cost_size(m) - 1];
    ensures \result == \old(_off + wire_Edge_cost_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Edge_encode_cost_at(const wire_Edge *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Edge_tsize_nonneg((wire_Edge *)m); */
	/*@ ghost _A1: ; */
	if (m->cost != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->cost);
	}
	return _off;
}

/*@ requires wire_Edge_valid(m) && wire_Edge_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Edge_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Edge_encode_at(const wire_Edge *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Edge_tsize_nonneg((wire_Edge *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Edge_relay_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Edge_encode_relay_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Edge_relay_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Edge_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Edge_cost_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Edge_encode_cost_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Edge_cost_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Edge_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Edge_valid(m) && wire_Edge_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Edge_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Edge_encode(const wire_Edge *m, struct gremlin_writer *w)
{
	w->offset = wire_Edge_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Edge_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	relay : 1;
		unsigned	cost : 1;
	} _has;
	struct gremlin_bytes	relay;
	uint32_t	cost;
} wire_Edge_reader;

/*@ predicate wire_Edge_reader_spans{L}(wire_Edge_reader *r, uint8_t *s, integer n) =
      (r->_has.relay ==> gremlin_span_at((uint8_t *)r->relay.data, r->relay.len, s, n));
*/

/*@ predicate wire_Edge_reader_ok{L}(wire_Edge_reader *r, integer n) =
      r->src_len >= n &&
      wire_Edge_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Edge_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Edge_reader_init(wire_Edge_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Edge_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Edge_reader_spans: wire_Edge_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->relay.data = d.bytes.data;
			r->relay.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->relay.data, r->relay.len, (uint8_t *)src, len); */
			r->_has.relay = 1;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->cost = d.value;
			r->_has.cost = true;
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
    ensures r != \null && r->_has.relay ==> \result == r->relay;
    ensures !(r != \null && r->_has.relay) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Edge_reader_get_relay(const wire_Edge_reader *r)
{
	if (r == NULL || !r->_has.relay) return (struct gremlin_bytes){ NULL, 0 };
	return r->relay;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.cost ==> \result == r->cost;
    ensures !(r != \null && r->_has.cost) ==> \result == 0;
*/
static inline uint32_t
wire_Edge_reader_get_cost(const wire_Edge_reader *r)
{
	if (r == NULL || !r->_has.cost) return 0;
	return r->cost;
}

typedef struct wire_LinkState {
	struct gremlin_bytes	domain;
	struct gremlin_bytes	origin;
	uint64_t	sequence;
	struct gremlin_bytes	udp;
	struct gremlin_bytes	tcp;
	struct gremlin_bytes	*neighbors;
	size_t	neighbors_count;
	size_t	_size;
} wire_LinkState;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_LinkState_cached_size(const wire_LinkState *m)
{
	return m->_size;
}

/*@ axiomatic wire_LinkState_neighbors_sum_ax {
    logic integer wire_LinkState_neighbors_sum{L}(wire_LinkState *m, integer n) =
      n <= 0 ? 0 :
      wire_LinkState_neighbors_sum(m, n - 1) + 1 + varint_size(m->neighbors[n - 1].len) + m->neighbors[n - 1].len;

    lemma wire_LinkState_neighbors_sum_frame{L1,L2}: \forall wire_LinkState *m, integer n; 0 <= n ==>
      \at(m->neighbors, L1) == \at(m->neighbors, L2) ==>
      (\forall integer k; 0 <= k < n ==> \at(m->neighbors[k].len, L1) == \at(m->neighbors[k].len, L2)) ==>
      \at(wire_LinkState_neighbors_sum(m, n), L1) == \at(wire_LinkState_neighbors_sum(m, n), L2);
  }
*/
/*@ \wp::strategy wire_LinkState_neighbors_sum_ind: \tactic("Wp.induction", \pattern(0 <= n), \select(n)); */
/*@ \wp::proof wire_LinkState_neighbors_sum_ind: wire_LinkState_neighbors_sum_frame; */

/*@ axiomatic wire_LinkState_tsize_ax {
    logic integer wire_LinkState_domain_size{L}(wire_LinkState *m) =
      m->domain.len > 0 ? 1 + varint_size(m->domain.len) + m->domain.len : 0;

    logic integer wire_LinkState_origin_size{L}(wire_LinkState *m) =
      m->origin.len > 0 ? 1 + varint_size(m->origin.len) + m->origin.len : 0;

    logic integer wire_LinkState_sequence_size{L}(wire_LinkState *m) =
      m->sequence != 0 ? 1 + 8 : 0;

    logic integer wire_LinkState_udp_size{L}(wire_LinkState *m) =
      m->udp.len > 0 ? 1 + varint_size(m->udp.len) + m->udp.len : 0;

    logic integer wire_LinkState_tcp_size{L}(wire_LinkState *m) =
      m->tcp.len > 0 ? 1 + varint_size(m->tcp.len) + m->tcp.len : 0;

    logic integer wire_LinkState_neighbors_size{L}(wire_LinkState *m) =
      wire_LinkState_neighbors_sum(m, m->neighbors_count);

    logic integer wire_LinkState_tsize{L}(wire_LinkState *m) =
      wire_LinkState_domain_size(m) +
      wire_LinkState_origin_size(m) +
      wire_LinkState_sequence_size(m) +
      wire_LinkState_udp_size(m) +
      wire_LinkState_tcp_size(m) +
      wire_LinkState_neighbors_size(m);

    predicate wire_LinkState_own{L1,L2}(wire_LinkState *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->origin.len, L1) == \at(m->origin.len, L2) &&
      \at(m->origin.data, L1) == \at(m->origin.data, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2) &&
      \at(m->udp.len, L1) == \at(m->udp.len, L2) &&
      \at(m->udp.data, L1) == \at(m->udp.data, L2) &&
      \at(m->tcp.len, L1) == \at(m->tcp.len, L2) &&
      \at(m->tcp.data, L1) == \at(m->tcp.data, L2) &&
      \at(m->neighbors, L1) == \at(m->neighbors, L2) && \at(m->neighbors_count, L1) == \at(m->neighbors_count, L2) &&
      (\forall integer k; 0 <= k < \at(m->neighbors_count, L1) ==>
         \at(m->neighbors[k].len, L1) == \at(m->neighbors[k].len, L2) && \at(m->neighbors[k].data, L1) == \at(m->neighbors[k].data, L2));

    predicate wire_LinkState_nown{L1,L2}(wire_LinkState *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->origin.len, L1) == \at(m->origin.len, L2) &&
      \at(m->origin.data, L1) == \at(m->origin.data, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2) &&
      \at(m->udp.len, L1) == \at(m->udp.len, L2) &&
      \at(m->udp.data, L1) == \at(m->udp.data, L2) &&
      \at(m->tcp.len, L1) == \at(m->tcp.len, L2) &&
      \at(m->tcp.data, L1) == \at(m->tcp.data, L2) &&
      \at(m->neighbors, L1) == \at(m->neighbors, L2) && \at(m->neighbors_count, L1) == \at(m->neighbors_count, L2);

    predicate wire_LinkState_dsame{L1,L2}(wire_LinkState *m) =
      wire_LinkState_own{L1,L2}(m);

    predicate wire_LinkState_csame{L1,L2}(wire_LinkState *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_LinkState_sized{L}(wire_LinkState *m) =
      m->_size == wire_LinkState_tsize(m);

    predicate wire_LinkState_valid{L}(wire_LinkState *m) =
      \valid(m) &&
      (m->domain.len == 0 || \valid_read(m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->origin.len == 0 || \valid_read(m->origin.data + (0 .. m->origin.len - 1))) &&
      (m->udp.len == 0 || \valid_read(m->udp.data + (0 .. m->udp.len - 1))) &&
      (m->tcp.len == 0 || \valid_read(m->tcp.data + (0 .. m->tcp.len - 1))) &&
      (m->neighbors_count == 0 || \valid_read(m->neighbors + (0 .. m->neighbors_count - 1))) &&
      (\forall integer k; 0 <= k < m->neighbors_count ==>
         m->neighbors[k].len == 0 || \valid_read(m->neighbors[k].data + (0 .. m->neighbors[k].len - 1))) &&
      (m->neighbors_count == 0 || \separated(m, m->neighbors + (0 .. m->neighbors_count - 1)));

    predicate wire_LinkState_bufsep{L}(wire_LinkState *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->domain.len == 0 || \separated(b + (lo .. hi), m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->origin.len == 0 || \separated(b + (lo .. hi), m->origin.data + (0 .. m->origin.len - 1))) &&
      (m->udp.len == 0 || \separated(b + (lo .. hi), m->udp.data + (0 .. m->udp.len - 1))) &&
      (m->tcp.len == 0 || \separated(b + (lo .. hi), m->tcp.data + (0 .. m->tcp.len - 1))) &&
      (m->neighbors_count == 0 || \separated(b + (lo .. hi), m->neighbors + (0 .. m->neighbors_count - 1))) &&
      (\forall integer i; 0 <= i < m->neighbors_count ==> m->neighbors[i].len == 0 ||
         \separated(b + (lo .. hi), m->neighbors[i].data + (0 .. m->neighbors[i].len - 1))));

    lemma wire_LinkState_domain_size_frame{L1,L2}: \forall wire_LinkState *m;
      wire_LinkState_dsame{L1,L2}(m) ==> \at(wire_LinkState_domain_size(m), L1) == \at(wire_LinkState_domain_size(m), L2);

    lemma wire_LinkState_origin_size_frame{L1,L2}: \forall wire_LinkState *m;
      wire_LinkState_dsame{L1,L2}(m) ==> \at(wire_LinkState_origin_size(m), L1) == \at(wire_LinkState_origin_size(m), L2);

    lemma wire_LinkState_sequence_size_frame{L1,L2}: \forall wire_LinkState *m;
      wire_LinkState_dsame{L1,L2}(m) ==> \at(wire_LinkState_sequence_size(m), L1) == \at(wire_LinkState_sequence_size(m), L2);

    lemma wire_LinkState_udp_size_frame{L1,L2}: \forall wire_LinkState *m;
      wire_LinkState_dsame{L1,L2}(m) ==> \at(wire_LinkState_udp_size(m), L1) == \at(wire_LinkState_udp_size(m), L2);

    lemma wire_LinkState_tcp_size_frame{L1,L2}: \forall wire_LinkState *m;
      wire_LinkState_dsame{L1,L2}(m) ==> \at(wire_LinkState_tcp_size(m), L1) == \at(wire_LinkState_tcp_size(m), L2);

    lemma wire_LinkState_neighbors_size_frame{L1,L2}: \forall wire_LinkState *m;
      wire_LinkState_dsame{L1,L2}(m) ==> \at(wire_LinkState_neighbors_size(m), L1) == \at(wire_LinkState_neighbors_size(m), L2);

    lemma wire_LinkState_tsize_frame{L1,L2}: \forall wire_LinkState *m;
      wire_LinkState_dsame{L1,L2}(m) ==> \at(wire_LinkState_tsize(m), L1) == \at(wire_LinkState_tsize(m), L2);

    lemma wire_LinkState_sized_frame{L1,L2}: \forall wire_LinkState *m;
      wire_LinkState_dsame{L1,L2}(m) ==> wire_LinkState_csame{L1,L2}(m) ==> wire_LinkState_sized{L1}(m) ==> wire_LinkState_sized{L2}(m);

    lemma wire_LinkState_dsame_trans{L1,L2,L3}: \forall wire_LinkState *m;
      wire_LinkState_dsame{L1,L2}(m) ==> wire_LinkState_dsame{L2,L3}(m) ==> wire_LinkState_dsame{L1,L3}(m);

    lemma wire_LinkState_bufsep_sub{L}: \forall wire_LinkState *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_LinkState_bufsep(m, b, lo, hi) ==> wire_LinkState_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_LinkState_valid(m);
     assigns \nothing;
     ensures \forall integer j; 0 <= j <= m->neighbors_count ==>
               0 <= wire_LinkState_neighbors_sum(m, j) <= wire_LinkState_neighbors_sum(m, m->neighbors_count);
  @/
  void wire_LinkState_neighbors_mono(wire_LinkState *m)
  {
    size_t i = 0;
    /@ loop invariant 0 <= i <= m->neighbors_count;
       loop invariant \forall integer j; 0 <= j <= i ==> 0 <= wire_LinkState_neighbors_sum(m, j) <= wire_LinkState_neighbors_sum(m, i);
       loop assigns i;
       loop variant m->neighbors_count - i;
    @/
    while (i < m->neighbors_count) {
      i++;
    }
  }
*/

/*@ ghost
  /@ requires wire_LinkState_valid(m);
     assigns \nothing;
     ensures wire_LinkState_domain_size(m) >= 0;
     ensures wire_LinkState_origin_size(m) >= 0;
     ensures wire_LinkState_sequence_size(m) >= 0;
     ensures wire_LinkState_udp_size(m) >= 0;
     ensures wire_LinkState_tcp_size(m) >= 0;
     ensures wire_LinkState_neighbors_size(m) >= 0;
     ensures \forall integer j; 0 <= j <= m->neighbors_count ==>
               0 <= wire_LinkState_neighbors_sum(m, j) <= wire_LinkState_neighbors_sum(m, m->neighbors_count);
     ensures wire_LinkState_tsize(m) >= 0;
  @/
  void wire_LinkState_tsize_nonneg(wire_LinkState *m)
  {
    wire_LinkState_neighbors_mono(m);
    /@ assert wire_LinkState_domain_size(m) >= 0; @/
    /@ assert wire_LinkState_origin_size(m) >= 0; @/
    /@ assert wire_LinkState_sequence_size(m) >= 0; @/
    /@ assert wire_LinkState_udp_size(m) >= 0; @/
    /@ assert wire_LinkState_tcp_size(m) >= 0; @/
    /@ assert wire_LinkState_neighbors_size(m) >= 0; @/
  }
*/

/*@ requires wire_LinkState_valid(m);
    requires wire_LinkState_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_LinkState_tsize(m));
    ensures wire_LinkState_sized(m);
    ensures wire_LinkState_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_LinkState_size(const wire_LinkState *m)
{
	size_t s = 0;
	/*@ ghost wire_LinkState_tsize_nonneg((wire_LinkState *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_LinkState_domain_size(m), Pre) <= \at(wire_LinkState_tsize(m), Pre); */
	if (m->domain.len > 0) {
		s += 1
		   + gremlin_varint_size(m->domain.len)
		   + m->domain.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_LinkState_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_LinkState_origin_size(m), Pre) <= \at(wire_LinkState_tsize(m), Pre); */
	if (m->origin.len > 0) {
		s += 1
		   + gremlin_varint_size(m->origin.len)
		   + m->origin.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_LinkState_origin_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_LinkState_sequence_size(m), Pre) <= \at(wire_LinkState_tsize(m), Pre); */
	if (m->sequence != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_LinkState_sequence_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_LinkState_udp_size(m), Pre) <= \at(wire_LinkState_tsize(m), Pre); */
	if (m->udp.len > 0) {
		s += 1
		   + gremlin_varint_size(m->udp.len)
		   + m->udp.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_LinkState_udp_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_LinkState_tcp_size(m), Pre) <= \at(wire_LinkState_tsize(m), Pre); */
	if (m->tcp.len > 0) {
		s += 1
		   + gremlin_varint_size(m->tcp.len)
		   + m->tcp.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_LinkState_tcp_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_LinkState_neighbors_size(m), Pre) <= \at(wire_LinkState_tsize(m), Pre); */
	/*@ loop invariant 0 <= _i <= m->neighbors_count;
	    loop invariant \forall integer k; k == _i ==> s == \at(s, _A5) + \at(wire_LinkState_neighbors_sum(m, k), Pre);
	    loop assigns _i, s;
	    loop variant m->neighbors_count - _i;
	*/
	for (size_t _i = 0; _i < m->neighbors_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->neighbors[k].len == \at(m->neighbors[k].len, Pre) &&
		      \at(wire_LinkState_neighbors_sum(m, k + 1), Pre) == \at(wire_LinkState_neighbors_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->neighbors[k].len, Pre)) + \at(m->neighbors[k].len, Pre) &&
		      \at(wire_LinkState_neighbors_sum(m, k + 1), Pre) <= \at(wire_LinkState_neighbors_sum(m, m->neighbors_count), Pre); */
		s += 1
		   + gremlin_varint_size(m->neighbors[_i].len)
		   + m->neighbors[_i].len;
	}
	/*@ assert s == \at(s, _A5) + \at(wire_LinkState_neighbors_size(m), Pre); */
	/*@ assert s == \at(wire_LinkState_tsize(m), Pre); */
	/*@ assert wire_LinkState_dsame{Pre,Here}(m); */
	/*@ assert \forall integer q; 0 <= q < m->neighbors_count ==> &m->_size != &m->neighbors[q].len; */
	/*@ ghost _Aw: ; */
	((wire_LinkState *)m)->_size = s;
	/*@ assert \at(m->domain.len, _Aw) == m->domain.len; */
	/*@ assert \at(m->origin.len, _Aw) == m->origin.len; */
	/*@ assert \at(m->sequence, _Aw) == m->sequence; */
	/*@ assert \at(m->udp.len, _Aw) == m->udp.len; */
	/*@ assert \at(m->tcp.len, _Aw) == m->tcp.len; */
	/*@ assert \at(m->neighbors_count, _Aw) == m->neighbors_count; */
	/*@ assert wire_LinkState_nown{_Aw,Here}((wire_LinkState *)m); */
	/*@ assert \forall integer q; 0 <= q < \at(m->neighbors_count, _Aw) ==>
	      \at(m->neighbors[q].len, _Aw) == m->neighbors[q].len && \at(m->neighbors[q].data, _Aw) == m->neighbors[q].data; */
	/*@ assert wire_LinkState_own{_Aw,Here}((wire_LinkState *)m); */
	/*@ assert wire_LinkState_dsame{_Aw,Here}(m); */
	/*@ assert wire_LinkState_dsame{Pre,Here}(m); */
	/*@ assert wire_LinkState_tsize(m) == \at(wire_LinkState_tsize(m), Pre); */
	return s;
}

/*@ requires wire_LinkState_valid(m) && wire_LinkState_sized(m);
    requires _off + wire_LinkState_domain_size(m) <= 0x7fffffffffffffff;
    requires wire_LinkState_domain_size(m) == 0 || \valid(_buf + (_off .. _off + wire_LinkState_domain_size(m) - 1));
    requires wire_LinkState_bufsep(m, _buf, _off, _off + wire_LinkState_domain_size(m) - 1);
    assigns _buf[_off .. _off + wire_LinkState_domain_size(m) - 1];
    ensures \result == \old(_off + wire_LinkState_domain_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_LinkState_encode_domain_at(const wire_LinkState *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_LinkState_tsize_nonneg((wire_LinkState *)m); */
	/*@ ghost _A0: ; */
	if (m->domain.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->domain.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->domain.data, m->domain.len);
	}
	return _off;
}

/*@ requires wire_LinkState_valid(m) && wire_LinkState_sized(m);
    requires _off + wire_LinkState_origin_size(m) <= 0x7fffffffffffffff;
    requires wire_LinkState_origin_size(m) == 0 || \valid(_buf + (_off .. _off + wire_LinkState_origin_size(m) - 1));
    requires wire_LinkState_bufsep(m, _buf, _off, _off + wire_LinkState_origin_size(m) - 1);
    assigns _buf[_off .. _off + wire_LinkState_origin_size(m) - 1];
    ensures \result == \old(_off + wire_LinkState_origin_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_LinkState_encode_origin_at(const wire_LinkState *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_LinkState_tsize_nonneg((wire_LinkState *)m); */
	/*@ ghost _A1: ; */
	if (m->origin.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->origin.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->origin.data, m->origin.len);
	}
	return _off;
}

/*@ requires wire_LinkState_valid(m) && wire_LinkState_sized(m);
    requires _off + wire_LinkState_sequence_size(m) <= 0x7fffffffffffffff;
    requires wire_LinkState_sequence_size(m) == 0 || \valid(_buf + (_off .. _off + wire_LinkState_sequence_size(m) - 1));
    requires wire_LinkState_bufsep(m, _buf, _off, _off + wire_LinkState_sequence_size(m) - 1);
    assigns _buf[_off .. _off + wire_LinkState_sequence_size(m) - 1];
    ensures \result == \old(_off + wire_LinkState_sequence_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_LinkState_encode_sequence_at(const wire_LinkState *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_LinkState_tsize_nonneg((wire_LinkState *)m); */
	/*@ ghost _A2: ; */
	if (m->sequence != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 25u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->sequence);
	}
	return _off;
}

/*@ requires wire_LinkState_valid(m) && wire_LinkState_sized(m);
    requires _off + wire_LinkState_udp_size(m) <= 0x7fffffffffffffff;
    requires wire_LinkState_udp_size(m) == 0 || \valid(_buf + (_off .. _off + wire_LinkState_udp_size(m) - 1));
    requires wire_LinkState_bufsep(m, _buf, _off, _off + wire_LinkState_udp_size(m) - 1);
    assigns _buf[_off .. _off + wire_LinkState_udp_size(m) - 1];
    ensures \result == \old(_off + wire_LinkState_udp_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_LinkState_encode_udp_at(const wire_LinkState *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_LinkState_tsize_nonneg((wire_LinkState *)m); */
	/*@ ghost _A3: ; */
	if (m->udp.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->udp.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->udp.data, m->udp.len);
	}
	return _off;
}

/*@ requires wire_LinkState_valid(m) && wire_LinkState_sized(m);
    requires _off + wire_LinkState_tcp_size(m) <= 0x7fffffffffffffff;
    requires wire_LinkState_tcp_size(m) == 0 || \valid(_buf + (_off .. _off + wire_LinkState_tcp_size(m) - 1));
    requires wire_LinkState_bufsep(m, _buf, _off, _off + wire_LinkState_tcp_size(m) - 1);
    assigns _buf[_off .. _off + wire_LinkState_tcp_size(m) - 1];
    ensures \result == \old(_off + wire_LinkState_tcp_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_LinkState_encode_tcp_at(const wire_LinkState *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_LinkState_tsize_nonneg((wire_LinkState *)m); */
	/*@ ghost _A4: ; */
	if (m->tcp.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->tcp.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->tcp.data, m->tcp.len);
	}
	return _off;
}

/*@ requires wire_LinkState_valid(m) && wire_LinkState_sized(m);
    requires _off + wire_LinkState_neighbors_size(m) <= 0x7fffffffffffffff;
    requires wire_LinkState_neighbors_size(m) == 0 || \valid(_buf + (_off .. _off + wire_LinkState_neighbors_size(m) - 1));
    requires wire_LinkState_bufsep(m, _buf, _off, _off + wire_LinkState_neighbors_size(m) - 1);
    assigns _buf[_off .. _off + wire_LinkState_neighbors_size(m) - 1];
    ensures \result == \old(_off + wire_LinkState_neighbors_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_LinkState_encode_neighbors_at(const wire_LinkState *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_LinkState_tsize_nonneg((wire_LinkState *)m); */
	/*@ ghost _A5: ; */
	/*@ loop invariant 0 <= _i <= m->neighbors_count;
	    loop invariant \forall integer k; k == _i ==> _off == \at(_off, _A5) + \at(wire_LinkState_neighbors_sum(m, k), Pre);
	    loop assigns _i, _off, _buf[\at(_off, _A5) .. \at(_off, _A5) + \at(wire_LinkState_neighbors_size(m), Pre) - 1];
	    loop variant m->neighbors_count - _i;
	*/
	for (size_t _i = 0; _i < m->neighbors_count; _i++) {
		/*@ assert \forall integer k; k == _i ==>
		      m->neighbors[k].len == \at(m->neighbors[k].len, Pre) &&
		      \at(wire_LinkState_neighbors_sum(m, k + 1), Pre) == \at(wire_LinkState_neighbors_sum(m, k), Pre) + 1 +
		        varint_size(\at(m->neighbors[k].len, Pre)) + \at(m->neighbors[k].len, Pre) &&
		      \at(wire_LinkState_neighbors_sum(m, k + 1), Pre) <= \at(wire_LinkState_neighbors_sum(m, m->neighbors_count), Pre); */
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->neighbors[_i].len);
		_off = gremlin_write_bytes_at(_buf, _off, m->neighbors[_i].data, m->neighbors[_i].len);
	}
	return _off;
}

/*@ requires wire_LinkState_valid(m) && wire_LinkState_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_LinkState_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_LinkState_encode_at(const wire_LinkState *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_LinkState_tsize_nonneg((wire_LinkState *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_LinkState_domain_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_LinkState_encode_domain_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_LinkState_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_LinkState_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_LinkState_origin_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_LinkState_encode_origin_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_LinkState_origin_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_LinkState_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_LinkState_sequence_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_LinkState_encode_sequence_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_LinkState_sequence_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_LinkState_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_LinkState_udp_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_LinkState_encode_udp_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_LinkState_udp_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_LinkState_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_LinkState_tcp_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_LinkState_encode_tcp_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_LinkState_tcp_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_LinkState_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_LinkState_neighbors_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_LinkState_encode_neighbors_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_LinkState_neighbors_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_LinkState_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_LinkState_valid(m) && wire_LinkState_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_LinkState_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_LinkState_encode(const wire_LinkState *m, struct gremlin_writer *w)
{
	w->offset = wire_LinkState_encode_at(m, w->buf, w->offset);
}

typedef struct wire_LinkState_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	domain : 1;
		unsigned	origin : 1;
		unsigned	sequence : 1;
		unsigned	udp : 1;
		unsigned	tcp : 1;
		unsigned	neighbors : 1;
	} _has;
	struct gremlin_bytes	domain;
	struct gremlin_bytes	origin;
	uint64_t	sequence;
	struct gremlin_bytes	udp;
	struct gremlin_bytes	tcp;
	size_t	neighbors_count;
	size_t	neighbors_first_offset;
} wire_LinkState_reader;

/*@ predicate wire_LinkState_reader_spans{L}(wire_LinkState_reader *r, uint8_t *s, integer n) =
      (r->_has.domain ==> gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, s, n)) &&
      (r->_has.origin ==> gremlin_span_at((uint8_t *)r->origin.data, r->origin.len, s, n)) &&
      (r->_has.udp ==> gremlin_span_at((uint8_t *)r->udp.data, r->udp.len, s, n)) &&
      (r->_has.tcp ==> gremlin_span_at((uint8_t *)r->tcp.data, r->tcp.len, s, n));
*/

/*@ predicate wire_LinkState_reader_ok{L}(wire_LinkState_reader *r, integer n) =
      r->src_len >= n &&
      wire_LinkState_reader_spans(r, (uint8_t *)r->src, n) &&
      r->neighbors_count <= n &&
      (r->neighbors_count > 0 ==> r->neighbors_first_offset < n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_LinkState_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_LinkState_reader_init(wire_LinkState_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_LinkState_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_LinkState_reader_spans: wire_LinkState_reader_spans(r, (uint8_t *)src, len);
	    loop invariant count_neighbors: r->neighbors_count <= offset && (r->neighbors_count > 0 ==> r->neighbors_first_offset < offset);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->domain.data = d.bytes.data;
			r->domain.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, (uint8_t *)src, len); */
			r->_has.domain = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->origin.data = d.bytes.data;
			r->origin.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->origin.data, r->origin.len, (uint8_t *)src, len); */
			r->_has.origin = 1;
			continue;
		}
		if (t.value == 25u /* field 3, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->sequence = d.value;
			r->_has.sequence = true;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->udp.data = d.bytes.data;
			r->udp.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->udp.data, r->udp.len, (uint8_t *)src, len); */
			r->_has.udp = 1;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->tcp.data = d.bytes.data;
			r->tcp.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->tcp.data, r->tcp.len, (uint8_t *)src, len); */
			r->_has.tcp = 1;
			continue;
		}
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX, repeated */) {
			if (r->neighbors_count == 0) {
				r->neighbors_first_offset = offset;
			}
			r->neighbors_count++;
			r->_has.neighbors = 1;
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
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
    ensures r != \null && r->_has.domain ==> \result == r->domain;
    ensures !(r != \null && r->_has.domain) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_LinkState_reader_get_domain(const wire_LinkState_reader *r)
{
	if (r == NULL || !r->_has.domain) return (struct gremlin_bytes){ NULL, 0 };
	return r->domain;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.origin ==> \result == r->origin;
    ensures !(r != \null && r->_has.origin) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_LinkState_reader_get_origin(const wire_LinkState_reader *r)
{
	if (r == NULL || !r->_has.origin) return (struct gremlin_bytes){ NULL, 0 };
	return r->origin;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sequence ==> \result == r->sequence;
    ensures !(r != \null && r->_has.sequence) ==> \result == 0;
*/
static inline uint64_t
wire_LinkState_reader_get_sequence(const wire_LinkState_reader *r)
{
	if (r == NULL || !r->_has.sequence) return 0;
	return r->sequence;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.udp ==> \result == r->udp;
    ensures !(r != \null && r->_has.udp) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_LinkState_reader_get_udp(const wire_LinkState_reader *r)
{
	if (r == NULL || !r->_has.udp) return (struct gremlin_bytes){ NULL, 0 };
	return r->udp;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.tcp ==> \result == r->tcp;
    ensures !(r != \null && r->_has.tcp) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_LinkState_reader_get_tcp(const wire_LinkState_reader *r)
{
	if (r == NULL || !r->_has.tcp) return (struct gremlin_bytes){ NULL, 0 };
	return r->tcp;
}

typedef struct wire_LinkState_reader_neighbors_iter {
	const uint8_t	*src;
	size_t		 src_len;
	size_t		 offset;
	size_t		 count_remaining;
} wire_LinkState_reader_neighbors_iter;

/*@ predicate wire_LinkState_reader_neighbors_iter_ok(wire_LinkState_reader_neighbors_iter it) =
      it.offset <= it.src_len &&
      (it.src_len == 0 || \valid_read(it.src + (0 .. it.src_len - 1)));
*/

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null ==> \result == r->neighbors_count;
    ensures r == \null ==> \result == 0;
*/
static inline size_t
wire_LinkState_reader_neighbors_count(const wire_LinkState_reader *r)
{
	if (r == NULL) return 0;
	return r->neighbors_count;
}

/*@ requires r == \null || (\valid_read(r) && wire_LinkState_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))));
    assigns \nothing;
    ensures wire_LinkState_reader_neighbors_iter_ok(\result);
    ensures r != \null && r->neighbors_count > 0 ==>
              \result.src == r->src && \result.src_len == r->src_len &&
              \result.count_remaining == r->neighbors_count;
    ensures r == \null || r->neighbors_count == 0 ==>
              \result.src_len == 0 && \result.count_remaining == 0;
*/
static inline wire_LinkState_reader_neighbors_iter
wire_LinkState_reader_neighbors_begin(const wire_LinkState_reader *r)
{
	wire_LinkState_reader_neighbors_iter it = {0};
	if (r == NULL || r->neighbors_count == 0) return it;
	it.src = r->src;
	it.src_len = r->src_len;
	it.offset = r->neighbors_first_offset;
	it.count_remaining = r->neighbors_count;
	return it;
}

/*@ requires \valid(it) && \valid(out);
    requires wire_LinkState_reader_neighbors_iter_ok(*it);
    requires \separated(it, out, it->src + (0 .. it->src_len - 1));
    assigns *it, *out;
    ensures wire_LinkState_reader_neighbors_iter_ok(*it);
    ensures it->src == \old(it->src) && it->src_len == \old(it->src_len);
    ensures \old(it->count_remaining) > 0 && \result == GREMLIN_OK ==>
              it->count_remaining == \old(it->count_remaining) - 1;
    ensures \result == GREMLIN_OK ==>
              out->len == 0 || gremlin_span_in(*out, (uint8_t *)it->src, it->src_len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_LinkState_reader_neighbors_next(wire_LinkState_reader_neighbors_iter *it, struct gremlin_bytes *out)
{
	if (it->count_remaining == 0) {
		out->data = NULL; out->len = 0;
		return GREMLIN_OK;
	}
	struct gremlin_bytes_decode_result d =
		gremlin_bytes_decode(it->src + it->offset, it->src_len - it->offset);
	if (d.error != GREMLIN_OK) return d.error;
	*out = d.bytes;
	it->offset += d.consumed;
	it->count_remaining--;
	/*@ loop invariant it->offset <= it->src_len;
	    loop assigns it->offset;
	    loop variant it->src_len - it->offset;
	*/
	while (it->count_remaining > 0 && it->offset < it->src_len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(it->src + it->offset, it->src_len - it->offset);
		if (t.error != GREMLIN_OK) return t.error;
		it->offset += t.consumed;
		if (t.value == 50u) break;
		unsigned _wt = (unsigned)(t.value % 8u);
		if (_wt == 6u || _wt == 7u) return GREMLIN_ERROR_INVALID_WIRE_TYPE;
		struct gremlin_skip_result sk =
			gremlin_skip_data(it->src + it->offset, it->src_len - it->offset,
			                  (enum gremlin_wire_type)_wt);
		if (sk.error != GREMLIN_OK) return sk.error;
		it->offset += sk.consumed;
	}
	return GREMLIN_OK;
}

typedef struct wire_Presence {
	struct gremlin_bytes	domain;
	struct gremlin_bytes	client;
	struct gremlin_bytes	home;
	uint32_t	slot;
	uint64_t	sequence;
	size_t	_size;
} wire_Presence;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Presence_cached_size(const wire_Presence *m)
{
	return m->_size;
}

/*@ axiomatic wire_Presence_tsize_ax {
    logic integer wire_Presence_domain_size{L}(wire_Presence *m) =
      m->domain.len > 0 ? 1 + varint_size(m->domain.len) + m->domain.len : 0;

    logic integer wire_Presence_client_size{L}(wire_Presence *m) =
      m->client.len > 0 ? 1 + varint_size(m->client.len) + m->client.len : 0;

    logic integer wire_Presence_home_size{L}(wire_Presence *m) =
      m->home.len > 0 ? 1 + varint_size(m->home.len) + m->home.len : 0;

    logic integer wire_Presence_slot_size{L}(wire_Presence *m) =
      m->slot != 0 ? 1 + varint_size(m->slot) : 0;

    logic integer wire_Presence_sequence_size{L}(wire_Presence *m) =
      m->sequence != 0 ? 1 + 8 : 0;

    logic integer wire_Presence_tsize{L}(wire_Presence *m) =
      wire_Presence_domain_size(m) +
      wire_Presence_client_size(m) +
      wire_Presence_home_size(m) +
      wire_Presence_slot_size(m) +
      wire_Presence_sequence_size(m);

    predicate wire_Presence_own{L1,L2}(wire_Presence *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->client.len, L1) == \at(m->client.len, L2) &&
      \at(m->client.data, L1) == \at(m->client.data, L2) &&
      \at(m->home.len, L1) == \at(m->home.len, L2) &&
      \at(m->home.data, L1) == \at(m->home.data, L2) &&
      \at(m->slot, L1) == \at(m->slot, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2);

    predicate wire_Presence_nown{L1,L2}(wire_Presence *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->client.len, L1) == \at(m->client.len, L2) &&
      \at(m->client.data, L1) == \at(m->client.data, L2) &&
      \at(m->home.len, L1) == \at(m->home.len, L2) &&
      \at(m->home.data, L1) == \at(m->home.data, L2) &&
      \at(m->slot, L1) == \at(m->slot, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2);

    predicate wire_Presence_dsame{L1,L2}(wire_Presence *m) =
      wire_Presence_own{L1,L2}(m);

    predicate wire_Presence_csame{L1,L2}(wire_Presence *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Presence_sized{L}(wire_Presence *m) =
      m->_size == wire_Presence_tsize(m);

    predicate wire_Presence_valid{L}(wire_Presence *m) =
      \valid(m) &&
      (m->domain.len == 0 || \valid_read(m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->client.len == 0 || \valid_read(m->client.data + (0 .. m->client.len - 1))) &&
      (m->home.len == 0 || \valid_read(m->home.data + (0 .. m->home.len - 1)));

    predicate wire_Presence_bufsep{L}(wire_Presence *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->domain.len == 0 || \separated(b + (lo .. hi), m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->client.len == 0 || \separated(b + (lo .. hi), m->client.data + (0 .. m->client.len - 1))) &&
      (m->home.len == 0 || \separated(b + (lo .. hi), m->home.data + (0 .. m->home.len - 1))));

    lemma wire_Presence_domain_size_frame{L1,L2}: \forall wire_Presence *m;
      wire_Presence_dsame{L1,L2}(m) ==> \at(wire_Presence_domain_size(m), L1) == \at(wire_Presence_domain_size(m), L2);

    lemma wire_Presence_client_size_frame{L1,L2}: \forall wire_Presence *m;
      wire_Presence_dsame{L1,L2}(m) ==> \at(wire_Presence_client_size(m), L1) == \at(wire_Presence_client_size(m), L2);

    lemma wire_Presence_home_size_frame{L1,L2}: \forall wire_Presence *m;
      wire_Presence_dsame{L1,L2}(m) ==> \at(wire_Presence_home_size(m), L1) == \at(wire_Presence_home_size(m), L2);

    lemma wire_Presence_slot_size_frame{L1,L2}: \forall wire_Presence *m;
      wire_Presence_dsame{L1,L2}(m) ==> \at(wire_Presence_slot_size(m), L1) == \at(wire_Presence_slot_size(m), L2);

    lemma wire_Presence_sequence_size_frame{L1,L2}: \forall wire_Presence *m;
      wire_Presence_dsame{L1,L2}(m) ==> \at(wire_Presence_sequence_size(m), L1) == \at(wire_Presence_sequence_size(m), L2);

    lemma wire_Presence_tsize_frame{L1,L2}: \forall wire_Presence *m;
      wire_Presence_dsame{L1,L2}(m) ==> \at(wire_Presence_tsize(m), L1) == \at(wire_Presence_tsize(m), L2);

    lemma wire_Presence_sized_frame{L1,L2}: \forall wire_Presence *m;
      wire_Presence_dsame{L1,L2}(m) ==> wire_Presence_csame{L1,L2}(m) ==> wire_Presence_sized{L1}(m) ==> wire_Presence_sized{L2}(m);

    lemma wire_Presence_dsame_trans{L1,L2,L3}: \forall wire_Presence *m;
      wire_Presence_dsame{L1,L2}(m) ==> wire_Presence_dsame{L2,L3}(m) ==> wire_Presence_dsame{L1,L3}(m);

    lemma wire_Presence_bufsep_sub{L}: \forall wire_Presence *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Presence_bufsep(m, b, lo, hi) ==> wire_Presence_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Presence_valid(m);
     assigns \nothing;
     ensures wire_Presence_domain_size(m) >= 0;
     ensures wire_Presence_client_size(m) >= 0;
     ensures wire_Presence_home_size(m) >= 0;
     ensures wire_Presence_slot_size(m) >= 0;
     ensures wire_Presence_sequence_size(m) >= 0;
     ensures wire_Presence_tsize(m) >= 0;
  @/
  void wire_Presence_tsize_nonneg(wire_Presence *m)
  {
    /@ assert wire_Presence_domain_size(m) >= 0; @/
    /@ assert wire_Presence_client_size(m) >= 0; @/
    /@ assert wire_Presence_home_size(m) >= 0; @/
    /@ assert wire_Presence_slot_size(m) >= 0; @/
    /@ assert wire_Presence_sequence_size(m) >= 0; @/
  }
*/

/*@ requires wire_Presence_valid(m);
    requires wire_Presence_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Presence_tsize(m));
    ensures wire_Presence_sized(m);
    ensures wire_Presence_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Presence_size(const wire_Presence *m)
{
	size_t s = 0;
	/*@ ghost wire_Presence_tsize_nonneg((wire_Presence *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Presence_domain_size(m), Pre) <= \at(wire_Presence_tsize(m), Pre); */
	if (m->domain.len > 0) {
		s += 1
		   + gremlin_varint_size(m->domain.len)
		   + m->domain.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Presence_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Presence_client_size(m), Pre) <= \at(wire_Presence_tsize(m), Pre); */
	if (m->client.len > 0) {
		s += 1
		   + gremlin_varint_size(m->client.len)
		   + m->client.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Presence_client_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Presence_home_size(m), Pre) <= \at(wire_Presence_tsize(m), Pre); */
	if (m->home.len > 0) {
		s += 1
		   + gremlin_varint_size(m->home.len)
		   + m->home.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Presence_home_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Presence_slot_size(m), Pre) <= \at(wire_Presence_tsize(m), Pre); */
	if (m->slot != 0) {
		s += 1 + gremlin_varint32_size(m->slot);
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Presence_slot_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Presence_sequence_size(m), Pre) <= \at(wire_Presence_tsize(m), Pre); */
	if (m->sequence != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Presence_sequence_size(m), Pre); */
	/*@ assert s == \at(wire_Presence_tsize(m), Pre); */
	/*@ assert wire_Presence_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Presence *)m)->_size = s;
	/*@ assert \at(m->domain.len, _Aw) == m->domain.len; */
	/*@ assert \at(m->client.len, _Aw) == m->client.len; */
	/*@ assert \at(m->home.len, _Aw) == m->home.len; */
	/*@ assert \at(m->sequence, _Aw) == m->sequence; */
	/*@ assert wire_Presence_nown{_Aw,Here}((wire_Presence *)m); */
	/*@ assert wire_Presence_own{_Aw,Here}((wire_Presence *)m); */
	/*@ assert wire_Presence_dsame{_Aw,Here}(m); */
	/*@ assert wire_Presence_dsame{Pre,Here}(m); */
	/*@ assert wire_Presence_tsize(m) == \at(wire_Presence_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Presence_valid(m) && wire_Presence_sized(m);
    requires _off + wire_Presence_domain_size(m) <= 0x7fffffffffffffff;
    requires wire_Presence_domain_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Presence_domain_size(m) - 1));
    requires wire_Presence_bufsep(m, _buf, _off, _off + wire_Presence_domain_size(m) - 1);
    assigns _buf[_off .. _off + wire_Presence_domain_size(m) - 1];
    ensures \result == \old(_off + wire_Presence_domain_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Presence_encode_domain_at(const wire_Presence *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Presence_tsize_nonneg((wire_Presence *)m); */
	/*@ ghost _A0: ; */
	if (m->domain.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->domain.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->domain.data, m->domain.len);
	}
	return _off;
}

/*@ requires wire_Presence_valid(m) && wire_Presence_sized(m);
    requires _off + wire_Presence_client_size(m) <= 0x7fffffffffffffff;
    requires wire_Presence_client_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Presence_client_size(m) - 1));
    requires wire_Presence_bufsep(m, _buf, _off, _off + wire_Presence_client_size(m) - 1);
    assigns _buf[_off .. _off + wire_Presence_client_size(m) - 1];
    ensures \result == \old(_off + wire_Presence_client_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Presence_encode_client_at(const wire_Presence *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Presence_tsize_nonneg((wire_Presence *)m); */
	/*@ ghost _A1: ; */
	if (m->client.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->client.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->client.data, m->client.len);
	}
	return _off;
}

/*@ requires wire_Presence_valid(m) && wire_Presence_sized(m);
    requires _off + wire_Presence_home_size(m) <= 0x7fffffffffffffff;
    requires wire_Presence_home_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Presence_home_size(m) - 1));
    requires wire_Presence_bufsep(m, _buf, _off, _off + wire_Presence_home_size(m) - 1);
    assigns _buf[_off .. _off + wire_Presence_home_size(m) - 1];
    ensures \result == \old(_off + wire_Presence_home_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Presence_encode_home_at(const wire_Presence *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Presence_tsize_nonneg((wire_Presence *)m); */
	/*@ ghost _A2: ; */
	if (m->home.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->home.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->home.data, m->home.len);
	}
	return _off;
}

/*@ requires wire_Presence_valid(m) && wire_Presence_sized(m);
    requires _off + wire_Presence_slot_size(m) <= 0x7fffffffffffffff;
    requires wire_Presence_slot_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Presence_slot_size(m) - 1));
    requires wire_Presence_bufsep(m, _buf, _off, _off + wire_Presence_slot_size(m) - 1);
    assigns _buf[_off .. _off + wire_Presence_slot_size(m) - 1];
    ensures \result == \old(_off + wire_Presence_slot_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Presence_encode_slot_at(const wire_Presence *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Presence_tsize_nonneg((wire_Presence *)m); */
	/*@ ghost _A3: ; */
	if (m->slot != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->slot);
	}
	return _off;
}

/*@ requires wire_Presence_valid(m) && wire_Presence_sized(m);
    requires _off + wire_Presence_sequence_size(m) <= 0x7fffffffffffffff;
    requires wire_Presence_sequence_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Presence_sequence_size(m) - 1));
    requires wire_Presence_bufsep(m, _buf, _off, _off + wire_Presence_sequence_size(m) - 1);
    assigns _buf[_off .. _off + wire_Presence_sequence_size(m) - 1];
    ensures \result == \old(_off + wire_Presence_sequence_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Presence_encode_sequence_at(const wire_Presence *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Presence_tsize_nonneg((wire_Presence *)m); */
	/*@ ghost _A4: ; */
	if (m->sequence != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 49u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->sequence);
	}
	return _off;
}

/*@ requires wire_Presence_valid(m) && wire_Presence_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Presence_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Presence_encode_at(const wire_Presence *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Presence_tsize_nonneg((wire_Presence *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Presence_domain_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Presence_encode_domain_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Presence_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Presence_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Presence_client_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Presence_encode_client_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Presence_client_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Presence_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Presence_home_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Presence_encode_home_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Presence_home_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Presence_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Presence_slot_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Presence_encode_slot_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Presence_slot_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Presence_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Presence_sequence_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Presence_encode_sequence_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Presence_sequence_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Presence_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Presence_valid(m) && wire_Presence_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Presence_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Presence_encode(const wire_Presence *m, struct gremlin_writer *w)
{
	w->offset = wire_Presence_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Presence_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	domain : 1;
		unsigned	client : 1;
		unsigned	home : 1;
		unsigned	slot : 1;
		unsigned	sequence : 1;
	} _has;
	struct gremlin_bytes	domain;
	struct gremlin_bytes	client;
	struct gremlin_bytes	home;
	uint32_t	slot;
	uint64_t	sequence;
} wire_Presence_reader;

/*@ predicate wire_Presence_reader_spans{L}(wire_Presence_reader *r, uint8_t *s, integer n) =
      (r->_has.domain ==> gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, s, n)) &&
      (r->_has.client ==> gremlin_span_at((uint8_t *)r->client.data, r->client.len, s, n)) &&
      (r->_has.home ==> gremlin_span_at((uint8_t *)r->home.data, r->home.len, s, n));
*/

/*@ predicate wire_Presence_reader_ok{L}(wire_Presence_reader *r, integer n) =
      r->src_len >= n &&
      wire_Presence_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Presence_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Presence_reader_init(wire_Presence_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Presence_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Presence_reader_spans: wire_Presence_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->domain.data = d.bytes.data;
			r->domain.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, (uint8_t *)src, len); */
			r->_has.domain = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->client.data = d.bytes.data;
			r->client.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->client.data, r->client.len, (uint8_t *)src, len); */
			r->_has.client = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->home.data = d.bytes.data;
			r->home.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->home.data, r->home.len, (uint8_t *)src, len); */
			r->_has.home = 1;
			continue;
		}
		if (t.value == 32u /* field 4, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->slot = d.value;
			r->_has.slot = true;
			continue;
		}
		if (t.value == 49u /* field 6, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->sequence = d.value;
			r->_has.sequence = true;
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
    ensures r != \null && r->_has.domain ==> \result == r->domain;
    ensures !(r != \null && r->_has.domain) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Presence_reader_get_domain(const wire_Presence_reader *r)
{
	if (r == NULL || !r->_has.domain) return (struct gremlin_bytes){ NULL, 0 };
	return r->domain;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.client ==> \result == r->client;
    ensures !(r != \null && r->_has.client) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Presence_reader_get_client(const wire_Presence_reader *r)
{
	if (r == NULL || !r->_has.client) return (struct gremlin_bytes){ NULL, 0 };
	return r->client;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.home ==> \result == r->home;
    ensures !(r != \null && r->_has.home) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Presence_reader_get_home(const wire_Presence_reader *r)
{
	if (r == NULL || !r->_has.home) return (struct gremlin_bytes){ NULL, 0 };
	return r->home;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.slot ==> \result == r->slot;
    ensures !(r != \null && r->_has.slot) ==> \result == 0;
*/
static inline uint32_t
wire_Presence_reader_get_slot(const wire_Presence_reader *r)
{
	if (r == NULL || !r->_has.slot) return 0;
	return r->slot;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sequence ==> \result == r->sequence;
    ensures !(r != \null && r->_has.sequence) ==> \result == 0;
*/
static inline uint64_t
wire_Presence_reader_get_sequence(const wire_Presence_reader *r)
{
	if (r == NULL || !r->_has.sequence) return 0;
	return r->sequence;
}

typedef struct wire_Query {
	uint32_t	ttl;
	struct gremlin_bytes	destination;
	struct gremlin_bytes	requester;
	uint64_t	id;
	struct gremlin_bytes	target;
	size_t	_size;
} wire_Query;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Query_cached_size(const wire_Query *m)
{
	return m->_size;
}

/*@ axiomatic wire_Query_tsize_ax {
    logic integer wire_Query_ttl_size{L}(wire_Query *m) =
      m->ttl != 0 ? 1 + varint_size(m->ttl) : 0;

    logic integer wire_Query_destination_size{L}(wire_Query *m) =
      m->destination.len > 0 ? 1 + varint_size(m->destination.len) + m->destination.len : 0;

    logic integer wire_Query_requester_size{L}(wire_Query *m) =
      m->requester.len > 0 ? 1 + varint_size(m->requester.len) + m->requester.len : 0;

    logic integer wire_Query_id_size{L}(wire_Query *m) =
      m->id != 0 ? 1 + 8 : 0;

    logic integer wire_Query_target_size{L}(wire_Query *m) =
      m->target.len > 0 ? 1 + varint_size(m->target.len) + m->target.len : 0;

    logic integer wire_Query_tsize{L}(wire_Query *m) =
      wire_Query_ttl_size(m) +
      wire_Query_destination_size(m) +
      wire_Query_requester_size(m) +
      wire_Query_id_size(m) +
      wire_Query_target_size(m);

    predicate wire_Query_own{L1,L2}(wire_Query *m) =
      \at(m->ttl, L1) == \at(m->ttl, L2) &&
      \at(m->destination.len, L1) == \at(m->destination.len, L2) &&
      \at(m->destination.data, L1) == \at(m->destination.data, L2) &&
      \at(m->requester.len, L1) == \at(m->requester.len, L2) &&
      \at(m->requester.data, L1) == \at(m->requester.data, L2) &&
      \at(m->id, L1) == \at(m->id, L2) &&
      \at(m->target.len, L1) == \at(m->target.len, L2) &&
      \at(m->target.data, L1) == \at(m->target.data, L2);

    predicate wire_Query_nown{L1,L2}(wire_Query *m) =
      \at(m->ttl, L1) == \at(m->ttl, L2) &&
      \at(m->destination.len, L1) == \at(m->destination.len, L2) &&
      \at(m->destination.data, L1) == \at(m->destination.data, L2) &&
      \at(m->requester.len, L1) == \at(m->requester.len, L2) &&
      \at(m->requester.data, L1) == \at(m->requester.data, L2) &&
      \at(m->id, L1) == \at(m->id, L2) &&
      \at(m->target.len, L1) == \at(m->target.len, L2) &&
      \at(m->target.data, L1) == \at(m->target.data, L2);

    predicate wire_Query_dsame{L1,L2}(wire_Query *m) =
      wire_Query_own{L1,L2}(m);

    predicate wire_Query_csame{L1,L2}(wire_Query *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Query_sized{L}(wire_Query *m) =
      m->_size == wire_Query_tsize(m);

    predicate wire_Query_valid{L}(wire_Query *m) =
      \valid(m) &&
      (m->destination.len == 0 || \valid_read(m->destination.data + (0 .. m->destination.len - 1))) &&
      (m->requester.len == 0 || \valid_read(m->requester.data + (0 .. m->requester.len - 1))) &&
      (m->target.len == 0 || \valid_read(m->target.data + (0 .. m->target.len - 1)));

    predicate wire_Query_bufsep{L}(wire_Query *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->destination.len == 0 || \separated(b + (lo .. hi), m->destination.data + (0 .. m->destination.len - 1))) &&
      (m->requester.len == 0 || \separated(b + (lo .. hi), m->requester.data + (0 .. m->requester.len - 1))) &&
      (m->target.len == 0 || \separated(b + (lo .. hi), m->target.data + (0 .. m->target.len - 1))));

    lemma wire_Query_ttl_size_frame{L1,L2}: \forall wire_Query *m;
      wire_Query_dsame{L1,L2}(m) ==> \at(wire_Query_ttl_size(m), L1) == \at(wire_Query_ttl_size(m), L2);

    lemma wire_Query_destination_size_frame{L1,L2}: \forall wire_Query *m;
      wire_Query_dsame{L1,L2}(m) ==> \at(wire_Query_destination_size(m), L1) == \at(wire_Query_destination_size(m), L2);

    lemma wire_Query_requester_size_frame{L1,L2}: \forall wire_Query *m;
      wire_Query_dsame{L1,L2}(m) ==> \at(wire_Query_requester_size(m), L1) == \at(wire_Query_requester_size(m), L2);

    lemma wire_Query_id_size_frame{L1,L2}: \forall wire_Query *m;
      wire_Query_dsame{L1,L2}(m) ==> \at(wire_Query_id_size(m), L1) == \at(wire_Query_id_size(m), L2);

    lemma wire_Query_target_size_frame{L1,L2}: \forall wire_Query *m;
      wire_Query_dsame{L1,L2}(m) ==> \at(wire_Query_target_size(m), L1) == \at(wire_Query_target_size(m), L2);

    lemma wire_Query_tsize_frame{L1,L2}: \forall wire_Query *m;
      wire_Query_dsame{L1,L2}(m) ==> \at(wire_Query_tsize(m), L1) == \at(wire_Query_tsize(m), L2);

    lemma wire_Query_sized_frame{L1,L2}: \forall wire_Query *m;
      wire_Query_dsame{L1,L2}(m) ==> wire_Query_csame{L1,L2}(m) ==> wire_Query_sized{L1}(m) ==> wire_Query_sized{L2}(m);

    lemma wire_Query_dsame_trans{L1,L2,L3}: \forall wire_Query *m;
      wire_Query_dsame{L1,L2}(m) ==> wire_Query_dsame{L2,L3}(m) ==> wire_Query_dsame{L1,L3}(m);

    lemma wire_Query_bufsep_sub{L}: \forall wire_Query *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Query_bufsep(m, b, lo, hi) ==> wire_Query_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Query_valid(m);
     assigns \nothing;
     ensures wire_Query_ttl_size(m) >= 0;
     ensures wire_Query_destination_size(m) >= 0;
     ensures wire_Query_requester_size(m) >= 0;
     ensures wire_Query_id_size(m) >= 0;
     ensures wire_Query_target_size(m) >= 0;
     ensures wire_Query_tsize(m) >= 0;
  @/
  void wire_Query_tsize_nonneg(wire_Query *m)
  {
    /@ assert wire_Query_ttl_size(m) >= 0; @/
    /@ assert wire_Query_destination_size(m) >= 0; @/
    /@ assert wire_Query_requester_size(m) >= 0; @/
    /@ assert wire_Query_id_size(m) >= 0; @/
    /@ assert wire_Query_target_size(m) >= 0; @/
  }
*/

/*@ requires wire_Query_valid(m);
    requires wire_Query_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Query_tsize(m));
    ensures wire_Query_sized(m);
    ensures wire_Query_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Query_size(const wire_Query *m)
{
	size_t s = 0;
	/*@ ghost wire_Query_tsize_nonneg((wire_Query *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Query_ttl_size(m), Pre) <= \at(wire_Query_tsize(m), Pre); */
	if (m->ttl != 0) {
		s += 1 + gremlin_varint32_size(m->ttl);
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Query_ttl_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Query_destination_size(m), Pre) <= \at(wire_Query_tsize(m), Pre); */
	if (m->destination.len > 0) {
		s += 1
		   + gremlin_varint_size(m->destination.len)
		   + m->destination.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Query_destination_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Query_requester_size(m), Pre) <= \at(wire_Query_tsize(m), Pre); */
	if (m->requester.len > 0) {
		s += 1
		   + gremlin_varint_size(m->requester.len)
		   + m->requester.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Query_requester_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Query_id_size(m), Pre) <= \at(wire_Query_tsize(m), Pre); */
	if (m->id != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Query_id_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Query_target_size(m), Pre) <= \at(wire_Query_tsize(m), Pre); */
	if (m->target.len > 0) {
		s += 1
		   + gremlin_varint_size(m->target.len)
		   + m->target.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Query_target_size(m), Pre); */
	/*@ assert s == \at(wire_Query_tsize(m), Pre); */
	/*@ assert wire_Query_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Query *)m)->_size = s;
	/*@ assert \at(m->destination.len, _Aw) == m->destination.len; */
	/*@ assert \at(m->requester.len, _Aw) == m->requester.len; */
	/*@ assert \at(m->id, _Aw) == m->id; */
	/*@ assert \at(m->target.len, _Aw) == m->target.len; */
	/*@ assert wire_Query_nown{_Aw,Here}((wire_Query *)m); */
	/*@ assert wire_Query_own{_Aw,Here}((wire_Query *)m); */
	/*@ assert wire_Query_dsame{_Aw,Here}(m); */
	/*@ assert wire_Query_dsame{Pre,Here}(m); */
	/*@ assert wire_Query_tsize(m) == \at(wire_Query_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Query_valid(m) && wire_Query_sized(m);
    requires _off + wire_Query_ttl_size(m) <= 0x7fffffffffffffff;
    requires wire_Query_ttl_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Query_ttl_size(m) - 1));
    requires wire_Query_bufsep(m, _buf, _off, _off + wire_Query_ttl_size(m) - 1);
    assigns _buf[_off .. _off + wire_Query_ttl_size(m) - 1];
    ensures \result == \old(_off + wire_Query_ttl_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Query_encode_ttl_at(const wire_Query *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Query_tsize_nonneg((wire_Query *)m); */
	/*@ ghost _A0: ; */
	if (m->ttl != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->ttl);
	}
	return _off;
}

/*@ requires wire_Query_valid(m) && wire_Query_sized(m);
    requires _off + wire_Query_destination_size(m) <= 0x7fffffffffffffff;
    requires wire_Query_destination_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Query_destination_size(m) - 1));
    requires wire_Query_bufsep(m, _buf, _off, _off + wire_Query_destination_size(m) - 1);
    assigns _buf[_off .. _off + wire_Query_destination_size(m) - 1];
    ensures \result == \old(_off + wire_Query_destination_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Query_encode_destination_at(const wire_Query *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Query_tsize_nonneg((wire_Query *)m); */
	/*@ ghost _A1: ; */
	if (m->destination.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->destination.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->destination.data, m->destination.len);
	}
	return _off;
}

/*@ requires wire_Query_valid(m) && wire_Query_sized(m);
    requires _off + wire_Query_requester_size(m) <= 0x7fffffffffffffff;
    requires wire_Query_requester_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Query_requester_size(m) - 1));
    requires wire_Query_bufsep(m, _buf, _off, _off + wire_Query_requester_size(m) - 1);
    assigns _buf[_off .. _off + wire_Query_requester_size(m) - 1];
    ensures \result == \old(_off + wire_Query_requester_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Query_encode_requester_at(const wire_Query *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Query_tsize_nonneg((wire_Query *)m); */
	/*@ ghost _A2: ; */
	if (m->requester.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->requester.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->requester.data, m->requester.len);
	}
	return _off;
}

/*@ requires wire_Query_valid(m) && wire_Query_sized(m);
    requires _off + wire_Query_id_size(m) <= 0x7fffffffffffffff;
    requires wire_Query_id_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Query_id_size(m) - 1));
    requires wire_Query_bufsep(m, _buf, _off, _off + wire_Query_id_size(m) - 1);
    assigns _buf[_off .. _off + wire_Query_id_size(m) - 1];
    ensures \result == \old(_off + wire_Query_id_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Query_encode_id_at(const wire_Query *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Query_tsize_nonneg((wire_Query *)m); */
	/*@ ghost _A3: ; */
	if (m->id != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 33u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->id);
	}
	return _off;
}

/*@ requires wire_Query_valid(m) && wire_Query_sized(m);
    requires _off + wire_Query_target_size(m) <= 0x7fffffffffffffff;
    requires wire_Query_target_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Query_target_size(m) - 1));
    requires wire_Query_bufsep(m, _buf, _off, _off + wire_Query_target_size(m) - 1);
    assigns _buf[_off .. _off + wire_Query_target_size(m) - 1];
    ensures \result == \old(_off + wire_Query_target_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Query_encode_target_at(const wire_Query *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Query_tsize_nonneg((wire_Query *)m); */
	/*@ ghost _A4: ; */
	if (m->target.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->target.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->target.data, m->target.len);
	}
	return _off;
}

/*@ requires wire_Query_valid(m) && wire_Query_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Query_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Query_encode_at(const wire_Query *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Query_tsize_nonneg((wire_Query *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Query_ttl_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Query_encode_ttl_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Query_ttl_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Query_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Query_destination_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Query_encode_destination_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Query_destination_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Query_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Query_requester_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Query_encode_requester_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Query_requester_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Query_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Query_id_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Query_encode_id_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Query_id_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Query_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Query_target_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Query_encode_target_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Query_target_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Query_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Query_valid(m) && wire_Query_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Query_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Query_encode(const wire_Query *m, struct gremlin_writer *w)
{
	w->offset = wire_Query_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Query_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	ttl : 1;
		unsigned	destination : 1;
		unsigned	requester : 1;
		unsigned	id : 1;
		unsigned	target : 1;
	} _has;
	uint32_t	ttl;
	struct gremlin_bytes	destination;
	struct gremlin_bytes	requester;
	uint64_t	id;
	struct gremlin_bytes	target;
} wire_Query_reader;

/*@ predicate wire_Query_reader_spans{L}(wire_Query_reader *r, uint8_t *s, integer n) =
      (r->_has.destination ==> gremlin_span_at((uint8_t *)r->destination.data, r->destination.len, s, n)) &&
      (r->_has.requester ==> gremlin_span_at((uint8_t *)r->requester.data, r->requester.len, s, n)) &&
      (r->_has.target ==> gremlin_span_at((uint8_t *)r->target.data, r->target.len, s, n));
*/

/*@ predicate wire_Query_reader_ok{L}(wire_Query_reader *r, integer n) =
      r->src_len >= n &&
      wire_Query_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Query_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Query_reader_init(wire_Query_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Query_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Query_reader_spans: wire_Query_reader_spans(r, (uint8_t *)src, len);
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
			r->ttl = d.value;
			r->_has.ttl = true;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->destination.data = d.bytes.data;
			r->destination.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->destination.data, r->destination.len, (uint8_t *)src, len); */
			r->_has.destination = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->requester.data = d.bytes.data;
			r->requester.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->requester.data, r->requester.len, (uint8_t *)src, len); */
			r->_has.requester = 1;
			continue;
		}
		if (t.value == 33u /* field 4, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->id = d.value;
			r->_has.id = true;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->target.data = d.bytes.data;
			r->target.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->target.data, r->target.len, (uint8_t *)src, len); */
			r->_has.target = 1;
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
    ensures r != \null && r->_has.ttl ==> \result == r->ttl;
    ensures !(r != \null && r->_has.ttl) ==> \result == 0;
*/
static inline uint32_t
wire_Query_reader_get_ttl(const wire_Query_reader *r)
{
	if (r == NULL || !r->_has.ttl) return 0;
	return r->ttl;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.destination ==> \result == r->destination;
    ensures !(r != \null && r->_has.destination) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Query_reader_get_destination(const wire_Query_reader *r)
{
	if (r == NULL || !r->_has.destination) return (struct gremlin_bytes){ NULL, 0 };
	return r->destination;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.requester ==> \result == r->requester;
    ensures !(r != \null && r->_has.requester) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Query_reader_get_requester(const wire_Query_reader *r)
{
	if (r == NULL || !r->_has.requester) return (struct gremlin_bytes){ NULL, 0 };
	return r->requester;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.id ==> \result == r->id;
    ensures !(r != \null && r->_has.id) ==> \result == 0;
*/
static inline uint64_t
wire_Query_reader_get_id(const wire_Query_reader *r)
{
	if (r == NULL || !r->_has.id) return 0;
	return r->id;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.target ==> \result == r->target;
    ensures !(r != \null && r->_has.target) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Query_reader_get_target(const wire_Query_reader *r)
{
	if (r == NULL || !r->_has.target) return (struct gremlin_bytes){ NULL, 0 };
	return r->target;
}

typedef struct wire_PrivateAddress {
	uint32_t	version;
	struct gremlin_bytes	content;
	size_t	_size;
} wire_PrivateAddress;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_PrivateAddress_cached_size(const wire_PrivateAddress *m)
{
	return m->_size;
}

/*@ axiomatic wire_PrivateAddress_tsize_ax {
    logic integer wire_PrivateAddress_version_size{L}(wire_PrivateAddress *m) =
      m->version != 0 ? 1 + varint_size(m->version) : 0;

    logic integer wire_PrivateAddress_content_size{L}(wire_PrivateAddress *m) =
      m->content.len > 0 ? 1 + varint_size(m->content.len) + m->content.len : 0;

    logic integer wire_PrivateAddress_tsize{L}(wire_PrivateAddress *m) =
      wire_PrivateAddress_version_size(m) +
      wire_PrivateAddress_content_size(m);

    predicate wire_PrivateAddress_own{L1,L2}(wire_PrivateAddress *m) =
      \at(m->version, L1) == \at(m->version, L2) &&
      \at(m->content.len, L1) == \at(m->content.len, L2) &&
      \at(m->content.data, L1) == \at(m->content.data, L2);

    predicate wire_PrivateAddress_nown{L1,L2}(wire_PrivateAddress *m) =
      \at(m->version, L1) == \at(m->version, L2) &&
      \at(m->content.len, L1) == \at(m->content.len, L2) &&
      \at(m->content.data, L1) == \at(m->content.data, L2);

    predicate wire_PrivateAddress_dsame{L1,L2}(wire_PrivateAddress *m) =
      wire_PrivateAddress_own{L1,L2}(m);

    predicate wire_PrivateAddress_csame{L1,L2}(wire_PrivateAddress *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_PrivateAddress_sized{L}(wire_PrivateAddress *m) =
      m->_size == wire_PrivateAddress_tsize(m);

    predicate wire_PrivateAddress_valid{L}(wire_PrivateAddress *m) =
      \valid(m) &&
      (m->content.len == 0 || \valid_read(m->content.data + (0 .. m->content.len - 1)));

    predicate wire_PrivateAddress_bufsep{L}(wire_PrivateAddress *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->content.len == 0 || \separated(b + (lo .. hi), m->content.data + (0 .. m->content.len - 1))));

    lemma wire_PrivateAddress_version_size_frame{L1,L2}: \forall wire_PrivateAddress *m;
      wire_PrivateAddress_dsame{L1,L2}(m) ==> \at(wire_PrivateAddress_version_size(m), L1) == \at(wire_PrivateAddress_version_size(m), L2);

    lemma wire_PrivateAddress_content_size_frame{L1,L2}: \forall wire_PrivateAddress *m;
      wire_PrivateAddress_dsame{L1,L2}(m) ==> \at(wire_PrivateAddress_content_size(m), L1) == \at(wire_PrivateAddress_content_size(m), L2);

    lemma wire_PrivateAddress_tsize_frame{L1,L2}: \forall wire_PrivateAddress *m;
      wire_PrivateAddress_dsame{L1,L2}(m) ==> \at(wire_PrivateAddress_tsize(m), L1) == \at(wire_PrivateAddress_tsize(m), L2);

    lemma wire_PrivateAddress_sized_frame{L1,L2}: \forall wire_PrivateAddress *m;
      wire_PrivateAddress_dsame{L1,L2}(m) ==> wire_PrivateAddress_csame{L1,L2}(m) ==> wire_PrivateAddress_sized{L1}(m) ==> wire_PrivateAddress_sized{L2}(m);

    lemma wire_PrivateAddress_dsame_trans{L1,L2,L3}: \forall wire_PrivateAddress *m;
      wire_PrivateAddress_dsame{L1,L2}(m) ==> wire_PrivateAddress_dsame{L2,L3}(m) ==> wire_PrivateAddress_dsame{L1,L3}(m);

    lemma wire_PrivateAddress_bufsep_sub{L}: \forall wire_PrivateAddress *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_PrivateAddress_bufsep(m, b, lo, hi) ==> wire_PrivateAddress_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_PrivateAddress_valid(m);
     assigns \nothing;
     ensures wire_PrivateAddress_version_size(m) >= 0;
     ensures wire_PrivateAddress_content_size(m) >= 0;
     ensures wire_PrivateAddress_tsize(m) >= 0;
  @/
  void wire_PrivateAddress_tsize_nonneg(wire_PrivateAddress *m)
  {
    /@ assert wire_PrivateAddress_version_size(m) >= 0; @/
    /@ assert wire_PrivateAddress_content_size(m) >= 0; @/
  }
*/

/*@ requires wire_PrivateAddress_valid(m);
    requires wire_PrivateAddress_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_PrivateAddress_tsize(m));
    ensures wire_PrivateAddress_sized(m);
    ensures wire_PrivateAddress_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_PrivateAddress_size(const wire_PrivateAddress *m)
{
	size_t s = 0;
	/*@ ghost wire_PrivateAddress_tsize_nonneg((wire_PrivateAddress *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_PrivateAddress_version_size(m), Pre) <= \at(wire_PrivateAddress_tsize(m), Pre); */
	if (m->version != 0) {
		s += 1 + gremlin_varint32_size(m->version);
	}
	/*@ assert s == \at(s, _A0) + \at(wire_PrivateAddress_version_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_PrivateAddress_content_size(m), Pre) <= \at(wire_PrivateAddress_tsize(m), Pre); */
	if (m->content.len > 0) {
		s += 1
		   + gremlin_varint_size(m->content.len)
		   + m->content.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_PrivateAddress_content_size(m), Pre); */
	/*@ assert s == \at(wire_PrivateAddress_tsize(m), Pre); */
	/*@ assert wire_PrivateAddress_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_PrivateAddress *)m)->_size = s;
	/*@ assert \at(m->content.len, _Aw) == m->content.len; */
	/*@ assert wire_PrivateAddress_nown{_Aw,Here}((wire_PrivateAddress *)m); */
	/*@ assert wire_PrivateAddress_own{_Aw,Here}((wire_PrivateAddress *)m); */
	/*@ assert wire_PrivateAddress_dsame{_Aw,Here}(m); */
	/*@ assert wire_PrivateAddress_dsame{Pre,Here}(m); */
	/*@ assert wire_PrivateAddress_tsize(m) == \at(wire_PrivateAddress_tsize(m), Pre); */
	return s;
}

/*@ requires wire_PrivateAddress_valid(m) && wire_PrivateAddress_sized(m);
    requires _off + wire_PrivateAddress_version_size(m) <= 0x7fffffffffffffff;
    requires wire_PrivateAddress_version_size(m) == 0 || \valid(_buf + (_off .. _off + wire_PrivateAddress_version_size(m) - 1));
    requires wire_PrivateAddress_bufsep(m, _buf, _off, _off + wire_PrivateAddress_version_size(m) - 1);
    assigns _buf[_off .. _off + wire_PrivateAddress_version_size(m) - 1];
    ensures \result == \old(_off + wire_PrivateAddress_version_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_PrivateAddress_encode_version_at(const wire_PrivateAddress *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_PrivateAddress_tsize_nonneg((wire_PrivateAddress *)m); */
	/*@ ghost _A0: ; */
	if (m->version != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->version);
	}
	return _off;
}

/*@ requires wire_PrivateAddress_valid(m) && wire_PrivateAddress_sized(m);
    requires _off + wire_PrivateAddress_content_size(m) <= 0x7fffffffffffffff;
    requires wire_PrivateAddress_content_size(m) == 0 || \valid(_buf + (_off .. _off + wire_PrivateAddress_content_size(m) - 1));
    requires wire_PrivateAddress_bufsep(m, _buf, _off, _off + wire_PrivateAddress_content_size(m) - 1);
    assigns _buf[_off .. _off + wire_PrivateAddress_content_size(m) - 1];
    ensures \result == \old(_off + wire_PrivateAddress_content_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_PrivateAddress_encode_content_at(const wire_PrivateAddress *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_PrivateAddress_tsize_nonneg((wire_PrivateAddress *)m); */
	/*@ ghost _A1: ; */
	if (m->content.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->content.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->content.data, m->content.len);
	}
	return _off;
}

/*@ requires wire_PrivateAddress_valid(m) && wire_PrivateAddress_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_PrivateAddress_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_PrivateAddress_encode_at(const wire_PrivateAddress *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_PrivateAddress_tsize_nonneg((wire_PrivateAddress *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_PrivateAddress_version_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_PrivateAddress_encode_version_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_PrivateAddress_version_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_PrivateAddress_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_PrivateAddress_content_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_PrivateAddress_encode_content_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_PrivateAddress_content_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_PrivateAddress_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_PrivateAddress_valid(m) && wire_PrivateAddress_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_PrivateAddress_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_PrivateAddress_encode(const wire_PrivateAddress *m, struct gremlin_writer *w)
{
	w->offset = wire_PrivateAddress_encode_at(m, w->buf, w->offset);
}

typedef struct wire_PrivateAddress_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	version : 1;
		unsigned	content : 1;
	} _has;
	uint32_t	version;
	struct gremlin_bytes	content;
} wire_PrivateAddress_reader;

/*@ predicate wire_PrivateAddress_reader_spans{L}(wire_PrivateAddress_reader *r, uint8_t *s, integer n) =
      (r->_has.content ==> gremlin_span_at((uint8_t *)r->content.data, r->content.len, s, n));
*/

/*@ predicate wire_PrivateAddress_reader_ok{L}(wire_PrivateAddress_reader *r, integer n) =
      r->src_len >= n &&
      wire_PrivateAddress_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_PrivateAddress_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_PrivateAddress_reader_init(wire_PrivateAddress_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_PrivateAddress_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_PrivateAddress_reader_spans: wire_PrivateAddress_reader_spans(r, (uint8_t *)src, len);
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
			r->content.data = d.bytes.data;
			r->content.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->content.data, r->content.len, (uint8_t *)src, len); */
			r->_has.content = 1;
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
wire_PrivateAddress_reader_get_version(const wire_PrivateAddress_reader *r)
{
	if (r == NULL || !r->_has.version) return 0;
	return r->version;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.content ==> \result == r->content;
    ensures !(r != \null && r->_has.content) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_PrivateAddress_reader_get_content(const wire_PrivateAddress_reader *r)
{
	if (r == NULL || !r->_has.content) return (struct gremlin_bytes){ NULL, 0 };
	return r->content;
}

typedef struct wire_ContactKeys {
	struct gremlin_bytes	verification_key;
	struct gremlin_bytes	encapsulation_key;
	size_t	_size;
} wire_ContactKeys;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_ContactKeys_cached_size(const wire_ContactKeys *m)
{
	return m->_size;
}

/*@ axiomatic wire_ContactKeys_tsize_ax {
    logic integer wire_ContactKeys_verification_key_size{L}(wire_ContactKeys *m) =
      m->verification_key.len > 0 ? 1 + varint_size(m->verification_key.len) + m->verification_key.len : 0;

    logic integer wire_ContactKeys_encapsulation_key_size{L}(wire_ContactKeys *m) =
      m->encapsulation_key.len > 0 ? 1 + varint_size(m->encapsulation_key.len) + m->encapsulation_key.len : 0;

    logic integer wire_ContactKeys_tsize{L}(wire_ContactKeys *m) =
      wire_ContactKeys_verification_key_size(m) +
      wire_ContactKeys_encapsulation_key_size(m);

    predicate wire_ContactKeys_own{L1,L2}(wire_ContactKeys *m) =
      \at(m->verification_key.len, L1) == \at(m->verification_key.len, L2) &&
      \at(m->verification_key.data, L1) == \at(m->verification_key.data, L2) &&
      \at(m->encapsulation_key.len, L1) == \at(m->encapsulation_key.len, L2) &&
      \at(m->encapsulation_key.data, L1) == \at(m->encapsulation_key.data, L2);

    predicate wire_ContactKeys_nown{L1,L2}(wire_ContactKeys *m) =
      \at(m->verification_key.len, L1) == \at(m->verification_key.len, L2) &&
      \at(m->verification_key.data, L1) == \at(m->verification_key.data, L2) &&
      \at(m->encapsulation_key.len, L1) == \at(m->encapsulation_key.len, L2) &&
      \at(m->encapsulation_key.data, L1) == \at(m->encapsulation_key.data, L2);

    predicate wire_ContactKeys_dsame{L1,L2}(wire_ContactKeys *m) =
      wire_ContactKeys_own{L1,L2}(m);

    predicate wire_ContactKeys_csame{L1,L2}(wire_ContactKeys *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_ContactKeys_sized{L}(wire_ContactKeys *m) =
      m->_size == wire_ContactKeys_tsize(m);

    predicate wire_ContactKeys_valid{L}(wire_ContactKeys *m) =
      \valid(m) &&
      (m->verification_key.len == 0 || \valid_read(m->verification_key.data + (0 .. m->verification_key.len - 1))) &&
      (m->encapsulation_key.len == 0 || \valid_read(m->encapsulation_key.data + (0 .. m->encapsulation_key.len - 1)));

    predicate wire_ContactKeys_bufsep{L}(wire_ContactKeys *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->verification_key.len == 0 || \separated(b + (lo .. hi), m->verification_key.data + (0 .. m->verification_key.len - 1))) &&
      (m->encapsulation_key.len == 0 || \separated(b + (lo .. hi), m->encapsulation_key.data + (0 .. m->encapsulation_key.len - 1))));

    lemma wire_ContactKeys_verification_key_size_frame{L1,L2}: \forall wire_ContactKeys *m;
      wire_ContactKeys_dsame{L1,L2}(m) ==> \at(wire_ContactKeys_verification_key_size(m), L1) == \at(wire_ContactKeys_verification_key_size(m), L2);

    lemma wire_ContactKeys_encapsulation_key_size_frame{L1,L2}: \forall wire_ContactKeys *m;
      wire_ContactKeys_dsame{L1,L2}(m) ==> \at(wire_ContactKeys_encapsulation_key_size(m), L1) == \at(wire_ContactKeys_encapsulation_key_size(m), L2);

    lemma wire_ContactKeys_tsize_frame{L1,L2}: \forall wire_ContactKeys *m;
      wire_ContactKeys_dsame{L1,L2}(m) ==> \at(wire_ContactKeys_tsize(m), L1) == \at(wire_ContactKeys_tsize(m), L2);

    lemma wire_ContactKeys_sized_frame{L1,L2}: \forall wire_ContactKeys *m;
      wire_ContactKeys_dsame{L1,L2}(m) ==> wire_ContactKeys_csame{L1,L2}(m) ==> wire_ContactKeys_sized{L1}(m) ==> wire_ContactKeys_sized{L2}(m);

    lemma wire_ContactKeys_dsame_trans{L1,L2,L3}: \forall wire_ContactKeys *m;
      wire_ContactKeys_dsame{L1,L2}(m) ==> wire_ContactKeys_dsame{L2,L3}(m) ==> wire_ContactKeys_dsame{L1,L3}(m);

    lemma wire_ContactKeys_bufsep_sub{L}: \forall wire_ContactKeys *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_ContactKeys_bufsep(m, b, lo, hi) ==> wire_ContactKeys_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_ContactKeys_valid(m);
     assigns \nothing;
     ensures wire_ContactKeys_verification_key_size(m) >= 0;
     ensures wire_ContactKeys_encapsulation_key_size(m) >= 0;
     ensures wire_ContactKeys_tsize(m) >= 0;
  @/
  void wire_ContactKeys_tsize_nonneg(wire_ContactKeys *m)
  {
    /@ assert wire_ContactKeys_verification_key_size(m) >= 0; @/
    /@ assert wire_ContactKeys_encapsulation_key_size(m) >= 0; @/
  }
*/

/*@ requires wire_ContactKeys_valid(m);
    requires wire_ContactKeys_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_ContactKeys_tsize(m));
    ensures wire_ContactKeys_sized(m);
    ensures wire_ContactKeys_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_ContactKeys_size(const wire_ContactKeys *m)
{
	size_t s = 0;
	/*@ ghost wire_ContactKeys_tsize_nonneg((wire_ContactKeys *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_ContactKeys_verification_key_size(m), Pre) <= \at(wire_ContactKeys_tsize(m), Pre); */
	if (m->verification_key.len > 0) {
		s += 1
		   + gremlin_varint_size(m->verification_key.len)
		   + m->verification_key.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_ContactKeys_verification_key_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_ContactKeys_encapsulation_key_size(m), Pre) <= \at(wire_ContactKeys_tsize(m), Pre); */
	if (m->encapsulation_key.len > 0) {
		s += 1
		   + gremlin_varint_size(m->encapsulation_key.len)
		   + m->encapsulation_key.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_ContactKeys_encapsulation_key_size(m), Pre); */
	/*@ assert s == \at(wire_ContactKeys_tsize(m), Pre); */
	/*@ assert wire_ContactKeys_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_ContactKeys *)m)->_size = s;
	/*@ assert \at(m->verification_key.len, _Aw) == m->verification_key.len; */
	/*@ assert \at(m->encapsulation_key.len, _Aw) == m->encapsulation_key.len; */
	/*@ assert wire_ContactKeys_nown{_Aw,Here}((wire_ContactKeys *)m); */
	/*@ assert wire_ContactKeys_own{_Aw,Here}((wire_ContactKeys *)m); */
	/*@ assert wire_ContactKeys_dsame{_Aw,Here}(m); */
	/*@ assert wire_ContactKeys_dsame{Pre,Here}(m); */
	/*@ assert wire_ContactKeys_tsize(m) == \at(wire_ContactKeys_tsize(m), Pre); */
	return s;
}

/*@ requires wire_ContactKeys_valid(m) && wire_ContactKeys_sized(m);
    requires _off + wire_ContactKeys_verification_key_size(m) <= 0x7fffffffffffffff;
    requires wire_ContactKeys_verification_key_size(m) == 0 || \valid(_buf + (_off .. _off + wire_ContactKeys_verification_key_size(m) - 1));
    requires wire_ContactKeys_bufsep(m, _buf, _off, _off + wire_ContactKeys_verification_key_size(m) - 1);
    assigns _buf[_off .. _off + wire_ContactKeys_verification_key_size(m) - 1];
    ensures \result == \old(_off + wire_ContactKeys_verification_key_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_ContactKeys_encode_verification_key_at(const wire_ContactKeys *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_ContactKeys_tsize_nonneg((wire_ContactKeys *)m); */
	/*@ ghost _A0: ; */
	if (m->verification_key.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->verification_key.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->verification_key.data, m->verification_key.len);
	}
	return _off;
}

/*@ requires wire_ContactKeys_valid(m) && wire_ContactKeys_sized(m);
    requires _off + wire_ContactKeys_encapsulation_key_size(m) <= 0x7fffffffffffffff;
    requires wire_ContactKeys_encapsulation_key_size(m) == 0 || \valid(_buf + (_off .. _off + wire_ContactKeys_encapsulation_key_size(m) - 1));
    requires wire_ContactKeys_bufsep(m, _buf, _off, _off + wire_ContactKeys_encapsulation_key_size(m) - 1);
    assigns _buf[_off .. _off + wire_ContactKeys_encapsulation_key_size(m) - 1];
    ensures \result == \old(_off + wire_ContactKeys_encapsulation_key_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_ContactKeys_encode_encapsulation_key_at(const wire_ContactKeys *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_ContactKeys_tsize_nonneg((wire_ContactKeys *)m); */
	/*@ ghost _A1: ; */
	if (m->encapsulation_key.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->encapsulation_key.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->encapsulation_key.data, m->encapsulation_key.len);
	}
	return _off;
}

/*@ requires wire_ContactKeys_valid(m) && wire_ContactKeys_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_ContactKeys_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_ContactKeys_encode_at(const wire_ContactKeys *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_ContactKeys_tsize_nonneg((wire_ContactKeys *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_ContactKeys_verification_key_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_ContactKeys_encode_verification_key_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_ContactKeys_verification_key_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_ContactKeys_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_ContactKeys_encapsulation_key_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_ContactKeys_encode_encapsulation_key_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_ContactKeys_encapsulation_key_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_ContactKeys_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_ContactKeys_valid(m) && wire_ContactKeys_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_ContactKeys_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_ContactKeys_encode(const wire_ContactKeys *m, struct gremlin_writer *w)
{
	w->offset = wire_ContactKeys_encode_at(m, w->buf, w->offset);
}

typedef struct wire_ContactKeys_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	verification_key : 1;
		unsigned	encapsulation_key : 1;
	} _has;
	struct gremlin_bytes	verification_key;
	struct gremlin_bytes	encapsulation_key;
} wire_ContactKeys_reader;

/*@ predicate wire_ContactKeys_reader_spans{L}(wire_ContactKeys_reader *r, uint8_t *s, integer n) =
      (r->_has.verification_key ==> gremlin_span_at((uint8_t *)r->verification_key.data, r->verification_key.len, s, n)) &&
      (r->_has.encapsulation_key ==> gremlin_span_at((uint8_t *)r->encapsulation_key.data, r->encapsulation_key.len, s, n));
*/

/*@ predicate wire_ContactKeys_reader_ok{L}(wire_ContactKeys_reader *r, integer n) =
      r->src_len >= n &&
      wire_ContactKeys_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_ContactKeys_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_ContactKeys_reader_init(wire_ContactKeys_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_ContactKeys_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_ContactKeys_reader_spans: wire_ContactKeys_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 10u /* field 1, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->verification_key.data = d.bytes.data;
			r->verification_key.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->verification_key.data, r->verification_key.len, (uint8_t *)src, len); */
			r->_has.verification_key = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->encapsulation_key.data = d.bytes.data;
			r->encapsulation_key.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->encapsulation_key.data, r->encapsulation_key.len, (uint8_t *)src, len); */
			r->_has.encapsulation_key = 1;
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
    ensures r != \null && r->_has.verification_key ==> \result == r->verification_key;
    ensures !(r != \null && r->_has.verification_key) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_ContactKeys_reader_get_verification_key(const wire_ContactKeys_reader *r)
{
	if (r == NULL || !r->_has.verification_key) return (struct gremlin_bytes){ NULL, 0 };
	return r->verification_key;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.encapsulation_key ==> \result == r->encapsulation_key;
    ensures !(r != \null && r->_has.encapsulation_key) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_ContactKeys_reader_get_encapsulation_key(const wire_ContactKeys_reader *r)
{
	if (r == NULL || !r->_has.encapsulation_key) return (struct gremlin_bytes){ NULL, 0 };
	return r->encapsulation_key;
}

#endif
