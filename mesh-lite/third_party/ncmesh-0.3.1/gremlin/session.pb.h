#ifndef _SESSION_PROTO_PB_H_
#define _SESSION_PROTO_PB_H_

#include <stdbool.h>
#include "gremlin.h"

typedef enum wire_Flight {
	wire_Flight_FLIGHT_UNSPECIFIED = 0,
	wire_Flight_FLIGHT_M1 = 1,
	wire_Flight_FLIGHT_M2 = 2,
	wire_Flight_FLIGHT_M3 = 3,
	wire_Flight_FLIGHT_M4 = 4,
} wire_Flight;

typedef enum wire_Sender {
	wire_Sender_SENDER_UNSPECIFIED = 0,
	wire_Sender_SENDER_INITIATOR = 1,
	wire_Sender_SENDER_RESPONDER = 2,
} wire_Sender;

typedef enum wire_RecordType {
	wire_RecordType_RECORD_UNSPECIFIED = 0,
	wire_RecordType_RECORD_READY = 1,
	wire_RecordType_RECORD_READY_ACK = 2,
	wire_RecordType_RECORD_DATA = 3,
	wire_RecordType_RECORD_PATH_CHALLENGE = 4,
	wire_RecordType_RECORD_PATH_RESPONSE = 5,
	wire_RecordType_RECORD_REKEY_REQUEST = 6,
	wire_RecordType_RECORD_CLOSE = 7,
} wire_RecordType;

typedef enum wire_Channel {
	wire_Channel_CHANNEL_UNSPECIFIED = 0,
	wire_Channel_CHANNEL_CHUNK = 1,
	wire_Channel_CHANNEL_HINTS = 2,
	wire_Channel_CHANNEL_PATH_PING = 3,
	wire_Channel_CHANNEL_PATH_PONG = 4,
} wire_Channel;

typedef struct wire_Probe {
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	commitment;
	struct gremlin_bytes	padding;
	size_t	_size;
} wire_Probe;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Probe_cached_size(const wire_Probe *m)
{
	return m->_size;
}

/*@ axiomatic wire_Probe_tsize_ax {
    logic integer wire_Probe_nonce_size{L}(wire_Probe *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_Probe_commitment_size{L}(wire_Probe *m) =
      m->commitment.len > 0 ? 1 + varint_size(m->commitment.len) + m->commitment.len : 0;

    logic integer wire_Probe_padding_size{L}(wire_Probe *m) =
      m->padding.len > 0 ? 1 + varint_size(m->padding.len) + m->padding.len : 0;

    logic integer wire_Probe_tsize{L}(wire_Probe *m) =
      wire_Probe_nonce_size(m) +
      wire_Probe_commitment_size(m) +
      wire_Probe_padding_size(m);

    predicate wire_Probe_own{L1,L2}(wire_Probe *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->commitment.len, L1) == \at(m->commitment.len, L2) &&
      \at(m->commitment.data, L1) == \at(m->commitment.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_Probe_nown{L1,L2}(wire_Probe *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->commitment.len, L1) == \at(m->commitment.len, L2) &&
      \at(m->commitment.data, L1) == \at(m->commitment.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_Probe_dsame{L1,L2}(wire_Probe *m) =
      wire_Probe_own{L1,L2}(m);

    predicate wire_Probe_csame{L1,L2}(wire_Probe *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Probe_sized{L}(wire_Probe *m) =
      m->_size == wire_Probe_tsize(m);

    predicate wire_Probe_valid{L}(wire_Probe *m) =
      \valid(m) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->commitment.len == 0 || \valid_read(m->commitment.data + (0 .. m->commitment.len - 1))) &&
      (m->padding.len == 0 || \valid_read(m->padding.data + (0 .. m->padding.len - 1)));

    predicate wire_Probe_bufsep{L}(wire_Probe *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->commitment.len == 0 || \separated(b + (lo .. hi), m->commitment.data + (0 .. m->commitment.len - 1))) &&
      (m->padding.len == 0 || \separated(b + (lo .. hi), m->padding.data + (0 .. m->padding.len - 1))));

    lemma wire_Probe_nonce_size_frame{L1,L2}: \forall wire_Probe *m;
      wire_Probe_dsame{L1,L2}(m) ==> \at(wire_Probe_nonce_size(m), L1) == \at(wire_Probe_nonce_size(m), L2);

    lemma wire_Probe_commitment_size_frame{L1,L2}: \forall wire_Probe *m;
      wire_Probe_dsame{L1,L2}(m) ==> \at(wire_Probe_commitment_size(m), L1) == \at(wire_Probe_commitment_size(m), L2);

    lemma wire_Probe_padding_size_frame{L1,L2}: \forall wire_Probe *m;
      wire_Probe_dsame{L1,L2}(m) ==> \at(wire_Probe_padding_size(m), L1) == \at(wire_Probe_padding_size(m), L2);

    lemma wire_Probe_tsize_frame{L1,L2}: \forall wire_Probe *m;
      wire_Probe_dsame{L1,L2}(m) ==> \at(wire_Probe_tsize(m), L1) == \at(wire_Probe_tsize(m), L2);

    lemma wire_Probe_sized_frame{L1,L2}: \forall wire_Probe *m;
      wire_Probe_dsame{L1,L2}(m) ==> wire_Probe_csame{L1,L2}(m) ==> wire_Probe_sized{L1}(m) ==> wire_Probe_sized{L2}(m);

    lemma wire_Probe_dsame_trans{L1,L2,L3}: \forall wire_Probe *m;
      wire_Probe_dsame{L1,L2}(m) ==> wire_Probe_dsame{L2,L3}(m) ==> wire_Probe_dsame{L1,L3}(m);

    lemma wire_Probe_bufsep_sub{L}: \forall wire_Probe *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Probe_bufsep(m, b, lo, hi) ==> wire_Probe_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Probe_valid(m);
     assigns \nothing;
     ensures wire_Probe_nonce_size(m) >= 0;
     ensures wire_Probe_commitment_size(m) >= 0;
     ensures wire_Probe_padding_size(m) >= 0;
     ensures wire_Probe_tsize(m) >= 0;
  @/
  void wire_Probe_tsize_nonneg(wire_Probe *m)
  {
    /@ assert wire_Probe_nonce_size(m) >= 0; @/
    /@ assert wire_Probe_commitment_size(m) >= 0; @/
    /@ assert wire_Probe_padding_size(m) >= 0; @/
  }
*/

/*@ requires wire_Probe_valid(m);
    requires wire_Probe_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Probe_tsize(m));
    ensures wire_Probe_sized(m);
    ensures wire_Probe_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Probe_size(const wire_Probe *m)
{
	size_t s = 0;
	/*@ ghost wire_Probe_tsize_nonneg((wire_Probe *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Probe_nonce_size(m), Pre) <= \at(wire_Probe_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Probe_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Probe_commitment_size(m), Pre) <= \at(wire_Probe_tsize(m), Pre); */
	if (m->commitment.len > 0) {
		s += 1
		   + gremlin_varint_size(m->commitment.len)
		   + m->commitment.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Probe_commitment_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Probe_padding_size(m), Pre) <= \at(wire_Probe_tsize(m), Pre); */
	if (m->padding.len > 0) {
		s += 1
		   + gremlin_varint_size(m->padding.len)
		   + m->padding.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Probe_padding_size(m), Pre); */
	/*@ assert s == \at(wire_Probe_tsize(m), Pre); */
	/*@ assert wire_Probe_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Probe *)m)->_size = s;
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->commitment.len, _Aw) == m->commitment.len; */
	/*@ assert \at(m->padding.len, _Aw) == m->padding.len; */
	/*@ assert wire_Probe_nown{_Aw,Here}((wire_Probe *)m); */
	/*@ assert wire_Probe_own{_Aw,Here}((wire_Probe *)m); */
	/*@ assert wire_Probe_dsame{_Aw,Here}(m); */
	/*@ assert wire_Probe_dsame{Pre,Here}(m); */
	/*@ assert wire_Probe_tsize(m) == \at(wire_Probe_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Probe_valid(m) && wire_Probe_sized(m);
    requires _off + wire_Probe_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Probe_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Probe_nonce_size(m) - 1));
    requires wire_Probe_bufsep(m, _buf, _off, _off + wire_Probe_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Probe_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Probe_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Probe_encode_nonce_at(const wire_Probe *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Probe_tsize_nonneg((wire_Probe *)m); */
	/*@ ghost _A0: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_Probe_valid(m) && wire_Probe_sized(m);
    requires _off + wire_Probe_commitment_size(m) <= 0x7fffffffffffffff;
    requires wire_Probe_commitment_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Probe_commitment_size(m) - 1));
    requires wire_Probe_bufsep(m, _buf, _off, _off + wire_Probe_commitment_size(m) - 1);
    assigns _buf[_off .. _off + wire_Probe_commitment_size(m) - 1];
    ensures \result == \old(_off + wire_Probe_commitment_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Probe_encode_commitment_at(const wire_Probe *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Probe_tsize_nonneg((wire_Probe *)m); */
	/*@ ghost _A1: ; */
	if (m->commitment.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->commitment.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->commitment.data, m->commitment.len);
	}
	return _off;
}

/*@ requires wire_Probe_valid(m) && wire_Probe_sized(m);
    requires _off + wire_Probe_padding_size(m) <= 0x7fffffffffffffff;
    requires wire_Probe_padding_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Probe_padding_size(m) - 1));
    requires wire_Probe_bufsep(m, _buf, _off, _off + wire_Probe_padding_size(m) - 1);
    assigns _buf[_off .. _off + wire_Probe_padding_size(m) - 1];
    ensures \result == \old(_off + wire_Probe_padding_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Probe_encode_padding_at(const wire_Probe *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Probe_tsize_nonneg((wire_Probe *)m); */
	/*@ ghost _A2: ; */
	if (m->padding.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->padding.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->padding.data, m->padding.len);
	}
	return _off;
}

/*@ requires wire_Probe_valid(m) && wire_Probe_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Probe_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Probe_encode_at(const wire_Probe *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Probe_tsize_nonneg((wire_Probe *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Probe_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Probe_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Probe_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Probe_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Probe_commitment_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Probe_encode_commitment_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Probe_commitment_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Probe_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Probe_padding_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Probe_encode_padding_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Probe_padding_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Probe_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Probe_valid(m) && wire_Probe_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Probe_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Probe_encode(const wire_Probe *m, struct gremlin_writer *w)
{
	w->offset = wire_Probe_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Probe_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	nonce : 1;
		unsigned	commitment : 1;
		unsigned	padding : 1;
	} _has;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	commitment;
	struct gremlin_bytes	padding;
} wire_Probe_reader;

/*@ predicate wire_Probe_reader_spans{L}(wire_Probe_reader *r, uint8_t *s, integer n) =
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.commitment ==> gremlin_span_at((uint8_t *)r->commitment.data, r->commitment.len, s, n)) &&
      (r->_has.padding ==> gremlin_span_at((uint8_t *)r->padding.data, r->padding.len, s, n));
*/

/*@ predicate wire_Probe_reader_ok{L}(wire_Probe_reader *r, integer n) =
      r->src_len >= n &&
      wire_Probe_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Probe_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Probe_reader_init(wire_Probe_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Probe_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Probe_reader_spans: wire_Probe_reader_spans(r, (uint8_t *)src, len);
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
			r->nonce.data = d.bytes.data;
			r->nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, (uint8_t *)src, len); */
			r->_has.nonce = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->commitment.data = d.bytes.data;
			r->commitment.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->commitment.data, r->commitment.len, (uint8_t *)src, len); */
			r->_has.commitment = 1;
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
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Probe_reader_get_nonce(const wire_Probe_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.commitment ==> \result == r->commitment;
    ensures !(r != \null && r->_has.commitment) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Probe_reader_get_commitment(const wire_Probe_reader *r)
{
	if (r == NULL || !r->_has.commitment) return (struct gremlin_bytes){ NULL, 0 };
	return r->commitment;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.padding ==> \result == r->padding;
    ensures !(r != \null && r->_has.padding) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Probe_reader_get_padding(const wire_Probe_reader *r)
{
	if (r == NULL || !r->_has.padding) return (struct gremlin_bytes){ NULL, 0 };
	return r->padding;
}

typedef struct wire_Cookie {
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	commitment;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	tag;
	struct gremlin_bytes	padding;
	size_t	_size;
} wire_Cookie;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Cookie_cached_size(const wire_Cookie *m)
{
	return m->_size;
}

/*@ axiomatic wire_Cookie_tsize_ax {
    logic integer wire_Cookie_nonce_size{L}(wire_Cookie *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_Cookie_commitment_size{L}(wire_Cookie *m) =
      m->commitment.len > 0 ? 1 + varint_size(m->commitment.len) + m->commitment.len : 0;

    logic integer wire_Cookie_generation_size{L}(wire_Cookie *m) =
      m->generation.len > 0 ? 1 + varint_size(m->generation.len) + m->generation.len : 0;

    logic integer wire_Cookie_tag_size{L}(wire_Cookie *m) =
      m->tag.len > 0 ? 1 + varint_size(m->tag.len) + m->tag.len : 0;

    logic integer wire_Cookie_padding_size{L}(wire_Cookie *m) =
      m->padding.len > 0 ? 1 + varint_size(m->padding.len) + m->padding.len : 0;

    logic integer wire_Cookie_tsize{L}(wire_Cookie *m) =
      wire_Cookie_nonce_size(m) +
      wire_Cookie_commitment_size(m) +
      wire_Cookie_generation_size(m) +
      wire_Cookie_tag_size(m) +
      wire_Cookie_padding_size(m);

    predicate wire_Cookie_own{L1,L2}(wire_Cookie *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->commitment.len, L1) == \at(m->commitment.len, L2) &&
      \at(m->commitment.data, L1) == \at(m->commitment.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_Cookie_nown{L1,L2}(wire_Cookie *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->commitment.len, L1) == \at(m->commitment.len, L2) &&
      \at(m->commitment.data, L1) == \at(m->commitment.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_Cookie_dsame{L1,L2}(wire_Cookie *m) =
      wire_Cookie_own{L1,L2}(m);

    predicate wire_Cookie_csame{L1,L2}(wire_Cookie *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Cookie_sized{L}(wire_Cookie *m) =
      m->_size == wire_Cookie_tsize(m);

    predicate wire_Cookie_valid{L}(wire_Cookie *m) =
      \valid(m) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->commitment.len == 0 || \valid_read(m->commitment.data + (0 .. m->commitment.len - 1))) &&
      (m->generation.len == 0 || \valid_read(m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->tag.len == 0 || \valid_read(m->tag.data + (0 .. m->tag.len - 1))) &&
      (m->padding.len == 0 || \valid_read(m->padding.data + (0 .. m->padding.len - 1)));

    predicate wire_Cookie_bufsep{L}(wire_Cookie *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->commitment.len == 0 || \separated(b + (lo .. hi), m->commitment.data + (0 .. m->commitment.len - 1))) &&
      (m->generation.len == 0 || \separated(b + (lo .. hi), m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->tag.len == 0 || \separated(b + (lo .. hi), m->tag.data + (0 .. m->tag.len - 1))) &&
      (m->padding.len == 0 || \separated(b + (lo .. hi), m->padding.data + (0 .. m->padding.len - 1))));

    lemma wire_Cookie_nonce_size_frame{L1,L2}: \forall wire_Cookie *m;
      wire_Cookie_dsame{L1,L2}(m) ==> \at(wire_Cookie_nonce_size(m), L1) == \at(wire_Cookie_nonce_size(m), L2);

    lemma wire_Cookie_commitment_size_frame{L1,L2}: \forall wire_Cookie *m;
      wire_Cookie_dsame{L1,L2}(m) ==> \at(wire_Cookie_commitment_size(m), L1) == \at(wire_Cookie_commitment_size(m), L2);

    lemma wire_Cookie_generation_size_frame{L1,L2}: \forall wire_Cookie *m;
      wire_Cookie_dsame{L1,L2}(m) ==> \at(wire_Cookie_generation_size(m), L1) == \at(wire_Cookie_generation_size(m), L2);

    lemma wire_Cookie_tag_size_frame{L1,L2}: \forall wire_Cookie *m;
      wire_Cookie_dsame{L1,L2}(m) ==> \at(wire_Cookie_tag_size(m), L1) == \at(wire_Cookie_tag_size(m), L2);

    lemma wire_Cookie_padding_size_frame{L1,L2}: \forall wire_Cookie *m;
      wire_Cookie_dsame{L1,L2}(m) ==> \at(wire_Cookie_padding_size(m), L1) == \at(wire_Cookie_padding_size(m), L2);

    lemma wire_Cookie_tsize_frame{L1,L2}: \forall wire_Cookie *m;
      wire_Cookie_dsame{L1,L2}(m) ==> \at(wire_Cookie_tsize(m), L1) == \at(wire_Cookie_tsize(m), L2);

    lemma wire_Cookie_sized_frame{L1,L2}: \forall wire_Cookie *m;
      wire_Cookie_dsame{L1,L2}(m) ==> wire_Cookie_csame{L1,L2}(m) ==> wire_Cookie_sized{L1}(m) ==> wire_Cookie_sized{L2}(m);

    lemma wire_Cookie_dsame_trans{L1,L2,L3}: \forall wire_Cookie *m;
      wire_Cookie_dsame{L1,L2}(m) ==> wire_Cookie_dsame{L2,L3}(m) ==> wire_Cookie_dsame{L1,L3}(m);

    lemma wire_Cookie_bufsep_sub{L}: \forall wire_Cookie *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Cookie_bufsep(m, b, lo, hi) ==> wire_Cookie_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Cookie_valid(m);
     assigns \nothing;
     ensures wire_Cookie_nonce_size(m) >= 0;
     ensures wire_Cookie_commitment_size(m) >= 0;
     ensures wire_Cookie_generation_size(m) >= 0;
     ensures wire_Cookie_tag_size(m) >= 0;
     ensures wire_Cookie_padding_size(m) >= 0;
     ensures wire_Cookie_tsize(m) >= 0;
  @/
  void wire_Cookie_tsize_nonneg(wire_Cookie *m)
  {
    /@ assert wire_Cookie_nonce_size(m) >= 0; @/
    /@ assert wire_Cookie_commitment_size(m) >= 0; @/
    /@ assert wire_Cookie_generation_size(m) >= 0; @/
    /@ assert wire_Cookie_tag_size(m) >= 0; @/
    /@ assert wire_Cookie_padding_size(m) >= 0; @/
  }
*/

/*@ requires wire_Cookie_valid(m);
    requires wire_Cookie_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Cookie_tsize(m));
    ensures wire_Cookie_sized(m);
    ensures wire_Cookie_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Cookie_size(const wire_Cookie *m)
{
	size_t s = 0;
	/*@ ghost wire_Cookie_tsize_nonneg((wire_Cookie *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Cookie_nonce_size(m), Pre) <= \at(wire_Cookie_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Cookie_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Cookie_commitment_size(m), Pre) <= \at(wire_Cookie_tsize(m), Pre); */
	if (m->commitment.len > 0) {
		s += 1
		   + gremlin_varint_size(m->commitment.len)
		   + m->commitment.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Cookie_commitment_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Cookie_generation_size(m), Pre) <= \at(wire_Cookie_tsize(m), Pre); */
	if (m->generation.len > 0) {
		s += 1
		   + gremlin_varint_size(m->generation.len)
		   + m->generation.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Cookie_generation_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Cookie_tag_size(m), Pre) <= \at(wire_Cookie_tsize(m), Pre); */
	if (m->tag.len > 0) {
		s += 1
		   + gremlin_varint_size(m->tag.len)
		   + m->tag.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Cookie_tag_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Cookie_padding_size(m), Pre) <= \at(wire_Cookie_tsize(m), Pre); */
	if (m->padding.len > 0) {
		s += 1
		   + gremlin_varint_size(m->padding.len)
		   + m->padding.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Cookie_padding_size(m), Pre); */
	/*@ assert s == \at(wire_Cookie_tsize(m), Pre); */
	/*@ assert wire_Cookie_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Cookie *)m)->_size = s;
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->commitment.len, _Aw) == m->commitment.len; */
	/*@ assert \at(m->generation.len, _Aw) == m->generation.len; */
	/*@ assert \at(m->tag.len, _Aw) == m->tag.len; */
	/*@ assert \at(m->padding.len, _Aw) == m->padding.len; */
	/*@ assert wire_Cookie_nown{_Aw,Here}((wire_Cookie *)m); */
	/*@ assert wire_Cookie_own{_Aw,Here}((wire_Cookie *)m); */
	/*@ assert wire_Cookie_dsame{_Aw,Here}(m); */
	/*@ assert wire_Cookie_dsame{Pre,Here}(m); */
	/*@ assert wire_Cookie_tsize(m) == \at(wire_Cookie_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Cookie_valid(m) && wire_Cookie_sized(m);
    requires _off + wire_Cookie_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Cookie_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Cookie_nonce_size(m) - 1));
    requires wire_Cookie_bufsep(m, _buf, _off, _off + wire_Cookie_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Cookie_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Cookie_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Cookie_encode_nonce_at(const wire_Cookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Cookie_tsize_nonneg((wire_Cookie *)m); */
	/*@ ghost _A0: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_Cookie_valid(m) && wire_Cookie_sized(m);
    requires _off + wire_Cookie_commitment_size(m) <= 0x7fffffffffffffff;
    requires wire_Cookie_commitment_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Cookie_commitment_size(m) - 1));
    requires wire_Cookie_bufsep(m, _buf, _off, _off + wire_Cookie_commitment_size(m) - 1);
    assigns _buf[_off .. _off + wire_Cookie_commitment_size(m) - 1];
    ensures \result == \old(_off + wire_Cookie_commitment_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Cookie_encode_commitment_at(const wire_Cookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Cookie_tsize_nonneg((wire_Cookie *)m); */
	/*@ ghost _A1: ; */
	if (m->commitment.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->commitment.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->commitment.data, m->commitment.len);
	}
	return _off;
}

/*@ requires wire_Cookie_valid(m) && wire_Cookie_sized(m);
    requires _off + wire_Cookie_generation_size(m) <= 0x7fffffffffffffff;
    requires wire_Cookie_generation_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Cookie_generation_size(m) - 1));
    requires wire_Cookie_bufsep(m, _buf, _off, _off + wire_Cookie_generation_size(m) - 1);
    assigns _buf[_off .. _off + wire_Cookie_generation_size(m) - 1];
    ensures \result == \old(_off + wire_Cookie_generation_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Cookie_encode_generation_at(const wire_Cookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Cookie_tsize_nonneg((wire_Cookie *)m); */
	/*@ ghost _A2: ; */
	if (m->generation.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->generation.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->generation.data, m->generation.len);
	}
	return _off;
}

/*@ requires wire_Cookie_valid(m) && wire_Cookie_sized(m);
    requires _off + wire_Cookie_tag_size(m) <= 0x7fffffffffffffff;
    requires wire_Cookie_tag_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Cookie_tag_size(m) - 1));
    requires wire_Cookie_bufsep(m, _buf, _off, _off + wire_Cookie_tag_size(m) - 1);
    assigns _buf[_off .. _off + wire_Cookie_tag_size(m) - 1];
    ensures \result == \old(_off + wire_Cookie_tag_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Cookie_encode_tag_at(const wire_Cookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Cookie_tsize_nonneg((wire_Cookie *)m); */
	/*@ ghost _A3: ; */
	if (m->tag.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->tag.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->tag.data, m->tag.len);
	}
	return _off;
}

/*@ requires wire_Cookie_valid(m) && wire_Cookie_sized(m);
    requires _off + wire_Cookie_padding_size(m) <= 0x7fffffffffffffff;
    requires wire_Cookie_padding_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Cookie_padding_size(m) - 1));
    requires wire_Cookie_bufsep(m, _buf, _off, _off + wire_Cookie_padding_size(m) - 1);
    assigns _buf[_off .. _off + wire_Cookie_padding_size(m) - 1];
    ensures \result == \old(_off + wire_Cookie_padding_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Cookie_encode_padding_at(const wire_Cookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Cookie_tsize_nonneg((wire_Cookie *)m); */
	/*@ ghost _A4: ; */
	if (m->padding.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->padding.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->padding.data, m->padding.len);
	}
	return _off;
}

/*@ requires wire_Cookie_valid(m) && wire_Cookie_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Cookie_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Cookie_encode_at(const wire_Cookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Cookie_tsize_nonneg((wire_Cookie *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Cookie_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Cookie_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Cookie_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Cookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Cookie_commitment_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Cookie_encode_commitment_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Cookie_commitment_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Cookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Cookie_generation_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Cookie_encode_generation_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Cookie_generation_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Cookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Cookie_tag_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Cookie_encode_tag_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Cookie_tag_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Cookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Cookie_padding_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Cookie_encode_padding_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Cookie_padding_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Cookie_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Cookie_valid(m) && wire_Cookie_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Cookie_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Cookie_encode(const wire_Cookie *m, struct gremlin_writer *w)
{
	w->offset = wire_Cookie_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Cookie_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	nonce : 1;
		unsigned	commitment : 1;
		unsigned	generation : 1;
		unsigned	tag : 1;
		unsigned	padding : 1;
	} _has;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	commitment;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	tag;
	struct gremlin_bytes	padding;
} wire_Cookie_reader;

/*@ predicate wire_Cookie_reader_spans{L}(wire_Cookie_reader *r, uint8_t *s, integer n) =
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.commitment ==> gremlin_span_at((uint8_t *)r->commitment.data, r->commitment.len, s, n)) &&
      (r->_has.generation ==> gremlin_span_at((uint8_t *)r->generation.data, r->generation.len, s, n)) &&
      (r->_has.tag ==> gremlin_span_at((uint8_t *)r->tag.data, r->tag.len, s, n)) &&
      (r->_has.padding ==> gremlin_span_at((uint8_t *)r->padding.data, r->padding.len, s, n));
*/

/*@ predicate wire_Cookie_reader_ok{L}(wire_Cookie_reader *r, integer n) =
      r->src_len >= n &&
      wire_Cookie_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Cookie_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Cookie_reader_init(wire_Cookie_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Cookie_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Cookie_reader_spans: wire_Cookie_reader_spans(r, (uint8_t *)src, len);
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
			r->nonce.data = d.bytes.data;
			r->nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, (uint8_t *)src, len); */
			r->_has.nonce = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->commitment.data = d.bytes.data;
			r->commitment.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->commitment.data, r->commitment.len, (uint8_t *)src, len); */
			r->_has.commitment = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->generation.data = d.bytes.data;
			r->generation.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->generation.data, r->generation.len, (uint8_t *)src, len); */
			r->_has.generation = 1;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->tag.data = d.bytes.data;
			r->tag.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->tag.data, r->tag.len, (uint8_t *)src, len); */
			r->_has.tag = 1;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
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
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Cookie_reader_get_nonce(const wire_Cookie_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.commitment ==> \result == r->commitment;
    ensures !(r != \null && r->_has.commitment) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Cookie_reader_get_commitment(const wire_Cookie_reader *r)
{
	if (r == NULL || !r->_has.commitment) return (struct gremlin_bytes){ NULL, 0 };
	return r->commitment;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.generation ==> \result == r->generation;
    ensures !(r != \null && r->_has.generation) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Cookie_reader_get_generation(const wire_Cookie_reader *r)
{
	if (r == NULL || !r->_has.generation) return (struct gremlin_bytes){ NULL, 0 };
	return r->generation;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.tag ==> \result == r->tag;
    ensures !(r != \null && r->_has.tag) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Cookie_reader_get_tag(const wire_Cookie_reader *r)
{
	if (r == NULL || !r->_has.tag) return (struct gremlin_bytes){ NULL, 0 };
	return r->tag;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.padding ==> \result == r->padding;
    ensures !(r != \null && r->_has.padding) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Cookie_reader_get_padding(const wire_Cookie_reader *r)
{
	if (r == NULL || !r->_has.padding) return (struct gremlin_bytes){ NULL, 0 };
	return r->padding;
}

typedef struct wire_Fragment {
	wire_Flight	flight;
	uint32_t	index;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	commitment;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	tag;
	struct gremlin_bytes	payload;
	size_t	_size;
} wire_Fragment;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Fragment_cached_size(const wire_Fragment *m)
{
	return m->_size;
}

/*@ axiomatic wire_Fragment_tsize_ax {
    logic integer wire_Fragment_flight_size{L}(wire_Fragment *m) =
      m->flight != 0 ? 1 + varint_size(enum_wire(m->flight)) : 0;

    logic integer wire_Fragment_index_size{L}(wire_Fragment *m) =
      m->index != 0 ? 1 + varint_size(m->index) : 0;

    logic integer wire_Fragment_nonce_size{L}(wire_Fragment *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_Fragment_commitment_size{L}(wire_Fragment *m) =
      m->commitment.len > 0 ? 1 + varint_size(m->commitment.len) + m->commitment.len : 0;

    logic integer wire_Fragment_generation_size{L}(wire_Fragment *m) =
      m->generation.len > 0 ? 1 + varint_size(m->generation.len) + m->generation.len : 0;

    logic integer wire_Fragment_tag_size{L}(wire_Fragment *m) =
      m->tag.len > 0 ? 1 + varint_size(m->tag.len) + m->tag.len : 0;

    logic integer wire_Fragment_payload_size{L}(wire_Fragment *m) =
      m->payload.len > 0 ? 1 + varint_size(m->payload.len) + m->payload.len : 0;

    logic integer wire_Fragment_tsize{L}(wire_Fragment *m) =
      wire_Fragment_flight_size(m) +
      wire_Fragment_index_size(m) +
      wire_Fragment_nonce_size(m) +
      wire_Fragment_commitment_size(m) +
      wire_Fragment_generation_size(m) +
      wire_Fragment_tag_size(m) +
      wire_Fragment_payload_size(m);

    predicate wire_Fragment_own{L1,L2}(wire_Fragment *m) =
      \at(m->flight, L1) == \at(m->flight, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->commitment.len, L1) == \at(m->commitment.len, L2) &&
      \at(m->commitment.data, L1) == \at(m->commitment.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_Fragment_nown{L1,L2}(wire_Fragment *m) =
      \at(m->flight, L1) == \at(m->flight, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->commitment.len, L1) == \at(m->commitment.len, L2) &&
      \at(m->commitment.data, L1) == \at(m->commitment.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_Fragment_dsame{L1,L2}(wire_Fragment *m) =
      wire_Fragment_own{L1,L2}(m);

    predicate wire_Fragment_csame{L1,L2}(wire_Fragment *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Fragment_sized{L}(wire_Fragment *m) =
      m->_size == wire_Fragment_tsize(m);

    predicate wire_Fragment_valid{L}(wire_Fragment *m) =
      \valid(m) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->commitment.len == 0 || \valid_read(m->commitment.data + (0 .. m->commitment.len - 1))) &&
      (m->generation.len == 0 || \valid_read(m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->tag.len == 0 || \valid_read(m->tag.data + (0 .. m->tag.len - 1))) &&
      (m->payload.len == 0 || \valid_read(m->payload.data + (0 .. m->payload.len - 1)));

    predicate wire_Fragment_bufsep{L}(wire_Fragment *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->commitment.len == 0 || \separated(b + (lo .. hi), m->commitment.data + (0 .. m->commitment.len - 1))) &&
      (m->generation.len == 0 || \separated(b + (lo .. hi), m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->tag.len == 0 || \separated(b + (lo .. hi), m->tag.data + (0 .. m->tag.len - 1))) &&
      (m->payload.len == 0 || \separated(b + (lo .. hi), m->payload.data + (0 .. m->payload.len - 1))));

    lemma wire_Fragment_flight_size_frame{L1,L2}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> \at(wire_Fragment_flight_size(m), L1) == \at(wire_Fragment_flight_size(m), L2);

    lemma wire_Fragment_index_size_frame{L1,L2}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> \at(wire_Fragment_index_size(m), L1) == \at(wire_Fragment_index_size(m), L2);

    lemma wire_Fragment_nonce_size_frame{L1,L2}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> \at(wire_Fragment_nonce_size(m), L1) == \at(wire_Fragment_nonce_size(m), L2);

    lemma wire_Fragment_commitment_size_frame{L1,L2}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> \at(wire_Fragment_commitment_size(m), L1) == \at(wire_Fragment_commitment_size(m), L2);

    lemma wire_Fragment_generation_size_frame{L1,L2}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> \at(wire_Fragment_generation_size(m), L1) == \at(wire_Fragment_generation_size(m), L2);

    lemma wire_Fragment_tag_size_frame{L1,L2}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> \at(wire_Fragment_tag_size(m), L1) == \at(wire_Fragment_tag_size(m), L2);

    lemma wire_Fragment_payload_size_frame{L1,L2}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> \at(wire_Fragment_payload_size(m), L1) == \at(wire_Fragment_payload_size(m), L2);

    lemma wire_Fragment_tsize_frame{L1,L2}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> \at(wire_Fragment_tsize(m), L1) == \at(wire_Fragment_tsize(m), L2);

    lemma wire_Fragment_sized_frame{L1,L2}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> wire_Fragment_csame{L1,L2}(m) ==> wire_Fragment_sized{L1}(m) ==> wire_Fragment_sized{L2}(m);

    lemma wire_Fragment_dsame_trans{L1,L2,L3}: \forall wire_Fragment *m;
      wire_Fragment_dsame{L1,L2}(m) ==> wire_Fragment_dsame{L2,L3}(m) ==> wire_Fragment_dsame{L1,L3}(m);

    lemma wire_Fragment_bufsep_sub{L}: \forall wire_Fragment *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Fragment_bufsep(m, b, lo, hi) ==> wire_Fragment_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Fragment_valid(m);
     assigns \nothing;
     ensures wire_Fragment_flight_size(m) >= 0;
     ensures wire_Fragment_index_size(m) >= 0;
     ensures wire_Fragment_nonce_size(m) >= 0;
     ensures wire_Fragment_commitment_size(m) >= 0;
     ensures wire_Fragment_generation_size(m) >= 0;
     ensures wire_Fragment_tag_size(m) >= 0;
     ensures wire_Fragment_payload_size(m) >= 0;
     ensures wire_Fragment_tsize(m) >= 0;
  @/
  void wire_Fragment_tsize_nonneg(wire_Fragment *m)
  {
    /@ assert wire_Fragment_flight_size(m) >= 0; @/
    /@ assert wire_Fragment_index_size(m) >= 0; @/
    /@ assert wire_Fragment_nonce_size(m) >= 0; @/
    /@ assert wire_Fragment_commitment_size(m) >= 0; @/
    /@ assert wire_Fragment_generation_size(m) >= 0; @/
    /@ assert wire_Fragment_tag_size(m) >= 0; @/
    /@ assert wire_Fragment_payload_size(m) >= 0; @/
  }
*/

/*@ requires wire_Fragment_valid(m);
    requires wire_Fragment_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Fragment_tsize(m));
    ensures wire_Fragment_sized(m);
    ensures wire_Fragment_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Fragment_size(const wire_Fragment *m)
{
	size_t s = 0;
	/*@ ghost wire_Fragment_tsize_nonneg((wire_Fragment *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Fragment_flight_size(m), Pre) <= \at(wire_Fragment_tsize(m), Pre); */
	if (m->flight != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->flight));
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Fragment_flight_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Fragment_index_size(m), Pre) <= \at(wire_Fragment_tsize(m), Pre); */
	if (m->index != 0) {
		s += 1 + gremlin_varint32_size(m->index);
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Fragment_index_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Fragment_nonce_size(m), Pre) <= \at(wire_Fragment_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Fragment_nonce_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Fragment_commitment_size(m), Pre) <= \at(wire_Fragment_tsize(m), Pre); */
	if (m->commitment.len > 0) {
		s += 1
		   + gremlin_varint_size(m->commitment.len)
		   + m->commitment.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Fragment_commitment_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Fragment_generation_size(m), Pre) <= \at(wire_Fragment_tsize(m), Pre); */
	if (m->generation.len > 0) {
		s += 1
		   + gremlin_varint_size(m->generation.len)
		   + m->generation.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Fragment_generation_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_Fragment_tag_size(m), Pre) <= \at(wire_Fragment_tsize(m), Pre); */
	if (m->tag.len > 0) {
		s += 1
		   + gremlin_varint_size(m->tag.len)
		   + m->tag.len;
	}
	/*@ assert s == \at(s, _A5) + \at(wire_Fragment_tag_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(wire_Fragment_payload_size(m), Pre) <= \at(wire_Fragment_tsize(m), Pre); */
	if (m->payload.len > 0) {
		s += 1
		   + gremlin_varint_size(m->payload.len)
		   + m->payload.len;
	}
	/*@ assert s == \at(s, _A6) + \at(wire_Fragment_payload_size(m), Pre); */
	/*@ assert s == \at(wire_Fragment_tsize(m), Pre); */
	/*@ assert wire_Fragment_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Fragment *)m)->_size = s;
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->commitment.len, _Aw) == m->commitment.len; */
	/*@ assert \at(m->generation.len, _Aw) == m->generation.len; */
	/*@ assert \at(m->tag.len, _Aw) == m->tag.len; */
	/*@ assert \at(m->payload.len, _Aw) == m->payload.len; */
	/*@ assert wire_Fragment_nown{_Aw,Here}((wire_Fragment *)m); */
	/*@ assert wire_Fragment_own{_Aw,Here}((wire_Fragment *)m); */
	/*@ assert wire_Fragment_dsame{_Aw,Here}(m); */
	/*@ assert wire_Fragment_dsame{Pre,Here}(m); */
	/*@ assert wire_Fragment_tsize(m) == \at(wire_Fragment_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Fragment_valid(m) && wire_Fragment_sized(m);
    requires _off + wire_Fragment_flight_size(m) <= 0x7fffffffffffffff;
    requires wire_Fragment_flight_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Fragment_flight_size(m) - 1));
    requires wire_Fragment_bufsep(m, _buf, _off, _off + wire_Fragment_flight_size(m) - 1);
    assigns _buf[_off .. _off + wire_Fragment_flight_size(m) - 1];
    ensures \result == \old(_off + wire_Fragment_flight_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Fragment_encode_flight_at(const wire_Fragment *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Fragment_tsize_nonneg((wire_Fragment *)m); */
	/*@ ghost _A0: ; */
	if (m->flight != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->flight));
	}
	return _off;
}

/*@ requires wire_Fragment_valid(m) && wire_Fragment_sized(m);
    requires _off + wire_Fragment_index_size(m) <= 0x7fffffffffffffff;
    requires wire_Fragment_index_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Fragment_index_size(m) - 1));
    requires wire_Fragment_bufsep(m, _buf, _off, _off + wire_Fragment_index_size(m) - 1);
    assigns _buf[_off .. _off + wire_Fragment_index_size(m) - 1];
    ensures \result == \old(_off + wire_Fragment_index_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Fragment_encode_index_at(const wire_Fragment *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Fragment_tsize_nonneg((wire_Fragment *)m); */
	/*@ ghost _A1: ; */
	if (m->index != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->index);
	}
	return _off;
}

/*@ requires wire_Fragment_valid(m) && wire_Fragment_sized(m);
    requires _off + wire_Fragment_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Fragment_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Fragment_nonce_size(m) - 1));
    requires wire_Fragment_bufsep(m, _buf, _off, _off + wire_Fragment_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Fragment_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Fragment_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Fragment_encode_nonce_at(const wire_Fragment *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Fragment_tsize_nonneg((wire_Fragment *)m); */
	/*@ ghost _A2: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_Fragment_valid(m) && wire_Fragment_sized(m);
    requires _off + wire_Fragment_commitment_size(m) <= 0x7fffffffffffffff;
    requires wire_Fragment_commitment_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Fragment_commitment_size(m) - 1));
    requires wire_Fragment_bufsep(m, _buf, _off, _off + wire_Fragment_commitment_size(m) - 1);
    assigns _buf[_off .. _off + wire_Fragment_commitment_size(m) - 1];
    ensures \result == \old(_off + wire_Fragment_commitment_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Fragment_encode_commitment_at(const wire_Fragment *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Fragment_tsize_nonneg((wire_Fragment *)m); */
	/*@ ghost _A3: ; */
	if (m->commitment.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->commitment.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->commitment.data, m->commitment.len);
	}
	return _off;
}

/*@ requires wire_Fragment_valid(m) && wire_Fragment_sized(m);
    requires _off + wire_Fragment_generation_size(m) <= 0x7fffffffffffffff;
    requires wire_Fragment_generation_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Fragment_generation_size(m) - 1));
    requires wire_Fragment_bufsep(m, _buf, _off, _off + wire_Fragment_generation_size(m) - 1);
    assigns _buf[_off .. _off + wire_Fragment_generation_size(m) - 1];
    ensures \result == \old(_off + wire_Fragment_generation_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Fragment_encode_generation_at(const wire_Fragment *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Fragment_tsize_nonneg((wire_Fragment *)m); */
	/*@ ghost _A4: ; */
	if (m->generation.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->generation.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->generation.data, m->generation.len);
	}
	return _off;
}

/*@ requires wire_Fragment_valid(m) && wire_Fragment_sized(m);
    requires _off + wire_Fragment_tag_size(m) <= 0x7fffffffffffffff;
    requires wire_Fragment_tag_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Fragment_tag_size(m) - 1));
    requires wire_Fragment_bufsep(m, _buf, _off, _off + wire_Fragment_tag_size(m) - 1);
    assigns _buf[_off .. _off + wire_Fragment_tag_size(m) - 1];
    ensures \result == \old(_off + wire_Fragment_tag_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Fragment_encode_tag_at(const wire_Fragment *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Fragment_tsize_nonneg((wire_Fragment *)m); */
	/*@ ghost _A5: ; */
	if (m->tag.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->tag.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->tag.data, m->tag.len);
	}
	return _off;
}

/*@ requires wire_Fragment_valid(m) && wire_Fragment_sized(m);
    requires _off + wire_Fragment_payload_size(m) <= 0x7fffffffffffffff;
    requires wire_Fragment_payload_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Fragment_payload_size(m) - 1));
    requires wire_Fragment_bufsep(m, _buf, _off, _off + wire_Fragment_payload_size(m) - 1);
    assigns _buf[_off .. _off + wire_Fragment_payload_size(m) - 1];
    ensures \result == \old(_off + wire_Fragment_payload_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Fragment_encode_payload_at(const wire_Fragment *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Fragment_tsize_nonneg((wire_Fragment *)m); */
	/*@ ghost _A6: ; */
	if (m->payload.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 58u);
		_off = gremlin_varint_encode_at(_buf, _off, m->payload.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->payload.data, m->payload.len);
	}
	return _off;
}

/*@ requires wire_Fragment_valid(m) && wire_Fragment_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Fragment_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Fragment_encode_at(const wire_Fragment *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Fragment_tsize_nonneg((wire_Fragment *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Fragment_flight_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Fragment_encode_flight_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Fragment_flight_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Fragment_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Fragment_index_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Fragment_encode_index_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Fragment_index_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Fragment_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Fragment_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Fragment_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Fragment_nonce_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Fragment_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Fragment_commitment_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Fragment_encode_commitment_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Fragment_commitment_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Fragment_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Fragment_generation_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Fragment_encode_generation_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Fragment_generation_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_Fragment_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Fragment_tag_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Fragment_encode_tag_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_Fragment_tag_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert wire_Fragment_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Fragment_payload_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Fragment_encode_payload_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(wire_Fragment_payload_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Fragment_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Fragment_valid(m) && wire_Fragment_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Fragment_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Fragment_encode(const wire_Fragment *m, struct gremlin_writer *w)
{
	w->offset = wire_Fragment_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Fragment_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	flight : 1;
		unsigned	index : 1;
		unsigned	nonce : 1;
		unsigned	commitment : 1;
		unsigned	generation : 1;
		unsigned	tag : 1;
		unsigned	payload : 1;
	} _has;
	wire_Flight	flight;
	uint32_t	index;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	commitment;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	tag;
	struct gremlin_bytes	payload;
} wire_Fragment_reader;

/*@ predicate wire_Fragment_reader_spans{L}(wire_Fragment_reader *r, uint8_t *s, integer n) =
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.commitment ==> gremlin_span_at((uint8_t *)r->commitment.data, r->commitment.len, s, n)) &&
      (r->_has.generation ==> gremlin_span_at((uint8_t *)r->generation.data, r->generation.len, s, n)) &&
      (r->_has.tag ==> gremlin_span_at((uint8_t *)r->tag.data, r->tag.len, s, n)) &&
      (r->_has.payload ==> gremlin_span_at((uint8_t *)r->payload.data, r->payload.len, s, n));
*/

/*@ predicate wire_Fragment_reader_ok{L}(wire_Fragment_reader *r, integer n) =
      r->src_len >= n &&
      wire_Fragment_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Fragment_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Fragment_reader_init(wire_Fragment_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Fragment_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Fragment_reader_spans: wire_Fragment_reader_spans(r, (uint8_t *)src, len);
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
			r->flight = (wire_Flight)(int32_t)(uint32_t)d.value;
			r->_has.flight = 1;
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
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->commitment.data = d.bytes.data;
			r->commitment.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->commitment.data, r->commitment.len, (uint8_t *)src, len); */
			r->_has.commitment = 1;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->generation.data = d.bytes.data;
			r->generation.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->generation.data, r->generation.len, (uint8_t *)src, len); */
			r->_has.generation = 1;
			continue;
		}
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->tag.data = d.bytes.data;
			r->tag.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->tag.data, r->tag.len, (uint8_t *)src, len); */
			r->_has.tag = 1;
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
    ensures r != \null && r->_has.flight ==> \result == r->flight;
    ensures !(r != \null && r->_has.flight) ==> \result == 0;
*/
static inline wire_Flight
wire_Fragment_reader_get_flight(const wire_Fragment_reader *r)
{
	if (r == NULL || !r->_has.flight) return 0;
	return r->flight;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.index ==> \result == r->index;
    ensures !(r != \null && r->_has.index) ==> \result == 0;
*/
static inline uint32_t
wire_Fragment_reader_get_index(const wire_Fragment_reader *r)
{
	if (r == NULL || !r->_has.index) return 0;
	return r->index;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Fragment_reader_get_nonce(const wire_Fragment_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.commitment ==> \result == r->commitment;
    ensures !(r != \null && r->_has.commitment) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Fragment_reader_get_commitment(const wire_Fragment_reader *r)
{
	if (r == NULL || !r->_has.commitment) return (struct gremlin_bytes){ NULL, 0 };
	return r->commitment;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.generation ==> \result == r->generation;
    ensures !(r != \null && r->_has.generation) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Fragment_reader_get_generation(const wire_Fragment_reader *r)
{
	if (r == NULL || !r->_has.generation) return (struct gremlin_bytes){ NULL, 0 };
	return r->generation;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.tag ==> \result == r->tag;
    ensures !(r != \null && r->_has.tag) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Fragment_reader_get_tag(const wire_Fragment_reader *r)
{
	if (r == NULL || !r->_has.tag) return (struct gremlin_bytes){ NULL, 0 };
	return r->tag;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.payload ==> \result == r->payload;
    ensures !(r != \null && r->_has.payload) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Fragment_reader_get_payload(const wire_Fragment_reader *r)
{
	if (r == NULL || !r->_has.payload) return (struct gremlin_bytes){ NULL, 0 };
	return r->payload;
}

typedef struct wire_Initiation {
	struct gremlin_bytes	suite;
	struct gremlin_bytes	association;
	struct gremlin_bytes	initiator;
	struct gremlin_bytes	responder;
	uint64_t	sequence;
	struct gremlin_bytes	nonce;
	size_t	_size;
} wire_Initiation;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Initiation_cached_size(const wire_Initiation *m)
{
	return m->_size;
}

/*@ axiomatic wire_Initiation_tsize_ax {
    logic integer wire_Initiation_suite_size{L}(wire_Initiation *m) =
      m->suite.len > 0 ? 1 + varint_size(m->suite.len) + m->suite.len : 0;

    logic integer wire_Initiation_association_size{L}(wire_Initiation *m) =
      m->association.len > 0 ? 1 + varint_size(m->association.len) + m->association.len : 0;

    logic integer wire_Initiation_initiator_size{L}(wire_Initiation *m) =
      m->initiator.len > 0 ? 1 + varint_size(m->initiator.len) + m->initiator.len : 0;

    logic integer wire_Initiation_responder_size{L}(wire_Initiation *m) =
      m->responder.len > 0 ? 1 + varint_size(m->responder.len) + m->responder.len : 0;

    logic integer wire_Initiation_sequence_size{L}(wire_Initiation *m) =
      m->sequence != 0 ? 1 + 8 : 0;

    logic integer wire_Initiation_nonce_size{L}(wire_Initiation *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_Initiation_tsize{L}(wire_Initiation *m) =
      wire_Initiation_suite_size(m) +
      wire_Initiation_association_size(m) +
      wire_Initiation_initiator_size(m) +
      wire_Initiation_responder_size(m) +
      wire_Initiation_sequence_size(m) +
      wire_Initiation_nonce_size(m);

    predicate wire_Initiation_own{L1,L2}(wire_Initiation *m) =
      \at(m->suite.len, L1) == \at(m->suite.len, L2) &&
      \at(m->suite.data, L1) == \at(m->suite.data, L2) &&
      \at(m->association.len, L1) == \at(m->association.len, L2) &&
      \at(m->association.data, L1) == \at(m->association.data, L2) &&
      \at(m->initiator.len, L1) == \at(m->initiator.len, L2) &&
      \at(m->initiator.data, L1) == \at(m->initiator.data, L2) &&
      \at(m->responder.len, L1) == \at(m->responder.len, L2) &&
      \at(m->responder.data, L1) == \at(m->responder.data, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2);

    predicate wire_Initiation_nown{L1,L2}(wire_Initiation *m) =
      \at(m->suite.len, L1) == \at(m->suite.len, L2) &&
      \at(m->suite.data, L1) == \at(m->suite.data, L2) &&
      \at(m->association.len, L1) == \at(m->association.len, L2) &&
      \at(m->association.data, L1) == \at(m->association.data, L2) &&
      \at(m->initiator.len, L1) == \at(m->initiator.len, L2) &&
      \at(m->initiator.data, L1) == \at(m->initiator.data, L2) &&
      \at(m->responder.len, L1) == \at(m->responder.len, L2) &&
      \at(m->responder.data, L1) == \at(m->responder.data, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2);

    predicate wire_Initiation_dsame{L1,L2}(wire_Initiation *m) =
      wire_Initiation_own{L1,L2}(m);

    predicate wire_Initiation_csame{L1,L2}(wire_Initiation *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Initiation_sized{L}(wire_Initiation *m) =
      m->_size == wire_Initiation_tsize(m);

    predicate wire_Initiation_valid{L}(wire_Initiation *m) =
      \valid(m) &&
      (m->suite.len == 0 || \valid_read(m->suite.data + (0 .. m->suite.len - 1))) &&
      (m->association.len == 0 || \valid_read(m->association.data + (0 .. m->association.len - 1))) &&
      (m->initiator.len == 0 || \valid_read(m->initiator.data + (0 .. m->initiator.len - 1))) &&
      (m->responder.len == 0 || \valid_read(m->responder.data + (0 .. m->responder.len - 1))) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1)));

    predicate wire_Initiation_bufsep{L}(wire_Initiation *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->suite.len == 0 || \separated(b + (lo .. hi), m->suite.data + (0 .. m->suite.len - 1))) &&
      (m->association.len == 0 || \separated(b + (lo .. hi), m->association.data + (0 .. m->association.len - 1))) &&
      (m->initiator.len == 0 || \separated(b + (lo .. hi), m->initiator.data + (0 .. m->initiator.len - 1))) &&
      (m->responder.len == 0 || \separated(b + (lo .. hi), m->responder.data + (0 .. m->responder.len - 1))) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))));

    lemma wire_Initiation_suite_size_frame{L1,L2}: \forall wire_Initiation *m;
      wire_Initiation_dsame{L1,L2}(m) ==> \at(wire_Initiation_suite_size(m), L1) == \at(wire_Initiation_suite_size(m), L2);

    lemma wire_Initiation_association_size_frame{L1,L2}: \forall wire_Initiation *m;
      wire_Initiation_dsame{L1,L2}(m) ==> \at(wire_Initiation_association_size(m), L1) == \at(wire_Initiation_association_size(m), L2);

    lemma wire_Initiation_initiator_size_frame{L1,L2}: \forall wire_Initiation *m;
      wire_Initiation_dsame{L1,L2}(m) ==> \at(wire_Initiation_initiator_size(m), L1) == \at(wire_Initiation_initiator_size(m), L2);

    lemma wire_Initiation_responder_size_frame{L1,L2}: \forall wire_Initiation *m;
      wire_Initiation_dsame{L1,L2}(m) ==> \at(wire_Initiation_responder_size(m), L1) == \at(wire_Initiation_responder_size(m), L2);

    lemma wire_Initiation_sequence_size_frame{L1,L2}: \forall wire_Initiation *m;
      wire_Initiation_dsame{L1,L2}(m) ==> \at(wire_Initiation_sequence_size(m), L1) == \at(wire_Initiation_sequence_size(m), L2);

    lemma wire_Initiation_nonce_size_frame{L1,L2}: \forall wire_Initiation *m;
      wire_Initiation_dsame{L1,L2}(m) ==> \at(wire_Initiation_nonce_size(m), L1) == \at(wire_Initiation_nonce_size(m), L2);

    lemma wire_Initiation_tsize_frame{L1,L2}: \forall wire_Initiation *m;
      wire_Initiation_dsame{L1,L2}(m) ==> \at(wire_Initiation_tsize(m), L1) == \at(wire_Initiation_tsize(m), L2);

    lemma wire_Initiation_sized_frame{L1,L2}: \forall wire_Initiation *m;
      wire_Initiation_dsame{L1,L2}(m) ==> wire_Initiation_csame{L1,L2}(m) ==> wire_Initiation_sized{L1}(m) ==> wire_Initiation_sized{L2}(m);

    lemma wire_Initiation_dsame_trans{L1,L2,L3}: \forall wire_Initiation *m;
      wire_Initiation_dsame{L1,L2}(m) ==> wire_Initiation_dsame{L2,L3}(m) ==> wire_Initiation_dsame{L1,L3}(m);

    lemma wire_Initiation_bufsep_sub{L}: \forall wire_Initiation *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Initiation_bufsep(m, b, lo, hi) ==> wire_Initiation_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Initiation_valid(m);
     assigns \nothing;
     ensures wire_Initiation_suite_size(m) >= 0;
     ensures wire_Initiation_association_size(m) >= 0;
     ensures wire_Initiation_initiator_size(m) >= 0;
     ensures wire_Initiation_responder_size(m) >= 0;
     ensures wire_Initiation_sequence_size(m) >= 0;
     ensures wire_Initiation_nonce_size(m) >= 0;
     ensures wire_Initiation_tsize(m) >= 0;
  @/
  void wire_Initiation_tsize_nonneg(wire_Initiation *m)
  {
    /@ assert wire_Initiation_suite_size(m) >= 0; @/
    /@ assert wire_Initiation_association_size(m) >= 0; @/
    /@ assert wire_Initiation_initiator_size(m) >= 0; @/
    /@ assert wire_Initiation_responder_size(m) >= 0; @/
    /@ assert wire_Initiation_sequence_size(m) >= 0; @/
    /@ assert wire_Initiation_nonce_size(m) >= 0; @/
  }
*/

/*@ requires wire_Initiation_valid(m);
    requires wire_Initiation_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Initiation_tsize(m));
    ensures wire_Initiation_sized(m);
    ensures wire_Initiation_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Initiation_size(const wire_Initiation *m)
{
	size_t s = 0;
	/*@ ghost wire_Initiation_tsize_nonneg((wire_Initiation *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Initiation_suite_size(m), Pre) <= \at(wire_Initiation_tsize(m), Pre); */
	if (m->suite.len > 0) {
		s += 1
		   + gremlin_varint_size(m->suite.len)
		   + m->suite.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Initiation_suite_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Initiation_association_size(m), Pre) <= \at(wire_Initiation_tsize(m), Pre); */
	if (m->association.len > 0) {
		s += 1
		   + gremlin_varint_size(m->association.len)
		   + m->association.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Initiation_association_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Initiation_initiator_size(m), Pre) <= \at(wire_Initiation_tsize(m), Pre); */
	if (m->initiator.len > 0) {
		s += 1
		   + gremlin_varint_size(m->initiator.len)
		   + m->initiator.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Initiation_initiator_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Initiation_responder_size(m), Pre) <= \at(wire_Initiation_tsize(m), Pre); */
	if (m->responder.len > 0) {
		s += 1
		   + gremlin_varint_size(m->responder.len)
		   + m->responder.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Initiation_responder_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Initiation_sequence_size(m), Pre) <= \at(wire_Initiation_tsize(m), Pre); */
	if (m->sequence != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Initiation_sequence_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_Initiation_nonce_size(m), Pre) <= \at(wire_Initiation_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A5) + \at(wire_Initiation_nonce_size(m), Pre); */
	/*@ assert s == \at(wire_Initiation_tsize(m), Pre); */
	/*@ assert wire_Initiation_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Initiation *)m)->_size = s;
	/*@ assert \at(m->suite.len, _Aw) == m->suite.len; */
	/*@ assert \at(m->association.len, _Aw) == m->association.len; */
	/*@ assert \at(m->initiator.len, _Aw) == m->initiator.len; */
	/*@ assert \at(m->responder.len, _Aw) == m->responder.len; */
	/*@ assert \at(m->sequence, _Aw) == m->sequence; */
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert wire_Initiation_nown{_Aw,Here}((wire_Initiation *)m); */
	/*@ assert wire_Initiation_own{_Aw,Here}((wire_Initiation *)m); */
	/*@ assert wire_Initiation_dsame{_Aw,Here}(m); */
	/*@ assert wire_Initiation_dsame{Pre,Here}(m); */
	/*@ assert wire_Initiation_tsize(m) == \at(wire_Initiation_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Initiation_valid(m) && wire_Initiation_sized(m);
    requires _off + wire_Initiation_suite_size(m) <= 0x7fffffffffffffff;
    requires wire_Initiation_suite_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Initiation_suite_size(m) - 1));
    requires wire_Initiation_bufsep(m, _buf, _off, _off + wire_Initiation_suite_size(m) - 1);
    assigns _buf[_off .. _off + wire_Initiation_suite_size(m) - 1];
    ensures \result == \old(_off + wire_Initiation_suite_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Initiation_encode_suite_at(const wire_Initiation *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Initiation_tsize_nonneg((wire_Initiation *)m); */
	/*@ ghost _A0: ; */
	if (m->suite.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->suite.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->suite.data, m->suite.len);
	}
	return _off;
}

/*@ requires wire_Initiation_valid(m) && wire_Initiation_sized(m);
    requires _off + wire_Initiation_association_size(m) <= 0x7fffffffffffffff;
    requires wire_Initiation_association_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Initiation_association_size(m) - 1));
    requires wire_Initiation_bufsep(m, _buf, _off, _off + wire_Initiation_association_size(m) - 1);
    assigns _buf[_off .. _off + wire_Initiation_association_size(m) - 1];
    ensures \result == \old(_off + wire_Initiation_association_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Initiation_encode_association_at(const wire_Initiation *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Initiation_tsize_nonneg((wire_Initiation *)m); */
	/*@ ghost _A1: ; */
	if (m->association.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->association.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->association.data, m->association.len);
	}
	return _off;
}

/*@ requires wire_Initiation_valid(m) && wire_Initiation_sized(m);
    requires _off + wire_Initiation_initiator_size(m) <= 0x7fffffffffffffff;
    requires wire_Initiation_initiator_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Initiation_initiator_size(m) - 1));
    requires wire_Initiation_bufsep(m, _buf, _off, _off + wire_Initiation_initiator_size(m) - 1);
    assigns _buf[_off .. _off + wire_Initiation_initiator_size(m) - 1];
    ensures \result == \old(_off + wire_Initiation_initiator_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Initiation_encode_initiator_at(const wire_Initiation *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Initiation_tsize_nonneg((wire_Initiation *)m); */
	/*@ ghost _A2: ; */
	if (m->initiator.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->initiator.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->initiator.data, m->initiator.len);
	}
	return _off;
}

/*@ requires wire_Initiation_valid(m) && wire_Initiation_sized(m);
    requires _off + wire_Initiation_responder_size(m) <= 0x7fffffffffffffff;
    requires wire_Initiation_responder_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Initiation_responder_size(m) - 1));
    requires wire_Initiation_bufsep(m, _buf, _off, _off + wire_Initiation_responder_size(m) - 1);
    assigns _buf[_off .. _off + wire_Initiation_responder_size(m) - 1];
    ensures \result == \old(_off + wire_Initiation_responder_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Initiation_encode_responder_at(const wire_Initiation *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Initiation_tsize_nonneg((wire_Initiation *)m); */
	/*@ ghost _A3: ; */
	if (m->responder.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->responder.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->responder.data, m->responder.len);
	}
	return _off;
}

/*@ requires wire_Initiation_valid(m) && wire_Initiation_sized(m);
    requires _off + wire_Initiation_sequence_size(m) <= 0x7fffffffffffffff;
    requires wire_Initiation_sequence_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Initiation_sequence_size(m) - 1));
    requires wire_Initiation_bufsep(m, _buf, _off, _off + wire_Initiation_sequence_size(m) - 1);
    assigns _buf[_off .. _off + wire_Initiation_sequence_size(m) - 1];
    ensures \result == \old(_off + wire_Initiation_sequence_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Initiation_encode_sequence_at(const wire_Initiation *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Initiation_tsize_nonneg((wire_Initiation *)m); */
	/*@ ghost _A4: ; */
	if (m->sequence != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 41u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->sequence);
	}
	return _off;
}

/*@ requires wire_Initiation_valid(m) && wire_Initiation_sized(m);
    requires _off + wire_Initiation_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Initiation_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Initiation_nonce_size(m) - 1));
    requires wire_Initiation_bufsep(m, _buf, _off, _off + wire_Initiation_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Initiation_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Initiation_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Initiation_encode_nonce_at(const wire_Initiation *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Initiation_tsize_nonneg((wire_Initiation *)m); */
	/*@ ghost _A5: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_Initiation_valid(m) && wire_Initiation_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Initiation_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Initiation_encode_at(const wire_Initiation *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Initiation_tsize_nonneg((wire_Initiation *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Initiation_suite_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Initiation_encode_suite_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Initiation_suite_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Initiation_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Initiation_association_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Initiation_encode_association_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Initiation_association_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Initiation_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Initiation_initiator_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Initiation_encode_initiator_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Initiation_initiator_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Initiation_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Initiation_responder_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Initiation_encode_responder_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Initiation_responder_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Initiation_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Initiation_sequence_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Initiation_encode_sequence_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Initiation_sequence_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_Initiation_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Initiation_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Initiation_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_Initiation_nonce_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Initiation_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Initiation_valid(m) && wire_Initiation_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Initiation_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Initiation_encode(const wire_Initiation *m, struct gremlin_writer *w)
{
	w->offset = wire_Initiation_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Initiation_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	suite : 1;
		unsigned	association : 1;
		unsigned	initiator : 1;
		unsigned	responder : 1;
		unsigned	sequence : 1;
		unsigned	nonce : 1;
	} _has;
	struct gremlin_bytes	suite;
	struct gremlin_bytes	association;
	struct gremlin_bytes	initiator;
	struct gremlin_bytes	responder;
	uint64_t	sequence;
	struct gremlin_bytes	nonce;
} wire_Initiation_reader;

/*@ predicate wire_Initiation_reader_spans{L}(wire_Initiation_reader *r, uint8_t *s, integer n) =
      (r->_has.suite ==> gremlin_span_at((uint8_t *)r->suite.data, r->suite.len, s, n)) &&
      (r->_has.association ==> gremlin_span_at((uint8_t *)r->association.data, r->association.len, s, n)) &&
      (r->_has.initiator ==> gremlin_span_at((uint8_t *)r->initiator.data, r->initiator.len, s, n)) &&
      (r->_has.responder ==> gremlin_span_at((uint8_t *)r->responder.data, r->responder.len, s, n)) &&
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n));
*/

/*@ predicate wire_Initiation_reader_ok{L}(wire_Initiation_reader *r, integer n) =
      r->src_len >= n &&
      wire_Initiation_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Initiation_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Initiation_reader_init(wire_Initiation_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Initiation_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Initiation_reader_spans: wire_Initiation_reader_spans(r, (uint8_t *)src, len);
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
			r->suite.data = d.bytes.data;
			r->suite.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->suite.data, r->suite.len, (uint8_t *)src, len); */
			r->_has.suite = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->association.data = d.bytes.data;
			r->association.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->association.data, r->association.len, (uint8_t *)src, len); */
			r->_has.association = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->initiator.data = d.bytes.data;
			r->initiator.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->initiator.data, r->initiator.len, (uint8_t *)src, len); */
			r->_has.initiator = 1;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->responder.data = d.bytes.data;
			r->responder.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->responder.data, r->responder.len, (uint8_t *)src, len); */
			r->_has.responder = 1;
			continue;
		}
		if (t.value == 41u /* field 5, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->sequence = d.value;
			r->_has.sequence = true;
			continue;
		}
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX */) {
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
    ensures r != \null && r->_has.suite ==> \result == r->suite;
    ensures !(r != \null && r->_has.suite) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Initiation_reader_get_suite(const wire_Initiation_reader *r)
{
	if (r == NULL || !r->_has.suite) return (struct gremlin_bytes){ NULL, 0 };
	return r->suite;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.association ==> \result == r->association;
    ensures !(r != \null && r->_has.association) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Initiation_reader_get_association(const wire_Initiation_reader *r)
{
	if (r == NULL || !r->_has.association) return (struct gremlin_bytes){ NULL, 0 };
	return r->association;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.initiator ==> \result == r->initiator;
    ensures !(r != \null && r->_has.initiator) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Initiation_reader_get_initiator(const wire_Initiation_reader *r)
{
	if (r == NULL || !r->_has.initiator) return (struct gremlin_bytes){ NULL, 0 };
	return r->initiator;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.responder ==> \result == r->responder;
    ensures !(r != \null && r->_has.responder) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Initiation_reader_get_responder(const wire_Initiation_reader *r)
{
	if (r == NULL || !r->_has.responder) return (struct gremlin_bytes){ NULL, 0 };
	return r->responder;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sequence ==> \result == r->sequence;
    ensures !(r != \null && r->_has.sequence) ==> \result == 0;
*/
static inline uint64_t
wire_Initiation_reader_get_sequence(const wire_Initiation_reader *r)
{
	if (r == NULL || !r->_has.sequence) return 0;
	return r->sequence;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Initiation_reader_get_nonce(const wire_Initiation_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

typedef struct wire_M1 {
	struct gremlin_bytes	domain;
	struct gremlin_bytes	initiation;
	struct gremlin_bytes	signature;
	size_t	_size;
} wire_M1;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_M1_cached_size(const wire_M1 *m)
{
	return m->_size;
}

/*@ axiomatic wire_M1_tsize_ax {
    logic integer wire_M1_domain_size{L}(wire_M1 *m) =
      m->domain.len > 0 ? 1 + varint_size(m->domain.len) + m->domain.len : 0;

    logic integer wire_M1_initiation_size{L}(wire_M1 *m) =
      m->initiation.len > 0 ? 1 + varint_size(m->initiation.len) + m->initiation.len : 0;

    logic integer wire_M1_signature_size{L}(wire_M1 *m) =
      m->signature.len > 0 ? 1 + varint_size(m->signature.len) + m->signature.len : 0;

    logic integer wire_M1_tsize{L}(wire_M1 *m) =
      wire_M1_domain_size(m) +
      wire_M1_initiation_size(m) +
      wire_M1_signature_size(m);

    predicate wire_M1_own{L1,L2}(wire_M1 *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->initiation.len, L1) == \at(m->initiation.len, L2) &&
      \at(m->initiation.data, L1) == \at(m->initiation.data, L2) &&
      \at(m->signature.len, L1) == \at(m->signature.len, L2) &&
      \at(m->signature.data, L1) == \at(m->signature.data, L2);

    predicate wire_M1_nown{L1,L2}(wire_M1 *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->initiation.len, L1) == \at(m->initiation.len, L2) &&
      \at(m->initiation.data, L1) == \at(m->initiation.data, L2) &&
      \at(m->signature.len, L1) == \at(m->signature.len, L2) &&
      \at(m->signature.data, L1) == \at(m->signature.data, L2);

    predicate wire_M1_dsame{L1,L2}(wire_M1 *m) =
      wire_M1_own{L1,L2}(m);

    predicate wire_M1_csame{L1,L2}(wire_M1 *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_M1_sized{L}(wire_M1 *m) =
      m->_size == wire_M1_tsize(m);

    predicate wire_M1_valid{L}(wire_M1 *m) =
      \valid(m) &&
      (m->domain.len == 0 || \valid_read(m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->initiation.len == 0 || \valid_read(m->initiation.data + (0 .. m->initiation.len - 1))) &&
      (m->signature.len == 0 || \valid_read(m->signature.data + (0 .. m->signature.len - 1)));

    predicate wire_M1_bufsep{L}(wire_M1 *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->domain.len == 0 || \separated(b + (lo .. hi), m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->initiation.len == 0 || \separated(b + (lo .. hi), m->initiation.data + (0 .. m->initiation.len - 1))) &&
      (m->signature.len == 0 || \separated(b + (lo .. hi), m->signature.data + (0 .. m->signature.len - 1))));

    lemma wire_M1_domain_size_frame{L1,L2}: \forall wire_M1 *m;
      wire_M1_dsame{L1,L2}(m) ==> \at(wire_M1_domain_size(m), L1) == \at(wire_M1_domain_size(m), L2);

    lemma wire_M1_initiation_size_frame{L1,L2}: \forall wire_M1 *m;
      wire_M1_dsame{L1,L2}(m) ==> \at(wire_M1_initiation_size(m), L1) == \at(wire_M1_initiation_size(m), L2);

    lemma wire_M1_signature_size_frame{L1,L2}: \forall wire_M1 *m;
      wire_M1_dsame{L1,L2}(m) ==> \at(wire_M1_signature_size(m), L1) == \at(wire_M1_signature_size(m), L2);

    lemma wire_M1_tsize_frame{L1,L2}: \forall wire_M1 *m;
      wire_M1_dsame{L1,L2}(m) ==> \at(wire_M1_tsize(m), L1) == \at(wire_M1_tsize(m), L2);

    lemma wire_M1_sized_frame{L1,L2}: \forall wire_M1 *m;
      wire_M1_dsame{L1,L2}(m) ==> wire_M1_csame{L1,L2}(m) ==> wire_M1_sized{L1}(m) ==> wire_M1_sized{L2}(m);

    lemma wire_M1_dsame_trans{L1,L2,L3}: \forall wire_M1 *m;
      wire_M1_dsame{L1,L2}(m) ==> wire_M1_dsame{L2,L3}(m) ==> wire_M1_dsame{L1,L3}(m);

    lemma wire_M1_bufsep_sub{L}: \forall wire_M1 *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_M1_bufsep(m, b, lo, hi) ==> wire_M1_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_M1_valid(m);
     assigns \nothing;
     ensures wire_M1_domain_size(m) >= 0;
     ensures wire_M1_initiation_size(m) >= 0;
     ensures wire_M1_signature_size(m) >= 0;
     ensures wire_M1_tsize(m) >= 0;
  @/
  void wire_M1_tsize_nonneg(wire_M1 *m)
  {
    /@ assert wire_M1_domain_size(m) >= 0; @/
    /@ assert wire_M1_initiation_size(m) >= 0; @/
    /@ assert wire_M1_signature_size(m) >= 0; @/
  }
*/

/*@ requires wire_M1_valid(m);
    requires wire_M1_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_M1_tsize(m));
    ensures wire_M1_sized(m);
    ensures wire_M1_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_M1_size(const wire_M1 *m)
{
	size_t s = 0;
	/*@ ghost wire_M1_tsize_nonneg((wire_M1 *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_M1_domain_size(m), Pre) <= \at(wire_M1_tsize(m), Pre); */
	if (m->domain.len > 0) {
		s += 1
		   + gremlin_varint_size(m->domain.len)
		   + m->domain.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_M1_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_M1_initiation_size(m), Pre) <= \at(wire_M1_tsize(m), Pre); */
	if (m->initiation.len > 0) {
		s += 1
		   + gremlin_varint_size(m->initiation.len)
		   + m->initiation.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_M1_initiation_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_M1_signature_size(m), Pre) <= \at(wire_M1_tsize(m), Pre); */
	if (m->signature.len > 0) {
		s += 1
		   + gremlin_varint_size(m->signature.len)
		   + m->signature.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_M1_signature_size(m), Pre); */
	/*@ assert s == \at(wire_M1_tsize(m), Pre); */
	/*@ assert wire_M1_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_M1 *)m)->_size = s;
	/*@ assert \at(m->domain.len, _Aw) == m->domain.len; */
	/*@ assert \at(m->initiation.len, _Aw) == m->initiation.len; */
	/*@ assert \at(m->signature.len, _Aw) == m->signature.len; */
	/*@ assert wire_M1_nown{_Aw,Here}((wire_M1 *)m); */
	/*@ assert wire_M1_own{_Aw,Here}((wire_M1 *)m); */
	/*@ assert wire_M1_dsame{_Aw,Here}(m); */
	/*@ assert wire_M1_dsame{Pre,Here}(m); */
	/*@ assert wire_M1_tsize(m) == \at(wire_M1_tsize(m), Pre); */
	return s;
}

/*@ requires wire_M1_valid(m) && wire_M1_sized(m);
    requires _off + wire_M1_domain_size(m) <= 0x7fffffffffffffff;
    requires wire_M1_domain_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M1_domain_size(m) - 1));
    requires wire_M1_bufsep(m, _buf, _off, _off + wire_M1_domain_size(m) - 1);
    assigns _buf[_off .. _off + wire_M1_domain_size(m) - 1];
    ensures \result == \old(_off + wire_M1_domain_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M1_encode_domain_at(const wire_M1 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M1_tsize_nonneg((wire_M1 *)m); */
	/*@ ghost _A0: ; */
	if (m->domain.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->domain.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->domain.data, m->domain.len);
	}
	return _off;
}

/*@ requires wire_M1_valid(m) && wire_M1_sized(m);
    requires _off + wire_M1_initiation_size(m) <= 0x7fffffffffffffff;
    requires wire_M1_initiation_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M1_initiation_size(m) - 1));
    requires wire_M1_bufsep(m, _buf, _off, _off + wire_M1_initiation_size(m) - 1);
    assigns _buf[_off .. _off + wire_M1_initiation_size(m) - 1];
    ensures \result == \old(_off + wire_M1_initiation_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M1_encode_initiation_at(const wire_M1 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M1_tsize_nonneg((wire_M1 *)m); */
	/*@ ghost _A1: ; */
	if (m->initiation.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->initiation.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->initiation.data, m->initiation.len);
	}
	return _off;
}

/*@ requires wire_M1_valid(m) && wire_M1_sized(m);
    requires _off + wire_M1_signature_size(m) <= 0x7fffffffffffffff;
    requires wire_M1_signature_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M1_signature_size(m) - 1));
    requires wire_M1_bufsep(m, _buf, _off, _off + wire_M1_signature_size(m) - 1);
    assigns _buf[_off .. _off + wire_M1_signature_size(m) - 1];
    ensures \result == \old(_off + wire_M1_signature_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M1_encode_signature_at(const wire_M1 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M1_tsize_nonneg((wire_M1 *)m); */
	/*@ ghost _A2: ; */
	if (m->signature.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->signature.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->signature.data, m->signature.len);
	}
	return _off;
}

/*@ requires wire_M1_valid(m) && wire_M1_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_M1_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_M1_encode_at(const wire_M1 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M1_tsize_nonneg((wire_M1 *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_M1_domain_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M1_encode_domain_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_M1_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_M1_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M1_initiation_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M1_encode_initiation_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_M1_initiation_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_M1_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M1_signature_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M1_encode_signature_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_M1_signature_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_M1_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_M1_valid(m) && wire_M1_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_M1_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_M1_encode(const wire_M1 *m, struct gremlin_writer *w)
{
	w->offset = wire_M1_encode_at(m, w->buf, w->offset);
}

typedef struct wire_M1_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	domain : 1;
		unsigned	initiation : 1;
		unsigned	signature : 1;
	} _has;
	struct gremlin_bytes	domain;
	struct gremlin_bytes	initiation;
	struct gremlin_bytes	signature;
} wire_M1_reader;

/*@ predicate wire_M1_reader_spans{L}(wire_M1_reader *r, uint8_t *s, integer n) =
      (r->_has.domain ==> gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, s, n)) &&
      (r->_has.initiation ==> gremlin_span_at((uint8_t *)r->initiation.data, r->initiation.len, s, n)) &&
      (r->_has.signature ==> gremlin_span_at((uint8_t *)r->signature.data, r->signature.len, s, n));
*/

/*@ predicate wire_M1_reader_ok{L}(wire_M1_reader *r, integer n) =
      r->src_len >= n &&
      wire_M1_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_M1_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_M1_reader_init(wire_M1_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_M1_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_M1_reader_spans: wire_M1_reader_spans(r, (uint8_t *)src, len);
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
			r->initiation.data = d.bytes.data;
			r->initiation.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->initiation.data, r->initiation.len, (uint8_t *)src, len); */
			r->_has.initiation = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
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
wire_M1_reader_get_domain(const wire_M1_reader *r)
{
	if (r == NULL || !r->_has.domain) return (struct gremlin_bytes){ NULL, 0 };
	return r->domain;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.initiation ==> \result == r->initiation;
    ensures !(r != \null && r->_has.initiation) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M1_reader_get_initiation(const wire_M1_reader *r)
{
	if (r == NULL || !r->_has.initiation) return (struct gremlin_bytes){ NULL, 0 };
	return r->initiation;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.signature ==> \result == r->signature;
    ensures !(r != \null && r->_has.signature) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M1_reader_get_signature(const wire_M1_reader *r)
{
	if (r == NULL || !r->_has.signature) return (struct gremlin_bytes){ NULL, 0 };
	return r->signature;
}

typedef struct wire_M2 {
	struct gremlin_bytes	domain;
	struct gremlin_bytes	initiator_nonce;
	struct gremlin_bytes	responder_nonce;
	struct gremlin_bytes	ciphertext;
	struct gremlin_bytes	signature;
	struct gremlin_bytes	finished;
	size_t	_size;
} wire_M2;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_M2_cached_size(const wire_M2 *m)
{
	return m->_size;
}

/*@ axiomatic wire_M2_tsize_ax {
    logic integer wire_M2_domain_size{L}(wire_M2 *m) =
      m->domain.len > 0 ? 1 + varint_size(m->domain.len) + m->domain.len : 0;

    logic integer wire_M2_initiator_nonce_size{L}(wire_M2 *m) =
      m->initiator_nonce.len > 0 ? 1 + varint_size(m->initiator_nonce.len) + m->initiator_nonce.len : 0;

    logic integer wire_M2_responder_nonce_size{L}(wire_M2 *m) =
      m->responder_nonce.len > 0 ? 1 + varint_size(m->responder_nonce.len) + m->responder_nonce.len : 0;

    logic integer wire_M2_ciphertext_size{L}(wire_M2 *m) =
      m->ciphertext.len > 0 ? 1 + varint_size(m->ciphertext.len) + m->ciphertext.len : 0;

    logic integer wire_M2_signature_size{L}(wire_M2 *m) =
      m->signature.len > 0 ? 1 + varint_size(m->signature.len) + m->signature.len : 0;

    logic integer wire_M2_finished_size{L}(wire_M2 *m) =
      m->finished.len > 0 ? 1 + varint_size(m->finished.len) + m->finished.len : 0;

    logic integer wire_M2_tsize{L}(wire_M2 *m) =
      wire_M2_domain_size(m) +
      wire_M2_initiator_nonce_size(m) +
      wire_M2_responder_nonce_size(m) +
      wire_M2_ciphertext_size(m) +
      wire_M2_signature_size(m) +
      wire_M2_finished_size(m);

    predicate wire_M2_own{L1,L2}(wire_M2 *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->initiator_nonce.len, L1) == \at(m->initiator_nonce.len, L2) &&
      \at(m->initiator_nonce.data, L1) == \at(m->initiator_nonce.data, L2) &&
      \at(m->responder_nonce.len, L1) == \at(m->responder_nonce.len, L2) &&
      \at(m->responder_nonce.data, L1) == \at(m->responder_nonce.data, L2) &&
      \at(m->ciphertext.len, L1) == \at(m->ciphertext.len, L2) &&
      \at(m->ciphertext.data, L1) == \at(m->ciphertext.data, L2) &&
      \at(m->signature.len, L1) == \at(m->signature.len, L2) &&
      \at(m->signature.data, L1) == \at(m->signature.data, L2) &&
      \at(m->finished.len, L1) == \at(m->finished.len, L2) &&
      \at(m->finished.data, L1) == \at(m->finished.data, L2);

    predicate wire_M2_nown{L1,L2}(wire_M2 *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->initiator_nonce.len, L1) == \at(m->initiator_nonce.len, L2) &&
      \at(m->initiator_nonce.data, L1) == \at(m->initiator_nonce.data, L2) &&
      \at(m->responder_nonce.len, L1) == \at(m->responder_nonce.len, L2) &&
      \at(m->responder_nonce.data, L1) == \at(m->responder_nonce.data, L2) &&
      \at(m->ciphertext.len, L1) == \at(m->ciphertext.len, L2) &&
      \at(m->ciphertext.data, L1) == \at(m->ciphertext.data, L2) &&
      \at(m->signature.len, L1) == \at(m->signature.len, L2) &&
      \at(m->signature.data, L1) == \at(m->signature.data, L2) &&
      \at(m->finished.len, L1) == \at(m->finished.len, L2) &&
      \at(m->finished.data, L1) == \at(m->finished.data, L2);

    predicate wire_M2_dsame{L1,L2}(wire_M2 *m) =
      wire_M2_own{L1,L2}(m);

    predicate wire_M2_csame{L1,L2}(wire_M2 *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_M2_sized{L}(wire_M2 *m) =
      m->_size == wire_M2_tsize(m);

    predicate wire_M2_valid{L}(wire_M2 *m) =
      \valid(m) &&
      (m->domain.len == 0 || \valid_read(m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->initiator_nonce.len == 0 || \valid_read(m->initiator_nonce.data + (0 .. m->initiator_nonce.len - 1))) &&
      (m->responder_nonce.len == 0 || \valid_read(m->responder_nonce.data + (0 .. m->responder_nonce.len - 1))) &&
      (m->ciphertext.len == 0 || \valid_read(m->ciphertext.data + (0 .. m->ciphertext.len - 1))) &&
      (m->signature.len == 0 || \valid_read(m->signature.data + (0 .. m->signature.len - 1))) &&
      (m->finished.len == 0 || \valid_read(m->finished.data + (0 .. m->finished.len - 1)));

    predicate wire_M2_bufsep{L}(wire_M2 *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->domain.len == 0 || \separated(b + (lo .. hi), m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->initiator_nonce.len == 0 || \separated(b + (lo .. hi), m->initiator_nonce.data + (0 .. m->initiator_nonce.len - 1))) &&
      (m->responder_nonce.len == 0 || \separated(b + (lo .. hi), m->responder_nonce.data + (0 .. m->responder_nonce.len - 1))) &&
      (m->ciphertext.len == 0 || \separated(b + (lo .. hi), m->ciphertext.data + (0 .. m->ciphertext.len - 1))) &&
      (m->signature.len == 0 || \separated(b + (lo .. hi), m->signature.data + (0 .. m->signature.len - 1))) &&
      (m->finished.len == 0 || \separated(b + (lo .. hi), m->finished.data + (0 .. m->finished.len - 1))));

    lemma wire_M2_domain_size_frame{L1,L2}: \forall wire_M2 *m;
      wire_M2_dsame{L1,L2}(m) ==> \at(wire_M2_domain_size(m), L1) == \at(wire_M2_domain_size(m), L2);

    lemma wire_M2_initiator_nonce_size_frame{L1,L2}: \forall wire_M2 *m;
      wire_M2_dsame{L1,L2}(m) ==> \at(wire_M2_initiator_nonce_size(m), L1) == \at(wire_M2_initiator_nonce_size(m), L2);

    lemma wire_M2_responder_nonce_size_frame{L1,L2}: \forall wire_M2 *m;
      wire_M2_dsame{L1,L2}(m) ==> \at(wire_M2_responder_nonce_size(m), L1) == \at(wire_M2_responder_nonce_size(m), L2);

    lemma wire_M2_ciphertext_size_frame{L1,L2}: \forall wire_M2 *m;
      wire_M2_dsame{L1,L2}(m) ==> \at(wire_M2_ciphertext_size(m), L1) == \at(wire_M2_ciphertext_size(m), L2);

    lemma wire_M2_signature_size_frame{L1,L2}: \forall wire_M2 *m;
      wire_M2_dsame{L1,L2}(m) ==> \at(wire_M2_signature_size(m), L1) == \at(wire_M2_signature_size(m), L2);

    lemma wire_M2_finished_size_frame{L1,L2}: \forall wire_M2 *m;
      wire_M2_dsame{L1,L2}(m) ==> \at(wire_M2_finished_size(m), L1) == \at(wire_M2_finished_size(m), L2);

    lemma wire_M2_tsize_frame{L1,L2}: \forall wire_M2 *m;
      wire_M2_dsame{L1,L2}(m) ==> \at(wire_M2_tsize(m), L1) == \at(wire_M2_tsize(m), L2);

    lemma wire_M2_sized_frame{L1,L2}: \forall wire_M2 *m;
      wire_M2_dsame{L1,L2}(m) ==> wire_M2_csame{L1,L2}(m) ==> wire_M2_sized{L1}(m) ==> wire_M2_sized{L2}(m);

    lemma wire_M2_dsame_trans{L1,L2,L3}: \forall wire_M2 *m;
      wire_M2_dsame{L1,L2}(m) ==> wire_M2_dsame{L2,L3}(m) ==> wire_M2_dsame{L1,L3}(m);

    lemma wire_M2_bufsep_sub{L}: \forall wire_M2 *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_M2_bufsep(m, b, lo, hi) ==> wire_M2_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_M2_valid(m);
     assigns \nothing;
     ensures wire_M2_domain_size(m) >= 0;
     ensures wire_M2_initiator_nonce_size(m) >= 0;
     ensures wire_M2_responder_nonce_size(m) >= 0;
     ensures wire_M2_ciphertext_size(m) >= 0;
     ensures wire_M2_signature_size(m) >= 0;
     ensures wire_M2_finished_size(m) >= 0;
     ensures wire_M2_tsize(m) >= 0;
  @/
  void wire_M2_tsize_nonneg(wire_M2 *m)
  {
    /@ assert wire_M2_domain_size(m) >= 0; @/
    /@ assert wire_M2_initiator_nonce_size(m) >= 0; @/
    /@ assert wire_M2_responder_nonce_size(m) >= 0; @/
    /@ assert wire_M2_ciphertext_size(m) >= 0; @/
    /@ assert wire_M2_signature_size(m) >= 0; @/
    /@ assert wire_M2_finished_size(m) >= 0; @/
  }
*/

/*@ requires wire_M2_valid(m);
    requires wire_M2_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_M2_tsize(m));
    ensures wire_M2_sized(m);
    ensures wire_M2_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_M2_size(const wire_M2 *m)
{
	size_t s = 0;
	/*@ ghost wire_M2_tsize_nonneg((wire_M2 *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_M2_domain_size(m), Pre) <= \at(wire_M2_tsize(m), Pre); */
	if (m->domain.len > 0) {
		s += 1
		   + gremlin_varint_size(m->domain.len)
		   + m->domain.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_M2_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_M2_initiator_nonce_size(m), Pre) <= \at(wire_M2_tsize(m), Pre); */
	if (m->initiator_nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->initiator_nonce.len)
		   + m->initiator_nonce.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_M2_initiator_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_M2_responder_nonce_size(m), Pre) <= \at(wire_M2_tsize(m), Pre); */
	if (m->responder_nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->responder_nonce.len)
		   + m->responder_nonce.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_M2_responder_nonce_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_M2_ciphertext_size(m), Pre) <= \at(wire_M2_tsize(m), Pre); */
	if (m->ciphertext.len > 0) {
		s += 1
		   + gremlin_varint_size(m->ciphertext.len)
		   + m->ciphertext.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_M2_ciphertext_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_M2_signature_size(m), Pre) <= \at(wire_M2_tsize(m), Pre); */
	if (m->signature.len > 0) {
		s += 1
		   + gremlin_varint_size(m->signature.len)
		   + m->signature.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_M2_signature_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_M2_finished_size(m), Pre) <= \at(wire_M2_tsize(m), Pre); */
	if (m->finished.len > 0) {
		s += 1
		   + gremlin_varint_size(m->finished.len)
		   + m->finished.len;
	}
	/*@ assert s == \at(s, _A5) + \at(wire_M2_finished_size(m), Pre); */
	/*@ assert s == \at(wire_M2_tsize(m), Pre); */
	/*@ assert wire_M2_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_M2 *)m)->_size = s;
	/*@ assert \at(m->domain.len, _Aw) == m->domain.len; */
	/*@ assert \at(m->initiator_nonce.len, _Aw) == m->initiator_nonce.len; */
	/*@ assert \at(m->responder_nonce.len, _Aw) == m->responder_nonce.len; */
	/*@ assert \at(m->ciphertext.len, _Aw) == m->ciphertext.len; */
	/*@ assert \at(m->signature.len, _Aw) == m->signature.len; */
	/*@ assert \at(m->finished.len, _Aw) == m->finished.len; */
	/*@ assert wire_M2_nown{_Aw,Here}((wire_M2 *)m); */
	/*@ assert wire_M2_own{_Aw,Here}((wire_M2 *)m); */
	/*@ assert wire_M2_dsame{_Aw,Here}(m); */
	/*@ assert wire_M2_dsame{Pre,Here}(m); */
	/*@ assert wire_M2_tsize(m) == \at(wire_M2_tsize(m), Pre); */
	return s;
}

/*@ requires wire_M2_valid(m) && wire_M2_sized(m);
    requires _off + wire_M2_domain_size(m) <= 0x7fffffffffffffff;
    requires wire_M2_domain_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M2_domain_size(m) - 1));
    requires wire_M2_bufsep(m, _buf, _off, _off + wire_M2_domain_size(m) - 1);
    assigns _buf[_off .. _off + wire_M2_domain_size(m) - 1];
    ensures \result == \old(_off + wire_M2_domain_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M2_encode_domain_at(const wire_M2 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M2_tsize_nonneg((wire_M2 *)m); */
	/*@ ghost _A0: ; */
	if (m->domain.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->domain.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->domain.data, m->domain.len);
	}
	return _off;
}

/*@ requires wire_M2_valid(m) && wire_M2_sized(m);
    requires _off + wire_M2_initiator_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_M2_initiator_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M2_initiator_nonce_size(m) - 1));
    requires wire_M2_bufsep(m, _buf, _off, _off + wire_M2_initiator_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_M2_initiator_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_M2_initiator_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M2_encode_initiator_nonce_at(const wire_M2 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M2_tsize_nonneg((wire_M2 *)m); */
	/*@ ghost _A1: ; */
	if (m->initiator_nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->initiator_nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->initiator_nonce.data, m->initiator_nonce.len);
	}
	return _off;
}

/*@ requires wire_M2_valid(m) && wire_M2_sized(m);
    requires _off + wire_M2_responder_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_M2_responder_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M2_responder_nonce_size(m) - 1));
    requires wire_M2_bufsep(m, _buf, _off, _off + wire_M2_responder_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_M2_responder_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_M2_responder_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M2_encode_responder_nonce_at(const wire_M2 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M2_tsize_nonneg((wire_M2 *)m); */
	/*@ ghost _A2: ; */
	if (m->responder_nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->responder_nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->responder_nonce.data, m->responder_nonce.len);
	}
	return _off;
}

/*@ requires wire_M2_valid(m) && wire_M2_sized(m);
    requires _off + wire_M2_ciphertext_size(m) <= 0x7fffffffffffffff;
    requires wire_M2_ciphertext_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M2_ciphertext_size(m) - 1));
    requires wire_M2_bufsep(m, _buf, _off, _off + wire_M2_ciphertext_size(m) - 1);
    assigns _buf[_off .. _off + wire_M2_ciphertext_size(m) - 1];
    ensures \result == \old(_off + wire_M2_ciphertext_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M2_encode_ciphertext_at(const wire_M2 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M2_tsize_nonneg((wire_M2 *)m); */
	/*@ ghost _A3: ; */
	if (m->ciphertext.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->ciphertext.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->ciphertext.data, m->ciphertext.len);
	}
	return _off;
}

/*@ requires wire_M2_valid(m) && wire_M2_sized(m);
    requires _off + wire_M2_signature_size(m) <= 0x7fffffffffffffff;
    requires wire_M2_signature_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M2_signature_size(m) - 1));
    requires wire_M2_bufsep(m, _buf, _off, _off + wire_M2_signature_size(m) - 1);
    assigns _buf[_off .. _off + wire_M2_signature_size(m) - 1];
    ensures \result == \old(_off + wire_M2_signature_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M2_encode_signature_at(const wire_M2 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M2_tsize_nonneg((wire_M2 *)m); */
	/*@ ghost _A4: ; */
	if (m->signature.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->signature.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->signature.data, m->signature.len);
	}
	return _off;
}

/*@ requires wire_M2_valid(m) && wire_M2_sized(m);
    requires _off + wire_M2_finished_size(m) <= 0x7fffffffffffffff;
    requires wire_M2_finished_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M2_finished_size(m) - 1));
    requires wire_M2_bufsep(m, _buf, _off, _off + wire_M2_finished_size(m) - 1);
    assigns _buf[_off .. _off + wire_M2_finished_size(m) - 1];
    ensures \result == \old(_off + wire_M2_finished_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M2_encode_finished_at(const wire_M2 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M2_tsize_nonneg((wire_M2 *)m); */
	/*@ ghost _A5: ; */
	if (m->finished.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->finished.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->finished.data, m->finished.len);
	}
	return _off;
}

/*@ requires wire_M2_valid(m) && wire_M2_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_M2_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_M2_encode_at(const wire_M2 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M2_tsize_nonneg((wire_M2 *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_M2_domain_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M2_encode_domain_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_M2_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_M2_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M2_initiator_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M2_encode_initiator_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_M2_initiator_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_M2_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M2_responder_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M2_encode_responder_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_M2_responder_nonce_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_M2_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M2_ciphertext_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M2_encode_ciphertext_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_M2_ciphertext_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_M2_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M2_signature_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M2_encode_signature_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_M2_signature_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_M2_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M2_finished_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M2_encode_finished_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_M2_finished_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_M2_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_M2_valid(m) && wire_M2_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_M2_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_M2_encode(const wire_M2 *m, struct gremlin_writer *w)
{
	w->offset = wire_M2_encode_at(m, w->buf, w->offset);
}

typedef struct wire_M2_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	domain : 1;
		unsigned	initiator_nonce : 1;
		unsigned	responder_nonce : 1;
		unsigned	ciphertext : 1;
		unsigned	signature : 1;
		unsigned	finished : 1;
	} _has;
	struct gremlin_bytes	domain;
	struct gremlin_bytes	initiator_nonce;
	struct gremlin_bytes	responder_nonce;
	struct gremlin_bytes	ciphertext;
	struct gremlin_bytes	signature;
	struct gremlin_bytes	finished;
} wire_M2_reader;

/*@ predicate wire_M2_reader_spans{L}(wire_M2_reader *r, uint8_t *s, integer n) =
      (r->_has.domain ==> gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, s, n)) &&
      (r->_has.initiator_nonce ==> gremlin_span_at((uint8_t *)r->initiator_nonce.data, r->initiator_nonce.len, s, n)) &&
      (r->_has.responder_nonce ==> gremlin_span_at((uint8_t *)r->responder_nonce.data, r->responder_nonce.len, s, n)) &&
      (r->_has.ciphertext ==> gremlin_span_at((uint8_t *)r->ciphertext.data, r->ciphertext.len, s, n)) &&
      (r->_has.signature ==> gremlin_span_at((uint8_t *)r->signature.data, r->signature.len, s, n)) &&
      (r->_has.finished ==> gremlin_span_at((uint8_t *)r->finished.data, r->finished.len, s, n));
*/

/*@ predicate wire_M2_reader_ok{L}(wire_M2_reader *r, integer n) =
      r->src_len >= n &&
      wire_M2_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_M2_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_M2_reader_init(wire_M2_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_M2_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_M2_reader_spans: wire_M2_reader_spans(r, (uint8_t *)src, len);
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
			r->initiator_nonce.data = d.bytes.data;
			r->initiator_nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->initiator_nonce.data, r->initiator_nonce.len, (uint8_t *)src, len); */
			r->_has.initiator_nonce = 1;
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
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->ciphertext.data = d.bytes.data;
			r->ciphertext.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->ciphertext.data, r->ciphertext.len, (uint8_t *)src, len); */
			r->_has.ciphertext = 1;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->finished.data = d.bytes.data;
			r->finished.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->finished.data, r->finished.len, (uint8_t *)src, len); */
			r->_has.finished = 1;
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
wire_M2_reader_get_domain(const wire_M2_reader *r)
{
	if (r == NULL || !r->_has.domain) return (struct gremlin_bytes){ NULL, 0 };
	return r->domain;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.initiator_nonce ==> \result == r->initiator_nonce;
    ensures !(r != \null && r->_has.initiator_nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M2_reader_get_initiator_nonce(const wire_M2_reader *r)
{
	if (r == NULL || !r->_has.initiator_nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->initiator_nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.responder_nonce ==> \result == r->responder_nonce;
    ensures !(r != \null && r->_has.responder_nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M2_reader_get_responder_nonce(const wire_M2_reader *r)
{
	if (r == NULL || !r->_has.responder_nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->responder_nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.ciphertext ==> \result == r->ciphertext;
    ensures !(r != \null && r->_has.ciphertext) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M2_reader_get_ciphertext(const wire_M2_reader *r)
{
	if (r == NULL || !r->_has.ciphertext) return (struct gremlin_bytes){ NULL, 0 };
	return r->ciphertext;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.signature ==> \result == r->signature;
    ensures !(r != \null && r->_has.signature) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M2_reader_get_signature(const wire_M2_reader *r)
{
	if (r == NULL || !r->_has.signature) return (struct gremlin_bytes){ NULL, 0 };
	return r->signature;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.finished ==> \result == r->finished;
    ensures !(r != \null && r->_has.finished) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M2_reader_get_finished(const wire_M2_reader *r)
{
	if (r == NULL || !r->_has.finished) return (struct gremlin_bytes){ NULL, 0 };
	return r->finished;
}

typedef struct wire_M3 {
	struct gremlin_bytes	domain;
	struct gremlin_bytes	session;
	struct gremlin_bytes	signature;
	struct gremlin_bytes	finished;
	size_t	_size;
} wire_M3;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_M3_cached_size(const wire_M3 *m)
{
	return m->_size;
}

/*@ axiomatic wire_M3_tsize_ax {
    logic integer wire_M3_domain_size{L}(wire_M3 *m) =
      m->domain.len > 0 ? 1 + varint_size(m->domain.len) + m->domain.len : 0;

    logic integer wire_M3_session_size{L}(wire_M3 *m) =
      m->session.len > 0 ? 1 + varint_size(m->session.len) + m->session.len : 0;

    logic integer wire_M3_signature_size{L}(wire_M3 *m) =
      m->signature.len > 0 ? 1 + varint_size(m->signature.len) + m->signature.len : 0;

    logic integer wire_M3_finished_size{L}(wire_M3 *m) =
      m->finished.len > 0 ? 1 + varint_size(m->finished.len) + m->finished.len : 0;

    logic integer wire_M3_tsize{L}(wire_M3 *m) =
      wire_M3_domain_size(m) +
      wire_M3_session_size(m) +
      wire_M3_signature_size(m) +
      wire_M3_finished_size(m);

    predicate wire_M3_own{L1,L2}(wire_M3 *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->session.len, L1) == \at(m->session.len, L2) &&
      \at(m->session.data, L1) == \at(m->session.data, L2) &&
      \at(m->signature.len, L1) == \at(m->signature.len, L2) &&
      \at(m->signature.data, L1) == \at(m->signature.data, L2) &&
      \at(m->finished.len, L1) == \at(m->finished.len, L2) &&
      \at(m->finished.data, L1) == \at(m->finished.data, L2);

    predicate wire_M3_nown{L1,L2}(wire_M3 *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->session.len, L1) == \at(m->session.len, L2) &&
      \at(m->session.data, L1) == \at(m->session.data, L2) &&
      \at(m->signature.len, L1) == \at(m->signature.len, L2) &&
      \at(m->signature.data, L1) == \at(m->signature.data, L2) &&
      \at(m->finished.len, L1) == \at(m->finished.len, L2) &&
      \at(m->finished.data, L1) == \at(m->finished.data, L2);

    predicate wire_M3_dsame{L1,L2}(wire_M3 *m) =
      wire_M3_own{L1,L2}(m);

    predicate wire_M3_csame{L1,L2}(wire_M3 *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_M3_sized{L}(wire_M3 *m) =
      m->_size == wire_M3_tsize(m);

    predicate wire_M3_valid{L}(wire_M3 *m) =
      \valid(m) &&
      (m->domain.len == 0 || \valid_read(m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->session.len == 0 || \valid_read(m->session.data + (0 .. m->session.len - 1))) &&
      (m->signature.len == 0 || \valid_read(m->signature.data + (0 .. m->signature.len - 1))) &&
      (m->finished.len == 0 || \valid_read(m->finished.data + (0 .. m->finished.len - 1)));

    predicate wire_M3_bufsep{L}(wire_M3 *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->domain.len == 0 || \separated(b + (lo .. hi), m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->session.len == 0 || \separated(b + (lo .. hi), m->session.data + (0 .. m->session.len - 1))) &&
      (m->signature.len == 0 || \separated(b + (lo .. hi), m->signature.data + (0 .. m->signature.len - 1))) &&
      (m->finished.len == 0 || \separated(b + (lo .. hi), m->finished.data + (0 .. m->finished.len - 1))));

    lemma wire_M3_domain_size_frame{L1,L2}: \forall wire_M3 *m;
      wire_M3_dsame{L1,L2}(m) ==> \at(wire_M3_domain_size(m), L1) == \at(wire_M3_domain_size(m), L2);

    lemma wire_M3_session_size_frame{L1,L2}: \forall wire_M3 *m;
      wire_M3_dsame{L1,L2}(m) ==> \at(wire_M3_session_size(m), L1) == \at(wire_M3_session_size(m), L2);

    lemma wire_M3_signature_size_frame{L1,L2}: \forall wire_M3 *m;
      wire_M3_dsame{L1,L2}(m) ==> \at(wire_M3_signature_size(m), L1) == \at(wire_M3_signature_size(m), L2);

    lemma wire_M3_finished_size_frame{L1,L2}: \forall wire_M3 *m;
      wire_M3_dsame{L1,L2}(m) ==> \at(wire_M3_finished_size(m), L1) == \at(wire_M3_finished_size(m), L2);

    lemma wire_M3_tsize_frame{L1,L2}: \forall wire_M3 *m;
      wire_M3_dsame{L1,L2}(m) ==> \at(wire_M3_tsize(m), L1) == \at(wire_M3_tsize(m), L2);

    lemma wire_M3_sized_frame{L1,L2}: \forall wire_M3 *m;
      wire_M3_dsame{L1,L2}(m) ==> wire_M3_csame{L1,L2}(m) ==> wire_M3_sized{L1}(m) ==> wire_M3_sized{L2}(m);

    lemma wire_M3_dsame_trans{L1,L2,L3}: \forall wire_M3 *m;
      wire_M3_dsame{L1,L2}(m) ==> wire_M3_dsame{L2,L3}(m) ==> wire_M3_dsame{L1,L3}(m);

    lemma wire_M3_bufsep_sub{L}: \forall wire_M3 *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_M3_bufsep(m, b, lo, hi) ==> wire_M3_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_M3_valid(m);
     assigns \nothing;
     ensures wire_M3_domain_size(m) >= 0;
     ensures wire_M3_session_size(m) >= 0;
     ensures wire_M3_signature_size(m) >= 0;
     ensures wire_M3_finished_size(m) >= 0;
     ensures wire_M3_tsize(m) >= 0;
  @/
  void wire_M3_tsize_nonneg(wire_M3 *m)
  {
    /@ assert wire_M3_domain_size(m) >= 0; @/
    /@ assert wire_M3_session_size(m) >= 0; @/
    /@ assert wire_M3_signature_size(m) >= 0; @/
    /@ assert wire_M3_finished_size(m) >= 0; @/
  }
*/

/*@ requires wire_M3_valid(m);
    requires wire_M3_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_M3_tsize(m));
    ensures wire_M3_sized(m);
    ensures wire_M3_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_M3_size(const wire_M3 *m)
{
	size_t s = 0;
	/*@ ghost wire_M3_tsize_nonneg((wire_M3 *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_M3_domain_size(m), Pre) <= \at(wire_M3_tsize(m), Pre); */
	if (m->domain.len > 0) {
		s += 1
		   + gremlin_varint_size(m->domain.len)
		   + m->domain.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_M3_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_M3_session_size(m), Pre) <= \at(wire_M3_tsize(m), Pre); */
	if (m->session.len > 0) {
		s += 1
		   + gremlin_varint_size(m->session.len)
		   + m->session.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_M3_session_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_M3_signature_size(m), Pre) <= \at(wire_M3_tsize(m), Pre); */
	if (m->signature.len > 0) {
		s += 1
		   + gremlin_varint_size(m->signature.len)
		   + m->signature.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_M3_signature_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_M3_finished_size(m), Pre) <= \at(wire_M3_tsize(m), Pre); */
	if (m->finished.len > 0) {
		s += 1
		   + gremlin_varint_size(m->finished.len)
		   + m->finished.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_M3_finished_size(m), Pre); */
	/*@ assert s == \at(wire_M3_tsize(m), Pre); */
	/*@ assert wire_M3_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_M3 *)m)->_size = s;
	/*@ assert \at(m->domain.len, _Aw) == m->domain.len; */
	/*@ assert \at(m->session.len, _Aw) == m->session.len; */
	/*@ assert \at(m->signature.len, _Aw) == m->signature.len; */
	/*@ assert \at(m->finished.len, _Aw) == m->finished.len; */
	/*@ assert wire_M3_nown{_Aw,Here}((wire_M3 *)m); */
	/*@ assert wire_M3_own{_Aw,Here}((wire_M3 *)m); */
	/*@ assert wire_M3_dsame{_Aw,Here}(m); */
	/*@ assert wire_M3_dsame{Pre,Here}(m); */
	/*@ assert wire_M3_tsize(m) == \at(wire_M3_tsize(m), Pre); */
	return s;
}

/*@ requires wire_M3_valid(m) && wire_M3_sized(m);
    requires _off + wire_M3_domain_size(m) <= 0x7fffffffffffffff;
    requires wire_M3_domain_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M3_domain_size(m) - 1));
    requires wire_M3_bufsep(m, _buf, _off, _off + wire_M3_domain_size(m) - 1);
    assigns _buf[_off .. _off + wire_M3_domain_size(m) - 1];
    ensures \result == \old(_off + wire_M3_domain_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M3_encode_domain_at(const wire_M3 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M3_tsize_nonneg((wire_M3 *)m); */
	/*@ ghost _A0: ; */
	if (m->domain.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->domain.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->domain.data, m->domain.len);
	}
	return _off;
}

/*@ requires wire_M3_valid(m) && wire_M3_sized(m);
    requires _off + wire_M3_session_size(m) <= 0x7fffffffffffffff;
    requires wire_M3_session_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M3_session_size(m) - 1));
    requires wire_M3_bufsep(m, _buf, _off, _off + wire_M3_session_size(m) - 1);
    assigns _buf[_off .. _off + wire_M3_session_size(m) - 1];
    ensures \result == \old(_off + wire_M3_session_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M3_encode_session_at(const wire_M3 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M3_tsize_nonneg((wire_M3 *)m); */
	/*@ ghost _A1: ; */
	if (m->session.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->session.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->session.data, m->session.len);
	}
	return _off;
}

/*@ requires wire_M3_valid(m) && wire_M3_sized(m);
    requires _off + wire_M3_signature_size(m) <= 0x7fffffffffffffff;
    requires wire_M3_signature_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M3_signature_size(m) - 1));
    requires wire_M3_bufsep(m, _buf, _off, _off + wire_M3_signature_size(m) - 1);
    assigns _buf[_off .. _off + wire_M3_signature_size(m) - 1];
    ensures \result == \old(_off + wire_M3_signature_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M3_encode_signature_at(const wire_M3 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M3_tsize_nonneg((wire_M3 *)m); */
	/*@ ghost _A2: ; */
	if (m->signature.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->signature.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->signature.data, m->signature.len);
	}
	return _off;
}

/*@ requires wire_M3_valid(m) && wire_M3_sized(m);
    requires _off + wire_M3_finished_size(m) <= 0x7fffffffffffffff;
    requires wire_M3_finished_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M3_finished_size(m) - 1));
    requires wire_M3_bufsep(m, _buf, _off, _off + wire_M3_finished_size(m) - 1);
    assigns _buf[_off .. _off + wire_M3_finished_size(m) - 1];
    ensures \result == \old(_off + wire_M3_finished_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M3_encode_finished_at(const wire_M3 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M3_tsize_nonneg((wire_M3 *)m); */
	/*@ ghost _A3: ; */
	if (m->finished.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->finished.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->finished.data, m->finished.len);
	}
	return _off;
}

/*@ requires wire_M3_valid(m) && wire_M3_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_M3_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_M3_encode_at(const wire_M3 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M3_tsize_nonneg((wire_M3 *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_M3_domain_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M3_encode_domain_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_M3_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_M3_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M3_session_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M3_encode_session_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_M3_session_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_M3_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M3_signature_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M3_encode_signature_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_M3_signature_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_M3_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M3_finished_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M3_encode_finished_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_M3_finished_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_M3_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_M3_valid(m) && wire_M3_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_M3_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_M3_encode(const wire_M3 *m, struct gremlin_writer *w)
{
	w->offset = wire_M3_encode_at(m, w->buf, w->offset);
}

typedef struct wire_M3_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	domain : 1;
		unsigned	session : 1;
		unsigned	signature : 1;
		unsigned	finished : 1;
	} _has;
	struct gremlin_bytes	domain;
	struct gremlin_bytes	session;
	struct gremlin_bytes	signature;
	struct gremlin_bytes	finished;
} wire_M3_reader;

/*@ predicate wire_M3_reader_spans{L}(wire_M3_reader *r, uint8_t *s, integer n) =
      (r->_has.domain ==> gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, s, n)) &&
      (r->_has.session ==> gremlin_span_at((uint8_t *)r->session.data, r->session.len, s, n)) &&
      (r->_has.signature ==> gremlin_span_at((uint8_t *)r->signature.data, r->signature.len, s, n)) &&
      (r->_has.finished ==> gremlin_span_at((uint8_t *)r->finished.data, r->finished.len, s, n));
*/

/*@ predicate wire_M3_reader_ok{L}(wire_M3_reader *r, integer n) =
      r->src_len >= n &&
      wire_M3_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_M3_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_M3_reader_init(wire_M3_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_M3_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_M3_reader_spans: wire_M3_reader_spans(r, (uint8_t *)src, len);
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
			r->session.data = d.bytes.data;
			r->session.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->session.data, r->session.len, (uint8_t *)src, len); */
			r->_has.session = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->finished.data = d.bytes.data;
			r->finished.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->finished.data, r->finished.len, (uint8_t *)src, len); */
			r->_has.finished = 1;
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
wire_M3_reader_get_domain(const wire_M3_reader *r)
{
	if (r == NULL || !r->_has.domain) return (struct gremlin_bytes){ NULL, 0 };
	return r->domain;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.session ==> \result == r->session;
    ensures !(r != \null && r->_has.session) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M3_reader_get_session(const wire_M3_reader *r)
{
	if (r == NULL || !r->_has.session) return (struct gremlin_bytes){ NULL, 0 };
	return r->session;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.signature ==> \result == r->signature;
    ensures !(r != \null && r->_has.signature) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M3_reader_get_signature(const wire_M3_reader *r)
{
	if (r == NULL || !r->_has.signature) return (struct gremlin_bytes){ NULL, 0 };
	return r->signature;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.finished ==> \result == r->finished;
    ensures !(r != \null && r->_has.finished) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M3_reader_get_finished(const wire_M3_reader *r)
{
	if (r == NULL || !r->_has.finished) return (struct gremlin_bytes){ NULL, 0 };
	return r->finished;
}

typedef struct wire_M4 {
	struct gremlin_bytes	domain;
	struct gremlin_bytes	session;
	struct gremlin_bytes	acknowledgement;
	size_t	_size;
} wire_M4;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_M4_cached_size(const wire_M4 *m)
{
	return m->_size;
}

/*@ axiomatic wire_M4_tsize_ax {
    logic integer wire_M4_domain_size{L}(wire_M4 *m) =
      m->domain.len > 0 ? 1 + varint_size(m->domain.len) + m->domain.len : 0;

    logic integer wire_M4_session_size{L}(wire_M4 *m) =
      m->session.len > 0 ? 1 + varint_size(m->session.len) + m->session.len : 0;

    logic integer wire_M4_acknowledgement_size{L}(wire_M4 *m) =
      m->acknowledgement.len > 0 ? 1 + varint_size(m->acknowledgement.len) + m->acknowledgement.len : 0;

    logic integer wire_M4_tsize{L}(wire_M4 *m) =
      wire_M4_domain_size(m) +
      wire_M4_session_size(m) +
      wire_M4_acknowledgement_size(m);

    predicate wire_M4_own{L1,L2}(wire_M4 *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->session.len, L1) == \at(m->session.len, L2) &&
      \at(m->session.data, L1) == \at(m->session.data, L2) &&
      \at(m->acknowledgement.len, L1) == \at(m->acknowledgement.len, L2) &&
      \at(m->acknowledgement.data, L1) == \at(m->acknowledgement.data, L2);

    predicate wire_M4_nown{L1,L2}(wire_M4 *m) =
      \at(m->domain.len, L1) == \at(m->domain.len, L2) &&
      \at(m->domain.data, L1) == \at(m->domain.data, L2) &&
      \at(m->session.len, L1) == \at(m->session.len, L2) &&
      \at(m->session.data, L1) == \at(m->session.data, L2) &&
      \at(m->acknowledgement.len, L1) == \at(m->acknowledgement.len, L2) &&
      \at(m->acknowledgement.data, L1) == \at(m->acknowledgement.data, L2);

    predicate wire_M4_dsame{L1,L2}(wire_M4 *m) =
      wire_M4_own{L1,L2}(m);

    predicate wire_M4_csame{L1,L2}(wire_M4 *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_M4_sized{L}(wire_M4 *m) =
      m->_size == wire_M4_tsize(m);

    predicate wire_M4_valid{L}(wire_M4 *m) =
      \valid(m) &&
      (m->domain.len == 0 || \valid_read(m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->session.len == 0 || \valid_read(m->session.data + (0 .. m->session.len - 1))) &&
      (m->acknowledgement.len == 0 || \valid_read(m->acknowledgement.data + (0 .. m->acknowledgement.len - 1)));

    predicate wire_M4_bufsep{L}(wire_M4 *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->domain.len == 0 || \separated(b + (lo .. hi), m->domain.data + (0 .. m->domain.len - 1))) &&
      (m->session.len == 0 || \separated(b + (lo .. hi), m->session.data + (0 .. m->session.len - 1))) &&
      (m->acknowledgement.len == 0 || \separated(b + (lo .. hi), m->acknowledgement.data + (0 .. m->acknowledgement.len - 1))));

    lemma wire_M4_domain_size_frame{L1,L2}: \forall wire_M4 *m;
      wire_M4_dsame{L1,L2}(m) ==> \at(wire_M4_domain_size(m), L1) == \at(wire_M4_domain_size(m), L2);

    lemma wire_M4_session_size_frame{L1,L2}: \forall wire_M4 *m;
      wire_M4_dsame{L1,L2}(m) ==> \at(wire_M4_session_size(m), L1) == \at(wire_M4_session_size(m), L2);

    lemma wire_M4_acknowledgement_size_frame{L1,L2}: \forall wire_M4 *m;
      wire_M4_dsame{L1,L2}(m) ==> \at(wire_M4_acknowledgement_size(m), L1) == \at(wire_M4_acknowledgement_size(m), L2);

    lemma wire_M4_tsize_frame{L1,L2}: \forall wire_M4 *m;
      wire_M4_dsame{L1,L2}(m) ==> \at(wire_M4_tsize(m), L1) == \at(wire_M4_tsize(m), L2);

    lemma wire_M4_sized_frame{L1,L2}: \forall wire_M4 *m;
      wire_M4_dsame{L1,L2}(m) ==> wire_M4_csame{L1,L2}(m) ==> wire_M4_sized{L1}(m) ==> wire_M4_sized{L2}(m);

    lemma wire_M4_dsame_trans{L1,L2,L3}: \forall wire_M4 *m;
      wire_M4_dsame{L1,L2}(m) ==> wire_M4_dsame{L2,L3}(m) ==> wire_M4_dsame{L1,L3}(m);

    lemma wire_M4_bufsep_sub{L}: \forall wire_M4 *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_M4_bufsep(m, b, lo, hi) ==> wire_M4_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_M4_valid(m);
     assigns \nothing;
     ensures wire_M4_domain_size(m) >= 0;
     ensures wire_M4_session_size(m) >= 0;
     ensures wire_M4_acknowledgement_size(m) >= 0;
     ensures wire_M4_tsize(m) >= 0;
  @/
  void wire_M4_tsize_nonneg(wire_M4 *m)
  {
    /@ assert wire_M4_domain_size(m) >= 0; @/
    /@ assert wire_M4_session_size(m) >= 0; @/
    /@ assert wire_M4_acknowledgement_size(m) >= 0; @/
  }
*/

/*@ requires wire_M4_valid(m);
    requires wire_M4_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_M4_tsize(m));
    ensures wire_M4_sized(m);
    ensures wire_M4_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_M4_size(const wire_M4 *m)
{
	size_t s = 0;
	/*@ ghost wire_M4_tsize_nonneg((wire_M4 *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_M4_domain_size(m), Pre) <= \at(wire_M4_tsize(m), Pre); */
	if (m->domain.len > 0) {
		s += 1
		   + gremlin_varint_size(m->domain.len)
		   + m->domain.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_M4_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_M4_session_size(m), Pre) <= \at(wire_M4_tsize(m), Pre); */
	if (m->session.len > 0) {
		s += 1
		   + gremlin_varint_size(m->session.len)
		   + m->session.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_M4_session_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_M4_acknowledgement_size(m), Pre) <= \at(wire_M4_tsize(m), Pre); */
	if (m->acknowledgement.len > 0) {
		s += 1
		   + gremlin_varint_size(m->acknowledgement.len)
		   + m->acknowledgement.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_M4_acknowledgement_size(m), Pre); */
	/*@ assert s == \at(wire_M4_tsize(m), Pre); */
	/*@ assert wire_M4_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_M4 *)m)->_size = s;
	/*@ assert \at(m->domain.len, _Aw) == m->domain.len; */
	/*@ assert \at(m->session.len, _Aw) == m->session.len; */
	/*@ assert \at(m->acknowledgement.len, _Aw) == m->acknowledgement.len; */
	/*@ assert wire_M4_nown{_Aw,Here}((wire_M4 *)m); */
	/*@ assert wire_M4_own{_Aw,Here}((wire_M4 *)m); */
	/*@ assert wire_M4_dsame{_Aw,Here}(m); */
	/*@ assert wire_M4_dsame{Pre,Here}(m); */
	/*@ assert wire_M4_tsize(m) == \at(wire_M4_tsize(m), Pre); */
	return s;
}

/*@ requires wire_M4_valid(m) && wire_M4_sized(m);
    requires _off + wire_M4_domain_size(m) <= 0x7fffffffffffffff;
    requires wire_M4_domain_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M4_domain_size(m) - 1));
    requires wire_M4_bufsep(m, _buf, _off, _off + wire_M4_domain_size(m) - 1);
    assigns _buf[_off .. _off + wire_M4_domain_size(m) - 1];
    ensures \result == \old(_off + wire_M4_domain_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M4_encode_domain_at(const wire_M4 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M4_tsize_nonneg((wire_M4 *)m); */
	/*@ ghost _A0: ; */
	if (m->domain.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->domain.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->domain.data, m->domain.len);
	}
	return _off;
}

/*@ requires wire_M4_valid(m) && wire_M4_sized(m);
    requires _off + wire_M4_session_size(m) <= 0x7fffffffffffffff;
    requires wire_M4_session_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M4_session_size(m) - 1));
    requires wire_M4_bufsep(m, _buf, _off, _off + wire_M4_session_size(m) - 1);
    assigns _buf[_off .. _off + wire_M4_session_size(m) - 1];
    ensures \result == \old(_off + wire_M4_session_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M4_encode_session_at(const wire_M4 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M4_tsize_nonneg((wire_M4 *)m); */
	/*@ ghost _A1: ; */
	if (m->session.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->session.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->session.data, m->session.len);
	}
	return _off;
}

/*@ requires wire_M4_valid(m) && wire_M4_sized(m);
    requires _off + wire_M4_acknowledgement_size(m) <= 0x7fffffffffffffff;
    requires wire_M4_acknowledgement_size(m) == 0 || \valid(_buf + (_off .. _off + wire_M4_acknowledgement_size(m) - 1));
    requires wire_M4_bufsep(m, _buf, _off, _off + wire_M4_acknowledgement_size(m) - 1);
    assigns _buf[_off .. _off + wire_M4_acknowledgement_size(m) - 1];
    ensures \result == \old(_off + wire_M4_acknowledgement_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_M4_encode_acknowledgement_at(const wire_M4 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M4_tsize_nonneg((wire_M4 *)m); */
	/*@ ghost _A2: ; */
	if (m->acknowledgement.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->acknowledgement.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->acknowledgement.data, m->acknowledgement.len);
	}
	return _off;
}

/*@ requires wire_M4_valid(m) && wire_M4_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_M4_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_M4_encode_at(const wire_M4 *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_M4_tsize_nonneg((wire_M4 *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_M4_domain_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M4_encode_domain_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_M4_domain_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_M4_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M4_session_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M4_encode_session_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_M4_session_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_M4_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_M4_acknowledgement_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_M4_encode_acknowledgement_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_M4_acknowledgement_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_M4_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_M4_valid(m) && wire_M4_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_M4_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_M4_encode(const wire_M4 *m, struct gremlin_writer *w)
{
	w->offset = wire_M4_encode_at(m, w->buf, w->offset);
}

typedef struct wire_M4_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	domain : 1;
		unsigned	session : 1;
		unsigned	acknowledgement : 1;
	} _has;
	struct gremlin_bytes	domain;
	struct gremlin_bytes	session;
	struct gremlin_bytes	acknowledgement;
} wire_M4_reader;

/*@ predicate wire_M4_reader_spans{L}(wire_M4_reader *r, uint8_t *s, integer n) =
      (r->_has.domain ==> gremlin_span_at((uint8_t *)r->domain.data, r->domain.len, s, n)) &&
      (r->_has.session ==> gremlin_span_at((uint8_t *)r->session.data, r->session.len, s, n)) &&
      (r->_has.acknowledgement ==> gremlin_span_at((uint8_t *)r->acknowledgement.data, r->acknowledgement.len, s, n));
*/

/*@ predicate wire_M4_reader_ok{L}(wire_M4_reader *r, integer n) =
      r->src_len >= n &&
      wire_M4_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_M4_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_M4_reader_init(wire_M4_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_M4_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_M4_reader_spans: wire_M4_reader_spans(r, (uint8_t *)src, len);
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
			r->session.data = d.bytes.data;
			r->session.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->session.data, r->session.len, (uint8_t *)src, len); */
			r->_has.session = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->acknowledgement.data = d.bytes.data;
			r->acknowledgement.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->acknowledgement.data, r->acknowledgement.len, (uint8_t *)src, len); */
			r->_has.acknowledgement = 1;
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
wire_M4_reader_get_domain(const wire_M4_reader *r)
{
	if (r == NULL || !r->_has.domain) return (struct gremlin_bytes){ NULL, 0 };
	return r->domain;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.session ==> \result == r->session;
    ensures !(r != \null && r->_has.session) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M4_reader_get_session(const wire_M4_reader *r)
{
	if (r == NULL || !r->_has.session) return (struct gremlin_bytes){ NULL, 0 };
	return r->session;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.acknowledgement ==> \result == r->acknowledgement;
    ensures !(r != \null && r->_has.acknowledgement) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_M4_reader_get_acknowledgement(const wire_M4_reader *r)
{
	if (r == NULL || !r->_has.acknowledgement) return (struct gremlin_bytes){ NULL, 0 };
	return r->acknowledgement;
}

typedef struct wire_Record {
	wire_RecordType	record_type;
	wire_Sender	sender;
	struct gremlin_bytes	session;
	uint64_t	number;
	struct gremlin_bytes	sealed;
	size_t	_size;
} wire_Record;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Record_cached_size(const wire_Record *m)
{
	return m->_size;
}

/*@ axiomatic wire_Record_tsize_ax {
    logic integer wire_Record_record_type_size{L}(wire_Record *m) =
      m->record_type != 0 ? 1 + varint_size(enum_wire(m->record_type)) : 0;

    logic integer wire_Record_sender_size{L}(wire_Record *m) =
      m->sender != 0 ? 1 + varint_size(enum_wire(m->sender)) : 0;

    logic integer wire_Record_session_size{L}(wire_Record *m) =
      m->session.len > 0 ? 1 + varint_size(m->session.len) + m->session.len : 0;

    logic integer wire_Record_number_size{L}(wire_Record *m) =
      m->number != 0 ? 1 + 8 : 0;

    logic integer wire_Record_sealed_size{L}(wire_Record *m) =
      m->sealed.len > 0 ? 1 + varint_size(m->sealed.len) + m->sealed.len : 0;

    logic integer wire_Record_tsize{L}(wire_Record *m) =
      wire_Record_record_type_size(m) +
      wire_Record_sender_size(m) +
      wire_Record_session_size(m) +
      wire_Record_number_size(m) +
      wire_Record_sealed_size(m);

    predicate wire_Record_own{L1,L2}(wire_Record *m) =
      \at(m->record_type, L1) == \at(m->record_type, L2) &&
      \at(m->sender, L1) == \at(m->sender, L2) &&
      \at(m->session.len, L1) == \at(m->session.len, L2) &&
      \at(m->session.data, L1) == \at(m->session.data, L2) &&
      \at(m->number, L1) == \at(m->number, L2) &&
      \at(m->sealed.len, L1) == \at(m->sealed.len, L2) &&
      \at(m->sealed.data, L1) == \at(m->sealed.data, L2);

    predicate wire_Record_nown{L1,L2}(wire_Record *m) =
      \at(m->record_type, L1) == \at(m->record_type, L2) &&
      \at(m->sender, L1) == \at(m->sender, L2) &&
      \at(m->session.len, L1) == \at(m->session.len, L2) &&
      \at(m->session.data, L1) == \at(m->session.data, L2) &&
      \at(m->number, L1) == \at(m->number, L2) &&
      \at(m->sealed.len, L1) == \at(m->sealed.len, L2) &&
      \at(m->sealed.data, L1) == \at(m->sealed.data, L2);

    predicate wire_Record_dsame{L1,L2}(wire_Record *m) =
      wire_Record_own{L1,L2}(m);

    predicate wire_Record_csame{L1,L2}(wire_Record *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Record_sized{L}(wire_Record *m) =
      m->_size == wire_Record_tsize(m);

    predicate wire_Record_valid{L}(wire_Record *m) =
      \valid(m) &&
      (m->session.len == 0 || \valid_read(m->session.data + (0 .. m->session.len - 1))) &&
      (m->sealed.len == 0 || \valid_read(m->sealed.data + (0 .. m->sealed.len - 1)));

    predicate wire_Record_bufsep{L}(wire_Record *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->session.len == 0 || \separated(b + (lo .. hi), m->session.data + (0 .. m->session.len - 1))) &&
      (m->sealed.len == 0 || \separated(b + (lo .. hi), m->sealed.data + (0 .. m->sealed.len - 1))));

    lemma wire_Record_record_type_size_frame{L1,L2}: \forall wire_Record *m;
      wire_Record_dsame{L1,L2}(m) ==> \at(wire_Record_record_type_size(m), L1) == \at(wire_Record_record_type_size(m), L2);

    lemma wire_Record_sender_size_frame{L1,L2}: \forall wire_Record *m;
      wire_Record_dsame{L1,L2}(m) ==> \at(wire_Record_sender_size(m), L1) == \at(wire_Record_sender_size(m), L2);

    lemma wire_Record_session_size_frame{L1,L2}: \forall wire_Record *m;
      wire_Record_dsame{L1,L2}(m) ==> \at(wire_Record_session_size(m), L1) == \at(wire_Record_session_size(m), L2);

    lemma wire_Record_number_size_frame{L1,L2}: \forall wire_Record *m;
      wire_Record_dsame{L1,L2}(m) ==> \at(wire_Record_number_size(m), L1) == \at(wire_Record_number_size(m), L2);

    lemma wire_Record_sealed_size_frame{L1,L2}: \forall wire_Record *m;
      wire_Record_dsame{L1,L2}(m) ==> \at(wire_Record_sealed_size(m), L1) == \at(wire_Record_sealed_size(m), L2);

    lemma wire_Record_tsize_frame{L1,L2}: \forall wire_Record *m;
      wire_Record_dsame{L1,L2}(m) ==> \at(wire_Record_tsize(m), L1) == \at(wire_Record_tsize(m), L2);

    lemma wire_Record_sized_frame{L1,L2}: \forall wire_Record *m;
      wire_Record_dsame{L1,L2}(m) ==> wire_Record_csame{L1,L2}(m) ==> wire_Record_sized{L1}(m) ==> wire_Record_sized{L2}(m);

    lemma wire_Record_dsame_trans{L1,L2,L3}: \forall wire_Record *m;
      wire_Record_dsame{L1,L2}(m) ==> wire_Record_dsame{L2,L3}(m) ==> wire_Record_dsame{L1,L3}(m);

    lemma wire_Record_bufsep_sub{L}: \forall wire_Record *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Record_bufsep(m, b, lo, hi) ==> wire_Record_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Record_valid(m);
     assigns \nothing;
     ensures wire_Record_record_type_size(m) >= 0;
     ensures wire_Record_sender_size(m) >= 0;
     ensures wire_Record_session_size(m) >= 0;
     ensures wire_Record_number_size(m) >= 0;
     ensures wire_Record_sealed_size(m) >= 0;
     ensures wire_Record_tsize(m) >= 0;
  @/
  void wire_Record_tsize_nonneg(wire_Record *m)
  {
    /@ assert wire_Record_record_type_size(m) >= 0; @/
    /@ assert wire_Record_sender_size(m) >= 0; @/
    /@ assert wire_Record_session_size(m) >= 0; @/
    /@ assert wire_Record_number_size(m) >= 0; @/
    /@ assert wire_Record_sealed_size(m) >= 0; @/
  }
*/

/*@ requires wire_Record_valid(m);
    requires wire_Record_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Record_tsize(m));
    ensures wire_Record_sized(m);
    ensures wire_Record_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Record_size(const wire_Record *m)
{
	size_t s = 0;
	/*@ ghost wire_Record_tsize_nonneg((wire_Record *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Record_record_type_size(m), Pre) <= \at(wire_Record_tsize(m), Pre); */
	if (m->record_type != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->record_type));
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Record_record_type_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Record_sender_size(m), Pre) <= \at(wire_Record_tsize(m), Pre); */
	if (m->sender != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->sender));
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Record_sender_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Record_session_size(m), Pre) <= \at(wire_Record_tsize(m), Pre); */
	if (m->session.len > 0) {
		s += 1
		   + gremlin_varint_size(m->session.len)
		   + m->session.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Record_session_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Record_number_size(m), Pre) <= \at(wire_Record_tsize(m), Pre); */
	if (m->number != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Record_number_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Record_sealed_size(m), Pre) <= \at(wire_Record_tsize(m), Pre); */
	if (m->sealed.len > 0) {
		s += 1
		   + gremlin_varint_size(m->sealed.len)
		   + m->sealed.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Record_sealed_size(m), Pre); */
	/*@ assert s == \at(wire_Record_tsize(m), Pre); */
	/*@ assert wire_Record_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Record *)m)->_size = s;
	/*@ assert \at(m->session.len, _Aw) == m->session.len; */
	/*@ assert \at(m->number, _Aw) == m->number; */
	/*@ assert \at(m->sealed.len, _Aw) == m->sealed.len; */
	/*@ assert wire_Record_nown{_Aw,Here}((wire_Record *)m); */
	/*@ assert wire_Record_own{_Aw,Here}((wire_Record *)m); */
	/*@ assert wire_Record_dsame{_Aw,Here}(m); */
	/*@ assert wire_Record_dsame{Pre,Here}(m); */
	/*@ assert wire_Record_tsize(m) == \at(wire_Record_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Record_valid(m) && wire_Record_sized(m);
    requires _off + wire_Record_record_type_size(m) <= 0x7fffffffffffffff;
    requires wire_Record_record_type_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Record_record_type_size(m) - 1));
    requires wire_Record_bufsep(m, _buf, _off, _off + wire_Record_record_type_size(m) - 1);
    assigns _buf[_off .. _off + wire_Record_record_type_size(m) - 1];
    ensures \result == \old(_off + wire_Record_record_type_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Record_encode_record_type_at(const wire_Record *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Record_tsize_nonneg((wire_Record *)m); */
	/*@ ghost _A0: ; */
	if (m->record_type != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->record_type));
	}
	return _off;
}

/*@ requires wire_Record_valid(m) && wire_Record_sized(m);
    requires _off + wire_Record_sender_size(m) <= 0x7fffffffffffffff;
    requires wire_Record_sender_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Record_sender_size(m) - 1));
    requires wire_Record_bufsep(m, _buf, _off, _off + wire_Record_sender_size(m) - 1);
    assigns _buf[_off .. _off + wire_Record_sender_size(m) - 1];
    ensures \result == \old(_off + wire_Record_sender_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Record_encode_sender_at(const wire_Record *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Record_tsize_nonneg((wire_Record *)m); */
	/*@ ghost _A1: ; */
	if (m->sender != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->sender));
	}
	return _off;
}

/*@ requires wire_Record_valid(m) && wire_Record_sized(m);
    requires _off + wire_Record_session_size(m) <= 0x7fffffffffffffff;
    requires wire_Record_session_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Record_session_size(m) - 1));
    requires wire_Record_bufsep(m, _buf, _off, _off + wire_Record_session_size(m) - 1);
    assigns _buf[_off .. _off + wire_Record_session_size(m) - 1];
    ensures \result == \old(_off + wire_Record_session_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Record_encode_session_at(const wire_Record *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Record_tsize_nonneg((wire_Record *)m); */
	/*@ ghost _A2: ; */
	if (m->session.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->session.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->session.data, m->session.len);
	}
	return _off;
}

/*@ requires wire_Record_valid(m) && wire_Record_sized(m);
    requires _off + wire_Record_number_size(m) <= 0x7fffffffffffffff;
    requires wire_Record_number_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Record_number_size(m) - 1));
    requires wire_Record_bufsep(m, _buf, _off, _off + wire_Record_number_size(m) - 1);
    assigns _buf[_off .. _off + wire_Record_number_size(m) - 1];
    ensures \result == \old(_off + wire_Record_number_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Record_encode_number_at(const wire_Record *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Record_tsize_nonneg((wire_Record *)m); */
	/*@ ghost _A3: ; */
	if (m->number != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 33u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->number);
	}
	return _off;
}

/*@ requires wire_Record_valid(m) && wire_Record_sized(m);
    requires _off + wire_Record_sealed_size(m) <= 0x7fffffffffffffff;
    requires wire_Record_sealed_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Record_sealed_size(m) - 1));
    requires wire_Record_bufsep(m, _buf, _off, _off + wire_Record_sealed_size(m) - 1);
    assigns _buf[_off .. _off + wire_Record_sealed_size(m) - 1];
    ensures \result == \old(_off + wire_Record_sealed_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Record_encode_sealed_at(const wire_Record *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Record_tsize_nonneg((wire_Record *)m); */
	/*@ ghost _A4: ; */
	if (m->sealed.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->sealed.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->sealed.data, m->sealed.len);
	}
	return _off;
}

/*@ requires wire_Record_valid(m) && wire_Record_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Record_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Record_encode_at(const wire_Record *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Record_tsize_nonneg((wire_Record *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Record_record_type_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Record_encode_record_type_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Record_record_type_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Record_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Record_sender_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Record_encode_sender_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Record_sender_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Record_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Record_session_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Record_encode_session_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Record_session_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Record_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Record_number_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Record_encode_number_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Record_number_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Record_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Record_sealed_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Record_encode_sealed_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Record_sealed_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Record_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Record_valid(m) && wire_Record_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Record_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Record_encode(const wire_Record *m, struct gremlin_writer *w)
{
	w->offset = wire_Record_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Record_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	record_type : 1;
		unsigned	sender : 1;
		unsigned	session : 1;
		unsigned	number : 1;
		unsigned	sealed : 1;
	} _has;
	wire_RecordType	record_type;
	wire_Sender	sender;
	struct gremlin_bytes	session;
	uint64_t	number;
	struct gremlin_bytes	sealed;
} wire_Record_reader;

/*@ predicate wire_Record_reader_spans{L}(wire_Record_reader *r, uint8_t *s, integer n) =
      (r->_has.session ==> gremlin_span_at((uint8_t *)r->session.data, r->session.len, s, n)) &&
      (r->_has.sealed ==> gremlin_span_at((uint8_t *)r->sealed.data, r->sealed.len, s, n));
*/

/*@ predicate wire_Record_reader_ok{L}(wire_Record_reader *r, integer n) =
      r->src_len >= n &&
      wire_Record_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Record_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Record_reader_init(wire_Record_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Record_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Record_reader_spans: wire_Record_reader_spans(r, (uint8_t *)src, len);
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
			r->record_type = (wire_RecordType)(int32_t)(uint32_t)d.value;
			r->_has.record_type = 1;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->sender = (wire_Sender)(int32_t)(uint32_t)d.value;
			r->_has.sender = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->session.data = d.bytes.data;
			r->session.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->session.data, r->session.len, (uint8_t *)src, len); */
			r->_has.session = 1;
			continue;
		}
		if (t.value == 33u /* field 4, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->number = d.value;
			r->_has.number = true;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->sealed.data = d.bytes.data;
			r->sealed.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->sealed.data, r->sealed.len, (uint8_t *)src, len); */
			r->_has.sealed = 1;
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
    ensures r != \null && r->_has.record_type ==> \result == r->record_type;
    ensures !(r != \null && r->_has.record_type) ==> \result == 0;
*/
static inline wire_RecordType
wire_Record_reader_get_record_type(const wire_Record_reader *r)
{
	if (r == NULL || !r->_has.record_type) return 0;
	return r->record_type;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sender ==> \result == r->sender;
    ensures !(r != \null && r->_has.sender) ==> \result == 0;
*/
static inline wire_Sender
wire_Record_reader_get_sender(const wire_Record_reader *r)
{
	if (r == NULL || !r->_has.sender) return 0;
	return r->sender;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.session ==> \result == r->session;
    ensures !(r != \null && r->_has.session) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Record_reader_get_session(const wire_Record_reader *r)
{
	if (r == NULL || !r->_has.session) return (struct gremlin_bytes){ NULL, 0 };
	return r->session;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.number ==> \result == r->number;
    ensures !(r != \null && r->_has.number) ==> \result == 0;
*/
static inline uint64_t
wire_Record_reader_get_number(const wire_Record_reader *r)
{
	if (r == NULL || !r->_has.number) return 0;
	return r->number;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sealed ==> \result == r->sealed;
    ensures !(r != \null && r->_has.sealed) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Record_reader_get_sealed(const wire_Record_reader *r)
{
	if (r == NULL || !r->_has.sealed) return (struct gremlin_bytes){ NULL, 0 };
	return r->sealed;
}

typedef struct wire_RecordControl {
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	reason;
	size_t	_size;
} wire_RecordControl;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_RecordControl_cached_size(const wire_RecordControl *m)
{
	return m->_size;
}

/*@ axiomatic wire_RecordControl_tsize_ax {
    logic integer wire_RecordControl_nonce_size{L}(wire_RecordControl *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_RecordControl_reason_size{L}(wire_RecordControl *m) =
      m->reason.len > 0 ? 1 + varint_size(m->reason.len) + m->reason.len : 0;

    logic integer wire_RecordControl_tsize{L}(wire_RecordControl *m) =
      wire_RecordControl_nonce_size(m) +
      wire_RecordControl_reason_size(m);

    predicate wire_RecordControl_own{L1,L2}(wire_RecordControl *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->reason.len, L1) == \at(m->reason.len, L2) &&
      \at(m->reason.data, L1) == \at(m->reason.data, L2);

    predicate wire_RecordControl_nown{L1,L2}(wire_RecordControl *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->reason.len, L1) == \at(m->reason.len, L2) &&
      \at(m->reason.data, L1) == \at(m->reason.data, L2);

    predicate wire_RecordControl_dsame{L1,L2}(wire_RecordControl *m) =
      wire_RecordControl_own{L1,L2}(m);

    predicate wire_RecordControl_csame{L1,L2}(wire_RecordControl *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_RecordControl_sized{L}(wire_RecordControl *m) =
      m->_size == wire_RecordControl_tsize(m);

    predicate wire_RecordControl_valid{L}(wire_RecordControl *m) =
      \valid(m) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->reason.len == 0 || \valid_read(m->reason.data + (0 .. m->reason.len - 1)));

    predicate wire_RecordControl_bufsep{L}(wire_RecordControl *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->reason.len == 0 || \separated(b + (lo .. hi), m->reason.data + (0 .. m->reason.len - 1))));

    lemma wire_RecordControl_nonce_size_frame{L1,L2}: \forall wire_RecordControl *m;
      wire_RecordControl_dsame{L1,L2}(m) ==> \at(wire_RecordControl_nonce_size(m), L1) == \at(wire_RecordControl_nonce_size(m), L2);

    lemma wire_RecordControl_reason_size_frame{L1,L2}: \forall wire_RecordControl *m;
      wire_RecordControl_dsame{L1,L2}(m) ==> \at(wire_RecordControl_reason_size(m), L1) == \at(wire_RecordControl_reason_size(m), L2);

    lemma wire_RecordControl_tsize_frame{L1,L2}: \forall wire_RecordControl *m;
      wire_RecordControl_dsame{L1,L2}(m) ==> \at(wire_RecordControl_tsize(m), L1) == \at(wire_RecordControl_tsize(m), L2);

    lemma wire_RecordControl_sized_frame{L1,L2}: \forall wire_RecordControl *m;
      wire_RecordControl_dsame{L1,L2}(m) ==> wire_RecordControl_csame{L1,L2}(m) ==> wire_RecordControl_sized{L1}(m) ==> wire_RecordControl_sized{L2}(m);

    lemma wire_RecordControl_dsame_trans{L1,L2,L3}: \forall wire_RecordControl *m;
      wire_RecordControl_dsame{L1,L2}(m) ==> wire_RecordControl_dsame{L2,L3}(m) ==> wire_RecordControl_dsame{L1,L3}(m);

    lemma wire_RecordControl_bufsep_sub{L}: \forall wire_RecordControl *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_RecordControl_bufsep(m, b, lo, hi) ==> wire_RecordControl_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_RecordControl_valid(m);
     assigns \nothing;
     ensures wire_RecordControl_nonce_size(m) >= 0;
     ensures wire_RecordControl_reason_size(m) >= 0;
     ensures wire_RecordControl_tsize(m) >= 0;
  @/
  void wire_RecordControl_tsize_nonneg(wire_RecordControl *m)
  {
    /@ assert wire_RecordControl_nonce_size(m) >= 0; @/
    /@ assert wire_RecordControl_reason_size(m) >= 0; @/
  }
*/

/*@ requires wire_RecordControl_valid(m);
    requires wire_RecordControl_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_RecordControl_tsize(m));
    ensures wire_RecordControl_sized(m);
    ensures wire_RecordControl_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_RecordControl_size(const wire_RecordControl *m)
{
	size_t s = 0;
	/*@ ghost wire_RecordControl_tsize_nonneg((wire_RecordControl *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_RecordControl_nonce_size(m), Pre) <= \at(wire_RecordControl_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_RecordControl_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_RecordControl_reason_size(m), Pre) <= \at(wire_RecordControl_tsize(m), Pre); */
	if (m->reason.len > 0) {
		s += 1
		   + gremlin_varint_size(m->reason.len)
		   + m->reason.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_RecordControl_reason_size(m), Pre); */
	/*@ assert s == \at(wire_RecordControl_tsize(m), Pre); */
	/*@ assert wire_RecordControl_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_RecordControl *)m)->_size = s;
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->reason.len, _Aw) == m->reason.len; */
	/*@ assert wire_RecordControl_nown{_Aw,Here}((wire_RecordControl *)m); */
	/*@ assert wire_RecordControl_own{_Aw,Here}((wire_RecordControl *)m); */
	/*@ assert wire_RecordControl_dsame{_Aw,Here}(m); */
	/*@ assert wire_RecordControl_dsame{Pre,Here}(m); */
	/*@ assert wire_RecordControl_tsize(m) == \at(wire_RecordControl_tsize(m), Pre); */
	return s;
}

/*@ requires wire_RecordControl_valid(m) && wire_RecordControl_sized(m);
    requires _off + wire_RecordControl_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_RecordControl_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_RecordControl_nonce_size(m) - 1));
    requires wire_RecordControl_bufsep(m, _buf, _off, _off + wire_RecordControl_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_RecordControl_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_RecordControl_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_RecordControl_encode_nonce_at(const wire_RecordControl *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_RecordControl_tsize_nonneg((wire_RecordControl *)m); */
	/*@ ghost _A0: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_RecordControl_valid(m) && wire_RecordControl_sized(m);
    requires _off + wire_RecordControl_reason_size(m) <= 0x7fffffffffffffff;
    requires wire_RecordControl_reason_size(m) == 0 || \valid(_buf + (_off .. _off + wire_RecordControl_reason_size(m) - 1));
    requires wire_RecordControl_bufsep(m, _buf, _off, _off + wire_RecordControl_reason_size(m) - 1);
    assigns _buf[_off .. _off + wire_RecordControl_reason_size(m) - 1];
    ensures \result == \old(_off + wire_RecordControl_reason_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_RecordControl_encode_reason_at(const wire_RecordControl *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_RecordControl_tsize_nonneg((wire_RecordControl *)m); */
	/*@ ghost _A1: ; */
	if (m->reason.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->reason.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->reason.data, m->reason.len);
	}
	return _off;
}

/*@ requires wire_RecordControl_valid(m) && wire_RecordControl_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_RecordControl_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_RecordControl_encode_at(const wire_RecordControl *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_RecordControl_tsize_nonneg((wire_RecordControl *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_RecordControl_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_RecordControl_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_RecordControl_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_RecordControl_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_RecordControl_reason_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_RecordControl_encode_reason_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_RecordControl_reason_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_RecordControl_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_RecordControl_valid(m) && wire_RecordControl_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_RecordControl_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_RecordControl_encode(const wire_RecordControl *m, struct gremlin_writer *w)
{
	w->offset = wire_RecordControl_encode_at(m, w->buf, w->offset);
}

typedef struct wire_RecordControl_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	nonce : 1;
		unsigned	reason : 1;
	} _has;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	reason;
} wire_RecordControl_reader;

/*@ predicate wire_RecordControl_reader_spans{L}(wire_RecordControl_reader *r, uint8_t *s, integer n) =
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.reason ==> gremlin_span_at((uint8_t *)r->reason.data, r->reason.len, s, n));
*/

/*@ predicate wire_RecordControl_reader_ok{L}(wire_RecordControl_reader *r, integer n) =
      r->src_len >= n &&
      wire_RecordControl_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_RecordControl_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_RecordControl_reader_init(wire_RecordControl_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_RecordControl_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_RecordControl_reader_spans: wire_RecordControl_reader_spans(r, (uint8_t *)src, len);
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
			r->nonce.data = d.bytes.data;
			r->nonce.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, (uint8_t *)src, len); */
			r->_has.nonce = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->reason.data = d.bytes.data;
			r->reason.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->reason.data, r->reason.len, (uint8_t *)src, len); */
			r->_has.reason = 1;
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
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_RecordControl_reader_get_nonce(const wire_RecordControl_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.reason ==> \result == r->reason;
    ensures !(r != \null && r->_has.reason) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_RecordControl_reader_get_reason(const wire_RecordControl_reader *r)
{
	if (r == NULL || !r->_has.reason) return (struct gremlin_bytes){ NULL, 0 };
	return r->reason;
}

typedef struct wire_Chunk {
	wire_Channel	channel;
	uint64_t	base;
	uint32_t	total;
	uint32_t	index;
	struct gremlin_bytes	payload;
	size_t	_size;
} wire_Chunk;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Chunk_cached_size(const wire_Chunk *m)
{
	return m->_size;
}

/*@ axiomatic wire_Chunk_tsize_ax {
    logic integer wire_Chunk_channel_size{L}(wire_Chunk *m) =
      m->channel != 0 ? 1 + varint_size(enum_wire(m->channel)) : 0;

    logic integer wire_Chunk_base_size{L}(wire_Chunk *m) =
      m->base != 0 ? 1 + 8 : 0;

    logic integer wire_Chunk_total_size{L}(wire_Chunk *m) =
      m->total != 0 ? 1 + varint_size(m->total) : 0;

    logic integer wire_Chunk_index_size{L}(wire_Chunk *m) =
      m->index != 0 ? 1 + varint_size(m->index) : 0;

    logic integer wire_Chunk_payload_size{L}(wire_Chunk *m) =
      m->payload.len > 0 ? 1 + varint_size(m->payload.len) + m->payload.len : 0;

    logic integer wire_Chunk_tsize{L}(wire_Chunk *m) =
      wire_Chunk_channel_size(m) +
      wire_Chunk_base_size(m) +
      wire_Chunk_total_size(m) +
      wire_Chunk_index_size(m) +
      wire_Chunk_payload_size(m);

    predicate wire_Chunk_own{L1,L2}(wire_Chunk *m) =
      \at(m->channel, L1) == \at(m->channel, L2) &&
      \at(m->base, L1) == \at(m->base, L2) &&
      \at(m->total, L1) == \at(m->total, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_Chunk_nown{L1,L2}(wire_Chunk *m) =
      \at(m->channel, L1) == \at(m->channel, L2) &&
      \at(m->base, L1) == \at(m->base, L2) &&
      \at(m->total, L1) == \at(m->total, L2) &&
      \at(m->index, L1) == \at(m->index, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_Chunk_dsame{L1,L2}(wire_Chunk *m) =
      wire_Chunk_own{L1,L2}(m);

    predicate wire_Chunk_csame{L1,L2}(wire_Chunk *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Chunk_sized{L}(wire_Chunk *m) =
      m->_size == wire_Chunk_tsize(m);

    predicate wire_Chunk_valid{L}(wire_Chunk *m) =
      \valid(m) &&
      (m->payload.len == 0 || \valid_read(m->payload.data + (0 .. m->payload.len - 1)));

    predicate wire_Chunk_bufsep{L}(wire_Chunk *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->payload.len == 0 || \separated(b + (lo .. hi), m->payload.data + (0 .. m->payload.len - 1))));

    lemma wire_Chunk_channel_size_frame{L1,L2}: \forall wire_Chunk *m;
      wire_Chunk_dsame{L1,L2}(m) ==> \at(wire_Chunk_channel_size(m), L1) == \at(wire_Chunk_channel_size(m), L2);

    lemma wire_Chunk_base_size_frame{L1,L2}: \forall wire_Chunk *m;
      wire_Chunk_dsame{L1,L2}(m) ==> \at(wire_Chunk_base_size(m), L1) == \at(wire_Chunk_base_size(m), L2);

    lemma wire_Chunk_total_size_frame{L1,L2}: \forall wire_Chunk *m;
      wire_Chunk_dsame{L1,L2}(m) ==> \at(wire_Chunk_total_size(m), L1) == \at(wire_Chunk_total_size(m), L2);

    lemma wire_Chunk_index_size_frame{L1,L2}: \forall wire_Chunk *m;
      wire_Chunk_dsame{L1,L2}(m) ==> \at(wire_Chunk_index_size(m), L1) == \at(wire_Chunk_index_size(m), L2);

    lemma wire_Chunk_payload_size_frame{L1,L2}: \forall wire_Chunk *m;
      wire_Chunk_dsame{L1,L2}(m) ==> \at(wire_Chunk_payload_size(m), L1) == \at(wire_Chunk_payload_size(m), L2);

    lemma wire_Chunk_tsize_frame{L1,L2}: \forall wire_Chunk *m;
      wire_Chunk_dsame{L1,L2}(m) ==> \at(wire_Chunk_tsize(m), L1) == \at(wire_Chunk_tsize(m), L2);

    lemma wire_Chunk_sized_frame{L1,L2}: \forall wire_Chunk *m;
      wire_Chunk_dsame{L1,L2}(m) ==> wire_Chunk_csame{L1,L2}(m) ==> wire_Chunk_sized{L1}(m) ==> wire_Chunk_sized{L2}(m);

    lemma wire_Chunk_dsame_trans{L1,L2,L3}: \forall wire_Chunk *m;
      wire_Chunk_dsame{L1,L2}(m) ==> wire_Chunk_dsame{L2,L3}(m) ==> wire_Chunk_dsame{L1,L3}(m);

    lemma wire_Chunk_bufsep_sub{L}: \forall wire_Chunk *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Chunk_bufsep(m, b, lo, hi) ==> wire_Chunk_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Chunk_valid(m);
     assigns \nothing;
     ensures wire_Chunk_channel_size(m) >= 0;
     ensures wire_Chunk_base_size(m) >= 0;
     ensures wire_Chunk_total_size(m) >= 0;
     ensures wire_Chunk_index_size(m) >= 0;
     ensures wire_Chunk_payload_size(m) >= 0;
     ensures wire_Chunk_tsize(m) >= 0;
  @/
  void wire_Chunk_tsize_nonneg(wire_Chunk *m)
  {
    /@ assert wire_Chunk_channel_size(m) >= 0; @/
    /@ assert wire_Chunk_base_size(m) >= 0; @/
    /@ assert wire_Chunk_total_size(m) >= 0; @/
    /@ assert wire_Chunk_index_size(m) >= 0; @/
    /@ assert wire_Chunk_payload_size(m) >= 0; @/
  }
*/

/*@ requires wire_Chunk_valid(m);
    requires wire_Chunk_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Chunk_tsize(m));
    ensures wire_Chunk_sized(m);
    ensures wire_Chunk_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Chunk_size(const wire_Chunk *m)
{
	size_t s = 0;
	/*@ ghost wire_Chunk_tsize_nonneg((wire_Chunk *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Chunk_channel_size(m), Pre) <= \at(wire_Chunk_tsize(m), Pre); */
	if (m->channel != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->channel));
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Chunk_channel_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Chunk_base_size(m), Pre) <= \at(wire_Chunk_tsize(m), Pre); */
	if (m->base != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Chunk_base_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Chunk_total_size(m), Pre) <= \at(wire_Chunk_tsize(m), Pre); */
	if (m->total != 0) {
		s += 1 + gremlin_varint32_size(m->total);
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Chunk_total_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Chunk_index_size(m), Pre) <= \at(wire_Chunk_tsize(m), Pre); */
	if (m->index != 0) {
		s += 1 + gremlin_varint32_size(m->index);
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Chunk_index_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Chunk_payload_size(m), Pre) <= \at(wire_Chunk_tsize(m), Pre); */
	if (m->payload.len > 0) {
		s += 1
		   + gremlin_varint_size(m->payload.len)
		   + m->payload.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Chunk_payload_size(m), Pre); */
	/*@ assert s == \at(wire_Chunk_tsize(m), Pre); */
	/*@ assert wire_Chunk_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Chunk *)m)->_size = s;
	/*@ assert \at(m->base, _Aw) == m->base; */
	/*@ assert \at(m->payload.len, _Aw) == m->payload.len; */
	/*@ assert wire_Chunk_nown{_Aw,Here}((wire_Chunk *)m); */
	/*@ assert wire_Chunk_own{_Aw,Here}((wire_Chunk *)m); */
	/*@ assert wire_Chunk_dsame{_Aw,Here}(m); */
	/*@ assert wire_Chunk_dsame{Pre,Here}(m); */
	/*@ assert wire_Chunk_tsize(m) == \at(wire_Chunk_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Chunk_valid(m) && wire_Chunk_sized(m);
    requires _off + wire_Chunk_channel_size(m) <= 0x7fffffffffffffff;
    requires wire_Chunk_channel_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Chunk_channel_size(m) - 1));
    requires wire_Chunk_bufsep(m, _buf, _off, _off + wire_Chunk_channel_size(m) - 1);
    assigns _buf[_off .. _off + wire_Chunk_channel_size(m) - 1];
    ensures \result == \old(_off + wire_Chunk_channel_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Chunk_encode_channel_at(const wire_Chunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Chunk_tsize_nonneg((wire_Chunk *)m); */
	/*@ ghost _A0: ; */
	if (m->channel != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->channel));
	}
	return _off;
}

/*@ requires wire_Chunk_valid(m) && wire_Chunk_sized(m);
    requires _off + wire_Chunk_base_size(m) <= 0x7fffffffffffffff;
    requires wire_Chunk_base_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Chunk_base_size(m) - 1));
    requires wire_Chunk_bufsep(m, _buf, _off, _off + wire_Chunk_base_size(m) - 1);
    assigns _buf[_off .. _off + wire_Chunk_base_size(m) - 1];
    ensures \result == \old(_off + wire_Chunk_base_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Chunk_encode_base_at(const wire_Chunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Chunk_tsize_nonneg((wire_Chunk *)m); */
	/*@ ghost _A1: ; */
	if (m->base != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 17u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->base);
	}
	return _off;
}

/*@ requires wire_Chunk_valid(m) && wire_Chunk_sized(m);
    requires _off + wire_Chunk_total_size(m) <= 0x7fffffffffffffff;
    requires wire_Chunk_total_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Chunk_total_size(m) - 1));
    requires wire_Chunk_bufsep(m, _buf, _off, _off + wire_Chunk_total_size(m) - 1);
    assigns _buf[_off .. _off + wire_Chunk_total_size(m) - 1];
    ensures \result == \old(_off + wire_Chunk_total_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Chunk_encode_total_at(const wire_Chunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Chunk_tsize_nonneg((wire_Chunk *)m); */
	/*@ ghost _A2: ; */
	if (m->total != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->total);
	}
	return _off;
}

/*@ requires wire_Chunk_valid(m) && wire_Chunk_sized(m);
    requires _off + wire_Chunk_index_size(m) <= 0x7fffffffffffffff;
    requires wire_Chunk_index_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Chunk_index_size(m) - 1));
    requires wire_Chunk_bufsep(m, _buf, _off, _off + wire_Chunk_index_size(m) - 1);
    assigns _buf[_off .. _off + wire_Chunk_index_size(m) - 1];
    ensures \result == \old(_off + wire_Chunk_index_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Chunk_encode_index_at(const wire_Chunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Chunk_tsize_nonneg((wire_Chunk *)m); */
	/*@ ghost _A3: ; */
	if (m->index != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->index);
	}
	return _off;
}

/*@ requires wire_Chunk_valid(m) && wire_Chunk_sized(m);
    requires _off + wire_Chunk_payload_size(m) <= 0x7fffffffffffffff;
    requires wire_Chunk_payload_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Chunk_payload_size(m) - 1));
    requires wire_Chunk_bufsep(m, _buf, _off, _off + wire_Chunk_payload_size(m) - 1);
    assigns _buf[_off .. _off + wire_Chunk_payload_size(m) - 1];
    ensures \result == \old(_off + wire_Chunk_payload_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Chunk_encode_payload_at(const wire_Chunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Chunk_tsize_nonneg((wire_Chunk *)m); */
	/*@ ghost _A4: ; */
	if (m->payload.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->payload.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->payload.data, m->payload.len);
	}
	return _off;
}

/*@ requires wire_Chunk_valid(m) && wire_Chunk_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Chunk_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Chunk_encode_at(const wire_Chunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Chunk_tsize_nonneg((wire_Chunk *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Chunk_channel_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Chunk_encode_channel_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Chunk_channel_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Chunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Chunk_base_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Chunk_encode_base_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Chunk_base_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Chunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Chunk_total_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Chunk_encode_total_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Chunk_total_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Chunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Chunk_index_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Chunk_encode_index_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Chunk_index_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Chunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Chunk_payload_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Chunk_encode_payload_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Chunk_payload_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Chunk_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Chunk_valid(m) && wire_Chunk_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Chunk_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Chunk_encode(const wire_Chunk *m, struct gremlin_writer *w)
{
	w->offset = wire_Chunk_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Chunk_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	channel : 1;
		unsigned	base : 1;
		unsigned	total : 1;
		unsigned	index : 1;
		unsigned	payload : 1;
	} _has;
	wire_Channel	channel;
	uint64_t	base;
	uint32_t	total;
	uint32_t	index;
	struct gremlin_bytes	payload;
} wire_Chunk_reader;

/*@ predicate wire_Chunk_reader_spans{L}(wire_Chunk_reader *r, uint8_t *s, integer n) =
      (r->_has.payload ==> gremlin_span_at((uint8_t *)r->payload.data, r->payload.len, s, n));
*/

/*@ predicate wire_Chunk_reader_ok{L}(wire_Chunk_reader *r, integer n) =
      r->src_len >= n &&
      wire_Chunk_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Chunk_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Chunk_reader_init(wire_Chunk_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Chunk_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Chunk_reader_spans: wire_Chunk_reader_spans(r, (uint8_t *)src, len);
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
		if (t.value == 17u /* field 2, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->base = d.value;
			r->_has.base = true;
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
    ensures r != \null && r->_has.channel ==> \result == r->channel;
    ensures !(r != \null && r->_has.channel) ==> \result == 0;
*/
static inline wire_Channel
wire_Chunk_reader_get_channel(const wire_Chunk_reader *r)
{
	if (r == NULL || !r->_has.channel) return 0;
	return r->channel;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.base ==> \result == r->base;
    ensures !(r != \null && r->_has.base) ==> \result == 0;
*/
static inline uint64_t
wire_Chunk_reader_get_base(const wire_Chunk_reader *r)
{
	if (r == NULL || !r->_has.base) return 0;
	return r->base;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.total ==> \result == r->total;
    ensures !(r != \null && r->_has.total) ==> \result == 0;
*/
static inline uint32_t
wire_Chunk_reader_get_total(const wire_Chunk_reader *r)
{
	if (r == NULL || !r->_has.total) return 0;
	return r->total;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.index ==> \result == r->index;
    ensures !(r != \null && r->_has.index) ==> \result == 0;
*/
static inline uint32_t
wire_Chunk_reader_get_index(const wire_Chunk_reader *r)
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
wire_Chunk_reader_get_payload(const wire_Chunk_reader *r)
{
	if (r == NULL || !r->_has.payload) return (struct gremlin_bytes){ NULL, 0 };
	return r->payload;
}

typedef struct wire_Stream {
	uint32_t	protocol;
	uint32_t	flags;
	uint32_t	port;
	uint64_t	stream_id;
	uint32_t	sequence;
	uint32_t	ack_next;
	uint64_t	sack;
	uint32_t	window;
	struct gremlin_bytes	payload;
	size_t	_size;
} wire_Stream;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Stream_cached_size(const wire_Stream *m)
{
	return m->_size;
}

/*@ axiomatic wire_Stream_tsize_ax {
    logic integer wire_Stream_protocol_size{L}(wire_Stream *m) =
      m->protocol != 0 ? 1 + 4 : 0;

    logic integer wire_Stream_flags_size{L}(wire_Stream *m) =
      m->flags != 0 ? 1 + varint_size(m->flags) : 0;

    logic integer wire_Stream_port_size{L}(wire_Stream *m) =
      m->port != 0 ? 1 + varint_size(m->port) : 0;

    logic integer wire_Stream_stream_id_size{L}(wire_Stream *m) =
      m->stream_id != 0 ? 1 + 8 : 0;

    logic integer wire_Stream_sequence_size{L}(wire_Stream *m) =
      m->sequence != 0 ? 1 + 4 : 0;

    logic integer wire_Stream_ack_next_size{L}(wire_Stream *m) =
      m->ack_next != 0 ? 1 + 4 : 0;

    logic integer wire_Stream_sack_size{L}(wire_Stream *m) =
      m->sack != 0 ? 1 + 8 : 0;

    logic integer wire_Stream_window_size{L}(wire_Stream *m) =
      m->window != 0 ? 1 + varint_size(m->window) : 0;

    logic integer wire_Stream_payload_size{L}(wire_Stream *m) =
      m->payload.len > 0 ? 1 + varint_size(m->payload.len) + m->payload.len : 0;

    logic integer wire_Stream_tsize{L}(wire_Stream *m) =
      wire_Stream_protocol_size(m) +
      wire_Stream_flags_size(m) +
      wire_Stream_port_size(m) +
      wire_Stream_stream_id_size(m) +
      wire_Stream_sequence_size(m) +
      wire_Stream_ack_next_size(m) +
      wire_Stream_sack_size(m) +
      wire_Stream_window_size(m) +
      wire_Stream_payload_size(m);

    predicate wire_Stream_own{L1,L2}(wire_Stream *m) =
      \at(m->protocol, L1) == \at(m->protocol, L2) &&
      \at(m->flags, L1) == \at(m->flags, L2) &&
      \at(m->port, L1) == \at(m->port, L2) &&
      \at(m->stream_id, L1) == \at(m->stream_id, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2) &&
      \at(m->ack_next, L1) == \at(m->ack_next, L2) &&
      \at(m->sack, L1) == \at(m->sack, L2) &&
      \at(m->window, L1) == \at(m->window, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_Stream_nown{L1,L2}(wire_Stream *m) =
      \at(m->protocol, L1) == \at(m->protocol, L2) &&
      \at(m->flags, L1) == \at(m->flags, L2) &&
      \at(m->port, L1) == \at(m->port, L2) &&
      \at(m->stream_id, L1) == \at(m->stream_id, L2) &&
      \at(m->sequence, L1) == \at(m->sequence, L2) &&
      \at(m->ack_next, L1) == \at(m->ack_next, L2) &&
      \at(m->sack, L1) == \at(m->sack, L2) &&
      \at(m->window, L1) == \at(m->window, L2) &&
      \at(m->payload.len, L1) == \at(m->payload.len, L2) &&
      \at(m->payload.data, L1) == \at(m->payload.data, L2);

    predicate wire_Stream_dsame{L1,L2}(wire_Stream *m) =
      wire_Stream_own{L1,L2}(m);

    predicate wire_Stream_csame{L1,L2}(wire_Stream *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Stream_sized{L}(wire_Stream *m) =
      m->_size == wire_Stream_tsize(m);

    predicate wire_Stream_valid{L}(wire_Stream *m) =
      \valid(m) &&
      (m->payload.len == 0 || \valid_read(m->payload.data + (0 .. m->payload.len - 1)));

    predicate wire_Stream_bufsep{L}(wire_Stream *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->payload.len == 0 || \separated(b + (lo .. hi), m->payload.data + (0 .. m->payload.len - 1))));

    lemma wire_Stream_protocol_size_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_protocol_size(m), L1) == \at(wire_Stream_protocol_size(m), L2);

    lemma wire_Stream_flags_size_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_flags_size(m), L1) == \at(wire_Stream_flags_size(m), L2);

    lemma wire_Stream_port_size_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_port_size(m), L1) == \at(wire_Stream_port_size(m), L2);

    lemma wire_Stream_stream_id_size_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_stream_id_size(m), L1) == \at(wire_Stream_stream_id_size(m), L2);

    lemma wire_Stream_sequence_size_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_sequence_size(m), L1) == \at(wire_Stream_sequence_size(m), L2);

    lemma wire_Stream_ack_next_size_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_ack_next_size(m), L1) == \at(wire_Stream_ack_next_size(m), L2);

    lemma wire_Stream_sack_size_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_sack_size(m), L1) == \at(wire_Stream_sack_size(m), L2);

    lemma wire_Stream_window_size_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_window_size(m), L1) == \at(wire_Stream_window_size(m), L2);

    lemma wire_Stream_payload_size_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_payload_size(m), L1) == \at(wire_Stream_payload_size(m), L2);

    lemma wire_Stream_tsize_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> \at(wire_Stream_tsize(m), L1) == \at(wire_Stream_tsize(m), L2);

    lemma wire_Stream_sized_frame{L1,L2}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> wire_Stream_csame{L1,L2}(m) ==> wire_Stream_sized{L1}(m) ==> wire_Stream_sized{L2}(m);

    lemma wire_Stream_dsame_trans{L1,L2,L3}: \forall wire_Stream *m;
      wire_Stream_dsame{L1,L2}(m) ==> wire_Stream_dsame{L2,L3}(m) ==> wire_Stream_dsame{L1,L3}(m);

    lemma wire_Stream_bufsep_sub{L}: \forall wire_Stream *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Stream_bufsep(m, b, lo, hi) ==> wire_Stream_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Stream_valid(m);
     assigns \nothing;
     ensures wire_Stream_protocol_size(m) >= 0;
     ensures wire_Stream_flags_size(m) >= 0;
     ensures wire_Stream_port_size(m) >= 0;
     ensures wire_Stream_stream_id_size(m) >= 0;
     ensures wire_Stream_sequence_size(m) >= 0;
     ensures wire_Stream_ack_next_size(m) >= 0;
     ensures wire_Stream_sack_size(m) >= 0;
     ensures wire_Stream_window_size(m) >= 0;
     ensures wire_Stream_payload_size(m) >= 0;
     ensures wire_Stream_tsize(m) >= 0;
  @/
  void wire_Stream_tsize_nonneg(wire_Stream *m)
  {
    /@ assert wire_Stream_protocol_size(m) >= 0; @/
    /@ assert wire_Stream_flags_size(m) >= 0; @/
    /@ assert wire_Stream_port_size(m) >= 0; @/
    /@ assert wire_Stream_stream_id_size(m) >= 0; @/
    /@ assert wire_Stream_sequence_size(m) >= 0; @/
    /@ assert wire_Stream_ack_next_size(m) >= 0; @/
    /@ assert wire_Stream_sack_size(m) >= 0; @/
    /@ assert wire_Stream_window_size(m) >= 0; @/
    /@ assert wire_Stream_payload_size(m) >= 0; @/
  }
*/

/*@ requires wire_Stream_valid(m);
    requires wire_Stream_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Stream_tsize(m));
    ensures wire_Stream_sized(m);
    ensures wire_Stream_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Stream_size(const wire_Stream *m)
{
	size_t s = 0;
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Stream_protocol_size(m), Pre) <= \at(wire_Stream_tsize(m), Pre); */
	if (m->protocol != 0) {
		s += 1 + 4;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Stream_protocol_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Stream_flags_size(m), Pre) <= \at(wire_Stream_tsize(m), Pre); */
	if (m->flags != 0) {
		s += 1 + gremlin_varint32_size(m->flags);
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Stream_flags_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Stream_port_size(m), Pre) <= \at(wire_Stream_tsize(m), Pre); */
	if (m->port != 0) {
		s += 1 + gremlin_varint32_size(m->port);
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Stream_port_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Stream_stream_id_size(m), Pre) <= \at(wire_Stream_tsize(m), Pre); */
	if (m->stream_id != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Stream_stream_id_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Stream_sequence_size(m), Pre) <= \at(wire_Stream_tsize(m), Pre); */
	if (m->sequence != 0) {
		s += 1 + 4;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Stream_sequence_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_Stream_ack_next_size(m), Pre) <= \at(wire_Stream_tsize(m), Pre); */
	if (m->ack_next != 0) {
		s += 1 + 4;
	}
	/*@ assert s == \at(s, _A5) + \at(wire_Stream_ack_next_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(wire_Stream_sack_size(m), Pre) <= \at(wire_Stream_tsize(m), Pre); */
	if (m->sack != 0) {
		s += 1 + 8;
	}
	/*@ assert s == \at(s, _A6) + \at(wire_Stream_sack_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert s + \at(wire_Stream_window_size(m), Pre) <= \at(wire_Stream_tsize(m), Pre); */
	if (m->window != 0) {
		s += 1 + gremlin_varint32_size(m->window);
	}
	/*@ assert s == \at(s, _A7) + \at(wire_Stream_window_size(m), Pre); */
	/*@ ghost _A8: ; */
	/*@ assert s + \at(wire_Stream_payload_size(m), Pre) <= \at(wire_Stream_tsize(m), Pre); */
	if (m->payload.len > 0) {
		s += 1
		   + gremlin_varint_size(m->payload.len)
		   + m->payload.len;
	}
	/*@ assert s == \at(s, _A8) + \at(wire_Stream_payload_size(m), Pre); */
	/*@ assert s == \at(wire_Stream_tsize(m), Pre); */
	/*@ assert wire_Stream_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Stream *)m)->_size = s;
	/*@ assert \at(m->stream_id, _Aw) == m->stream_id; */
	/*@ assert \at(m->sack, _Aw) == m->sack; */
	/*@ assert \at(m->payload.len, _Aw) == m->payload.len; */
	/*@ assert wire_Stream_nown{_Aw,Here}((wire_Stream *)m); */
	/*@ assert wire_Stream_own{_Aw,Here}((wire_Stream *)m); */
	/*@ assert wire_Stream_dsame{_Aw,Here}(m); */
	/*@ assert wire_Stream_dsame{Pre,Here}(m); */
	/*@ assert wire_Stream_tsize(m) == \at(wire_Stream_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + wire_Stream_protocol_size(m) <= 0x7fffffffffffffff;
    requires wire_Stream_protocol_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Stream_protocol_size(m) - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + wire_Stream_protocol_size(m) - 1);
    assigns _buf[_off .. _off + wire_Stream_protocol_size(m) - 1];
    ensures \result == \old(_off + wire_Stream_protocol_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Stream_encode_protocol_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A0: ; */
	if (m->protocol != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 13u);
		_off = gremlin_fixed32_encode_at(_buf, _off, m->protocol);
	}
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + wire_Stream_flags_size(m) <= 0x7fffffffffffffff;
    requires wire_Stream_flags_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Stream_flags_size(m) - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + wire_Stream_flags_size(m) - 1);
    assigns _buf[_off .. _off + wire_Stream_flags_size(m) - 1];
    ensures \result == \old(_off + wire_Stream_flags_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Stream_encode_flags_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A1: ; */
	if (m->flags != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->flags);
	}
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + wire_Stream_port_size(m) <= 0x7fffffffffffffff;
    requires wire_Stream_port_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Stream_port_size(m) - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + wire_Stream_port_size(m) - 1);
    assigns _buf[_off .. _off + wire_Stream_port_size(m) - 1];
    ensures \result == \old(_off + wire_Stream_port_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Stream_encode_port_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A2: ; */
	if (m->port != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->port);
	}
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + wire_Stream_stream_id_size(m) <= 0x7fffffffffffffff;
    requires wire_Stream_stream_id_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Stream_stream_id_size(m) - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + wire_Stream_stream_id_size(m) - 1);
    assigns _buf[_off .. _off + wire_Stream_stream_id_size(m) - 1];
    ensures \result == \old(_off + wire_Stream_stream_id_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Stream_encode_stream_id_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A3: ; */
	if (m->stream_id != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 33u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->stream_id);
	}
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + wire_Stream_sequence_size(m) <= 0x7fffffffffffffff;
    requires wire_Stream_sequence_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Stream_sequence_size(m) - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + wire_Stream_sequence_size(m) - 1);
    assigns _buf[_off .. _off + wire_Stream_sequence_size(m) - 1];
    ensures \result == \old(_off + wire_Stream_sequence_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Stream_encode_sequence_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A4: ; */
	if (m->sequence != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 45u);
		_off = gremlin_fixed32_encode_at(_buf, _off, m->sequence);
	}
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + wire_Stream_ack_next_size(m) <= 0x7fffffffffffffff;
    requires wire_Stream_ack_next_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Stream_ack_next_size(m) - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + wire_Stream_ack_next_size(m) - 1);
    assigns _buf[_off .. _off + wire_Stream_ack_next_size(m) - 1];
    ensures \result == \old(_off + wire_Stream_ack_next_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Stream_encode_ack_next_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A5: ; */
	if (m->ack_next != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 53u);
		_off = gremlin_fixed32_encode_at(_buf, _off, m->ack_next);
	}
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + wire_Stream_sack_size(m) <= 0x7fffffffffffffff;
    requires wire_Stream_sack_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Stream_sack_size(m) - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + wire_Stream_sack_size(m) - 1);
    assigns _buf[_off .. _off + wire_Stream_sack_size(m) - 1];
    ensures \result == \old(_off + wire_Stream_sack_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Stream_encode_sack_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A6: ; */
	if (m->sack != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 57u);
		_off = gremlin_fixed64_encode_at(_buf, _off, m->sack);
	}
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + wire_Stream_window_size(m) <= 0x7fffffffffffffff;
    requires wire_Stream_window_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Stream_window_size(m) - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + wire_Stream_window_size(m) - 1);
    assigns _buf[_off .. _off + wire_Stream_window_size(m) - 1];
    ensures \result == \old(_off + wire_Stream_window_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Stream_encode_window_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A7: ; */
	if (m->window != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 64u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->window);
	}
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + wire_Stream_payload_size(m) <= 0x7fffffffffffffff;
    requires wire_Stream_payload_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Stream_payload_size(m) - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + wire_Stream_payload_size(m) - 1);
    assigns _buf[_off .. _off + wire_Stream_payload_size(m) - 1];
    ensures \result == \old(_off + wire_Stream_payload_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Stream_encode_payload_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A8: ; */
	if (m->payload.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 74u);
		_off = gremlin_varint_encode_at(_buf, _off, m->payload.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->payload.data, m->payload.len);
	}
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Stream_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Stream_encode_at(const wire_Stream *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Stream_tsize_nonneg((wire_Stream *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Stream_protocol_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Stream_encode_protocol_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Stream_protocol_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Stream_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Stream_flags_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Stream_encode_flags_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Stream_flags_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Stream_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Stream_port_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Stream_encode_port_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Stream_port_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Stream_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Stream_stream_id_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Stream_encode_stream_id_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Stream_stream_id_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Stream_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Stream_sequence_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Stream_encode_sequence_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Stream_sequence_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_Stream_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Stream_ack_next_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Stream_encode_ack_next_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_Stream_ack_next_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert wire_Stream_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Stream_sack_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Stream_encode_sack_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(wire_Stream_sack_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert wire_Stream_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Stream_window_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Stream_encode_window_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A7) + \at(wire_Stream_window_size(m), Pre); */
	/*@ ghost _A8: ; */
	/*@ assert wire_Stream_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Stream_payload_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Stream_encode_payload_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A8) + \at(wire_Stream_payload_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Stream_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Stream_valid(m) && wire_Stream_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Stream_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Stream_encode(const wire_Stream *m, struct gremlin_writer *w)
{
	w->offset = wire_Stream_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Stream_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	protocol : 1;
		unsigned	flags : 1;
		unsigned	port : 1;
		unsigned	stream_id : 1;
		unsigned	sequence : 1;
		unsigned	ack_next : 1;
		unsigned	sack : 1;
		unsigned	window : 1;
		unsigned	payload : 1;
	} _has;
	uint32_t	protocol;
	uint32_t	flags;
	uint32_t	port;
	uint64_t	stream_id;
	uint32_t	sequence;
	uint32_t	ack_next;
	uint64_t	sack;
	uint32_t	window;
	struct gremlin_bytes	payload;
} wire_Stream_reader;

/*@ predicate wire_Stream_reader_spans{L}(wire_Stream_reader *r, uint8_t *s, integer n) =
      (r->_has.payload ==> gremlin_span_at((uint8_t *)r->payload.data, r->payload.len, s, n));
*/

/*@ predicate wire_Stream_reader_ok{L}(wire_Stream_reader *r, integer n) =
      r->src_len >= n &&
      wire_Stream_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Stream_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Stream_reader_init(wire_Stream_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Stream_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Stream_reader_spans: wire_Stream_reader_spans(r, (uint8_t *)src, len);
	    loop assigns offset, *r;
	    loop variant len - offset;
	*/
	while (offset < len) {
		struct gremlin_varint32_decode_result t =
			gremlin_varint32_decode(src + offset, len - offset);
		if (t.error != GREMLIN_OK) return t.error;
		offset += t.consumed;
		if (t.value == 13u /* field 1, GREMLIN_WIRE_FIXED32 */) {
			struct gremlin_fixed32_decode_result d =
				gremlin_fixed32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 4;
			r->protocol = d.value;
			r->_has.protocol = true;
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
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->port = d.value;
			r->_has.port = true;
			continue;
		}
		if (t.value == 33u /* field 4, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->stream_id = d.value;
			r->_has.stream_id = true;
			continue;
		}
		if (t.value == 45u /* field 5, GREMLIN_WIRE_FIXED32 */) {
			struct gremlin_fixed32_decode_result d =
				gremlin_fixed32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 4;
			r->sequence = d.value;
			r->_has.sequence = true;
			continue;
		}
		if (t.value == 53u /* field 6, GREMLIN_WIRE_FIXED32 */) {
			struct gremlin_fixed32_decode_result d =
				gremlin_fixed32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 4;
			r->ack_next = d.value;
			r->_has.ack_next = true;
			continue;
		}
		if (t.value == 57u /* field 7, GREMLIN_WIRE_FIXED64 */) {
			struct gremlin_fixed64_decode_result d =
				gremlin_fixed64_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += 8;
			r->sack = d.value;
			r->_has.sack = true;
			continue;
		}
		if (t.value == 64u /* field 8, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->window = d.value;
			r->_has.window = true;
			continue;
		}
		if (t.value == 74u /* field 9, GREMLIN_WIRE_LEN_PREFIX */) {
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
    ensures r != \null && r->_has.protocol ==> \result == r->protocol;
    ensures !(r != \null && r->_has.protocol) ==> \result == 0;
*/
static inline uint32_t
wire_Stream_reader_get_protocol(const wire_Stream_reader *r)
{
	if (r == NULL || !r->_has.protocol) return 0;
	return r->protocol;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.flags ==> \result == r->flags;
    ensures !(r != \null && r->_has.flags) ==> \result == 0;
*/
static inline uint32_t
wire_Stream_reader_get_flags(const wire_Stream_reader *r)
{
	if (r == NULL || !r->_has.flags) return 0;
	return r->flags;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.port ==> \result == r->port;
    ensures !(r != \null && r->_has.port) ==> \result == 0;
*/
static inline uint32_t
wire_Stream_reader_get_port(const wire_Stream_reader *r)
{
	if (r == NULL || !r->_has.port) return 0;
	return r->port;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.stream_id ==> \result == r->stream_id;
    ensures !(r != \null && r->_has.stream_id) ==> \result == 0;
*/
static inline uint64_t
wire_Stream_reader_get_stream_id(const wire_Stream_reader *r)
{
	if (r == NULL || !r->_has.stream_id) return 0;
	return r->stream_id;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sequence ==> \result == r->sequence;
    ensures !(r != \null && r->_has.sequence) ==> \result == 0;
*/
static inline uint32_t
wire_Stream_reader_get_sequence(const wire_Stream_reader *r)
{
	if (r == NULL || !r->_has.sequence) return 0;
	return r->sequence;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.ack_next ==> \result == r->ack_next;
    ensures !(r != \null && r->_has.ack_next) ==> \result == 0;
*/
static inline uint32_t
wire_Stream_reader_get_ack_next(const wire_Stream_reader *r)
{
	if (r == NULL || !r->_has.ack_next) return 0;
	return r->ack_next;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sack ==> \result == r->sack;
    ensures !(r != \null && r->_has.sack) ==> \result == 0;
*/
static inline uint64_t
wire_Stream_reader_get_sack(const wire_Stream_reader *r)
{
	if (r == NULL || !r->_has.sack) return 0;
	return r->sack;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.window ==> \result == r->window;
    ensures !(r != \null && r->_has.window) ==> \result == 0;
*/
static inline uint32_t
wire_Stream_reader_get_window(const wire_Stream_reader *r)
{
	if (r == NULL || !r->_has.window) return 0;
	return r->window;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.payload ==> \result == r->payload;
    ensures !(r != \null && r->_has.payload) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Stream_reader_get_payload(const wire_Stream_reader *r)
{
	if (r == NULL || !r->_has.payload) return (struct gremlin_bytes){ NULL, 0 };
	return r->payload;
}

#endif
