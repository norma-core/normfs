#ifndef _RELAY_PROTO_PB_H_
#define _RELAY_PROTO_PB_H_

#include <stdbool.h>
#include "gremlin.h"

typedef enum wire_RelayReports {
	wire_RelayReports_RELAY_REPORTS_NONE = 0,
	wire_RelayReports_RELAY_REPORTS_PATH = 1,
} wire_RelayReports;

typedef enum wire_ClientTransport {
	wire_ClientTransport_CLIENT_TRANSPORT_UNSPECIFIED = 0,
	wire_ClientTransport_CLIENT_TRANSPORT_UDP = 1,
	wire_ClientTransport_CLIENT_TRANSPORT_TCP = 2,
	wire_ClientTransport_CLIENT_TRANSPORT_WEBRTC = 3,
} wire_ClientTransport;

typedef enum wire_SealedPart {
	wire_SealedPart_SEALED_PART_UNSPECIFIED = 0,
	wire_SealedPart_SEALED_PART_1 = 3,
	wire_SealedPart_SEALED_PART_2 = 4,
	wire_SealedPart_SEALED_PART_3 = 5,
	wire_SealedPart_SEALED_PART_4 = 6,
	wire_SealedPart_SEALED_PART_5 = 7,
} wire_SealedPart;

typedef struct wire_Hello {
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	padding;
	size_t	_size;
} wire_Hello;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Hello_cached_size(const wire_Hello *m)
{
	return m->_size;
}

/*@ axiomatic wire_Hello_tsize_ax {
    logic integer wire_Hello_node_size{L}(wire_Hello *m) =
      m->node.len > 0 ? 1 + varint_size(m->node.len) + m->node.len : 0;

    logic integer wire_Hello_nonce_size{L}(wire_Hello *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_Hello_padding_size{L}(wire_Hello *m) =
      m->padding.len > 0 ? 1 + varint_size(m->padding.len) + m->padding.len : 0;

    logic integer wire_Hello_tsize{L}(wire_Hello *m) =
      wire_Hello_node_size(m) +
      wire_Hello_nonce_size(m) +
      wire_Hello_padding_size(m);

    predicate wire_Hello_own{L1,L2}(wire_Hello *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_Hello_nown{L1,L2}(wire_Hello *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_Hello_dsame{L1,L2}(wire_Hello *m) =
      wire_Hello_own{L1,L2}(m);

    predicate wire_Hello_csame{L1,L2}(wire_Hello *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Hello_sized{L}(wire_Hello *m) =
      m->_size == wire_Hello_tsize(m);

    predicate wire_Hello_valid{L}(wire_Hello *m) =
      \valid(m) &&
      (m->node.len == 0 || \valid_read(m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->padding.len == 0 || \valid_read(m->padding.data + (0 .. m->padding.len - 1)));

    predicate wire_Hello_bufsep{L}(wire_Hello *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->node.len == 0 || \separated(b + (lo .. hi), m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->padding.len == 0 || \separated(b + (lo .. hi), m->padding.data + (0 .. m->padding.len - 1))));

    lemma wire_Hello_node_size_frame{L1,L2}: \forall wire_Hello *m;
      wire_Hello_dsame{L1,L2}(m) ==> \at(wire_Hello_node_size(m), L1) == \at(wire_Hello_node_size(m), L2);

    lemma wire_Hello_nonce_size_frame{L1,L2}: \forall wire_Hello *m;
      wire_Hello_dsame{L1,L2}(m) ==> \at(wire_Hello_nonce_size(m), L1) == \at(wire_Hello_nonce_size(m), L2);

    lemma wire_Hello_padding_size_frame{L1,L2}: \forall wire_Hello *m;
      wire_Hello_dsame{L1,L2}(m) ==> \at(wire_Hello_padding_size(m), L1) == \at(wire_Hello_padding_size(m), L2);

    lemma wire_Hello_tsize_frame{L1,L2}: \forall wire_Hello *m;
      wire_Hello_dsame{L1,L2}(m) ==> \at(wire_Hello_tsize(m), L1) == \at(wire_Hello_tsize(m), L2);

    lemma wire_Hello_sized_frame{L1,L2}: \forall wire_Hello *m;
      wire_Hello_dsame{L1,L2}(m) ==> wire_Hello_csame{L1,L2}(m) ==> wire_Hello_sized{L1}(m) ==> wire_Hello_sized{L2}(m);

    lemma wire_Hello_dsame_trans{L1,L2,L3}: \forall wire_Hello *m;
      wire_Hello_dsame{L1,L2}(m) ==> wire_Hello_dsame{L2,L3}(m) ==> wire_Hello_dsame{L1,L3}(m);

    lemma wire_Hello_bufsep_sub{L}: \forall wire_Hello *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Hello_bufsep(m, b, lo, hi) ==> wire_Hello_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Hello_valid(m);
     assigns \nothing;
     ensures wire_Hello_node_size(m) >= 0;
     ensures wire_Hello_nonce_size(m) >= 0;
     ensures wire_Hello_padding_size(m) >= 0;
     ensures wire_Hello_tsize(m) >= 0;
  @/
  void wire_Hello_tsize_nonneg(wire_Hello *m)
  {
    /@ assert wire_Hello_node_size(m) >= 0; @/
    /@ assert wire_Hello_nonce_size(m) >= 0; @/
    /@ assert wire_Hello_padding_size(m) >= 0; @/
  }
*/

/*@ requires wire_Hello_valid(m);
    requires wire_Hello_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Hello_tsize(m));
    ensures wire_Hello_sized(m);
    ensures wire_Hello_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Hello_size(const wire_Hello *m)
{
	size_t s = 0;
	/*@ ghost wire_Hello_tsize_nonneg((wire_Hello *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Hello_node_size(m), Pre) <= \at(wire_Hello_tsize(m), Pre); */
	if (m->node.len > 0) {
		s += 1
		   + gremlin_varint_size(m->node.len)
		   + m->node.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Hello_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Hello_nonce_size(m), Pre) <= \at(wire_Hello_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Hello_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Hello_padding_size(m), Pre) <= \at(wire_Hello_tsize(m), Pre); */
	if (m->padding.len > 0) {
		s += 1
		   + gremlin_varint_size(m->padding.len)
		   + m->padding.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Hello_padding_size(m), Pre); */
	/*@ assert s == \at(wire_Hello_tsize(m), Pre); */
	/*@ assert wire_Hello_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Hello *)m)->_size = s;
	/*@ assert \at(m->node.len, _Aw) == m->node.len; */
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->padding.len, _Aw) == m->padding.len; */
	/*@ assert wire_Hello_nown{_Aw,Here}((wire_Hello *)m); */
	/*@ assert wire_Hello_own{_Aw,Here}((wire_Hello *)m); */
	/*@ assert wire_Hello_dsame{_Aw,Here}(m); */
	/*@ assert wire_Hello_dsame{Pre,Here}(m); */
	/*@ assert wire_Hello_tsize(m) == \at(wire_Hello_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Hello_valid(m) && wire_Hello_sized(m);
    requires _off + wire_Hello_node_size(m) <= 0x7fffffffffffffff;
    requires wire_Hello_node_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Hello_node_size(m) - 1));
    requires wire_Hello_bufsep(m, _buf, _off, _off + wire_Hello_node_size(m) - 1);
    assigns _buf[_off .. _off + wire_Hello_node_size(m) - 1];
    ensures \result == \old(_off + wire_Hello_node_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Hello_encode_node_at(const wire_Hello *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hello_tsize_nonneg((wire_Hello *)m); */
	/*@ ghost _A0: ; */
	if (m->node.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->node.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->node.data, m->node.len);
	}
	return _off;
}

/*@ requires wire_Hello_valid(m) && wire_Hello_sized(m);
    requires _off + wire_Hello_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Hello_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Hello_nonce_size(m) - 1));
    requires wire_Hello_bufsep(m, _buf, _off, _off + wire_Hello_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Hello_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Hello_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Hello_encode_nonce_at(const wire_Hello *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hello_tsize_nonneg((wire_Hello *)m); */
	/*@ ghost _A1: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_Hello_valid(m) && wire_Hello_sized(m);
    requires _off + wire_Hello_padding_size(m) <= 0x7fffffffffffffff;
    requires wire_Hello_padding_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Hello_padding_size(m) - 1));
    requires wire_Hello_bufsep(m, _buf, _off, _off + wire_Hello_padding_size(m) - 1);
    assigns _buf[_off .. _off + wire_Hello_padding_size(m) - 1];
    ensures \result == \old(_off + wire_Hello_padding_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Hello_encode_padding_at(const wire_Hello *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hello_tsize_nonneg((wire_Hello *)m); */
	/*@ ghost _A2: ; */
	if (m->padding.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->padding.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->padding.data, m->padding.len);
	}
	return _off;
}

/*@ requires wire_Hello_valid(m) && wire_Hello_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Hello_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Hello_encode_at(const wire_Hello *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Hello_tsize_nonneg((wire_Hello *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Hello_node_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Hello_encode_node_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Hello_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Hello_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Hello_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Hello_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Hello_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Hello_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Hello_padding_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Hello_encode_padding_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Hello_padding_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Hello_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Hello_valid(m) && wire_Hello_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Hello_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Hello_encode(const wire_Hello *m, struct gremlin_writer *w)
{
	w->offset = wire_Hello_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Hello_reader {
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
} wire_Hello_reader;

/*@ predicate wire_Hello_reader_spans{L}(wire_Hello_reader *r, uint8_t *s, integer n) =
      (r->_has.node ==> gremlin_span_at((uint8_t *)r->node.data, r->node.len, s, n)) &&
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.padding ==> gremlin_span_at((uint8_t *)r->padding.data, r->padding.len, s, n));
*/

/*@ predicate wire_Hello_reader_ok{L}(wire_Hello_reader *r, integer n) =
      r->src_len >= n &&
      wire_Hello_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Hello_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Hello_reader_init(wire_Hello_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Hello_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Hello_reader_spans: wire_Hello_reader_spans(r, (uint8_t *)src, len);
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
wire_Hello_reader_get_node(const wire_Hello_reader *r)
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
wire_Hello_reader_get_nonce(const wire_Hello_reader *r)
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
wire_Hello_reader_get_padding(const wire_Hello_reader *r)
{
	if (r == NULL || !r->_has.padding) return (struct gremlin_bytes){ NULL, 0 };
	return r->padding;
}

typedef struct wire_Challenge {
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	tag;
	size_t	_size;
} wire_Challenge;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Challenge_cached_size(const wire_Challenge *m)
{
	return m->_size;
}

/*@ axiomatic wire_Challenge_tsize_ax {
    logic integer wire_Challenge_node_size{L}(wire_Challenge *m) =
      m->node.len > 0 ? 1 + varint_size(m->node.len) + m->node.len : 0;

    logic integer wire_Challenge_nonce_size{L}(wire_Challenge *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_Challenge_generation_size{L}(wire_Challenge *m) =
      m->generation.len > 0 ? 1 + varint_size(m->generation.len) + m->generation.len : 0;

    logic integer wire_Challenge_tag_size{L}(wire_Challenge *m) =
      m->tag.len > 0 ? 1 + varint_size(m->tag.len) + m->tag.len : 0;

    logic integer wire_Challenge_tsize{L}(wire_Challenge *m) =
      wire_Challenge_node_size(m) +
      wire_Challenge_nonce_size(m) +
      wire_Challenge_generation_size(m) +
      wire_Challenge_tag_size(m);

    predicate wire_Challenge_own{L1,L2}(wire_Challenge *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2);

    predicate wire_Challenge_nown{L1,L2}(wire_Challenge *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2);

    predicate wire_Challenge_dsame{L1,L2}(wire_Challenge *m) =
      wire_Challenge_own{L1,L2}(m);

    predicate wire_Challenge_csame{L1,L2}(wire_Challenge *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Challenge_sized{L}(wire_Challenge *m) =
      m->_size == wire_Challenge_tsize(m);

    predicate wire_Challenge_valid{L}(wire_Challenge *m) =
      \valid(m) &&
      (m->node.len == 0 || \valid_read(m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->generation.len == 0 || \valid_read(m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->tag.len == 0 || \valid_read(m->tag.data + (0 .. m->tag.len - 1)));

    predicate wire_Challenge_bufsep{L}(wire_Challenge *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->node.len == 0 || \separated(b + (lo .. hi), m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->generation.len == 0 || \separated(b + (lo .. hi), m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->tag.len == 0 || \separated(b + (lo .. hi), m->tag.data + (0 .. m->tag.len - 1))));

    lemma wire_Challenge_node_size_frame{L1,L2}: \forall wire_Challenge *m;
      wire_Challenge_dsame{L1,L2}(m) ==> \at(wire_Challenge_node_size(m), L1) == \at(wire_Challenge_node_size(m), L2);

    lemma wire_Challenge_nonce_size_frame{L1,L2}: \forall wire_Challenge *m;
      wire_Challenge_dsame{L1,L2}(m) ==> \at(wire_Challenge_nonce_size(m), L1) == \at(wire_Challenge_nonce_size(m), L2);

    lemma wire_Challenge_generation_size_frame{L1,L2}: \forall wire_Challenge *m;
      wire_Challenge_dsame{L1,L2}(m) ==> \at(wire_Challenge_generation_size(m), L1) == \at(wire_Challenge_generation_size(m), L2);

    lemma wire_Challenge_tag_size_frame{L1,L2}: \forall wire_Challenge *m;
      wire_Challenge_dsame{L1,L2}(m) ==> \at(wire_Challenge_tag_size(m), L1) == \at(wire_Challenge_tag_size(m), L2);

    lemma wire_Challenge_tsize_frame{L1,L2}: \forall wire_Challenge *m;
      wire_Challenge_dsame{L1,L2}(m) ==> \at(wire_Challenge_tsize(m), L1) == \at(wire_Challenge_tsize(m), L2);

    lemma wire_Challenge_sized_frame{L1,L2}: \forall wire_Challenge *m;
      wire_Challenge_dsame{L1,L2}(m) ==> wire_Challenge_csame{L1,L2}(m) ==> wire_Challenge_sized{L1}(m) ==> wire_Challenge_sized{L2}(m);

    lemma wire_Challenge_dsame_trans{L1,L2,L3}: \forall wire_Challenge *m;
      wire_Challenge_dsame{L1,L2}(m) ==> wire_Challenge_dsame{L2,L3}(m) ==> wire_Challenge_dsame{L1,L3}(m);

    lemma wire_Challenge_bufsep_sub{L}: \forall wire_Challenge *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Challenge_bufsep(m, b, lo, hi) ==> wire_Challenge_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Challenge_valid(m);
     assigns \nothing;
     ensures wire_Challenge_node_size(m) >= 0;
     ensures wire_Challenge_nonce_size(m) >= 0;
     ensures wire_Challenge_generation_size(m) >= 0;
     ensures wire_Challenge_tag_size(m) >= 0;
     ensures wire_Challenge_tsize(m) >= 0;
  @/
  void wire_Challenge_tsize_nonneg(wire_Challenge *m)
  {
    /@ assert wire_Challenge_node_size(m) >= 0; @/
    /@ assert wire_Challenge_nonce_size(m) >= 0; @/
    /@ assert wire_Challenge_generation_size(m) >= 0; @/
    /@ assert wire_Challenge_tag_size(m) >= 0; @/
  }
*/

/*@ requires wire_Challenge_valid(m);
    requires wire_Challenge_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Challenge_tsize(m));
    ensures wire_Challenge_sized(m);
    ensures wire_Challenge_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Challenge_size(const wire_Challenge *m)
{
	size_t s = 0;
	/*@ ghost wire_Challenge_tsize_nonneg((wire_Challenge *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Challenge_node_size(m), Pre) <= \at(wire_Challenge_tsize(m), Pre); */
	if (m->node.len > 0) {
		s += 1
		   + gremlin_varint_size(m->node.len)
		   + m->node.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Challenge_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Challenge_nonce_size(m), Pre) <= \at(wire_Challenge_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Challenge_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Challenge_generation_size(m), Pre) <= \at(wire_Challenge_tsize(m), Pre); */
	if (m->generation.len > 0) {
		s += 1
		   + gremlin_varint_size(m->generation.len)
		   + m->generation.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Challenge_generation_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Challenge_tag_size(m), Pre) <= \at(wire_Challenge_tsize(m), Pre); */
	if (m->tag.len > 0) {
		s += 1
		   + gremlin_varint_size(m->tag.len)
		   + m->tag.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Challenge_tag_size(m), Pre); */
	/*@ assert s == \at(wire_Challenge_tsize(m), Pre); */
	/*@ assert wire_Challenge_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Challenge *)m)->_size = s;
	/*@ assert \at(m->node.len, _Aw) == m->node.len; */
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->generation.len, _Aw) == m->generation.len; */
	/*@ assert \at(m->tag.len, _Aw) == m->tag.len; */
	/*@ assert wire_Challenge_nown{_Aw,Here}((wire_Challenge *)m); */
	/*@ assert wire_Challenge_own{_Aw,Here}((wire_Challenge *)m); */
	/*@ assert wire_Challenge_dsame{_Aw,Here}(m); */
	/*@ assert wire_Challenge_dsame{Pre,Here}(m); */
	/*@ assert wire_Challenge_tsize(m) == \at(wire_Challenge_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Challenge_valid(m) && wire_Challenge_sized(m);
    requires _off + wire_Challenge_node_size(m) <= 0x7fffffffffffffff;
    requires wire_Challenge_node_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Challenge_node_size(m) - 1));
    requires wire_Challenge_bufsep(m, _buf, _off, _off + wire_Challenge_node_size(m) - 1);
    assigns _buf[_off .. _off + wire_Challenge_node_size(m) - 1];
    ensures \result == \old(_off + wire_Challenge_node_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Challenge_encode_node_at(const wire_Challenge *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Challenge_tsize_nonneg((wire_Challenge *)m); */
	/*@ ghost _A0: ; */
	if (m->node.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->node.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->node.data, m->node.len);
	}
	return _off;
}

/*@ requires wire_Challenge_valid(m) && wire_Challenge_sized(m);
    requires _off + wire_Challenge_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Challenge_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Challenge_nonce_size(m) - 1));
    requires wire_Challenge_bufsep(m, _buf, _off, _off + wire_Challenge_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Challenge_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Challenge_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Challenge_encode_nonce_at(const wire_Challenge *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Challenge_tsize_nonneg((wire_Challenge *)m); */
	/*@ ghost _A1: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_Challenge_valid(m) && wire_Challenge_sized(m);
    requires _off + wire_Challenge_generation_size(m) <= 0x7fffffffffffffff;
    requires wire_Challenge_generation_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Challenge_generation_size(m) - 1));
    requires wire_Challenge_bufsep(m, _buf, _off, _off + wire_Challenge_generation_size(m) - 1);
    assigns _buf[_off .. _off + wire_Challenge_generation_size(m) - 1];
    ensures \result == \old(_off + wire_Challenge_generation_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Challenge_encode_generation_at(const wire_Challenge *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Challenge_tsize_nonneg((wire_Challenge *)m); */
	/*@ ghost _A2: ; */
	if (m->generation.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->generation.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->generation.data, m->generation.len);
	}
	return _off;
}

/*@ requires wire_Challenge_valid(m) && wire_Challenge_sized(m);
    requires _off + wire_Challenge_tag_size(m) <= 0x7fffffffffffffff;
    requires wire_Challenge_tag_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Challenge_tag_size(m) - 1));
    requires wire_Challenge_bufsep(m, _buf, _off, _off + wire_Challenge_tag_size(m) - 1);
    assigns _buf[_off .. _off + wire_Challenge_tag_size(m) - 1];
    ensures \result == \old(_off + wire_Challenge_tag_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Challenge_encode_tag_at(const wire_Challenge *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Challenge_tsize_nonneg((wire_Challenge *)m); */
	/*@ ghost _A3: ; */
	if (m->tag.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->tag.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->tag.data, m->tag.len);
	}
	return _off;
}

/*@ requires wire_Challenge_valid(m) && wire_Challenge_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Challenge_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Challenge_encode_at(const wire_Challenge *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Challenge_tsize_nonneg((wire_Challenge *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Challenge_node_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Challenge_encode_node_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Challenge_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Challenge_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Challenge_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Challenge_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Challenge_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Challenge_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Challenge_generation_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Challenge_encode_generation_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Challenge_generation_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Challenge_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Challenge_tag_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Challenge_encode_tag_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Challenge_tag_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Challenge_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Challenge_valid(m) && wire_Challenge_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Challenge_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Challenge_encode(const wire_Challenge *m, struct gremlin_writer *w)
{
	w->offset = wire_Challenge_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Challenge_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	node : 1;
		unsigned	nonce : 1;
		unsigned	generation : 1;
		unsigned	tag : 1;
	} _has;
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	tag;
} wire_Challenge_reader;

/*@ predicate wire_Challenge_reader_spans{L}(wire_Challenge_reader *r, uint8_t *s, integer n) =
      (r->_has.node ==> gremlin_span_at((uint8_t *)r->node.data, r->node.len, s, n)) &&
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.generation ==> gremlin_span_at((uint8_t *)r->generation.data, r->generation.len, s, n)) &&
      (r->_has.tag ==> gremlin_span_at((uint8_t *)r->tag.data, r->tag.len, s, n));
*/

/*@ predicate wire_Challenge_reader_ok{L}(wire_Challenge_reader *r, integer n) =
      r->src_len >= n &&
      wire_Challenge_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Challenge_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Challenge_reader_init(wire_Challenge_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Challenge_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Challenge_reader_spans: wire_Challenge_reader_spans(r, (uint8_t *)src, len);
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
wire_Challenge_reader_get_node(const wire_Challenge_reader *r)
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
wire_Challenge_reader_get_nonce(const wire_Challenge_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.generation ==> \result == r->generation;
    ensures !(r != \null && r->_has.generation) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Challenge_reader_get_generation(const wire_Challenge_reader *r)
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
wire_Challenge_reader_get_tag(const wire_Challenge_reader *r)
{
	if (r == NULL || !r->_has.tag) return (struct gremlin_bytes){ NULL, 0 };
	return r->tag;
}

typedef struct wire_Bind {
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	tag;
	struct gremlin_bytes	peer;
	wire_RelayReports	reports;
	struct gremlin_bytes	token;
	size_t	_size;
} wire_Bind;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Bind_cached_size(const wire_Bind *m)
{
	return m->_size;
}

/*@ axiomatic wire_Bind_tsize_ax {
    logic integer wire_Bind_node_size{L}(wire_Bind *m) =
      m->node.len > 0 ? 1 + varint_size(m->node.len) + m->node.len : 0;

    logic integer wire_Bind_nonce_size{L}(wire_Bind *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_Bind_generation_size{L}(wire_Bind *m) =
      m->generation.len > 0 ? 1 + varint_size(m->generation.len) + m->generation.len : 0;

    logic integer wire_Bind_tag_size{L}(wire_Bind *m) =
      m->tag.len > 0 ? 1 + varint_size(m->tag.len) + m->tag.len : 0;

    logic integer wire_Bind_peer_size{L}(wire_Bind *m) =
      m->peer.len > 0 ? 1 + varint_size(m->peer.len) + m->peer.len : 0;

    logic integer wire_Bind_reports_size{L}(wire_Bind *m) =
      m->reports != 0 ? 1 + varint_size(enum_wire(m->reports)) : 0;

    logic integer wire_Bind_token_size{L}(wire_Bind *m) =
      m->token.len > 0 ? 1 + varint_size(m->token.len) + m->token.len : 0;

    logic integer wire_Bind_tsize{L}(wire_Bind *m) =
      wire_Bind_node_size(m) +
      wire_Bind_nonce_size(m) +
      wire_Bind_generation_size(m) +
      wire_Bind_tag_size(m) +
      wire_Bind_peer_size(m) +
      wire_Bind_reports_size(m) +
      wire_Bind_token_size(m);

    predicate wire_Bind_own{L1,L2}(wire_Bind *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2) &&
      \at(m->peer.len, L1) == \at(m->peer.len, L2) &&
      \at(m->peer.data, L1) == \at(m->peer.data, L2) &&
      \at(m->reports, L1) == \at(m->reports, L2) &&
      \at(m->token.len, L1) == \at(m->token.len, L2) &&
      \at(m->token.data, L1) == \at(m->token.data, L2);

    predicate wire_Bind_nown{L1,L2}(wire_Bind *m) =
      \at(m->node.len, L1) == \at(m->node.len, L2) &&
      \at(m->node.data, L1) == \at(m->node.data, L2) &&
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2) &&
      \at(m->peer.len, L1) == \at(m->peer.len, L2) &&
      \at(m->peer.data, L1) == \at(m->peer.data, L2) &&
      \at(m->reports, L1) == \at(m->reports, L2) &&
      \at(m->token.len, L1) == \at(m->token.len, L2) &&
      \at(m->token.data, L1) == \at(m->token.data, L2);

    predicate wire_Bind_dsame{L1,L2}(wire_Bind *m) =
      wire_Bind_own{L1,L2}(m);

    predicate wire_Bind_csame{L1,L2}(wire_Bind *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Bind_sized{L}(wire_Bind *m) =
      m->_size == wire_Bind_tsize(m);

    predicate wire_Bind_valid{L}(wire_Bind *m) =
      \valid(m) &&
      (m->node.len == 0 || \valid_read(m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->generation.len == 0 || \valid_read(m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->tag.len == 0 || \valid_read(m->tag.data + (0 .. m->tag.len - 1))) &&
      (m->peer.len == 0 || \valid_read(m->peer.data + (0 .. m->peer.len - 1))) &&
      (m->token.len == 0 || \valid_read(m->token.data + (0 .. m->token.len - 1)));

    predicate wire_Bind_bufsep{L}(wire_Bind *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->node.len == 0 || \separated(b + (lo .. hi), m->node.data + (0 .. m->node.len - 1))) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->generation.len == 0 || \separated(b + (lo .. hi), m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->tag.len == 0 || \separated(b + (lo .. hi), m->tag.data + (0 .. m->tag.len - 1))) &&
      (m->peer.len == 0 || \separated(b + (lo .. hi), m->peer.data + (0 .. m->peer.len - 1))) &&
      (m->token.len == 0 || \separated(b + (lo .. hi), m->token.data + (0 .. m->token.len - 1))));

    lemma wire_Bind_node_size_frame{L1,L2}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> \at(wire_Bind_node_size(m), L1) == \at(wire_Bind_node_size(m), L2);

    lemma wire_Bind_nonce_size_frame{L1,L2}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> \at(wire_Bind_nonce_size(m), L1) == \at(wire_Bind_nonce_size(m), L2);

    lemma wire_Bind_generation_size_frame{L1,L2}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> \at(wire_Bind_generation_size(m), L1) == \at(wire_Bind_generation_size(m), L2);

    lemma wire_Bind_tag_size_frame{L1,L2}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> \at(wire_Bind_tag_size(m), L1) == \at(wire_Bind_tag_size(m), L2);

    lemma wire_Bind_peer_size_frame{L1,L2}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> \at(wire_Bind_peer_size(m), L1) == \at(wire_Bind_peer_size(m), L2);

    lemma wire_Bind_reports_size_frame{L1,L2}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> \at(wire_Bind_reports_size(m), L1) == \at(wire_Bind_reports_size(m), L2);

    lemma wire_Bind_token_size_frame{L1,L2}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> \at(wire_Bind_token_size(m), L1) == \at(wire_Bind_token_size(m), L2);

    lemma wire_Bind_tsize_frame{L1,L2}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> \at(wire_Bind_tsize(m), L1) == \at(wire_Bind_tsize(m), L2);

    lemma wire_Bind_sized_frame{L1,L2}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> wire_Bind_csame{L1,L2}(m) ==> wire_Bind_sized{L1}(m) ==> wire_Bind_sized{L2}(m);

    lemma wire_Bind_dsame_trans{L1,L2,L3}: \forall wire_Bind *m;
      wire_Bind_dsame{L1,L2}(m) ==> wire_Bind_dsame{L2,L3}(m) ==> wire_Bind_dsame{L1,L3}(m);

    lemma wire_Bind_bufsep_sub{L}: \forall wire_Bind *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Bind_bufsep(m, b, lo, hi) ==> wire_Bind_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Bind_valid(m);
     assigns \nothing;
     ensures wire_Bind_node_size(m) >= 0;
     ensures wire_Bind_nonce_size(m) >= 0;
     ensures wire_Bind_generation_size(m) >= 0;
     ensures wire_Bind_tag_size(m) >= 0;
     ensures wire_Bind_peer_size(m) >= 0;
     ensures wire_Bind_reports_size(m) >= 0;
     ensures wire_Bind_token_size(m) >= 0;
     ensures wire_Bind_tsize(m) >= 0;
  @/
  void wire_Bind_tsize_nonneg(wire_Bind *m)
  {
    /@ assert wire_Bind_node_size(m) >= 0; @/
    /@ assert wire_Bind_nonce_size(m) >= 0; @/
    /@ assert wire_Bind_generation_size(m) >= 0; @/
    /@ assert wire_Bind_tag_size(m) >= 0; @/
    /@ assert wire_Bind_peer_size(m) >= 0; @/
    /@ assert wire_Bind_reports_size(m) >= 0; @/
    /@ assert wire_Bind_token_size(m) >= 0; @/
  }
*/

/*@ requires wire_Bind_valid(m);
    requires wire_Bind_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Bind_tsize(m));
    ensures wire_Bind_sized(m);
    ensures wire_Bind_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Bind_size(const wire_Bind *m)
{
	size_t s = 0;
	/*@ ghost wire_Bind_tsize_nonneg((wire_Bind *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Bind_node_size(m), Pre) <= \at(wire_Bind_tsize(m), Pre); */
	if (m->node.len > 0) {
		s += 1
		   + gremlin_varint_size(m->node.len)
		   + m->node.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Bind_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Bind_nonce_size(m), Pre) <= \at(wire_Bind_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Bind_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Bind_generation_size(m), Pre) <= \at(wire_Bind_tsize(m), Pre); */
	if (m->generation.len > 0) {
		s += 1
		   + gremlin_varint_size(m->generation.len)
		   + m->generation.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Bind_generation_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Bind_tag_size(m), Pre) <= \at(wire_Bind_tsize(m), Pre); */
	if (m->tag.len > 0) {
		s += 1
		   + gremlin_varint_size(m->tag.len)
		   + m->tag.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Bind_tag_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Bind_peer_size(m), Pre) <= \at(wire_Bind_tsize(m), Pre); */
	if (m->peer.len > 0) {
		s += 1
		   + gremlin_varint_size(m->peer.len)
		   + m->peer.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Bind_peer_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_Bind_reports_size(m), Pre) <= \at(wire_Bind_tsize(m), Pre); */
	if (m->reports != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->reports));
	}
	/*@ assert s == \at(s, _A5) + \at(wire_Bind_reports_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(wire_Bind_token_size(m), Pre) <= \at(wire_Bind_tsize(m), Pre); */
	if (m->token.len > 0) {
		s += 1
		   + gremlin_varint_size(m->token.len)
		   + m->token.len;
	}
	/*@ assert s == \at(s, _A6) + \at(wire_Bind_token_size(m), Pre); */
	/*@ assert s == \at(wire_Bind_tsize(m), Pre); */
	/*@ assert wire_Bind_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Bind *)m)->_size = s;
	/*@ assert \at(m->node.len, _Aw) == m->node.len; */
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->generation.len, _Aw) == m->generation.len; */
	/*@ assert \at(m->tag.len, _Aw) == m->tag.len; */
	/*@ assert \at(m->peer.len, _Aw) == m->peer.len; */
	/*@ assert \at(m->token.len, _Aw) == m->token.len; */
	/*@ assert wire_Bind_nown{_Aw,Here}((wire_Bind *)m); */
	/*@ assert wire_Bind_own{_Aw,Here}((wire_Bind *)m); */
	/*@ assert wire_Bind_dsame{_Aw,Here}(m); */
	/*@ assert wire_Bind_dsame{Pre,Here}(m); */
	/*@ assert wire_Bind_tsize(m) == \at(wire_Bind_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Bind_valid(m) && wire_Bind_sized(m);
    requires _off + wire_Bind_node_size(m) <= 0x7fffffffffffffff;
    requires wire_Bind_node_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Bind_node_size(m) - 1));
    requires wire_Bind_bufsep(m, _buf, _off, _off + wire_Bind_node_size(m) - 1);
    assigns _buf[_off .. _off + wire_Bind_node_size(m) - 1];
    ensures \result == \old(_off + wire_Bind_node_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Bind_encode_node_at(const wire_Bind *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Bind_tsize_nonneg((wire_Bind *)m); */
	/*@ ghost _A0: ; */
	if (m->node.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->node.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->node.data, m->node.len);
	}
	return _off;
}

/*@ requires wire_Bind_valid(m) && wire_Bind_sized(m);
    requires _off + wire_Bind_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Bind_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Bind_nonce_size(m) - 1));
    requires wire_Bind_bufsep(m, _buf, _off, _off + wire_Bind_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Bind_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Bind_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Bind_encode_nonce_at(const wire_Bind *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Bind_tsize_nonneg((wire_Bind *)m); */
	/*@ ghost _A1: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_Bind_valid(m) && wire_Bind_sized(m);
    requires _off + wire_Bind_generation_size(m) <= 0x7fffffffffffffff;
    requires wire_Bind_generation_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Bind_generation_size(m) - 1));
    requires wire_Bind_bufsep(m, _buf, _off, _off + wire_Bind_generation_size(m) - 1);
    assigns _buf[_off .. _off + wire_Bind_generation_size(m) - 1];
    ensures \result == \old(_off + wire_Bind_generation_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Bind_encode_generation_at(const wire_Bind *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Bind_tsize_nonneg((wire_Bind *)m); */
	/*@ ghost _A2: ; */
	if (m->generation.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->generation.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->generation.data, m->generation.len);
	}
	return _off;
}

/*@ requires wire_Bind_valid(m) && wire_Bind_sized(m);
    requires _off + wire_Bind_tag_size(m) <= 0x7fffffffffffffff;
    requires wire_Bind_tag_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Bind_tag_size(m) - 1));
    requires wire_Bind_bufsep(m, _buf, _off, _off + wire_Bind_tag_size(m) - 1);
    assigns _buf[_off .. _off + wire_Bind_tag_size(m) - 1];
    ensures \result == \old(_off + wire_Bind_tag_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Bind_encode_tag_at(const wire_Bind *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Bind_tsize_nonneg((wire_Bind *)m); */
	/*@ ghost _A3: ; */
	if (m->tag.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->tag.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->tag.data, m->tag.len);
	}
	return _off;
}

/*@ requires wire_Bind_valid(m) && wire_Bind_sized(m);
    requires _off + wire_Bind_peer_size(m) <= 0x7fffffffffffffff;
    requires wire_Bind_peer_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Bind_peer_size(m) - 1));
    requires wire_Bind_bufsep(m, _buf, _off, _off + wire_Bind_peer_size(m) - 1);
    assigns _buf[_off .. _off + wire_Bind_peer_size(m) - 1];
    ensures \result == \old(_off + wire_Bind_peer_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Bind_encode_peer_at(const wire_Bind *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Bind_tsize_nonneg((wire_Bind *)m); */
	/*@ ghost _A4: ; */
	if (m->peer.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->peer.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->peer.data, m->peer.len);
	}
	return _off;
}

/*@ requires wire_Bind_valid(m) && wire_Bind_sized(m);
    requires _off + wire_Bind_reports_size(m) <= 0x7fffffffffffffff;
    requires wire_Bind_reports_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Bind_reports_size(m) - 1));
    requires wire_Bind_bufsep(m, _buf, _off, _off + wire_Bind_reports_size(m) - 1);
    assigns _buf[_off .. _off + wire_Bind_reports_size(m) - 1];
    ensures \result == \old(_off + wire_Bind_reports_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Bind_encode_reports_at(const wire_Bind *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Bind_tsize_nonneg((wire_Bind *)m); */
	/*@ ghost _A5: ; */
	if (m->reports != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 48u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->reports));
	}
	return _off;
}

/*@ requires wire_Bind_valid(m) && wire_Bind_sized(m);
    requires _off + wire_Bind_token_size(m) <= 0x7fffffffffffffff;
    requires wire_Bind_token_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Bind_token_size(m) - 1));
    requires wire_Bind_bufsep(m, _buf, _off, _off + wire_Bind_token_size(m) - 1);
    assigns _buf[_off .. _off + wire_Bind_token_size(m) - 1];
    ensures \result == \old(_off + wire_Bind_token_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Bind_encode_token_at(const wire_Bind *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Bind_tsize_nonneg((wire_Bind *)m); */
	/*@ ghost _A6: ; */
	if (m->token.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 58u);
		_off = gremlin_varint_encode_at(_buf, _off, m->token.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->token.data, m->token.len);
	}
	return _off;
}

/*@ requires wire_Bind_valid(m) && wire_Bind_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Bind_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Bind_encode_at(const wire_Bind *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Bind_tsize_nonneg((wire_Bind *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Bind_node_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Bind_encode_node_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Bind_node_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Bind_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Bind_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Bind_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Bind_nonce_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Bind_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Bind_generation_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Bind_encode_generation_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Bind_generation_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Bind_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Bind_tag_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Bind_encode_tag_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Bind_tag_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Bind_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Bind_peer_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Bind_encode_peer_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Bind_peer_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_Bind_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Bind_reports_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Bind_encode_reports_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_Bind_reports_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert wire_Bind_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Bind_token_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Bind_encode_token_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(wire_Bind_token_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Bind_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Bind_valid(m) && wire_Bind_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Bind_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Bind_encode(const wire_Bind *m, struct gremlin_writer *w)
{
	w->offset = wire_Bind_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Bind_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	node : 1;
		unsigned	nonce : 1;
		unsigned	generation : 1;
		unsigned	tag : 1;
		unsigned	peer : 1;
		unsigned	reports : 1;
		unsigned	token : 1;
	} _has;
	struct gremlin_bytes	node;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	tag;
	struct gremlin_bytes	peer;
	wire_RelayReports	reports;
	struct gremlin_bytes	token;
} wire_Bind_reader;

/*@ predicate wire_Bind_reader_spans{L}(wire_Bind_reader *r, uint8_t *s, integer n) =
      (r->_has.node ==> gremlin_span_at((uint8_t *)r->node.data, r->node.len, s, n)) &&
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.generation ==> gremlin_span_at((uint8_t *)r->generation.data, r->generation.len, s, n)) &&
      (r->_has.tag ==> gremlin_span_at((uint8_t *)r->tag.data, r->tag.len, s, n)) &&
      (r->_has.peer ==> gremlin_span_at((uint8_t *)r->peer.data, r->peer.len, s, n)) &&
      (r->_has.token ==> gremlin_span_at((uint8_t *)r->token.data, r->token.len, s, n));
*/

/*@ predicate wire_Bind_reader_ok{L}(wire_Bind_reader *r, integer n) =
      r->src_len >= n &&
      wire_Bind_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Bind_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Bind_reader_init(wire_Bind_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Bind_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Bind_reader_spans: wire_Bind_reader_spans(r, (uint8_t *)src, len);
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
			r->peer.data = d.bytes.data;
			r->peer.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->peer.data, r->peer.len, (uint8_t *)src, len); */
			r->_has.peer = 1;
			continue;
		}
		if (t.value == 48u /* field 6, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->reports = (wire_RelayReports)(int32_t)(uint32_t)d.value;
			r->_has.reports = 1;
			continue;
		}
		if (t.value == 58u /* field 7, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->token.data = d.bytes.data;
			r->token.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->token.data, r->token.len, (uint8_t *)src, len); */
			r->_has.token = 1;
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
wire_Bind_reader_get_node(const wire_Bind_reader *r)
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
wire_Bind_reader_get_nonce(const wire_Bind_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.generation ==> \result == r->generation;
    ensures !(r != \null && r->_has.generation) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Bind_reader_get_generation(const wire_Bind_reader *r)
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
wire_Bind_reader_get_tag(const wire_Bind_reader *r)
{
	if (r == NULL || !r->_has.tag) return (struct gremlin_bytes){ NULL, 0 };
	return r->tag;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.peer ==> \result == r->peer;
    ensures !(r != \null && r->_has.peer) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Bind_reader_get_peer(const wire_Bind_reader *r)
{
	if (r == NULL || !r->_has.peer) return (struct gremlin_bytes){ NULL, 0 };
	return r->peer;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.reports ==> \result == r->reports;
    ensures !(r != \null && r->_has.reports) ==> \result == 0;
*/
static inline wire_RelayReports
wire_Bind_reader_get_reports(const wire_Bind_reader *r)
{
	if (r == NULL || !r->_has.reports) return 0;
	return r->reports;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.token ==> \result == r->token;
    ensures !(r != \null && r->_has.token) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Bind_reader_get_token(const wire_Bind_reader *r)
{
	if (r == NULL || !r->_has.token) return (struct gremlin_bytes){ NULL, 0 };
	return r->token;
}

typedef struct wire_Candidate {
	struct gremlin_bytes	circuit;
	size_t	_size;
} wire_Candidate;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Candidate_cached_size(const wire_Candidate *m)
{
	return m->_size;
}

/*@ axiomatic wire_Candidate_avoid_wire_Candidate_ax {
    predicate wire_Candidate_avoid_wire_Candidate{L}(wire_Candidate *m, wire_Candidate *p) =
      \separated(p, m);
  }
*/

/*@ axiomatic wire_Candidate_navoid_wire_Candidate_ax {
    predicate wire_Candidate_navoid_wire_Candidate{L}(wire_Candidate *m, wire_Candidate *t) =
      wire_Candidate_avoid_wire_Candidate(t, m);
  }
*/

/*@ axiomatic wire_Candidate_tsize_ax {
    logic integer wire_Candidate_circuit_size{L}(wire_Candidate *m) =
      m->circuit.len > 0 ? 1 + varint_size(m->circuit.len) + m->circuit.len : 0;

    logic integer wire_Candidate_tsize{L}(wire_Candidate *m) =
      wire_Candidate_circuit_size(m);

    predicate wire_Candidate_own{L1,L2}(wire_Candidate *m) =
      \at(m->circuit.len, L1) == \at(m->circuit.len, L2) &&
      \at(m->circuit.data, L1) == \at(m->circuit.data, L2);

    predicate wire_Candidate_nown{L1,L2}(wire_Candidate *m) =
      \at(m->circuit.len, L1) == \at(m->circuit.len, L2) &&
      \at(m->circuit.data, L1) == \at(m->circuit.data, L2);

    predicate wire_Candidate_dsame{L1,L2}(wire_Candidate *m) =
      wire_Candidate_own{L1,L2}(m);

    predicate wire_Candidate_csame{L1,L2}(wire_Candidate *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Candidate_sized{L}(wire_Candidate *m) =
      m->_size == wire_Candidate_tsize(m);

    predicate wire_Candidate_valid{L}(wire_Candidate *m) =
      \valid(m) &&
      (m->circuit.len == 0 || \valid_read(m->circuit.data + (0 .. m->circuit.len - 1)));

    predicate wire_Candidate_bufsep{L}(wire_Candidate *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->circuit.len == 0 || \separated(b + (lo .. hi), m->circuit.data + (0 .. m->circuit.len - 1))));

    lemma wire_Candidate_circuit_size_frame{L1,L2}: \forall wire_Candidate *m;
      wire_Candidate_dsame{L1,L2}(m) ==> \at(wire_Candidate_circuit_size(m), L1) == \at(wire_Candidate_circuit_size(m), L2);

    lemma wire_Candidate_tsize_frame{L1,L2}: \forall wire_Candidate *m;
      wire_Candidate_dsame{L1,L2}(m) ==> \at(wire_Candidate_tsize(m), L1) == \at(wire_Candidate_tsize(m), L2);

    lemma wire_Candidate_sized_frame{L1,L2}: \forall wire_Candidate *m;
      wire_Candidate_dsame{L1,L2}(m) ==> wire_Candidate_csame{L1,L2}(m) ==> wire_Candidate_sized{L1}(m) ==> wire_Candidate_sized{L2}(m);

    lemma wire_Candidate_dsame_trans{L1,L2,L3}: \forall wire_Candidate *m;
      wire_Candidate_dsame{L1,L2}(m) ==> wire_Candidate_dsame{L2,L3}(m) ==> wire_Candidate_dsame{L1,L3}(m);

    lemma wire_Candidate_bufsep_sub{L}: \forall wire_Candidate *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Candidate_bufsep(m, b, lo, hi) ==> wire_Candidate_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Candidate_valid(m);
     assigns \nothing;
     ensures wire_Candidate_circuit_size(m) >= 0;
     ensures wire_Candidate_tsize(m) >= 0;
  @/
  void wire_Candidate_tsize_nonneg(wire_Candidate *m)
  {
    /@ assert wire_Candidate_circuit_size(m) >= 0; @/
  }
*/

/*@ ghost
  /@ requires wire_Candidate_valid(m);
     assigns \nothing;
     ensures wire_Candidate_tsize(m) >= 0;
  @/
  void wire_Candidate_tsize_pos(wire_Candidate *m)
  {
    wire_Candidate_tsize_nonneg(m);
  }
*/

/*@ requires wire_Candidate_valid(m);
    requires wire_Candidate_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Candidate_tsize(m));
    ensures wire_Candidate_sized(m);
    ensures wire_Candidate_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Candidate_size(const wire_Candidate *m)
{
	size_t s = 0;
	/*@ ghost wire_Candidate_tsize_nonneg((wire_Candidate *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Candidate_circuit_size(m), Pre) <= \at(wire_Candidate_tsize(m), Pre); */
	if (m->circuit.len > 0) {
		s += 1
		   + gremlin_varint_size(m->circuit.len)
		   + m->circuit.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Candidate_circuit_size(m), Pre); */
	/*@ assert s == \at(wire_Candidate_tsize(m), Pre); */
	/*@ assert wire_Candidate_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Candidate *)m)->_size = s;
	/*@ assert \at(m->circuit.len, _Aw) == m->circuit.len; */
	/*@ assert wire_Candidate_nown{_Aw,Here}((wire_Candidate *)m); */
	/*@ assert wire_Candidate_own{_Aw,Here}((wire_Candidate *)m); */
	/*@ assert wire_Candidate_dsame{_Aw,Here}(m); */
	/*@ assert wire_Candidate_dsame{Pre,Here}(m); */
	/*@ assert wire_Candidate_tsize(m) == \at(wire_Candidate_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Candidate_valid(m) && wire_Candidate_sized(m);
    requires _off + wire_Candidate_circuit_size(m) <= 0x7fffffffffffffff;
    requires wire_Candidate_circuit_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Candidate_circuit_size(m) - 1));
    requires wire_Candidate_bufsep(m, _buf, _off, _off + wire_Candidate_circuit_size(m) - 1);
    assigns _buf[_off .. _off + wire_Candidate_circuit_size(m) - 1];
    ensures \result == \old(_off + wire_Candidate_circuit_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Candidate_encode_circuit_at(const wire_Candidate *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Candidate_tsize_nonneg((wire_Candidate *)m); */
	/*@ ghost _A0: ; */
	if (m->circuit.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->circuit.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->circuit.data, m->circuit.len);
	}
	return _off;
}

/*@ requires wire_Candidate_valid(m) && wire_Candidate_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Candidate_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Candidate_encode_at(const wire_Candidate *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Candidate_tsize_nonneg((wire_Candidate *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Candidate_circuit_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Candidate_encode_circuit_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Candidate_circuit_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Candidate_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Candidate_valid(m) && wire_Candidate_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Candidate_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Candidate_encode(const wire_Candidate *m, struct gremlin_writer *w)
{
	w->offset = wire_Candidate_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Candidate_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	circuit : 1;
	} _has;
	struct gremlin_bytes	circuit;
} wire_Candidate_reader;

/*@ predicate wire_Candidate_reader_spans{L}(wire_Candidate_reader *r, uint8_t *s, integer n) =
      (r->_has.circuit ==> gremlin_span_at((uint8_t *)r->circuit.data, r->circuit.len, s, n));
*/

/*@ predicate wire_Candidate_reader_ok{L}(wire_Candidate_reader *r, integer n) =
      r->src_len >= n &&
      wire_Candidate_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Candidate_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Candidate_reader_init(wire_Candidate_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Candidate_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Candidate_reader_spans: wire_Candidate_reader_spans(r, (uint8_t *)src, len);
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
			r->circuit.data = d.bytes.data;
			r->circuit.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->circuit.data, r->circuit.len, (uint8_t *)src, len); */
			r->_has.circuit = 1;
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
    ensures r != \null && r->_has.circuit ==> \result == r->circuit;
    ensures !(r != \null && r->_has.circuit) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Candidate_reader_get_circuit(const wire_Candidate_reader *r)
{
	if (r == NULL || !r->_has.circuit) return (struct gremlin_bytes){ NULL, 0 };
	return r->circuit;
}

typedef struct wire_Peers {
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	circuit;
	struct gremlin_bytes	ip;
	uint32_t	port;
	struct gremlin_bytes	peer;
	const wire_Candidate * const	*candidates;
	size_t	candidates_count;
	struct gremlin_bytes	token;
	size_t	_size;
} wire_Peers;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Peers_cached_size(const wire_Peers *m)
{
	return m->_size;
}

/*@ axiomatic wire_Candidate_avoid_wire_Peers_ax {
    predicate wire_Candidate_avoid_wire_Peers{L}(wire_Candidate *m, wire_Peers *p) =
      \separated(p, m);
  }
*/

/*@ axiomatic wire_Peers_candidates_sum_ax {
    logic integer wire_Peers_candidates_term{L}(wire_Candidate *e) =
      e != \null ? 1 + varint_size(wire_Candidate_tsize(e)) + wire_Candidate_tsize(e) : 2;

    lemma wire_Peers_candidates_term_frame{L1,L2}: \forall wire_Candidate *e;
      (e != \null ==> wire_Candidate_dsame{L1,L2}(e)) ==> \at(wire_Peers_candidates_term(e), L1) == \at(wire_Peers_candidates_term(e), L2);

    logic integer wire_Peers_candidates_sum{L}(wire_Peers *m, integer n) =
      n <= 0 ? 0 : wire_Peers_candidates_sum(m, n - 1) + wire_Peers_candidates_term((wire_Candidate *)m->candidates[n - 1]);

    lemma wire_Peers_candidates_sum_frame{L1,L2}: \forall wire_Peers *m, integer n; 0 <= n ==>
      \at(m->candidates, L1) == \at(m->candidates, L2) ==>
      (\forall integer k; 0 <= k < n ==>
         \at(m->candidates[k], L1) == \at(m->candidates[k], L2) &&
         \at(wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]), L1) == \at(wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]), L2)) ==>
      \at(wire_Peers_candidates_sum(m, n), L1) == \at(wire_Peers_candidates_sum(m, n), L2);
  }
*/
/*@ \wp::strategy wire_Peers_candidates_sum_ind: \tactic("Wp.induction", \pattern(0 <= n), \select(n)); */
/*@ \wp::proof wire_Peers_candidates_sum_ind: wire_Peers_candidates_sum_frame; */

/*@ axiomatic wire_Peers_tsize_ax {
    logic integer wire_Peers_nonce_size{L}(wire_Peers *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_Peers_circuit_size{L}(wire_Peers *m) =
      m->circuit.len > 0 ? 1 + varint_size(m->circuit.len) + m->circuit.len : 0;

    logic integer wire_Peers_ip_size{L}(wire_Peers *m) =
      m->ip.len > 0 ? 1 + varint_size(m->ip.len) + m->ip.len : 0;

    logic integer wire_Peers_port_size{L}(wire_Peers *m) =
      m->port != 0 ? 1 + varint_size(m->port) : 0;

    logic integer wire_Peers_peer_size{L}(wire_Peers *m) =
      m->peer.len > 0 ? 1 + varint_size(m->peer.len) + m->peer.len : 0;

    logic integer wire_Peers_candidates_size{L}(wire_Peers *m) =
      wire_Peers_candidates_sum(m, m->candidates_count);

    logic integer wire_Peers_token_size{L}(wire_Peers *m) =
      m->token.len > 0 ? 1 + varint_size(m->token.len) + m->token.len : 0;

    logic integer wire_Peers_tsize{L}(wire_Peers *m) =
      wire_Peers_nonce_size(m) +
      wire_Peers_circuit_size(m) +
      wire_Peers_ip_size(m) +
      wire_Peers_port_size(m) +
      wire_Peers_peer_size(m) +
      wire_Peers_candidates_size(m) +
      wire_Peers_token_size(m);

    predicate wire_Peers_own{L1,L2}(wire_Peers *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->circuit.len, L1) == \at(m->circuit.len, L2) &&
      \at(m->circuit.data, L1) == \at(m->circuit.data, L2) &&
      \at(m->ip.len, L1) == \at(m->ip.len, L2) &&
      \at(m->ip.data, L1) == \at(m->ip.data, L2) &&
      \at(m->port, L1) == \at(m->port, L2) &&
      \at(m->peer.len, L1) == \at(m->peer.len, L2) &&
      \at(m->peer.data, L1) == \at(m->peer.data, L2) &&
      \at(m->candidates, L1) == \at(m->candidates, L2) && \at(m->candidates_count, L1) == \at(m->candidates_count, L2) &&
      (\forall integer k; 0 <= k < \at(m->candidates_count, L1) ==>
         \at(m->candidates[k], L1) == \at(m->candidates[k], L2)) &&
      \at(m->token.len, L1) == \at(m->token.len, L2) &&
      \at(m->token.data, L1) == \at(m->token.data, L2);

    predicate wire_Peers_nown{L1,L2}(wire_Peers *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->circuit.len, L1) == \at(m->circuit.len, L2) &&
      \at(m->circuit.data, L1) == \at(m->circuit.data, L2) &&
      \at(m->ip.len, L1) == \at(m->ip.len, L2) &&
      \at(m->ip.data, L1) == \at(m->ip.data, L2) &&
      \at(m->port, L1) == \at(m->port, L2) &&
      \at(m->peer.len, L1) == \at(m->peer.len, L2) &&
      \at(m->peer.data, L1) == \at(m->peer.data, L2) &&
      \at(m->candidates, L1) == \at(m->candidates, L2) && \at(m->candidates_count, L1) == \at(m->candidates_count, L2) &&
      \at(m->token.len, L1) == \at(m->token.len, L2) &&
      \at(m->token.data, L1) == \at(m->token.data, L2);

    predicate wire_Peers_dsame{L1,L2}(wire_Peers *m) =
      wire_Peers_own{L1,L2}(m) &&
      (\forall integer k; 0 <= k < \at(m->candidates_count, L1) &&
         \at(m->candidates[k], L1) != \null ==> wire_Candidate_dsame{L1,L2}((wire_Candidate *)\at(m->candidates[k], L1)));

    predicate wire_Peers_csame{L1,L2}(wire_Peers *m) =
      \at(m->_size, L1) == \at(m->_size, L2) &&
      (\forall integer k; 0 <= k < \at(m->candidates_count, L1) &&
         \at(m->candidates[k], L1) != \null ==> wire_Candidate_csame{L1,L2}((wire_Candidate *)\at(m->candidates[k], L1)));

    predicate wire_Peers_sized{L}(wire_Peers *m) =
      m->_size == wire_Peers_tsize(m) &&
      (\forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==>
         wire_Candidate_sized((wire_Candidate *)m->candidates[k]));

    predicate wire_Peers_valid{L}(wire_Peers *m) =
      \valid(m) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->circuit.len == 0 || \valid_read(m->circuit.data + (0 .. m->circuit.len - 1))) &&
      (m->ip.len == 0 || \valid_read(m->ip.data + (0 .. m->ip.len - 1))) &&
      (m->peer.len == 0 || \valid_read(m->peer.data + (0 .. m->peer.len - 1))) &&
      (m->candidates_count == 0 || \valid_read(m->candidates + (0 .. m->candidates_count - 1))) &&
      (m->token.len == 0 || \valid_read(m->token.data + (0 .. m->token.len - 1))) &&
      (\forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==>
         wire_Candidate_valid((wire_Candidate *)m->candidates[k])) &&
      (\forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==>
         wire_Candidate_avoid_wire_Peers((wire_Candidate *)m->candidates[k], m)) &&
      (\forall integer i, j; 0 <= i < m->candidates_count && 0 <= j < m->candidates_count &&
         i != j && m->candidates[i] != \null && m->candidates[j] != \null ==>
         wire_Candidate_navoid_wire_Candidate((wire_Candidate *)m->candidates[i], (wire_Candidate *)m->candidates[j]));

    predicate wire_Peers_bufsep{L}(wire_Peers *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->circuit.len == 0 || \separated(b + (lo .. hi), m->circuit.data + (0 .. m->circuit.len - 1))) &&
      (m->ip.len == 0 || \separated(b + (lo .. hi), m->ip.data + (0 .. m->ip.len - 1))) &&
      (m->peer.len == 0 || \separated(b + (lo .. hi), m->peer.data + (0 .. m->peer.len - 1))) &&
      (m->candidates_count == 0 || \separated(b + (lo .. hi), m->candidates + (0 .. m->candidates_count - 1))) &&
      (\forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==>
         wire_Candidate_bufsep((wire_Candidate *)m->candidates[k], b, lo, hi)) &&
      (m->token.len == 0 || \separated(b + (lo .. hi), m->token.data + (0 .. m->token.len - 1))));

    lemma wire_Peers_nonce_size_frame{L1,L2}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> \at(wire_Peers_nonce_size(m), L1) == \at(wire_Peers_nonce_size(m), L2);

    lemma wire_Peers_circuit_size_frame{L1,L2}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> \at(wire_Peers_circuit_size(m), L1) == \at(wire_Peers_circuit_size(m), L2);

    lemma wire_Peers_ip_size_frame{L1,L2}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> \at(wire_Peers_ip_size(m), L1) == \at(wire_Peers_ip_size(m), L2);

    lemma wire_Peers_port_size_frame{L1,L2}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> \at(wire_Peers_port_size(m), L1) == \at(wire_Peers_port_size(m), L2);

    lemma wire_Peers_peer_size_frame{L1,L2}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> \at(wire_Peers_peer_size(m), L1) == \at(wire_Peers_peer_size(m), L2);

    lemma wire_Peers_candidates_size_frame{L1,L2}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> \at(wire_Peers_candidates_size(m), L1) == \at(wire_Peers_candidates_size(m), L2);

    lemma wire_Peers_token_size_frame{L1,L2}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> \at(wire_Peers_token_size(m), L1) == \at(wire_Peers_token_size(m), L2);

    lemma wire_Peers_tsize_frame{L1,L2}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> \at(wire_Peers_tsize(m), L1) == \at(wire_Peers_tsize(m), L2);

    lemma wire_Peers_sized_frame{L1,L2}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> wire_Peers_csame{L1,L2}(m) ==> wire_Peers_sized{L1}(m) ==> wire_Peers_sized{L2}(m);

    lemma wire_Peers_dsame_trans{L1,L2,L3}: \forall wire_Peers *m;
      wire_Peers_dsame{L1,L2}(m) ==> wire_Peers_dsame{L2,L3}(m) ==> wire_Peers_dsame{L1,L3}(m);

    lemma wire_Peers_bufsep_sub{L}: \forall wire_Peers *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Peers_bufsep(m, b, lo, hi) ==> wire_Peers_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Peers_valid(m);
     assigns \nothing;
     ensures \forall integer j; 0 <= j <= m->candidates_count ==>
               0 <= wire_Peers_candidates_sum(m, j) <= wire_Peers_candidates_sum(m, m->candidates_count);
  @/
  void wire_Peers_candidates_mono(wire_Peers *m)
  {
    size_t i = 0;
    /@ loop invariant 0 <= i <= m->candidates_count;
       loop invariant \forall integer j; 0 <= j <= i ==> 0 <= wire_Peers_candidates_sum(m, j) <= wire_Peers_candidates_sum(m, i);
       loop assigns i;
       loop variant m->candidates_count - i;
    @/
    while (i < m->candidates_count) {
      if (m->candidates[i]) wire_Candidate_tsize_pos((wire_Candidate *)m->candidates[i]);
      /@ assert wire_Peers_candidates_term((wire_Candidate *)m->candidates[i]) >= 0; @/
      /@ assert wire_Peers_candidates_sum(m, i + 1) == wire_Peers_candidates_sum(m, i) + wire_Peers_candidates_term((wire_Candidate *)m->candidates[i]); @/
      i++;
    }
  }
*/

/*@ ghost
  /@ requires wire_Peers_valid(m);
     assigns \nothing;
     ensures wire_Peers_nonce_size(m) >= 0;
     ensures wire_Peers_circuit_size(m) >= 0;
     ensures wire_Peers_ip_size(m) >= 0;
     ensures wire_Peers_port_size(m) >= 0;
     ensures wire_Peers_peer_size(m) >= 0;
     ensures wire_Peers_candidates_size(m) >= 0;
     ensures wire_Peers_token_size(m) >= 0;
     ensures \forall integer j; 0 <= j <= m->candidates_count ==>
               0 <= wire_Peers_candidates_sum(m, j) <= wire_Peers_candidates_sum(m, m->candidates_count);
     ensures wire_Peers_tsize(m) >= 0;
  @/
  void wire_Peers_tsize_nonneg(wire_Peers *m)
  {
    wire_Peers_candidates_mono(m);
    /@ assert wire_Peers_nonce_size(m) >= 0; @/
    /@ assert wire_Peers_circuit_size(m) >= 0; @/
    /@ assert wire_Peers_ip_size(m) >= 0; @/
    /@ assert wire_Peers_port_size(m) >= 0; @/
    /@ assert wire_Peers_peer_size(m) >= 0; @/
    /@ assert wire_Peers_candidates_size(m) >= 0; @/
    /@ assert wire_Peers_token_size(m) >= 0; @/
  }
*/

/*@ requires wire_Peers_valid(m);
    requires wire_Peers_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size, m->candidates[0 .. m->candidates_count - 1]->_size;
    ensures \result == \old(wire_Peers_tsize(m));
    ensures wire_Peers_sized(m);
    ensures wire_Peers_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Peers_size(const wire_Peers *m)
{
	size_t s = 0;
	/*@ ghost wire_Peers_tsize_nonneg((wire_Peers *)m); */
	/*@ ghost _A0: ; */
	/*@ assert (\forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==>
         wire_Candidate_valid((wire_Candidate *)m->candidates[k])); */
	/*@ assert s + \at(wire_Peers_nonce_size(m), Pre) <= \at(wire_Peers_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Peers_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Peers_circuit_size(m), Pre) <= \at(wire_Peers_tsize(m), Pre); */
	if (m->circuit.len > 0) {
		s += 1
		   + gremlin_varint_size(m->circuit.len)
		   + m->circuit.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Peers_circuit_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Peers_ip_size(m), Pre) <= \at(wire_Peers_tsize(m), Pre); */
	if (m->ip.len > 0) {
		s += 1
		   + gremlin_varint_size(m->ip.len)
		   + m->ip.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Peers_ip_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Peers_port_size(m), Pre) <= \at(wire_Peers_tsize(m), Pre); */
	if (m->port != 0) {
		s += 1 + gremlin_varint32_size(m->port);
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Peers_port_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Peers_peer_size(m), Pre) <= \at(wire_Peers_tsize(m), Pre); */
	if (m->peer.len > 0) {
		s += 1
		   + gremlin_varint_size(m->peer.len)
		   + m->peer.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Peers_peer_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_Peers_candidates_size(m), Pre) <= \at(wire_Peers_tsize(m), Pre); */
	/*@ loop invariant 0 <= _i <= m->candidates_count;
	    loop invariant wire_Peers_own{Pre,Here}(m);
	    loop invariant \forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==>
	                     wire_Candidate_dsame{Pre,Here}((wire_Candidate *)m->candidates[k]);
	    loop invariant \forall integer k; 0 <= k < _i && m->candidates[k] != \null ==>
	                     wire_Candidate_sized((wire_Candidate *)m->candidates[k]);
	    loop invariant \forall integer k; k == _i ==> s == \at(s, _A5) + \at(wire_Peers_candidates_sum(m, k), Pre);
	    loop assigns _i, s, \at(m->candidates, Pre)[0 .. \at(m->candidates_count, Pre) - 1]->_size;
	    loop variant m->candidates_count - _i;
	*/
	for (size_t _i = 0; _i < m->candidates_count; _i++) {
		const wire_Candidate *_el = m->candidates[_i];
		/*@ assert \forall integer k; k == _i ==>
		      \at(wire_Peers_candidates_sum(m, k + 1), Pre) == \at(wire_Peers_candidates_sum(m, k), Pre) + \at(wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]), Pre) &&
		      \at(wire_Peers_candidates_sum(m, k + 1), Pre) <= \at(wire_Peers_candidates_sum(m, m->candidates_count), Pre); */
		if (_el != NULL) {
			size_t _child_size = wire_Candidate_size(_el);
			/*@ assert \forall integer k; k == _i ==>
			      _child_size == \at(wire_Candidate_tsize((wire_Candidate *)m->candidates[k]), Pre) &&
			      \at(wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]), Pre) == 1 + varint_size(_child_size) + _child_size; */
			s += 1
			   + gremlin_varint_size(_child_size)
			   + _child_size;
		} else {
			/*@ assert \forall integer k; k == _i ==>
			      \at(m->candidates[k] == \null ==> wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]) == 2, Pre); */
			/*@ assert \forall integer k; k == _i ==> \at(wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]), Pre) == 2; */
			s += 1 + 1;
		}
	}
	/*@ assert wire_Peers_own{Pre,Here}(m); */
	/*@ assert s == \at(s, _A5) + \at(wire_Peers_candidates_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(wire_Peers_token_size(m), Pre) <= \at(wire_Peers_tsize(m), Pre); */
	if (m->token.len > 0) {
		s += 1
		   + gremlin_varint_size(m->token.len)
		   + m->token.len;
	}
	/*@ assert s == \at(s, _A6) + \at(wire_Peers_token_size(m), Pre); */
	/*@ assert s == \at(wire_Peers_tsize(m), Pre); */
	/*@ assert wire_Peers_dsame{Pre,Here}(m); */
	/*@ assert \forall integer j; 0 <= j < m->candidates_count && m->candidates[j] != \null ==> \separated(m, m->candidates[j]); */
	/*@ ghost _Aw: ; */
	((wire_Peers *)m)->_size = s;
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->circuit.len, _Aw) == m->circuit.len; */
	/*@ assert \at(m->ip.len, _Aw) == m->ip.len; */
	/*@ assert \at(m->peer.len, _Aw) == m->peer.len; */
	/*@ assert \at(m->candidates_count, _Aw) == m->candidates_count; */
	/*@ assert \at(m->token.len, _Aw) == m->token.len; */
	/*@ assert wire_Peers_nown{_Aw,Here}((wire_Peers *)m); */
	/*@ assert \forall integer q; 0 <= q < \at(m->candidates_count, _Aw) ==>
	      \at(m->candidates[q], _Aw) == m->candidates[q]; */
	/*@ assert wire_Peers_own{_Aw,Here}((wire_Peers *)m); */
	/*@ assert \forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==> wire_Candidate_dsame{_Aw,Here}((wire_Candidate *)m->candidates[k]); */
	/*@ assert \forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==> wire_Candidate_dsame{Pre,Here}((wire_Candidate *)m->candidates[k]); */
	/*@ assert \forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==> wire_Candidate_csame{_Aw,Here}((wire_Candidate *)m->candidates[k]); */
	/*@ assert \forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==> wire_Candidate_sized((wire_Candidate *)m->candidates[k]); */
	/*@ assert wire_Peers_dsame{_Aw,Here}(m); */
	/*@ assert wire_Peers_dsame{Pre,Here}(m); */
	/*@ assert wire_Peers_tsize(m) == \at(wire_Peers_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Peers_valid(m) && wire_Peers_sized(m);
    requires _off + wire_Peers_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_Peers_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Peers_nonce_size(m) - 1));
    requires wire_Peers_bufsep(m, _buf, _off, _off + wire_Peers_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_Peers_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_Peers_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Peers_encode_nonce_at(const wire_Peers *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Peers_tsize_nonneg((wire_Peers *)m); */
	/*@ ghost _A0: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_Peers_valid(m) && wire_Peers_sized(m);
    requires _off + wire_Peers_circuit_size(m) <= 0x7fffffffffffffff;
    requires wire_Peers_circuit_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Peers_circuit_size(m) - 1));
    requires wire_Peers_bufsep(m, _buf, _off, _off + wire_Peers_circuit_size(m) - 1);
    assigns _buf[_off .. _off + wire_Peers_circuit_size(m) - 1];
    ensures \result == \old(_off + wire_Peers_circuit_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Peers_encode_circuit_at(const wire_Peers *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Peers_tsize_nonneg((wire_Peers *)m); */
	/*@ ghost _A1: ; */
	if (m->circuit.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->circuit.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->circuit.data, m->circuit.len);
	}
	return _off;
}

/*@ requires wire_Peers_valid(m) && wire_Peers_sized(m);
    requires _off + wire_Peers_ip_size(m) <= 0x7fffffffffffffff;
    requires wire_Peers_ip_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Peers_ip_size(m) - 1));
    requires wire_Peers_bufsep(m, _buf, _off, _off + wire_Peers_ip_size(m) - 1);
    assigns _buf[_off .. _off + wire_Peers_ip_size(m) - 1];
    ensures \result == \old(_off + wire_Peers_ip_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Peers_encode_ip_at(const wire_Peers *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Peers_tsize_nonneg((wire_Peers *)m); */
	/*@ ghost _A2: ; */
	if (m->ip.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->ip.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->ip.data, m->ip.len);
	}
	return _off;
}

/*@ requires wire_Peers_valid(m) && wire_Peers_sized(m);
    requires _off + wire_Peers_port_size(m) <= 0x7fffffffffffffff;
    requires wire_Peers_port_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Peers_port_size(m) - 1));
    requires wire_Peers_bufsep(m, _buf, _off, _off + wire_Peers_port_size(m) - 1);
    assigns _buf[_off .. _off + wire_Peers_port_size(m) - 1];
    ensures \result == \old(_off + wire_Peers_port_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Peers_encode_port_at(const wire_Peers *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Peers_tsize_nonneg((wire_Peers *)m); */
	/*@ ghost _A3: ; */
	if (m->port != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->port);
	}
	return _off;
}

/*@ requires wire_Peers_valid(m) && wire_Peers_sized(m);
    requires _off + wire_Peers_peer_size(m) <= 0x7fffffffffffffff;
    requires wire_Peers_peer_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Peers_peer_size(m) - 1));
    requires wire_Peers_bufsep(m, _buf, _off, _off + wire_Peers_peer_size(m) - 1);
    assigns _buf[_off .. _off + wire_Peers_peer_size(m) - 1];
    ensures \result == \old(_off + wire_Peers_peer_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Peers_encode_peer_at(const wire_Peers *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Peers_tsize_nonneg((wire_Peers *)m); */
	/*@ ghost _A4: ; */
	if (m->peer.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->peer.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->peer.data, m->peer.len);
	}
	return _off;
}

/*@ requires wire_Peers_valid(m) && wire_Peers_sized(m);
    requires _off + wire_Peers_candidates_size(m) <= 0x7fffffffffffffff;
    requires wire_Peers_candidates_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Peers_candidates_size(m) - 1));
    requires wire_Peers_bufsep(m, _buf, _off, _off + wire_Peers_candidates_size(m) - 1);
    assigns _buf[_off .. _off + wire_Peers_candidates_size(m) - 1];
    ensures \result == \old(_off + wire_Peers_candidates_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Peers_encode_candidates_at(const wire_Peers *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Peers_tsize_nonneg((wire_Peers *)m); */
	/*@ ghost _A5: ; */
	/*@ loop invariant 0 <= _i <= m->candidates_count;
	    loop invariant \forall integer k; k == _i ==> _off == \at(_off, _A5) + \at(wire_Peers_candidates_sum(m, k), Pre);
	    loop assigns _i, _off, _buf[\at(_off, _A5) .. \at(_off, _A5) + \at(wire_Peers_candidates_size(m), Pre) - 1];
	    loop variant m->candidates_count - _i;
	*/
	for (size_t _i = 0; _i < m->candidates_count; _i++) {
		const wire_Candidate *_el = m->candidates[_i];
		/*@ assert \forall integer k; k == _i ==>
		      \at(wire_Peers_candidates_sum(m, k + 1), Pre) == \at(wire_Peers_candidates_sum(m, k), Pre) + \at(wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]), Pre) &&
		      \at(wire_Peers_candidates_sum(m, k + 1), Pre) <= \at(wire_Peers_candidates_sum(m, m->candidates_count), Pre); */
		if (_el != NULL) {
			/*@ assert wire_Candidate_sized((wire_Candidate *)_el); */
			/*@ assert \forall integer k; k == _i ==>
			      \at(wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]), Pre) == 1 + varint_size(_el->_size) + _el->_size; */
			_off = gremlin_varint32_encode_at(_buf, _off, 50u);
			_off = gremlin_varint_encode_at(_buf, _off, wire_Candidate_cached_size(_el));
			_off = wire_Candidate_encode_at(_el, _buf, _off);
		} else {
			/*@ assert \forall integer k; k == _i ==>
			      \at(m->candidates[k] == \null ==> wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]) == 2, Pre); */
			/*@ assert \forall integer k; k == _i ==> \at(wire_Peers_candidates_term((wire_Candidate *)m->candidates[k]), Pre) == 2; */
			_off = gremlin_varint32_encode_at(_buf, _off, 50u);
			_off = gremlin_varint_encode_at(_buf, _off, 0);
		}
	}
	return _off;
}

/*@ requires wire_Peers_valid(m) && wire_Peers_sized(m);
    requires _off + wire_Peers_token_size(m) <= 0x7fffffffffffffff;
    requires wire_Peers_token_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Peers_token_size(m) - 1));
    requires wire_Peers_bufsep(m, _buf, _off, _off + wire_Peers_token_size(m) - 1);
    assigns _buf[_off .. _off + wire_Peers_token_size(m) - 1];
    ensures \result == \old(_off + wire_Peers_token_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Peers_encode_token_at(const wire_Peers *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Peers_tsize_nonneg((wire_Peers *)m); */
	/*@ ghost _A6: ; */
	if (m->token.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 58u);
		_off = gremlin_varint_encode_at(_buf, _off, m->token.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->token.data, m->token.len);
	}
	return _off;
}

/*@ requires wire_Peers_valid(m) && wire_Peers_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Peers_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Peers_encode_at(const wire_Peers *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Peers_tsize_nonneg((wire_Peers *)m); */
	/*@ ghost _A0: ; */
	/*@ assert (\forall integer k; 0 <= k < m->candidates_count && m->candidates[k] != \null ==>
         wire_Candidate_valid((wire_Candidate *)m->candidates[k])); */
	/*@ assert _off + \at(wire_Peers_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Peers_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Peers_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Peers_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Peers_circuit_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Peers_encode_circuit_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Peers_circuit_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Peers_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Peers_ip_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Peers_encode_ip_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Peers_ip_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Peers_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Peers_port_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Peers_encode_port_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Peers_port_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Peers_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Peers_peer_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Peers_encode_peer_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Peers_peer_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_Peers_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Peers_candidates_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Peers_encode_candidates_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_Peers_candidates_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert wire_Peers_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Peers_token_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Peers_encode_token_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(wire_Peers_token_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Peers_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Peers_valid(m) && wire_Peers_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Peers_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Peers_encode(const wire_Peers *m, struct gremlin_writer *w)
{
	w->offset = wire_Peers_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Peers_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	nonce : 1;
		unsigned	circuit : 1;
		unsigned	ip : 1;
		unsigned	port : 1;
		unsigned	peer : 1;
		unsigned	candidates : 1;
		unsigned	token : 1;
	} _has;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	circuit;
	struct gremlin_bytes	ip;
	uint32_t	port;
	struct gremlin_bytes	peer;
	size_t	candidates_count;
	size_t	candidates_first_offset;
	struct gremlin_bytes	token;
} wire_Peers_reader;

/*@ predicate wire_Peers_reader_spans{L}(wire_Peers_reader *r, uint8_t *s, integer n) =
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.circuit ==> gremlin_span_at((uint8_t *)r->circuit.data, r->circuit.len, s, n)) &&
      (r->_has.ip ==> gremlin_span_at((uint8_t *)r->ip.data, r->ip.len, s, n)) &&
      (r->_has.peer ==> gremlin_span_at((uint8_t *)r->peer.data, r->peer.len, s, n)) &&
      (r->_has.token ==> gremlin_span_at((uint8_t *)r->token.data, r->token.len, s, n));
*/

/*@ predicate wire_Peers_reader_ok{L}(wire_Peers_reader *r, integer n) =
      r->src_len >= n &&
      wire_Peers_reader_spans(r, (uint8_t *)r->src, n) &&
      r->candidates_count <= n &&
      (r->candidates_count > 0 ==> r->candidates_first_offset < n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Peers_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Peers_reader_init(wire_Peers_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Peers_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Peers_reader_spans: wire_Peers_reader_spans(r, (uint8_t *)src, len);
	    loop invariant count_candidates: r->candidates_count <= offset && (r->candidates_count > 0 ==> r->candidates_first_offset < offset);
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
			r->circuit.data = d.bytes.data;
			r->circuit.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->circuit.data, r->circuit.len, (uint8_t *)src, len); */
			r->_has.circuit = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 32u /* field 4, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->port = d.value;
			r->_has.port = true;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX, repeated msg */) {
			if (r->candidates_count == 0) {
				r->candidates_first_offset = offset;
			}
			r->candidates_count++;
			r->_has.candidates = 1;
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			continue;
		}
		if (t.value == 58u /* field 7, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->token.data = d.bytes.data;
			r->token.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->token.data, r->token.len, (uint8_t *)src, len); */
			r->_has.token = 1;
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
wire_Peers_reader_get_nonce(const wire_Peers_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.circuit ==> \result == r->circuit;
    ensures !(r != \null && r->_has.circuit) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Peers_reader_get_circuit(const wire_Peers_reader *r)
{
	if (r == NULL || !r->_has.circuit) return (struct gremlin_bytes){ NULL, 0 };
	return r->circuit;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.ip ==> \result == r->ip;
    ensures !(r != \null && r->_has.ip) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Peers_reader_get_ip(const wire_Peers_reader *r)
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
wire_Peers_reader_get_port(const wire_Peers_reader *r)
{
	if (r == NULL || !r->_has.port) return 0;
	return r->port;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.peer ==> \result == r->peer;
    ensures !(r != \null && r->_has.peer) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Peers_reader_get_peer(const wire_Peers_reader *r)
{
	if (r == NULL || !r->_has.peer) return (struct gremlin_bytes){ NULL, 0 };
	return r->peer;
}

typedef struct wire_Peers_reader_candidates_iter {
	const uint8_t	*src;
	size_t		 src_len;
	size_t		 offset;
	size_t		 count_remaining;
} wire_Peers_reader_candidates_iter;

/*@ predicate wire_Peers_reader_candidates_iter_ok(wire_Peers_reader_candidates_iter it) =
      it.offset <= it.src_len &&
      (it.src_len == 0 || \valid_read(it.src + (0 .. it.src_len - 1)));
*/

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null ==> \result == r->candidates_count;
    ensures r == \null ==> \result == 0;
*/
static inline size_t
wire_Peers_reader_candidates_count(const wire_Peers_reader *r)
{
	if (r == NULL) return 0;
	return r->candidates_count;
}

/*@ requires r == \null || (\valid_read(r) && wire_Peers_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))));
    assigns \nothing;
    ensures wire_Peers_reader_candidates_iter_ok(\result);
    ensures r != \null && r->candidates_count > 0 ==>
              \result.src == r->src && \result.src_len == r->src_len &&
              \result.count_remaining == r->candidates_count;
    ensures r == \null || r->candidates_count == 0 ==>
              \result.src_len == 0 && \result.count_remaining == 0;
*/
static inline wire_Peers_reader_candidates_iter
wire_Peers_reader_candidates_begin(const wire_Peers_reader *r)
{
	wire_Peers_reader_candidates_iter it = {0};
	if (r == NULL || r->candidates_count == 0) return it;
	it.src = r->src;
	it.src_len = r->src_len;
	it.offset = r->candidates_first_offset;
	it.count_remaining = r->candidates_count;
	return it;
}

/*@ requires \valid(it) && \valid(out);
    requires wire_Peers_reader_candidates_iter_ok(*it);
    requires \separated(it, out, it->src + (0 .. it->src_len - 1));
    assigns *it, *out;
    ensures wire_Peers_reader_candidates_iter_ok(*it);
    ensures it->src == \old(it->src) && it->src_len == \old(it->src_len);
    ensures \old(it->count_remaining) > 0 && \result == GREMLIN_OK ==>
              it->count_remaining == \old(it->count_remaining) - 1;
    ensures \result == GREMLIN_OK ==>
              wire_Candidate_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Peers_reader_candidates_next(wire_Peers_reader_candidates_iter *it, wire_Candidate_reader *out)
{
	if (it->count_remaining == 0) {
		return wire_Candidate_reader_init(out, NULL, 0);
	}
	struct gremlin_bytes_decode_result d =
		gremlin_bytes_decode(it->src + it->offset, it->src_len - it->offset);
	if (d.error != GREMLIN_OK) return d.error;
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
	return wire_Candidate_reader_init(out, d.bytes.data, d.bytes.len);
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.token ==> \result == r->token;
    ensures !(r != \null && r->_has.token) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Peers_reader_get_token(const wire_Peers_reader *r)
{
	if (r == NULL || !r->_has.token) return (struct gremlin_bytes){ NULL, 0 };
	return r->token;
}

typedef struct wire_Forward {
	uint32_t	ttl;
	struct gremlin_bytes	circuit;
	struct gremlin_bytes	inner;
	struct gremlin_bytes	via;
	uint32_t	tcp_mask;
	wire_ClientTransport	client_transport;
	size_t	_size;
} wire_Forward;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Forward_cached_size(const wire_Forward *m)
{
	return m->_size;
}

/*@ axiomatic wire_Forward_tsize_ax {
    logic integer wire_Forward_ttl_size{L}(wire_Forward *m) =
      m->ttl != 0 ? 1 + varint_size(m->ttl) : 0;

    logic integer wire_Forward_circuit_size{L}(wire_Forward *m) =
      m->circuit.len > 0 ? 1 + varint_size(m->circuit.len) + m->circuit.len : 0;

    logic integer wire_Forward_inner_size{L}(wire_Forward *m) =
      m->inner.len > 0 ? 1 + varint_size(m->inner.len) + m->inner.len : 0;

    logic integer wire_Forward_via_size{L}(wire_Forward *m) =
      m->via.len > 0 ? 1 + varint_size(m->via.len) + m->via.len : 0;

    logic integer wire_Forward_tcp_mask_size{L}(wire_Forward *m) =
      m->tcp_mask != 0 ? 1 + varint_size(m->tcp_mask) : 0;

    logic integer wire_Forward_client_transport_size{L}(wire_Forward *m) =
      m->client_transport != 0 ? 1 + varint_size(enum_wire(m->client_transport)) : 0;

    logic integer wire_Forward_tsize{L}(wire_Forward *m) =
      wire_Forward_ttl_size(m) +
      wire_Forward_circuit_size(m) +
      wire_Forward_inner_size(m) +
      wire_Forward_via_size(m) +
      wire_Forward_tcp_mask_size(m) +
      wire_Forward_client_transport_size(m);

    predicate wire_Forward_own{L1,L2}(wire_Forward *m) =
      \at(m->ttl, L1) == \at(m->ttl, L2) &&
      \at(m->circuit.len, L1) == \at(m->circuit.len, L2) &&
      \at(m->circuit.data, L1) == \at(m->circuit.data, L2) &&
      \at(m->inner.len, L1) == \at(m->inner.len, L2) &&
      \at(m->inner.data, L1) == \at(m->inner.data, L2) &&
      \at(m->via.len, L1) == \at(m->via.len, L2) &&
      \at(m->via.data, L1) == \at(m->via.data, L2) &&
      \at(m->tcp_mask, L1) == \at(m->tcp_mask, L2) &&
      \at(m->client_transport, L1) == \at(m->client_transport, L2);

    predicate wire_Forward_nown{L1,L2}(wire_Forward *m) =
      \at(m->ttl, L1) == \at(m->ttl, L2) &&
      \at(m->circuit.len, L1) == \at(m->circuit.len, L2) &&
      \at(m->circuit.data, L1) == \at(m->circuit.data, L2) &&
      \at(m->inner.len, L1) == \at(m->inner.len, L2) &&
      \at(m->inner.data, L1) == \at(m->inner.data, L2) &&
      \at(m->via.len, L1) == \at(m->via.len, L2) &&
      \at(m->via.data, L1) == \at(m->via.data, L2) &&
      \at(m->tcp_mask, L1) == \at(m->tcp_mask, L2) &&
      \at(m->client_transport, L1) == \at(m->client_transport, L2);

    predicate wire_Forward_dsame{L1,L2}(wire_Forward *m) =
      wire_Forward_own{L1,L2}(m);

    predicate wire_Forward_csame{L1,L2}(wire_Forward *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Forward_sized{L}(wire_Forward *m) =
      m->_size == wire_Forward_tsize(m);

    predicate wire_Forward_valid{L}(wire_Forward *m) =
      \valid(m) &&
      (m->circuit.len == 0 || \valid_read(m->circuit.data + (0 .. m->circuit.len - 1))) &&
      (m->inner.len == 0 || \valid_read(m->inner.data + (0 .. m->inner.len - 1))) &&
      (m->via.len == 0 || \valid_read(m->via.data + (0 .. m->via.len - 1)));

    predicate wire_Forward_bufsep{L}(wire_Forward *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->circuit.len == 0 || \separated(b + (lo .. hi), m->circuit.data + (0 .. m->circuit.len - 1))) &&
      (m->inner.len == 0 || \separated(b + (lo .. hi), m->inner.data + (0 .. m->inner.len - 1))) &&
      (m->via.len == 0 || \separated(b + (lo .. hi), m->via.data + (0 .. m->via.len - 1))));

    lemma wire_Forward_ttl_size_frame{L1,L2}: \forall wire_Forward *m;
      wire_Forward_dsame{L1,L2}(m) ==> \at(wire_Forward_ttl_size(m), L1) == \at(wire_Forward_ttl_size(m), L2);

    lemma wire_Forward_circuit_size_frame{L1,L2}: \forall wire_Forward *m;
      wire_Forward_dsame{L1,L2}(m) ==> \at(wire_Forward_circuit_size(m), L1) == \at(wire_Forward_circuit_size(m), L2);

    lemma wire_Forward_inner_size_frame{L1,L2}: \forall wire_Forward *m;
      wire_Forward_dsame{L1,L2}(m) ==> \at(wire_Forward_inner_size(m), L1) == \at(wire_Forward_inner_size(m), L2);

    lemma wire_Forward_via_size_frame{L1,L2}: \forall wire_Forward *m;
      wire_Forward_dsame{L1,L2}(m) ==> \at(wire_Forward_via_size(m), L1) == \at(wire_Forward_via_size(m), L2);

    lemma wire_Forward_tcp_mask_size_frame{L1,L2}: \forall wire_Forward *m;
      wire_Forward_dsame{L1,L2}(m) ==> \at(wire_Forward_tcp_mask_size(m), L1) == \at(wire_Forward_tcp_mask_size(m), L2);

    lemma wire_Forward_client_transport_size_frame{L1,L2}: \forall wire_Forward *m;
      wire_Forward_dsame{L1,L2}(m) ==> \at(wire_Forward_client_transport_size(m), L1) == \at(wire_Forward_client_transport_size(m), L2);

    lemma wire_Forward_tsize_frame{L1,L2}: \forall wire_Forward *m;
      wire_Forward_dsame{L1,L2}(m) ==> \at(wire_Forward_tsize(m), L1) == \at(wire_Forward_tsize(m), L2);

    lemma wire_Forward_sized_frame{L1,L2}: \forall wire_Forward *m;
      wire_Forward_dsame{L1,L2}(m) ==> wire_Forward_csame{L1,L2}(m) ==> wire_Forward_sized{L1}(m) ==> wire_Forward_sized{L2}(m);

    lemma wire_Forward_dsame_trans{L1,L2,L3}: \forall wire_Forward *m;
      wire_Forward_dsame{L1,L2}(m) ==> wire_Forward_dsame{L2,L3}(m) ==> wire_Forward_dsame{L1,L3}(m);

    lemma wire_Forward_bufsep_sub{L}: \forall wire_Forward *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Forward_bufsep(m, b, lo, hi) ==> wire_Forward_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Forward_valid(m);
     assigns \nothing;
     ensures wire_Forward_ttl_size(m) >= 0;
     ensures wire_Forward_circuit_size(m) >= 0;
     ensures wire_Forward_inner_size(m) >= 0;
     ensures wire_Forward_via_size(m) >= 0;
     ensures wire_Forward_tcp_mask_size(m) >= 0;
     ensures wire_Forward_client_transport_size(m) >= 0;
     ensures wire_Forward_tsize(m) >= 0;
  @/
  void wire_Forward_tsize_nonneg(wire_Forward *m)
  {
    /@ assert wire_Forward_ttl_size(m) >= 0; @/
    /@ assert wire_Forward_circuit_size(m) >= 0; @/
    /@ assert wire_Forward_inner_size(m) >= 0; @/
    /@ assert wire_Forward_via_size(m) >= 0; @/
    /@ assert wire_Forward_tcp_mask_size(m) >= 0; @/
    /@ assert wire_Forward_client_transport_size(m) >= 0; @/
  }
*/

/*@ requires wire_Forward_valid(m);
    requires wire_Forward_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Forward_tsize(m));
    ensures wire_Forward_sized(m);
    ensures wire_Forward_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Forward_size(const wire_Forward *m)
{
	size_t s = 0;
	/*@ ghost wire_Forward_tsize_nonneg((wire_Forward *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Forward_ttl_size(m), Pre) <= \at(wire_Forward_tsize(m), Pre); */
	if (m->ttl != 0) {
		s += 1 + gremlin_varint32_size(m->ttl);
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Forward_ttl_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Forward_circuit_size(m), Pre) <= \at(wire_Forward_tsize(m), Pre); */
	if (m->circuit.len > 0) {
		s += 1
		   + gremlin_varint_size(m->circuit.len)
		   + m->circuit.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Forward_circuit_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Forward_inner_size(m), Pre) <= \at(wire_Forward_tsize(m), Pre); */
	if (m->inner.len > 0) {
		s += 1
		   + gremlin_varint_size(m->inner.len)
		   + m->inner.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Forward_inner_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Forward_via_size(m), Pre) <= \at(wire_Forward_tsize(m), Pre); */
	if (m->via.len > 0) {
		s += 1
		   + gremlin_varint_size(m->via.len)
		   + m->via.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Forward_via_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Forward_tcp_mask_size(m), Pre) <= \at(wire_Forward_tsize(m), Pre); */
	if (m->tcp_mask != 0) {
		s += 1 + gremlin_varint32_size(m->tcp_mask);
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Forward_tcp_mask_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_Forward_client_transport_size(m), Pre) <= \at(wire_Forward_tsize(m), Pre); */
	if (m->client_transport != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->client_transport));
	}
	/*@ assert s == \at(s, _A5) + \at(wire_Forward_client_transport_size(m), Pre); */
	/*@ assert s == \at(wire_Forward_tsize(m), Pre); */
	/*@ assert wire_Forward_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Forward *)m)->_size = s;
	/*@ assert \at(m->circuit.len, _Aw) == m->circuit.len; */
	/*@ assert \at(m->inner.len, _Aw) == m->inner.len; */
	/*@ assert \at(m->via.len, _Aw) == m->via.len; */
	/*@ assert wire_Forward_nown{_Aw,Here}((wire_Forward *)m); */
	/*@ assert wire_Forward_own{_Aw,Here}((wire_Forward *)m); */
	/*@ assert wire_Forward_dsame{_Aw,Here}(m); */
	/*@ assert wire_Forward_dsame{Pre,Here}(m); */
	/*@ assert wire_Forward_tsize(m) == \at(wire_Forward_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Forward_valid(m) && wire_Forward_sized(m);
    requires _off + wire_Forward_ttl_size(m) <= 0x7fffffffffffffff;
    requires wire_Forward_ttl_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Forward_ttl_size(m) - 1));
    requires wire_Forward_bufsep(m, _buf, _off, _off + wire_Forward_ttl_size(m) - 1);
    assigns _buf[_off .. _off + wire_Forward_ttl_size(m) - 1];
    ensures \result == \old(_off + wire_Forward_ttl_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Forward_encode_ttl_at(const wire_Forward *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Forward_tsize_nonneg((wire_Forward *)m); */
	/*@ ghost _A0: ; */
	if (m->ttl != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->ttl);
	}
	return _off;
}

/*@ requires wire_Forward_valid(m) && wire_Forward_sized(m);
    requires _off + wire_Forward_circuit_size(m) <= 0x7fffffffffffffff;
    requires wire_Forward_circuit_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Forward_circuit_size(m) - 1));
    requires wire_Forward_bufsep(m, _buf, _off, _off + wire_Forward_circuit_size(m) - 1);
    assigns _buf[_off .. _off + wire_Forward_circuit_size(m) - 1];
    ensures \result == \old(_off + wire_Forward_circuit_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Forward_encode_circuit_at(const wire_Forward *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Forward_tsize_nonneg((wire_Forward *)m); */
	/*@ ghost _A1: ; */
	if (m->circuit.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->circuit.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->circuit.data, m->circuit.len);
	}
	return _off;
}

/*@ requires wire_Forward_valid(m) && wire_Forward_sized(m);
    requires _off + wire_Forward_inner_size(m) <= 0x7fffffffffffffff;
    requires wire_Forward_inner_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Forward_inner_size(m) - 1));
    requires wire_Forward_bufsep(m, _buf, _off, _off + wire_Forward_inner_size(m) - 1);
    assigns _buf[_off .. _off + wire_Forward_inner_size(m) - 1];
    ensures \result == \old(_off + wire_Forward_inner_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Forward_encode_inner_at(const wire_Forward *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Forward_tsize_nonneg((wire_Forward *)m); */
	/*@ ghost _A2: ; */
	if (m->inner.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->inner.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->inner.data, m->inner.len);
	}
	return _off;
}

/*@ requires wire_Forward_valid(m) && wire_Forward_sized(m);
    requires _off + wire_Forward_via_size(m) <= 0x7fffffffffffffff;
    requires wire_Forward_via_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Forward_via_size(m) - 1));
    requires wire_Forward_bufsep(m, _buf, _off, _off + wire_Forward_via_size(m) - 1);
    assigns _buf[_off .. _off + wire_Forward_via_size(m) - 1];
    ensures \result == \old(_off + wire_Forward_via_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Forward_encode_via_at(const wire_Forward *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Forward_tsize_nonneg((wire_Forward *)m); */
	/*@ ghost _A3: ; */
	if (m->via.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->via.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->via.data, m->via.len);
	}
	return _off;
}

/*@ requires wire_Forward_valid(m) && wire_Forward_sized(m);
    requires _off + wire_Forward_tcp_mask_size(m) <= 0x7fffffffffffffff;
    requires wire_Forward_tcp_mask_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Forward_tcp_mask_size(m) - 1));
    requires wire_Forward_bufsep(m, _buf, _off, _off + wire_Forward_tcp_mask_size(m) - 1);
    assigns _buf[_off .. _off + wire_Forward_tcp_mask_size(m) - 1];
    ensures \result == \old(_off + wire_Forward_tcp_mask_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Forward_encode_tcp_mask_at(const wire_Forward *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Forward_tsize_nonneg((wire_Forward *)m); */
	/*@ ghost _A4: ; */
	if (m->tcp_mask != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 40u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->tcp_mask);
	}
	return _off;
}

/*@ requires wire_Forward_valid(m) && wire_Forward_sized(m);
    requires _off + wire_Forward_client_transport_size(m) <= 0x7fffffffffffffff;
    requires wire_Forward_client_transport_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Forward_client_transport_size(m) - 1));
    requires wire_Forward_bufsep(m, _buf, _off, _off + wire_Forward_client_transport_size(m) - 1);
    assigns _buf[_off .. _off + wire_Forward_client_transport_size(m) - 1];
    ensures \result == \old(_off + wire_Forward_client_transport_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Forward_encode_client_transport_at(const wire_Forward *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Forward_tsize_nonneg((wire_Forward *)m); */
	/*@ ghost _A5: ; */
	if (m->client_transport != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 48u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->client_transport));
	}
	return _off;
}

/*@ requires wire_Forward_valid(m) && wire_Forward_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Forward_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Forward_encode_at(const wire_Forward *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Forward_tsize_nonneg((wire_Forward *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Forward_ttl_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Forward_encode_ttl_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Forward_ttl_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Forward_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Forward_circuit_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Forward_encode_circuit_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Forward_circuit_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Forward_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Forward_inner_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Forward_encode_inner_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Forward_inner_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Forward_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Forward_via_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Forward_encode_via_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Forward_via_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Forward_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Forward_tcp_mask_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Forward_encode_tcp_mask_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Forward_tcp_mask_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_Forward_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Forward_client_transport_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Forward_encode_client_transport_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_Forward_client_transport_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Forward_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Forward_valid(m) && wire_Forward_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Forward_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Forward_encode(const wire_Forward *m, struct gremlin_writer *w)
{
	w->offset = wire_Forward_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Forward_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	ttl : 1;
		unsigned	circuit : 1;
		unsigned	inner : 1;
		unsigned	via : 1;
		unsigned	tcp_mask : 1;
		unsigned	client_transport : 1;
	} _has;
	uint32_t	ttl;
	struct gremlin_bytes	circuit;
	struct gremlin_bytes	inner;
	struct gremlin_bytes	via;
	uint32_t	tcp_mask;
	wire_ClientTransport	client_transport;
} wire_Forward_reader;

/*@ predicate wire_Forward_reader_spans{L}(wire_Forward_reader *r, uint8_t *s, integer n) =
      (r->_has.circuit ==> gremlin_span_at((uint8_t *)r->circuit.data, r->circuit.len, s, n)) &&
      (r->_has.inner ==> gremlin_span_at((uint8_t *)r->inner.data, r->inner.len, s, n)) &&
      (r->_has.via ==> gremlin_span_at((uint8_t *)r->via.data, r->via.len, s, n));
*/

/*@ predicate wire_Forward_reader_ok{L}(wire_Forward_reader *r, integer n) =
      r->src_len >= n &&
      wire_Forward_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Forward_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Forward_reader_init(wire_Forward_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Forward_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Forward_reader_spans: wire_Forward_reader_spans(r, (uint8_t *)src, len);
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
			r->circuit.data = d.bytes.data;
			r->circuit.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->circuit.data, r->circuit.len, (uint8_t *)src, len); */
			r->_has.circuit = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->inner.data = d.bytes.data;
			r->inner.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->inner.data, r->inner.len, (uint8_t *)src, len); */
			r->_has.inner = 1;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->via.data = d.bytes.data;
			r->via.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->via.data, r->via.len, (uint8_t *)src, len); */
			r->_has.via = 1;
			continue;
		}
		if (t.value == 40u /* field 5, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->tcp_mask = d.value;
			r->_has.tcp_mask = true;
			continue;
		}
		if (t.value == 48u /* field 6, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->client_transport = (wire_ClientTransport)(int32_t)(uint32_t)d.value;
			r->_has.client_transport = 1;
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
wire_Forward_reader_get_ttl(const wire_Forward_reader *r)
{
	if (r == NULL || !r->_has.ttl) return 0;
	return r->ttl;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.circuit ==> \result == r->circuit;
    ensures !(r != \null && r->_has.circuit) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Forward_reader_get_circuit(const wire_Forward_reader *r)
{
	if (r == NULL || !r->_has.circuit) return (struct gremlin_bytes){ NULL, 0 };
	return r->circuit;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.inner ==> \result == r->inner;
    ensures !(r != \null && r->_has.inner) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Forward_reader_get_inner(const wire_Forward_reader *r)
{
	if (r == NULL || !r->_has.inner) return (struct gremlin_bytes){ NULL, 0 };
	return r->inner;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.via ==> \result == r->via;
    ensures !(r != \null && r->_has.via) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Forward_reader_get_via(const wire_Forward_reader *r)
{
	if (r == NULL || !r->_has.via) return (struct gremlin_bytes){ NULL, 0 };
	return r->via;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.tcp_mask ==> \result == r->tcp_mask;
    ensures !(r != \null && r->_has.tcp_mask) ==> \result == 0;
*/
static inline uint32_t
wire_Forward_reader_get_tcp_mask(const wire_Forward_reader *r)
{
	if (r == NULL || !r->_has.tcp_mask) return 0;
	return r->tcp_mask;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.client_transport ==> \result == r->client_transport;
    ensures !(r != \null && r->_has.client_transport) ==> \result == 0;
*/
static inline wire_ClientTransport
wire_Forward_reader_get_client_transport(const wire_Forward_reader *r)
{
	if (r == NULL || !r->_has.client_transport) return 0;
	return r->client_transport;
}

typedef struct wire_Trunk {
	uint32_t	ttl;
	struct gremlin_bytes	source;
	struct gremlin_bytes	destination;
	uint32_t	source_slot;
	uint32_t	destination_slot;
	struct gremlin_bytes	inner;
	struct gremlin_bytes	via;
	uint32_t	tcp_mask;
	wire_ClientTransport	client_transport;
	size_t	_size;
} wire_Trunk;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_Trunk_cached_size(const wire_Trunk *m)
{
	return m->_size;
}

/*@ axiomatic wire_Trunk_tsize_ax {
    logic integer wire_Trunk_ttl_size{L}(wire_Trunk *m) =
      m->ttl != 0 ? 1 + varint_size(m->ttl) : 0;

    logic integer wire_Trunk_source_size{L}(wire_Trunk *m) =
      m->source.len > 0 ? 1 + varint_size(m->source.len) + m->source.len : 0;

    logic integer wire_Trunk_destination_size{L}(wire_Trunk *m) =
      m->destination.len > 0 ? 1 + varint_size(m->destination.len) + m->destination.len : 0;

    logic integer wire_Trunk_source_slot_size{L}(wire_Trunk *m) =
      m->source_slot != 0 ? 1 + varint_size(m->source_slot) : 0;

    logic integer wire_Trunk_destination_slot_size{L}(wire_Trunk *m) =
      m->destination_slot != 0 ? 1 + varint_size(m->destination_slot) : 0;

    logic integer wire_Trunk_inner_size{L}(wire_Trunk *m) =
      m->inner.len > 0 ? 1 + varint_size(m->inner.len) + m->inner.len : 0;

    logic integer wire_Trunk_via_size{L}(wire_Trunk *m) =
      m->via.len > 0 ? 1 + varint_size(m->via.len) + m->via.len : 0;

    logic integer wire_Trunk_tcp_mask_size{L}(wire_Trunk *m) =
      m->tcp_mask != 0 ? 1 + varint_size(m->tcp_mask) : 0;

    logic integer wire_Trunk_client_transport_size{L}(wire_Trunk *m) =
      m->client_transport != 0 ? 1 + varint_size(enum_wire(m->client_transport)) : 0;

    logic integer wire_Trunk_tsize{L}(wire_Trunk *m) =
      wire_Trunk_ttl_size(m) +
      wire_Trunk_source_size(m) +
      wire_Trunk_destination_size(m) +
      wire_Trunk_source_slot_size(m) +
      wire_Trunk_destination_slot_size(m) +
      wire_Trunk_inner_size(m) +
      wire_Trunk_via_size(m) +
      wire_Trunk_tcp_mask_size(m) +
      wire_Trunk_client_transport_size(m);

    predicate wire_Trunk_own{L1,L2}(wire_Trunk *m) =
      \at(m->ttl, L1) == \at(m->ttl, L2) &&
      \at(m->source.len, L1) == \at(m->source.len, L2) &&
      \at(m->source.data, L1) == \at(m->source.data, L2) &&
      \at(m->destination.len, L1) == \at(m->destination.len, L2) &&
      \at(m->destination.data, L1) == \at(m->destination.data, L2) &&
      \at(m->source_slot, L1) == \at(m->source_slot, L2) &&
      \at(m->destination_slot, L1) == \at(m->destination_slot, L2) &&
      \at(m->inner.len, L1) == \at(m->inner.len, L2) &&
      \at(m->inner.data, L1) == \at(m->inner.data, L2) &&
      \at(m->via.len, L1) == \at(m->via.len, L2) &&
      \at(m->via.data, L1) == \at(m->via.data, L2) &&
      \at(m->tcp_mask, L1) == \at(m->tcp_mask, L2) &&
      \at(m->client_transport, L1) == \at(m->client_transport, L2);

    predicate wire_Trunk_nown{L1,L2}(wire_Trunk *m) =
      \at(m->ttl, L1) == \at(m->ttl, L2) &&
      \at(m->source.len, L1) == \at(m->source.len, L2) &&
      \at(m->source.data, L1) == \at(m->source.data, L2) &&
      \at(m->destination.len, L1) == \at(m->destination.len, L2) &&
      \at(m->destination.data, L1) == \at(m->destination.data, L2) &&
      \at(m->source_slot, L1) == \at(m->source_slot, L2) &&
      \at(m->destination_slot, L1) == \at(m->destination_slot, L2) &&
      \at(m->inner.len, L1) == \at(m->inner.len, L2) &&
      \at(m->inner.data, L1) == \at(m->inner.data, L2) &&
      \at(m->via.len, L1) == \at(m->via.len, L2) &&
      \at(m->via.data, L1) == \at(m->via.data, L2) &&
      \at(m->tcp_mask, L1) == \at(m->tcp_mask, L2) &&
      \at(m->client_transport, L1) == \at(m->client_transport, L2);

    predicate wire_Trunk_dsame{L1,L2}(wire_Trunk *m) =
      wire_Trunk_own{L1,L2}(m);

    predicate wire_Trunk_csame{L1,L2}(wire_Trunk *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_Trunk_sized{L}(wire_Trunk *m) =
      m->_size == wire_Trunk_tsize(m);

    predicate wire_Trunk_valid{L}(wire_Trunk *m) =
      \valid(m) &&
      (m->source.len == 0 || \valid_read(m->source.data + (0 .. m->source.len - 1))) &&
      (m->destination.len == 0 || \valid_read(m->destination.data + (0 .. m->destination.len - 1))) &&
      (m->inner.len == 0 || \valid_read(m->inner.data + (0 .. m->inner.len - 1))) &&
      (m->via.len == 0 || \valid_read(m->via.data + (0 .. m->via.len - 1)));

    predicate wire_Trunk_bufsep{L}(wire_Trunk *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->source.len == 0 || \separated(b + (lo .. hi), m->source.data + (0 .. m->source.len - 1))) &&
      (m->destination.len == 0 || \separated(b + (lo .. hi), m->destination.data + (0 .. m->destination.len - 1))) &&
      (m->inner.len == 0 || \separated(b + (lo .. hi), m->inner.data + (0 .. m->inner.len - 1))) &&
      (m->via.len == 0 || \separated(b + (lo .. hi), m->via.data + (0 .. m->via.len - 1))));

    lemma wire_Trunk_ttl_size_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_ttl_size(m), L1) == \at(wire_Trunk_ttl_size(m), L2);

    lemma wire_Trunk_source_size_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_source_size(m), L1) == \at(wire_Trunk_source_size(m), L2);

    lemma wire_Trunk_destination_size_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_destination_size(m), L1) == \at(wire_Trunk_destination_size(m), L2);

    lemma wire_Trunk_source_slot_size_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_source_slot_size(m), L1) == \at(wire_Trunk_source_slot_size(m), L2);

    lemma wire_Trunk_destination_slot_size_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_destination_slot_size(m), L1) == \at(wire_Trunk_destination_slot_size(m), L2);

    lemma wire_Trunk_inner_size_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_inner_size(m), L1) == \at(wire_Trunk_inner_size(m), L2);

    lemma wire_Trunk_via_size_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_via_size(m), L1) == \at(wire_Trunk_via_size(m), L2);

    lemma wire_Trunk_tcp_mask_size_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_tcp_mask_size(m), L1) == \at(wire_Trunk_tcp_mask_size(m), L2);

    lemma wire_Trunk_client_transport_size_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_client_transport_size(m), L1) == \at(wire_Trunk_client_transport_size(m), L2);

    lemma wire_Trunk_tsize_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> \at(wire_Trunk_tsize(m), L1) == \at(wire_Trunk_tsize(m), L2);

    lemma wire_Trunk_sized_frame{L1,L2}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> wire_Trunk_csame{L1,L2}(m) ==> wire_Trunk_sized{L1}(m) ==> wire_Trunk_sized{L2}(m);

    lemma wire_Trunk_dsame_trans{L1,L2,L3}: \forall wire_Trunk *m;
      wire_Trunk_dsame{L1,L2}(m) ==> wire_Trunk_dsame{L2,L3}(m) ==> wire_Trunk_dsame{L1,L3}(m);

    lemma wire_Trunk_bufsep_sub{L}: \forall wire_Trunk *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_Trunk_bufsep(m, b, lo, hi) ==> wire_Trunk_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_Trunk_valid(m);
     assigns \nothing;
     ensures wire_Trunk_ttl_size(m) >= 0;
     ensures wire_Trunk_source_size(m) >= 0;
     ensures wire_Trunk_destination_size(m) >= 0;
     ensures wire_Trunk_source_slot_size(m) >= 0;
     ensures wire_Trunk_destination_slot_size(m) >= 0;
     ensures wire_Trunk_inner_size(m) >= 0;
     ensures wire_Trunk_via_size(m) >= 0;
     ensures wire_Trunk_tcp_mask_size(m) >= 0;
     ensures wire_Trunk_client_transport_size(m) >= 0;
     ensures wire_Trunk_tsize(m) >= 0;
  @/
  void wire_Trunk_tsize_nonneg(wire_Trunk *m)
  {
    /@ assert wire_Trunk_ttl_size(m) >= 0; @/
    /@ assert wire_Trunk_source_size(m) >= 0; @/
    /@ assert wire_Trunk_destination_size(m) >= 0; @/
    /@ assert wire_Trunk_source_slot_size(m) >= 0; @/
    /@ assert wire_Trunk_destination_slot_size(m) >= 0; @/
    /@ assert wire_Trunk_inner_size(m) >= 0; @/
    /@ assert wire_Trunk_via_size(m) >= 0; @/
    /@ assert wire_Trunk_tcp_mask_size(m) >= 0; @/
    /@ assert wire_Trunk_client_transport_size(m) >= 0; @/
  }
*/

/*@ requires wire_Trunk_valid(m);
    requires wire_Trunk_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_Trunk_tsize(m));
    ensures wire_Trunk_sized(m);
    ensures wire_Trunk_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_Trunk_size(const wire_Trunk *m)
{
	size_t s = 0;
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_Trunk_ttl_size(m), Pre) <= \at(wire_Trunk_tsize(m), Pre); */
	if (m->ttl != 0) {
		s += 1 + gremlin_varint32_size(m->ttl);
	}
	/*@ assert s == \at(s, _A0) + \at(wire_Trunk_ttl_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_Trunk_source_size(m), Pre) <= \at(wire_Trunk_tsize(m), Pre); */
	if (m->source.len > 0) {
		s += 1
		   + gremlin_varint_size(m->source.len)
		   + m->source.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_Trunk_source_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_Trunk_destination_size(m), Pre) <= \at(wire_Trunk_tsize(m), Pre); */
	if (m->destination.len > 0) {
		s += 1
		   + gremlin_varint_size(m->destination.len)
		   + m->destination.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_Trunk_destination_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_Trunk_source_slot_size(m), Pre) <= \at(wire_Trunk_tsize(m), Pre); */
	if (m->source_slot != 0) {
		s += 1 + gremlin_varint32_size(m->source_slot);
	}
	/*@ assert s == \at(s, _A3) + \at(wire_Trunk_source_slot_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_Trunk_destination_slot_size(m), Pre) <= \at(wire_Trunk_tsize(m), Pre); */
	if (m->destination_slot != 0) {
		s += 1 + gremlin_varint32_size(m->destination_slot);
	}
	/*@ assert s == \at(s, _A4) + \at(wire_Trunk_destination_slot_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_Trunk_inner_size(m), Pre) <= \at(wire_Trunk_tsize(m), Pre); */
	if (m->inner.len > 0) {
		s += 1
		   + gremlin_varint_size(m->inner.len)
		   + m->inner.len;
	}
	/*@ assert s == \at(s, _A5) + \at(wire_Trunk_inner_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(wire_Trunk_via_size(m), Pre) <= \at(wire_Trunk_tsize(m), Pre); */
	if (m->via.len > 0) {
		s += 1
		   + gremlin_varint_size(m->via.len)
		   + m->via.len;
	}
	/*@ assert s == \at(s, _A6) + \at(wire_Trunk_via_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert s + \at(wire_Trunk_tcp_mask_size(m), Pre) <= \at(wire_Trunk_tsize(m), Pre); */
	if (m->tcp_mask != 0) {
		s += 1 + gremlin_varint32_size(m->tcp_mask);
	}
	/*@ assert s == \at(s, _A7) + \at(wire_Trunk_tcp_mask_size(m), Pre); */
	/*@ ghost _A8: ; */
	/*@ assert s + \at(wire_Trunk_client_transport_size(m), Pre) <= \at(wire_Trunk_tsize(m), Pre); */
	if (m->client_transport != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->client_transport));
	}
	/*@ assert s == \at(s, _A8) + \at(wire_Trunk_client_transport_size(m), Pre); */
	/*@ assert s == \at(wire_Trunk_tsize(m), Pre); */
	/*@ assert wire_Trunk_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_Trunk *)m)->_size = s;
	/*@ assert \at(m->source.len, _Aw) == m->source.len; */
	/*@ assert \at(m->destination.len, _Aw) == m->destination.len; */
	/*@ assert \at(m->inner.len, _Aw) == m->inner.len; */
	/*@ assert \at(m->via.len, _Aw) == m->via.len; */
	/*@ assert wire_Trunk_nown{_Aw,Here}((wire_Trunk *)m); */
	/*@ assert wire_Trunk_own{_Aw,Here}((wire_Trunk *)m); */
	/*@ assert wire_Trunk_dsame{_Aw,Here}(m); */
	/*@ assert wire_Trunk_dsame{Pre,Here}(m); */
	/*@ assert wire_Trunk_tsize(m) == \at(wire_Trunk_tsize(m), Pre); */
	return s;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + wire_Trunk_ttl_size(m) <= 0x7fffffffffffffff;
    requires wire_Trunk_ttl_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Trunk_ttl_size(m) - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + wire_Trunk_ttl_size(m) - 1);
    assigns _buf[_off .. _off + wire_Trunk_ttl_size(m) - 1];
    ensures \result == \old(_off + wire_Trunk_ttl_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Trunk_encode_ttl_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A0: ; */
	if (m->ttl != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->ttl);
	}
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + wire_Trunk_source_size(m) <= 0x7fffffffffffffff;
    requires wire_Trunk_source_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Trunk_source_size(m) - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + wire_Trunk_source_size(m) - 1);
    assigns _buf[_off .. _off + wire_Trunk_source_size(m) - 1];
    ensures \result == \old(_off + wire_Trunk_source_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Trunk_encode_source_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A1: ; */
	if (m->source.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->source.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->source.data, m->source.len);
	}
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + wire_Trunk_destination_size(m) <= 0x7fffffffffffffff;
    requires wire_Trunk_destination_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Trunk_destination_size(m) - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + wire_Trunk_destination_size(m) - 1);
    assigns _buf[_off .. _off + wire_Trunk_destination_size(m) - 1];
    ensures \result == \old(_off + wire_Trunk_destination_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Trunk_encode_destination_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A2: ; */
	if (m->destination.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->destination.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->destination.data, m->destination.len);
	}
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + wire_Trunk_source_slot_size(m) <= 0x7fffffffffffffff;
    requires wire_Trunk_source_slot_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Trunk_source_slot_size(m) - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + wire_Trunk_source_slot_size(m) - 1);
    assigns _buf[_off .. _off + wire_Trunk_source_slot_size(m) - 1];
    ensures \result == \old(_off + wire_Trunk_source_slot_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Trunk_encode_source_slot_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A3: ; */
	if (m->source_slot != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 32u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->source_slot);
	}
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + wire_Trunk_destination_slot_size(m) <= 0x7fffffffffffffff;
    requires wire_Trunk_destination_slot_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Trunk_destination_slot_size(m) - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + wire_Trunk_destination_slot_size(m) - 1);
    assigns _buf[_off .. _off + wire_Trunk_destination_slot_size(m) - 1];
    ensures \result == \old(_off + wire_Trunk_destination_slot_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Trunk_encode_destination_slot_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A4: ; */
	if (m->destination_slot != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 40u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->destination_slot);
	}
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + wire_Trunk_inner_size(m) <= 0x7fffffffffffffff;
    requires wire_Trunk_inner_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Trunk_inner_size(m) - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + wire_Trunk_inner_size(m) - 1);
    assigns _buf[_off .. _off + wire_Trunk_inner_size(m) - 1];
    ensures \result == \old(_off + wire_Trunk_inner_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Trunk_encode_inner_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A5: ; */
	if (m->inner.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->inner.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->inner.data, m->inner.len);
	}
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + wire_Trunk_via_size(m) <= 0x7fffffffffffffff;
    requires wire_Trunk_via_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Trunk_via_size(m) - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + wire_Trunk_via_size(m) - 1);
    assigns _buf[_off .. _off + wire_Trunk_via_size(m) - 1];
    ensures \result == \old(_off + wire_Trunk_via_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Trunk_encode_via_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A6: ; */
	if (m->via.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 58u);
		_off = gremlin_varint_encode_at(_buf, _off, m->via.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->via.data, m->via.len);
	}
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + wire_Trunk_tcp_mask_size(m) <= 0x7fffffffffffffff;
    requires wire_Trunk_tcp_mask_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Trunk_tcp_mask_size(m) - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + wire_Trunk_tcp_mask_size(m) - 1);
    assigns _buf[_off .. _off + wire_Trunk_tcp_mask_size(m) - 1];
    ensures \result == \old(_off + wire_Trunk_tcp_mask_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Trunk_encode_tcp_mask_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A7: ; */
	if (m->tcp_mask != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 64u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->tcp_mask);
	}
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + wire_Trunk_client_transport_size(m) <= 0x7fffffffffffffff;
    requires wire_Trunk_client_transport_size(m) == 0 || \valid(_buf + (_off .. _off + wire_Trunk_client_transport_size(m) - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + wire_Trunk_client_transport_size(m) - 1);
    assigns _buf[_off .. _off + wire_Trunk_client_transport_size(m) - 1];
    ensures \result == \old(_off + wire_Trunk_client_transport_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_Trunk_encode_client_transport_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A8: ; */
	if (m->client_transport != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 72u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->client_transport));
	}
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_Trunk_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_Trunk_encode_at(const wire_Trunk *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_Trunk_tsize_nonneg((wire_Trunk *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_Trunk_ttl_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Trunk_encode_ttl_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_Trunk_ttl_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_Trunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Trunk_source_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Trunk_encode_source_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_Trunk_source_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_Trunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Trunk_destination_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Trunk_encode_destination_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_Trunk_destination_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_Trunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Trunk_source_slot_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Trunk_encode_source_slot_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_Trunk_source_slot_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_Trunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Trunk_destination_slot_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Trunk_encode_destination_slot_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_Trunk_destination_slot_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_Trunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Trunk_inner_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Trunk_encode_inner_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_Trunk_inner_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert wire_Trunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Trunk_via_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Trunk_encode_via_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(wire_Trunk_via_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert wire_Trunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Trunk_tcp_mask_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Trunk_encode_tcp_mask_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A7) + \at(wire_Trunk_tcp_mask_size(m), Pre); */
	/*@ ghost _A8: ; */
	/*@ assert wire_Trunk_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_Trunk_client_transport_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_Trunk_encode_client_transport_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A8) + \at(wire_Trunk_client_transport_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_Trunk_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_Trunk_valid(m) && wire_Trunk_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_Trunk_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_Trunk_encode(const wire_Trunk *m, struct gremlin_writer *w)
{
	w->offset = wire_Trunk_encode_at(m, w->buf, w->offset);
}

typedef struct wire_Trunk_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	ttl : 1;
		unsigned	source : 1;
		unsigned	destination : 1;
		unsigned	source_slot : 1;
		unsigned	destination_slot : 1;
		unsigned	inner : 1;
		unsigned	via : 1;
		unsigned	tcp_mask : 1;
		unsigned	client_transport : 1;
	} _has;
	uint32_t	ttl;
	struct gremlin_bytes	source;
	struct gremlin_bytes	destination;
	uint32_t	source_slot;
	uint32_t	destination_slot;
	struct gremlin_bytes	inner;
	struct gremlin_bytes	via;
	uint32_t	tcp_mask;
	wire_ClientTransport	client_transport;
} wire_Trunk_reader;

/*@ predicate wire_Trunk_reader_spans{L}(wire_Trunk_reader *r, uint8_t *s, integer n) =
      (r->_has.source ==> gremlin_span_at((uint8_t *)r->source.data, r->source.len, s, n)) &&
      (r->_has.destination ==> gremlin_span_at((uint8_t *)r->destination.data, r->destination.len, s, n)) &&
      (r->_has.inner ==> gremlin_span_at((uint8_t *)r->inner.data, r->inner.len, s, n)) &&
      (r->_has.via ==> gremlin_span_at((uint8_t *)r->via.data, r->via.len, s, n));
*/

/*@ predicate wire_Trunk_reader_ok{L}(wire_Trunk_reader *r, integer n) =
      r->src_len >= n &&
      wire_Trunk_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_Trunk_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_Trunk_reader_init(wire_Trunk_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_Trunk_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_Trunk_reader_spans: wire_Trunk_reader_spans(r, (uint8_t *)src, len);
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
			r->source.data = d.bytes.data;
			r->source.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->source.data, r->source.len, (uint8_t *)src, len); */
			r->_has.source = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 32u /* field 4, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->source_slot = d.value;
			r->_has.source_slot = true;
			continue;
		}
		if (t.value == 40u /* field 5, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->destination_slot = d.value;
			r->_has.destination_slot = true;
			continue;
		}
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->inner.data = d.bytes.data;
			r->inner.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->inner.data, r->inner.len, (uint8_t *)src, len); */
			r->_has.inner = 1;
			continue;
		}
		if (t.value == 58u /* field 7, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->via.data = d.bytes.data;
			r->via.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->via.data, r->via.len, (uint8_t *)src, len); */
			r->_has.via = 1;
			continue;
		}
		if (t.value == 64u /* field 8, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->tcp_mask = d.value;
			r->_has.tcp_mask = true;
			continue;
		}
		if (t.value == 72u /* field 9, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->client_transport = (wire_ClientTransport)(int32_t)(uint32_t)d.value;
			r->_has.client_transport = 1;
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
wire_Trunk_reader_get_ttl(const wire_Trunk_reader *r)
{
	if (r == NULL || !r->_has.ttl) return 0;
	return r->ttl;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.source ==> \result == r->source;
    ensures !(r != \null && r->_has.source) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Trunk_reader_get_source(const wire_Trunk_reader *r)
{
	if (r == NULL || !r->_has.source) return (struct gremlin_bytes){ NULL, 0 };
	return r->source;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.destination ==> \result == r->destination;
    ensures !(r != \null && r->_has.destination) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Trunk_reader_get_destination(const wire_Trunk_reader *r)
{
	if (r == NULL || !r->_has.destination) return (struct gremlin_bytes){ NULL, 0 };
	return r->destination;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.source_slot ==> \result == r->source_slot;
    ensures !(r != \null && r->_has.source_slot) ==> \result == 0;
*/
static inline uint32_t
wire_Trunk_reader_get_source_slot(const wire_Trunk_reader *r)
{
	if (r == NULL || !r->_has.source_slot) return 0;
	return r->source_slot;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.destination_slot ==> \result == r->destination_slot;
    ensures !(r != \null && r->_has.destination_slot) ==> \result == 0;
*/
static inline uint32_t
wire_Trunk_reader_get_destination_slot(const wire_Trunk_reader *r)
{
	if (r == NULL || !r->_has.destination_slot) return 0;
	return r->destination_slot;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.inner ==> \result == r->inner;
    ensures !(r != \null && r->_has.inner) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Trunk_reader_get_inner(const wire_Trunk_reader *r)
{
	if (r == NULL || !r->_has.inner) return (struct gremlin_bytes){ NULL, 0 };
	return r->inner;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.via ==> \result == r->via;
    ensures !(r != \null && r->_has.via) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_Trunk_reader_get_via(const wire_Trunk_reader *r)
{
	if (r == NULL || !r->_has.via) return (struct gremlin_bytes){ NULL, 0 };
	return r->via;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.tcp_mask ==> \result == r->tcp_mask;
    ensures !(r != \null && r->_has.tcp_mask) ==> \result == 0;
*/
static inline uint32_t
wire_Trunk_reader_get_tcp_mask(const wire_Trunk_reader *r)
{
	if (r == NULL || !r->_has.tcp_mask) return 0;
	return r->tcp_mask;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.client_transport ==> \result == r->client_transport;
    ensures !(r != \null && r->_has.client_transport) ==> \result == 0;
*/
static inline wire_ClientTransport
wire_Trunk_reader_get_client_transport(const wire_Trunk_reader *r)
{
	if (r == NULL || !r->_has.client_transport) return 0;
	return r->client_transport;
}

typedef struct wire_EnrollProbe {
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	sender;
	struct gremlin_bytes	target;
	struct gremlin_bytes	padding;
	size_t	_size;
} wire_EnrollProbe;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_EnrollProbe_cached_size(const wire_EnrollProbe *m)
{
	return m->_size;
}

/*@ axiomatic wire_EnrollProbe_tsize_ax {
    logic integer wire_EnrollProbe_nonce_size{L}(wire_EnrollProbe *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_EnrollProbe_sender_size{L}(wire_EnrollProbe *m) =
      m->sender.len > 0 ? 1 + varint_size(m->sender.len) + m->sender.len : 0;

    logic integer wire_EnrollProbe_target_size{L}(wire_EnrollProbe *m) =
      m->target.len > 0 ? 1 + varint_size(m->target.len) + m->target.len : 0;

    logic integer wire_EnrollProbe_padding_size{L}(wire_EnrollProbe *m) =
      m->padding.len > 0 ? 1 + varint_size(m->padding.len) + m->padding.len : 0;

    logic integer wire_EnrollProbe_tsize{L}(wire_EnrollProbe *m) =
      wire_EnrollProbe_nonce_size(m) +
      wire_EnrollProbe_sender_size(m) +
      wire_EnrollProbe_target_size(m) +
      wire_EnrollProbe_padding_size(m);

    predicate wire_EnrollProbe_own{L1,L2}(wire_EnrollProbe *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->sender.len, L1) == \at(m->sender.len, L2) &&
      \at(m->sender.data, L1) == \at(m->sender.data, L2) &&
      \at(m->target.len, L1) == \at(m->target.len, L2) &&
      \at(m->target.data, L1) == \at(m->target.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_EnrollProbe_nown{L1,L2}(wire_EnrollProbe *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->sender.len, L1) == \at(m->sender.len, L2) &&
      \at(m->sender.data, L1) == \at(m->sender.data, L2) &&
      \at(m->target.len, L1) == \at(m->target.len, L2) &&
      \at(m->target.data, L1) == \at(m->target.data, L2) &&
      \at(m->padding.len, L1) == \at(m->padding.len, L2) &&
      \at(m->padding.data, L1) == \at(m->padding.data, L2);

    predicate wire_EnrollProbe_dsame{L1,L2}(wire_EnrollProbe *m) =
      wire_EnrollProbe_own{L1,L2}(m);

    predicate wire_EnrollProbe_csame{L1,L2}(wire_EnrollProbe *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_EnrollProbe_sized{L}(wire_EnrollProbe *m) =
      m->_size == wire_EnrollProbe_tsize(m);

    predicate wire_EnrollProbe_valid{L}(wire_EnrollProbe *m) =
      \valid(m) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->sender.len == 0 || \valid_read(m->sender.data + (0 .. m->sender.len - 1))) &&
      (m->target.len == 0 || \valid_read(m->target.data + (0 .. m->target.len - 1))) &&
      (m->padding.len == 0 || \valid_read(m->padding.data + (0 .. m->padding.len - 1)));

    predicate wire_EnrollProbe_bufsep{L}(wire_EnrollProbe *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->sender.len == 0 || \separated(b + (lo .. hi), m->sender.data + (0 .. m->sender.len - 1))) &&
      (m->target.len == 0 || \separated(b + (lo .. hi), m->target.data + (0 .. m->target.len - 1))) &&
      (m->padding.len == 0 || \separated(b + (lo .. hi), m->padding.data + (0 .. m->padding.len - 1))));

    lemma wire_EnrollProbe_nonce_size_frame{L1,L2}: \forall wire_EnrollProbe *m;
      wire_EnrollProbe_dsame{L1,L2}(m) ==> \at(wire_EnrollProbe_nonce_size(m), L1) == \at(wire_EnrollProbe_nonce_size(m), L2);

    lemma wire_EnrollProbe_sender_size_frame{L1,L2}: \forall wire_EnrollProbe *m;
      wire_EnrollProbe_dsame{L1,L2}(m) ==> \at(wire_EnrollProbe_sender_size(m), L1) == \at(wire_EnrollProbe_sender_size(m), L2);

    lemma wire_EnrollProbe_target_size_frame{L1,L2}: \forall wire_EnrollProbe *m;
      wire_EnrollProbe_dsame{L1,L2}(m) ==> \at(wire_EnrollProbe_target_size(m), L1) == \at(wire_EnrollProbe_target_size(m), L2);

    lemma wire_EnrollProbe_padding_size_frame{L1,L2}: \forall wire_EnrollProbe *m;
      wire_EnrollProbe_dsame{L1,L2}(m) ==> \at(wire_EnrollProbe_padding_size(m), L1) == \at(wire_EnrollProbe_padding_size(m), L2);

    lemma wire_EnrollProbe_tsize_frame{L1,L2}: \forall wire_EnrollProbe *m;
      wire_EnrollProbe_dsame{L1,L2}(m) ==> \at(wire_EnrollProbe_tsize(m), L1) == \at(wire_EnrollProbe_tsize(m), L2);

    lemma wire_EnrollProbe_sized_frame{L1,L2}: \forall wire_EnrollProbe *m;
      wire_EnrollProbe_dsame{L1,L2}(m) ==> wire_EnrollProbe_csame{L1,L2}(m) ==> wire_EnrollProbe_sized{L1}(m) ==> wire_EnrollProbe_sized{L2}(m);

    lemma wire_EnrollProbe_dsame_trans{L1,L2,L3}: \forall wire_EnrollProbe *m;
      wire_EnrollProbe_dsame{L1,L2}(m) ==> wire_EnrollProbe_dsame{L2,L3}(m) ==> wire_EnrollProbe_dsame{L1,L3}(m);

    lemma wire_EnrollProbe_bufsep_sub{L}: \forall wire_EnrollProbe *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_EnrollProbe_bufsep(m, b, lo, hi) ==> wire_EnrollProbe_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_EnrollProbe_valid(m);
     assigns \nothing;
     ensures wire_EnrollProbe_nonce_size(m) >= 0;
     ensures wire_EnrollProbe_sender_size(m) >= 0;
     ensures wire_EnrollProbe_target_size(m) >= 0;
     ensures wire_EnrollProbe_padding_size(m) >= 0;
     ensures wire_EnrollProbe_tsize(m) >= 0;
  @/
  void wire_EnrollProbe_tsize_nonneg(wire_EnrollProbe *m)
  {
    /@ assert wire_EnrollProbe_nonce_size(m) >= 0; @/
    /@ assert wire_EnrollProbe_sender_size(m) >= 0; @/
    /@ assert wire_EnrollProbe_target_size(m) >= 0; @/
    /@ assert wire_EnrollProbe_padding_size(m) >= 0; @/
  }
*/

/*@ requires wire_EnrollProbe_valid(m);
    requires wire_EnrollProbe_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_EnrollProbe_tsize(m));
    ensures wire_EnrollProbe_sized(m);
    ensures wire_EnrollProbe_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_EnrollProbe_size(const wire_EnrollProbe *m)
{
	size_t s = 0;
	/*@ ghost wire_EnrollProbe_tsize_nonneg((wire_EnrollProbe *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_EnrollProbe_nonce_size(m), Pre) <= \at(wire_EnrollProbe_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_EnrollProbe_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_EnrollProbe_sender_size(m), Pre) <= \at(wire_EnrollProbe_tsize(m), Pre); */
	if (m->sender.len > 0) {
		s += 1
		   + gremlin_varint_size(m->sender.len)
		   + m->sender.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_EnrollProbe_sender_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_EnrollProbe_target_size(m), Pre) <= \at(wire_EnrollProbe_tsize(m), Pre); */
	if (m->target.len > 0) {
		s += 1
		   + gremlin_varint_size(m->target.len)
		   + m->target.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_EnrollProbe_target_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_EnrollProbe_padding_size(m), Pre) <= \at(wire_EnrollProbe_tsize(m), Pre); */
	if (m->padding.len > 0) {
		s += 1
		   + gremlin_varint_size(m->padding.len)
		   + m->padding.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_EnrollProbe_padding_size(m), Pre); */
	/*@ assert s == \at(wire_EnrollProbe_tsize(m), Pre); */
	/*@ assert wire_EnrollProbe_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_EnrollProbe *)m)->_size = s;
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->sender.len, _Aw) == m->sender.len; */
	/*@ assert \at(m->target.len, _Aw) == m->target.len; */
	/*@ assert \at(m->padding.len, _Aw) == m->padding.len; */
	/*@ assert wire_EnrollProbe_nown{_Aw,Here}((wire_EnrollProbe *)m); */
	/*@ assert wire_EnrollProbe_own{_Aw,Here}((wire_EnrollProbe *)m); */
	/*@ assert wire_EnrollProbe_dsame{_Aw,Here}(m); */
	/*@ assert wire_EnrollProbe_dsame{Pre,Here}(m); */
	/*@ assert wire_EnrollProbe_tsize(m) == \at(wire_EnrollProbe_tsize(m), Pre); */
	return s;
}

/*@ requires wire_EnrollProbe_valid(m) && wire_EnrollProbe_sized(m);
    requires _off + wire_EnrollProbe_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollProbe_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollProbe_nonce_size(m) - 1));
    requires wire_EnrollProbe_bufsep(m, _buf, _off, _off + wire_EnrollProbe_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollProbe_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollProbe_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollProbe_encode_nonce_at(const wire_EnrollProbe *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollProbe_tsize_nonneg((wire_EnrollProbe *)m); */
	/*@ ghost _A0: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_EnrollProbe_valid(m) && wire_EnrollProbe_sized(m);
    requires _off + wire_EnrollProbe_sender_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollProbe_sender_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollProbe_sender_size(m) - 1));
    requires wire_EnrollProbe_bufsep(m, _buf, _off, _off + wire_EnrollProbe_sender_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollProbe_sender_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollProbe_sender_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollProbe_encode_sender_at(const wire_EnrollProbe *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollProbe_tsize_nonneg((wire_EnrollProbe *)m); */
	/*@ ghost _A1: ; */
	if (m->sender.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->sender.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->sender.data, m->sender.len);
	}
	return _off;
}

/*@ requires wire_EnrollProbe_valid(m) && wire_EnrollProbe_sized(m);
    requires _off + wire_EnrollProbe_target_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollProbe_target_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollProbe_target_size(m) - 1));
    requires wire_EnrollProbe_bufsep(m, _buf, _off, _off + wire_EnrollProbe_target_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollProbe_target_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollProbe_target_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollProbe_encode_target_at(const wire_EnrollProbe *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollProbe_tsize_nonneg((wire_EnrollProbe *)m); */
	/*@ ghost _A2: ; */
	if (m->target.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->target.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->target.data, m->target.len);
	}
	return _off;
}

/*@ requires wire_EnrollProbe_valid(m) && wire_EnrollProbe_sized(m);
    requires _off + wire_EnrollProbe_padding_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollProbe_padding_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollProbe_padding_size(m) - 1));
    requires wire_EnrollProbe_bufsep(m, _buf, _off, _off + wire_EnrollProbe_padding_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollProbe_padding_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollProbe_padding_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollProbe_encode_padding_at(const wire_EnrollProbe *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollProbe_tsize_nonneg((wire_EnrollProbe *)m); */
	/*@ ghost _A3: ; */
	if (m->padding.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->padding.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->padding.data, m->padding.len);
	}
	return _off;
}

/*@ requires wire_EnrollProbe_valid(m) && wire_EnrollProbe_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_EnrollProbe_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_EnrollProbe_encode_at(const wire_EnrollProbe *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollProbe_tsize_nonneg((wire_EnrollProbe *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_EnrollProbe_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollProbe_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_EnrollProbe_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_EnrollProbe_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollProbe_sender_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollProbe_encode_sender_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_EnrollProbe_sender_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_EnrollProbe_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollProbe_target_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollProbe_encode_target_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_EnrollProbe_target_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_EnrollProbe_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollProbe_padding_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollProbe_encode_padding_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_EnrollProbe_padding_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_EnrollProbe_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_EnrollProbe_valid(m) && wire_EnrollProbe_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_EnrollProbe_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_EnrollProbe_encode(const wire_EnrollProbe *m, struct gremlin_writer *w)
{
	w->offset = wire_EnrollProbe_encode_at(m, w->buf, w->offset);
}

typedef struct wire_EnrollProbe_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	nonce : 1;
		unsigned	sender : 1;
		unsigned	target : 1;
		unsigned	padding : 1;
	} _has;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	sender;
	struct gremlin_bytes	target;
	struct gremlin_bytes	padding;
} wire_EnrollProbe_reader;

/*@ predicate wire_EnrollProbe_reader_spans{L}(wire_EnrollProbe_reader *r, uint8_t *s, integer n) =
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.sender ==> gremlin_span_at((uint8_t *)r->sender.data, r->sender.len, s, n)) &&
      (r->_has.target ==> gremlin_span_at((uint8_t *)r->target.data, r->target.len, s, n)) &&
      (r->_has.padding ==> gremlin_span_at((uint8_t *)r->padding.data, r->padding.len, s, n));
*/

/*@ predicate wire_EnrollProbe_reader_ok{L}(wire_EnrollProbe_reader *r, integer n) =
      r->src_len >= n &&
      wire_EnrollProbe_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_EnrollProbe_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_EnrollProbe_reader_init(wire_EnrollProbe_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_EnrollProbe_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_EnrollProbe_reader_spans: wire_EnrollProbe_reader_spans(r, (uint8_t *)src, len);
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
			r->sender.data = d.bytes.data;
			r->sender.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->sender.data, r->sender.len, (uint8_t *)src, len); */
			r->_has.sender = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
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
wire_EnrollProbe_reader_get_nonce(const wire_EnrollProbe_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sender ==> \result == r->sender;
    ensures !(r != \null && r->_has.sender) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollProbe_reader_get_sender(const wire_EnrollProbe_reader *r)
{
	if (r == NULL || !r->_has.sender) return (struct gremlin_bytes){ NULL, 0 };
	return r->sender;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.target ==> \result == r->target;
    ensures !(r != \null && r->_has.target) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollProbe_reader_get_target(const wire_EnrollProbe_reader *r)
{
	if (r == NULL || !r->_has.target) return (struct gremlin_bytes){ NULL, 0 };
	return r->target;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.padding ==> \result == r->padding;
    ensures !(r != \null && r->_has.padding) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollProbe_reader_get_padding(const wire_EnrollProbe_reader *r)
{
	if (r == NULL || !r->_has.padding) return (struct gremlin_bytes){ NULL, 0 };
	return r->padding;
}

typedef struct wire_EnrollCookie {
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	sender;
	struct gremlin_bytes	target;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	cookie;
	size_t	_size;
} wire_EnrollCookie;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_EnrollCookie_cached_size(const wire_EnrollCookie *m)
{
	return m->_size;
}

/*@ axiomatic wire_EnrollCookie_tsize_ax {
    logic integer wire_EnrollCookie_nonce_size{L}(wire_EnrollCookie *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_EnrollCookie_sender_size{L}(wire_EnrollCookie *m) =
      m->sender.len > 0 ? 1 + varint_size(m->sender.len) + m->sender.len : 0;

    logic integer wire_EnrollCookie_target_size{L}(wire_EnrollCookie *m) =
      m->target.len > 0 ? 1 + varint_size(m->target.len) + m->target.len : 0;

    logic integer wire_EnrollCookie_generation_size{L}(wire_EnrollCookie *m) =
      m->generation.len > 0 ? 1 + varint_size(m->generation.len) + m->generation.len : 0;

    logic integer wire_EnrollCookie_cookie_size{L}(wire_EnrollCookie *m) =
      m->cookie.len > 0 ? 1 + varint_size(m->cookie.len) + m->cookie.len : 0;

    logic integer wire_EnrollCookie_tsize{L}(wire_EnrollCookie *m) =
      wire_EnrollCookie_nonce_size(m) +
      wire_EnrollCookie_sender_size(m) +
      wire_EnrollCookie_target_size(m) +
      wire_EnrollCookie_generation_size(m) +
      wire_EnrollCookie_cookie_size(m);

    predicate wire_EnrollCookie_own{L1,L2}(wire_EnrollCookie *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->sender.len, L1) == \at(m->sender.len, L2) &&
      \at(m->sender.data, L1) == \at(m->sender.data, L2) &&
      \at(m->target.len, L1) == \at(m->target.len, L2) &&
      \at(m->target.data, L1) == \at(m->target.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->cookie.len, L1) == \at(m->cookie.len, L2) &&
      \at(m->cookie.data, L1) == \at(m->cookie.data, L2);

    predicate wire_EnrollCookie_nown{L1,L2}(wire_EnrollCookie *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->sender.len, L1) == \at(m->sender.len, L2) &&
      \at(m->sender.data, L1) == \at(m->sender.data, L2) &&
      \at(m->target.len, L1) == \at(m->target.len, L2) &&
      \at(m->target.data, L1) == \at(m->target.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->cookie.len, L1) == \at(m->cookie.len, L2) &&
      \at(m->cookie.data, L1) == \at(m->cookie.data, L2);

    predicate wire_EnrollCookie_dsame{L1,L2}(wire_EnrollCookie *m) =
      wire_EnrollCookie_own{L1,L2}(m);

    predicate wire_EnrollCookie_csame{L1,L2}(wire_EnrollCookie *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_EnrollCookie_sized{L}(wire_EnrollCookie *m) =
      m->_size == wire_EnrollCookie_tsize(m);

    predicate wire_EnrollCookie_valid{L}(wire_EnrollCookie *m) =
      \valid(m) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->sender.len == 0 || \valid_read(m->sender.data + (0 .. m->sender.len - 1))) &&
      (m->target.len == 0 || \valid_read(m->target.data + (0 .. m->target.len - 1))) &&
      (m->generation.len == 0 || \valid_read(m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->cookie.len == 0 || \valid_read(m->cookie.data + (0 .. m->cookie.len - 1)));

    predicate wire_EnrollCookie_bufsep{L}(wire_EnrollCookie *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->sender.len == 0 || \separated(b + (lo .. hi), m->sender.data + (0 .. m->sender.len - 1))) &&
      (m->target.len == 0 || \separated(b + (lo .. hi), m->target.data + (0 .. m->target.len - 1))) &&
      (m->generation.len == 0 || \separated(b + (lo .. hi), m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->cookie.len == 0 || \separated(b + (lo .. hi), m->cookie.data + (0 .. m->cookie.len - 1))));

    lemma wire_EnrollCookie_nonce_size_frame{L1,L2}: \forall wire_EnrollCookie *m;
      wire_EnrollCookie_dsame{L1,L2}(m) ==> \at(wire_EnrollCookie_nonce_size(m), L1) == \at(wire_EnrollCookie_nonce_size(m), L2);

    lemma wire_EnrollCookie_sender_size_frame{L1,L2}: \forall wire_EnrollCookie *m;
      wire_EnrollCookie_dsame{L1,L2}(m) ==> \at(wire_EnrollCookie_sender_size(m), L1) == \at(wire_EnrollCookie_sender_size(m), L2);

    lemma wire_EnrollCookie_target_size_frame{L1,L2}: \forall wire_EnrollCookie *m;
      wire_EnrollCookie_dsame{L1,L2}(m) ==> \at(wire_EnrollCookie_target_size(m), L1) == \at(wire_EnrollCookie_target_size(m), L2);

    lemma wire_EnrollCookie_generation_size_frame{L1,L2}: \forall wire_EnrollCookie *m;
      wire_EnrollCookie_dsame{L1,L2}(m) ==> \at(wire_EnrollCookie_generation_size(m), L1) == \at(wire_EnrollCookie_generation_size(m), L2);

    lemma wire_EnrollCookie_cookie_size_frame{L1,L2}: \forall wire_EnrollCookie *m;
      wire_EnrollCookie_dsame{L1,L2}(m) ==> \at(wire_EnrollCookie_cookie_size(m), L1) == \at(wire_EnrollCookie_cookie_size(m), L2);

    lemma wire_EnrollCookie_tsize_frame{L1,L2}: \forall wire_EnrollCookie *m;
      wire_EnrollCookie_dsame{L1,L2}(m) ==> \at(wire_EnrollCookie_tsize(m), L1) == \at(wire_EnrollCookie_tsize(m), L2);

    lemma wire_EnrollCookie_sized_frame{L1,L2}: \forall wire_EnrollCookie *m;
      wire_EnrollCookie_dsame{L1,L2}(m) ==> wire_EnrollCookie_csame{L1,L2}(m) ==> wire_EnrollCookie_sized{L1}(m) ==> wire_EnrollCookie_sized{L2}(m);

    lemma wire_EnrollCookie_dsame_trans{L1,L2,L3}: \forall wire_EnrollCookie *m;
      wire_EnrollCookie_dsame{L1,L2}(m) ==> wire_EnrollCookie_dsame{L2,L3}(m) ==> wire_EnrollCookie_dsame{L1,L3}(m);

    lemma wire_EnrollCookie_bufsep_sub{L}: \forall wire_EnrollCookie *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_EnrollCookie_bufsep(m, b, lo, hi) ==> wire_EnrollCookie_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_EnrollCookie_valid(m);
     assigns \nothing;
     ensures wire_EnrollCookie_nonce_size(m) >= 0;
     ensures wire_EnrollCookie_sender_size(m) >= 0;
     ensures wire_EnrollCookie_target_size(m) >= 0;
     ensures wire_EnrollCookie_generation_size(m) >= 0;
     ensures wire_EnrollCookie_cookie_size(m) >= 0;
     ensures wire_EnrollCookie_tsize(m) >= 0;
  @/
  void wire_EnrollCookie_tsize_nonneg(wire_EnrollCookie *m)
  {
    /@ assert wire_EnrollCookie_nonce_size(m) >= 0; @/
    /@ assert wire_EnrollCookie_sender_size(m) >= 0; @/
    /@ assert wire_EnrollCookie_target_size(m) >= 0; @/
    /@ assert wire_EnrollCookie_generation_size(m) >= 0; @/
    /@ assert wire_EnrollCookie_cookie_size(m) >= 0; @/
  }
*/

/*@ requires wire_EnrollCookie_valid(m);
    requires wire_EnrollCookie_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_EnrollCookie_tsize(m));
    ensures wire_EnrollCookie_sized(m);
    ensures wire_EnrollCookie_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_EnrollCookie_size(const wire_EnrollCookie *m)
{
	size_t s = 0;
	/*@ ghost wire_EnrollCookie_tsize_nonneg((wire_EnrollCookie *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_EnrollCookie_nonce_size(m), Pre) <= \at(wire_EnrollCookie_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_EnrollCookie_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_EnrollCookie_sender_size(m), Pre) <= \at(wire_EnrollCookie_tsize(m), Pre); */
	if (m->sender.len > 0) {
		s += 1
		   + gremlin_varint_size(m->sender.len)
		   + m->sender.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_EnrollCookie_sender_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_EnrollCookie_target_size(m), Pre) <= \at(wire_EnrollCookie_tsize(m), Pre); */
	if (m->target.len > 0) {
		s += 1
		   + gremlin_varint_size(m->target.len)
		   + m->target.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_EnrollCookie_target_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_EnrollCookie_generation_size(m), Pre) <= \at(wire_EnrollCookie_tsize(m), Pre); */
	if (m->generation.len > 0) {
		s += 1
		   + gremlin_varint_size(m->generation.len)
		   + m->generation.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_EnrollCookie_generation_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_EnrollCookie_cookie_size(m), Pre) <= \at(wire_EnrollCookie_tsize(m), Pre); */
	if (m->cookie.len > 0) {
		s += 1
		   + gremlin_varint_size(m->cookie.len)
		   + m->cookie.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_EnrollCookie_cookie_size(m), Pre); */
	/*@ assert s == \at(wire_EnrollCookie_tsize(m), Pre); */
	/*@ assert wire_EnrollCookie_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_EnrollCookie *)m)->_size = s;
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->sender.len, _Aw) == m->sender.len; */
	/*@ assert \at(m->target.len, _Aw) == m->target.len; */
	/*@ assert \at(m->generation.len, _Aw) == m->generation.len; */
	/*@ assert \at(m->cookie.len, _Aw) == m->cookie.len; */
	/*@ assert wire_EnrollCookie_nown{_Aw,Here}((wire_EnrollCookie *)m); */
	/*@ assert wire_EnrollCookie_own{_Aw,Here}((wire_EnrollCookie *)m); */
	/*@ assert wire_EnrollCookie_dsame{_Aw,Here}(m); */
	/*@ assert wire_EnrollCookie_dsame{Pre,Here}(m); */
	/*@ assert wire_EnrollCookie_tsize(m) == \at(wire_EnrollCookie_tsize(m), Pre); */
	return s;
}

/*@ requires wire_EnrollCookie_valid(m) && wire_EnrollCookie_sized(m);
    requires _off + wire_EnrollCookie_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollCookie_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollCookie_nonce_size(m) - 1));
    requires wire_EnrollCookie_bufsep(m, _buf, _off, _off + wire_EnrollCookie_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollCookie_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollCookie_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollCookie_encode_nonce_at(const wire_EnrollCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollCookie_tsize_nonneg((wire_EnrollCookie *)m); */
	/*@ ghost _A0: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_EnrollCookie_valid(m) && wire_EnrollCookie_sized(m);
    requires _off + wire_EnrollCookie_sender_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollCookie_sender_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollCookie_sender_size(m) - 1));
    requires wire_EnrollCookie_bufsep(m, _buf, _off, _off + wire_EnrollCookie_sender_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollCookie_sender_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollCookie_sender_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollCookie_encode_sender_at(const wire_EnrollCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollCookie_tsize_nonneg((wire_EnrollCookie *)m); */
	/*@ ghost _A1: ; */
	if (m->sender.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->sender.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->sender.data, m->sender.len);
	}
	return _off;
}

/*@ requires wire_EnrollCookie_valid(m) && wire_EnrollCookie_sized(m);
    requires _off + wire_EnrollCookie_target_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollCookie_target_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollCookie_target_size(m) - 1));
    requires wire_EnrollCookie_bufsep(m, _buf, _off, _off + wire_EnrollCookie_target_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollCookie_target_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollCookie_target_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollCookie_encode_target_at(const wire_EnrollCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollCookie_tsize_nonneg((wire_EnrollCookie *)m); */
	/*@ ghost _A2: ; */
	if (m->target.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->target.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->target.data, m->target.len);
	}
	return _off;
}

/*@ requires wire_EnrollCookie_valid(m) && wire_EnrollCookie_sized(m);
    requires _off + wire_EnrollCookie_generation_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollCookie_generation_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollCookie_generation_size(m) - 1));
    requires wire_EnrollCookie_bufsep(m, _buf, _off, _off + wire_EnrollCookie_generation_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollCookie_generation_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollCookie_generation_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollCookie_encode_generation_at(const wire_EnrollCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollCookie_tsize_nonneg((wire_EnrollCookie *)m); */
	/*@ ghost _A3: ; */
	if (m->generation.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->generation.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->generation.data, m->generation.len);
	}
	return _off;
}

/*@ requires wire_EnrollCookie_valid(m) && wire_EnrollCookie_sized(m);
    requires _off + wire_EnrollCookie_cookie_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollCookie_cookie_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollCookie_cookie_size(m) - 1));
    requires wire_EnrollCookie_bufsep(m, _buf, _off, _off + wire_EnrollCookie_cookie_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollCookie_cookie_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollCookie_cookie_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollCookie_encode_cookie_at(const wire_EnrollCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollCookie_tsize_nonneg((wire_EnrollCookie *)m); */
	/*@ ghost _A4: ; */
	if (m->cookie.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->cookie.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->cookie.data, m->cookie.len);
	}
	return _off;
}

/*@ requires wire_EnrollCookie_valid(m) && wire_EnrollCookie_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_EnrollCookie_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_EnrollCookie_encode_at(const wire_EnrollCookie *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollCookie_tsize_nonneg((wire_EnrollCookie *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_EnrollCookie_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollCookie_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_EnrollCookie_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_EnrollCookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollCookie_sender_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollCookie_encode_sender_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_EnrollCookie_sender_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_EnrollCookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollCookie_target_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollCookie_encode_target_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_EnrollCookie_target_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_EnrollCookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollCookie_generation_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollCookie_encode_generation_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_EnrollCookie_generation_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_EnrollCookie_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollCookie_cookie_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollCookie_encode_cookie_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_EnrollCookie_cookie_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_EnrollCookie_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_EnrollCookie_valid(m) && wire_EnrollCookie_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_EnrollCookie_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_EnrollCookie_encode(const wire_EnrollCookie *m, struct gremlin_writer *w)
{
	w->offset = wire_EnrollCookie_encode_at(m, w->buf, w->offset);
}

typedef struct wire_EnrollCookie_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	nonce : 1;
		unsigned	sender : 1;
		unsigned	target : 1;
		unsigned	generation : 1;
		unsigned	cookie : 1;
	} _has;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	sender;
	struct gremlin_bytes	target;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	cookie;
} wire_EnrollCookie_reader;

/*@ predicate wire_EnrollCookie_reader_spans{L}(wire_EnrollCookie_reader *r, uint8_t *s, integer n) =
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.sender ==> gremlin_span_at((uint8_t *)r->sender.data, r->sender.len, s, n)) &&
      (r->_has.target ==> gremlin_span_at((uint8_t *)r->target.data, r->target.len, s, n)) &&
      (r->_has.generation ==> gremlin_span_at((uint8_t *)r->generation.data, r->generation.len, s, n)) &&
      (r->_has.cookie ==> gremlin_span_at((uint8_t *)r->cookie.data, r->cookie.len, s, n));
*/

/*@ predicate wire_EnrollCookie_reader_ok{L}(wire_EnrollCookie_reader *r, integer n) =
      r->src_len >= n &&
      wire_EnrollCookie_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_EnrollCookie_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_EnrollCookie_reader_init(wire_EnrollCookie_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_EnrollCookie_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_EnrollCookie_reader_spans: wire_EnrollCookie_reader_spans(r, (uint8_t *)src, len);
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
			r->sender.data = d.bytes.data;
			r->sender.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->sender.data, r->sender.len, (uint8_t *)src, len); */
			r->_has.sender = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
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
    ensures r != \null && r->_has.nonce ==> \result == r->nonce;
    ensures !(r != \null && r->_has.nonce) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollCookie_reader_get_nonce(const wire_EnrollCookie_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sender ==> \result == r->sender;
    ensures !(r != \null && r->_has.sender) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollCookie_reader_get_sender(const wire_EnrollCookie_reader *r)
{
	if (r == NULL || !r->_has.sender) return (struct gremlin_bytes){ NULL, 0 };
	return r->sender;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.target ==> \result == r->target;
    ensures !(r != \null && r->_has.target) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollCookie_reader_get_target(const wire_EnrollCookie_reader *r)
{
	if (r == NULL || !r->_has.target) return (struct gremlin_bytes){ NULL, 0 };
	return r->target;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.generation ==> \result == r->generation;
    ensures !(r != \null && r->_has.generation) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollCookie_reader_get_generation(const wire_EnrollCookie_reader *r)
{
	if (r == NULL || !r->_has.generation) return (struct gremlin_bytes){ NULL, 0 };
	return r->generation;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.cookie ==> \result == r->cookie;
    ensures !(r != \null && r->_has.cookie) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollCookie_reader_get_cookie(const wire_EnrollCookie_reader *r)
{
	if (r == NULL || !r->_has.cookie) return (struct gremlin_bytes){ NULL, 0 };
	return r->cookie;
}

typedef struct wire_EnrollPush {
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	sender;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	cookie;
	struct gremlin_bytes	tag;
	wire_SealedPart	part;
	struct gremlin_bytes	chunk;
	size_t	_size;
} wire_EnrollPush;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
wire_EnrollPush_cached_size(const wire_EnrollPush *m)
{
	return m->_size;
}

/*@ axiomatic wire_EnrollPush_tsize_ax {
    logic integer wire_EnrollPush_nonce_size{L}(wire_EnrollPush *m) =
      m->nonce.len > 0 ? 1 + varint_size(m->nonce.len) + m->nonce.len : 0;

    logic integer wire_EnrollPush_sender_size{L}(wire_EnrollPush *m) =
      m->sender.len > 0 ? 1 + varint_size(m->sender.len) + m->sender.len : 0;

    logic integer wire_EnrollPush_generation_size{L}(wire_EnrollPush *m) =
      m->generation.len > 0 ? 1 + varint_size(m->generation.len) + m->generation.len : 0;

    logic integer wire_EnrollPush_cookie_size{L}(wire_EnrollPush *m) =
      m->cookie.len > 0 ? 1 + varint_size(m->cookie.len) + m->cookie.len : 0;

    logic integer wire_EnrollPush_tag_size{L}(wire_EnrollPush *m) =
      m->tag.len > 0 ? 1 + varint_size(m->tag.len) + m->tag.len : 0;

    logic integer wire_EnrollPush_part_size{L}(wire_EnrollPush *m) =
      m->part != 0 ? 1 + varint_size(enum_wire(m->part)) : 0;

    logic integer wire_EnrollPush_chunk_size{L}(wire_EnrollPush *m) =
      m->chunk.len > 0 ? 1 + varint_size(m->chunk.len) + m->chunk.len : 0;

    logic integer wire_EnrollPush_tsize{L}(wire_EnrollPush *m) =
      wire_EnrollPush_nonce_size(m) +
      wire_EnrollPush_sender_size(m) +
      wire_EnrollPush_generation_size(m) +
      wire_EnrollPush_cookie_size(m) +
      wire_EnrollPush_tag_size(m) +
      wire_EnrollPush_part_size(m) +
      wire_EnrollPush_chunk_size(m);

    predicate wire_EnrollPush_own{L1,L2}(wire_EnrollPush *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->sender.len, L1) == \at(m->sender.len, L2) &&
      \at(m->sender.data, L1) == \at(m->sender.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->cookie.len, L1) == \at(m->cookie.len, L2) &&
      \at(m->cookie.data, L1) == \at(m->cookie.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2) &&
      \at(m->part, L1) == \at(m->part, L2) &&
      \at(m->chunk.len, L1) == \at(m->chunk.len, L2) &&
      \at(m->chunk.data, L1) == \at(m->chunk.data, L2);

    predicate wire_EnrollPush_nown{L1,L2}(wire_EnrollPush *m) =
      \at(m->nonce.len, L1) == \at(m->nonce.len, L2) &&
      \at(m->nonce.data, L1) == \at(m->nonce.data, L2) &&
      \at(m->sender.len, L1) == \at(m->sender.len, L2) &&
      \at(m->sender.data, L1) == \at(m->sender.data, L2) &&
      \at(m->generation.len, L1) == \at(m->generation.len, L2) &&
      \at(m->generation.data, L1) == \at(m->generation.data, L2) &&
      \at(m->cookie.len, L1) == \at(m->cookie.len, L2) &&
      \at(m->cookie.data, L1) == \at(m->cookie.data, L2) &&
      \at(m->tag.len, L1) == \at(m->tag.len, L2) &&
      \at(m->tag.data, L1) == \at(m->tag.data, L2) &&
      \at(m->part, L1) == \at(m->part, L2) &&
      \at(m->chunk.len, L1) == \at(m->chunk.len, L2) &&
      \at(m->chunk.data, L1) == \at(m->chunk.data, L2);

    predicate wire_EnrollPush_dsame{L1,L2}(wire_EnrollPush *m) =
      wire_EnrollPush_own{L1,L2}(m);

    predicate wire_EnrollPush_csame{L1,L2}(wire_EnrollPush *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate wire_EnrollPush_sized{L}(wire_EnrollPush *m) =
      m->_size == wire_EnrollPush_tsize(m);

    predicate wire_EnrollPush_valid{L}(wire_EnrollPush *m) =
      \valid(m) &&
      (m->nonce.len == 0 || \valid_read(m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->sender.len == 0 || \valid_read(m->sender.data + (0 .. m->sender.len - 1))) &&
      (m->generation.len == 0 || \valid_read(m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->cookie.len == 0 || \valid_read(m->cookie.data + (0 .. m->cookie.len - 1))) &&
      (m->tag.len == 0 || \valid_read(m->tag.data + (0 .. m->tag.len - 1))) &&
      (m->chunk.len == 0 || \valid_read(m->chunk.data + (0 .. m->chunk.len - 1)));

    predicate wire_EnrollPush_bufsep{L}(wire_EnrollPush *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->nonce.len == 0 || \separated(b + (lo .. hi), m->nonce.data + (0 .. m->nonce.len - 1))) &&
      (m->sender.len == 0 || \separated(b + (lo .. hi), m->sender.data + (0 .. m->sender.len - 1))) &&
      (m->generation.len == 0 || \separated(b + (lo .. hi), m->generation.data + (0 .. m->generation.len - 1))) &&
      (m->cookie.len == 0 || \separated(b + (lo .. hi), m->cookie.data + (0 .. m->cookie.len - 1))) &&
      (m->tag.len == 0 || \separated(b + (lo .. hi), m->tag.data + (0 .. m->tag.len - 1))) &&
      (m->chunk.len == 0 || \separated(b + (lo .. hi), m->chunk.data + (0 .. m->chunk.len - 1))));

    lemma wire_EnrollPush_nonce_size_frame{L1,L2}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> \at(wire_EnrollPush_nonce_size(m), L1) == \at(wire_EnrollPush_nonce_size(m), L2);

    lemma wire_EnrollPush_sender_size_frame{L1,L2}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> \at(wire_EnrollPush_sender_size(m), L1) == \at(wire_EnrollPush_sender_size(m), L2);

    lemma wire_EnrollPush_generation_size_frame{L1,L2}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> \at(wire_EnrollPush_generation_size(m), L1) == \at(wire_EnrollPush_generation_size(m), L2);

    lemma wire_EnrollPush_cookie_size_frame{L1,L2}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> \at(wire_EnrollPush_cookie_size(m), L1) == \at(wire_EnrollPush_cookie_size(m), L2);

    lemma wire_EnrollPush_tag_size_frame{L1,L2}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> \at(wire_EnrollPush_tag_size(m), L1) == \at(wire_EnrollPush_tag_size(m), L2);

    lemma wire_EnrollPush_part_size_frame{L1,L2}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> \at(wire_EnrollPush_part_size(m), L1) == \at(wire_EnrollPush_part_size(m), L2);

    lemma wire_EnrollPush_chunk_size_frame{L1,L2}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> \at(wire_EnrollPush_chunk_size(m), L1) == \at(wire_EnrollPush_chunk_size(m), L2);

    lemma wire_EnrollPush_tsize_frame{L1,L2}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> \at(wire_EnrollPush_tsize(m), L1) == \at(wire_EnrollPush_tsize(m), L2);

    lemma wire_EnrollPush_sized_frame{L1,L2}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> wire_EnrollPush_csame{L1,L2}(m) ==> wire_EnrollPush_sized{L1}(m) ==> wire_EnrollPush_sized{L2}(m);

    lemma wire_EnrollPush_dsame_trans{L1,L2,L3}: \forall wire_EnrollPush *m;
      wire_EnrollPush_dsame{L1,L2}(m) ==> wire_EnrollPush_dsame{L2,L3}(m) ==> wire_EnrollPush_dsame{L1,L3}(m);

    lemma wire_EnrollPush_bufsep_sub{L}: \forall wire_EnrollPush *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> wire_EnrollPush_bufsep(m, b, lo, hi) ==> wire_EnrollPush_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires wire_EnrollPush_valid(m);
     assigns \nothing;
     ensures wire_EnrollPush_nonce_size(m) >= 0;
     ensures wire_EnrollPush_sender_size(m) >= 0;
     ensures wire_EnrollPush_generation_size(m) >= 0;
     ensures wire_EnrollPush_cookie_size(m) >= 0;
     ensures wire_EnrollPush_tag_size(m) >= 0;
     ensures wire_EnrollPush_part_size(m) >= 0;
     ensures wire_EnrollPush_chunk_size(m) >= 0;
     ensures wire_EnrollPush_tsize(m) >= 0;
  @/
  void wire_EnrollPush_tsize_nonneg(wire_EnrollPush *m)
  {
    /@ assert wire_EnrollPush_nonce_size(m) >= 0; @/
    /@ assert wire_EnrollPush_sender_size(m) >= 0; @/
    /@ assert wire_EnrollPush_generation_size(m) >= 0; @/
    /@ assert wire_EnrollPush_cookie_size(m) >= 0; @/
    /@ assert wire_EnrollPush_tag_size(m) >= 0; @/
    /@ assert wire_EnrollPush_part_size(m) >= 0; @/
    /@ assert wire_EnrollPush_chunk_size(m) >= 0; @/
  }
*/

/*@ requires wire_EnrollPush_valid(m);
    requires wire_EnrollPush_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(wire_EnrollPush_tsize(m));
    ensures wire_EnrollPush_sized(m);
    ensures wire_EnrollPush_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
wire_EnrollPush_size(const wire_EnrollPush *m)
{
	size_t s = 0;
	/*@ ghost wire_EnrollPush_tsize_nonneg((wire_EnrollPush *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(wire_EnrollPush_nonce_size(m), Pre) <= \at(wire_EnrollPush_tsize(m), Pre); */
	if (m->nonce.len > 0) {
		s += 1
		   + gremlin_varint_size(m->nonce.len)
		   + m->nonce.len;
	}
	/*@ assert s == \at(s, _A0) + \at(wire_EnrollPush_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(wire_EnrollPush_sender_size(m), Pre) <= \at(wire_EnrollPush_tsize(m), Pre); */
	if (m->sender.len > 0) {
		s += 1
		   + gremlin_varint_size(m->sender.len)
		   + m->sender.len;
	}
	/*@ assert s == \at(s, _A1) + \at(wire_EnrollPush_sender_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(wire_EnrollPush_generation_size(m), Pre) <= \at(wire_EnrollPush_tsize(m), Pre); */
	if (m->generation.len > 0) {
		s += 1
		   + gremlin_varint_size(m->generation.len)
		   + m->generation.len;
	}
	/*@ assert s == \at(s, _A2) + \at(wire_EnrollPush_generation_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(wire_EnrollPush_cookie_size(m), Pre) <= \at(wire_EnrollPush_tsize(m), Pre); */
	if (m->cookie.len > 0) {
		s += 1
		   + gremlin_varint_size(m->cookie.len)
		   + m->cookie.len;
	}
	/*@ assert s == \at(s, _A3) + \at(wire_EnrollPush_cookie_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(wire_EnrollPush_tag_size(m), Pre) <= \at(wire_EnrollPush_tsize(m), Pre); */
	if (m->tag.len > 0) {
		s += 1
		   + gremlin_varint_size(m->tag.len)
		   + m->tag.len;
	}
	/*@ assert s == \at(s, _A4) + \at(wire_EnrollPush_tag_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(wire_EnrollPush_part_size(m), Pre) <= \at(wire_EnrollPush_tsize(m), Pre); */
	if (m->part != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->part));
	}
	/*@ assert s == \at(s, _A5) + \at(wire_EnrollPush_part_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(wire_EnrollPush_chunk_size(m), Pre) <= \at(wire_EnrollPush_tsize(m), Pre); */
	if (m->chunk.len > 0) {
		s += 1
		   + gremlin_varint_size(m->chunk.len)
		   + m->chunk.len;
	}
	/*@ assert s == \at(s, _A6) + \at(wire_EnrollPush_chunk_size(m), Pre); */
	/*@ assert s == \at(wire_EnrollPush_tsize(m), Pre); */
	/*@ assert wire_EnrollPush_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((wire_EnrollPush *)m)->_size = s;
	/*@ assert \at(m->nonce.len, _Aw) == m->nonce.len; */
	/*@ assert \at(m->sender.len, _Aw) == m->sender.len; */
	/*@ assert \at(m->generation.len, _Aw) == m->generation.len; */
	/*@ assert \at(m->cookie.len, _Aw) == m->cookie.len; */
	/*@ assert \at(m->tag.len, _Aw) == m->tag.len; */
	/*@ assert \at(m->chunk.len, _Aw) == m->chunk.len; */
	/*@ assert wire_EnrollPush_nown{_Aw,Here}((wire_EnrollPush *)m); */
	/*@ assert wire_EnrollPush_own{_Aw,Here}((wire_EnrollPush *)m); */
	/*@ assert wire_EnrollPush_dsame{_Aw,Here}(m); */
	/*@ assert wire_EnrollPush_dsame{Pre,Here}(m); */
	/*@ assert wire_EnrollPush_tsize(m) == \at(wire_EnrollPush_tsize(m), Pre); */
	return s;
}

/*@ requires wire_EnrollPush_valid(m) && wire_EnrollPush_sized(m);
    requires _off + wire_EnrollPush_nonce_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollPush_nonce_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollPush_nonce_size(m) - 1));
    requires wire_EnrollPush_bufsep(m, _buf, _off, _off + wire_EnrollPush_nonce_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollPush_nonce_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollPush_nonce_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollPush_encode_nonce_at(const wire_EnrollPush *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollPush_tsize_nonneg((wire_EnrollPush *)m); */
	/*@ ghost _A0: ; */
	if (m->nonce.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 10u);
		_off = gremlin_varint_encode_at(_buf, _off, m->nonce.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->nonce.data, m->nonce.len);
	}
	return _off;
}

/*@ requires wire_EnrollPush_valid(m) && wire_EnrollPush_sized(m);
    requires _off + wire_EnrollPush_sender_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollPush_sender_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollPush_sender_size(m) - 1));
    requires wire_EnrollPush_bufsep(m, _buf, _off, _off + wire_EnrollPush_sender_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollPush_sender_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollPush_sender_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollPush_encode_sender_at(const wire_EnrollPush *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollPush_tsize_nonneg((wire_EnrollPush *)m); */
	/*@ ghost _A1: ; */
	if (m->sender.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->sender.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->sender.data, m->sender.len);
	}
	return _off;
}

/*@ requires wire_EnrollPush_valid(m) && wire_EnrollPush_sized(m);
    requires _off + wire_EnrollPush_generation_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollPush_generation_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollPush_generation_size(m) - 1));
    requires wire_EnrollPush_bufsep(m, _buf, _off, _off + wire_EnrollPush_generation_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollPush_generation_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollPush_generation_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollPush_encode_generation_at(const wire_EnrollPush *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollPush_tsize_nonneg((wire_EnrollPush *)m); */
	/*@ ghost _A2: ; */
	if (m->generation.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->generation.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->generation.data, m->generation.len);
	}
	return _off;
}

/*@ requires wire_EnrollPush_valid(m) && wire_EnrollPush_sized(m);
    requires _off + wire_EnrollPush_cookie_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollPush_cookie_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollPush_cookie_size(m) - 1));
    requires wire_EnrollPush_bufsep(m, _buf, _off, _off + wire_EnrollPush_cookie_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollPush_cookie_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollPush_cookie_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollPush_encode_cookie_at(const wire_EnrollPush *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollPush_tsize_nonneg((wire_EnrollPush *)m); */
	/*@ ghost _A3: ; */
	if (m->cookie.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->cookie.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->cookie.data, m->cookie.len);
	}
	return _off;
}

/*@ requires wire_EnrollPush_valid(m) && wire_EnrollPush_sized(m);
    requires _off + wire_EnrollPush_tag_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollPush_tag_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollPush_tag_size(m) - 1));
    requires wire_EnrollPush_bufsep(m, _buf, _off, _off + wire_EnrollPush_tag_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollPush_tag_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollPush_tag_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollPush_encode_tag_at(const wire_EnrollPush *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollPush_tsize_nonneg((wire_EnrollPush *)m); */
	/*@ ghost _A4: ; */
	if (m->tag.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->tag.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->tag.data, m->tag.len);
	}
	return _off;
}

/*@ requires wire_EnrollPush_valid(m) && wire_EnrollPush_sized(m);
    requires _off + wire_EnrollPush_part_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollPush_part_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollPush_part_size(m) - 1));
    requires wire_EnrollPush_bufsep(m, _buf, _off, _off + wire_EnrollPush_part_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollPush_part_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollPush_part_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollPush_encode_part_at(const wire_EnrollPush *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollPush_tsize_nonneg((wire_EnrollPush *)m); */
	/*@ ghost _A5: ; */
	if (m->part != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 48u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->part));
	}
	return _off;
}

/*@ requires wire_EnrollPush_valid(m) && wire_EnrollPush_sized(m);
    requires _off + wire_EnrollPush_chunk_size(m) <= 0x7fffffffffffffff;
    requires wire_EnrollPush_chunk_size(m) == 0 || \valid(_buf + (_off .. _off + wire_EnrollPush_chunk_size(m) - 1));
    requires wire_EnrollPush_bufsep(m, _buf, _off, _off + wire_EnrollPush_chunk_size(m) - 1);
    assigns _buf[_off .. _off + wire_EnrollPush_chunk_size(m) - 1];
    ensures \result == \old(_off + wire_EnrollPush_chunk_size(m));
*/
static inline __attribute__((always_inline)) size_t
wire_EnrollPush_encode_chunk_at(const wire_EnrollPush *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollPush_tsize_nonneg((wire_EnrollPush *)m); */
	/*@ ghost _A6: ; */
	if (m->chunk.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 58u);
		_off = gremlin_varint_encode_at(_buf, _off, m->chunk.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->chunk.data, m->chunk.len);
	}
	return _off;
}

/*@ requires wire_EnrollPush_valid(m) && wire_EnrollPush_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires wire_EnrollPush_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
wire_EnrollPush_encode_at(const wire_EnrollPush *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost wire_EnrollPush_tsize_nonneg((wire_EnrollPush *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(wire_EnrollPush_nonce_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollPush_encode_nonce_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(wire_EnrollPush_nonce_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert wire_EnrollPush_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollPush_sender_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollPush_encode_sender_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(wire_EnrollPush_sender_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert wire_EnrollPush_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollPush_generation_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollPush_encode_generation_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(wire_EnrollPush_generation_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert wire_EnrollPush_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollPush_cookie_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollPush_encode_cookie_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(wire_EnrollPush_cookie_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert wire_EnrollPush_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollPush_tag_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollPush_encode_tag_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(wire_EnrollPush_tag_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert wire_EnrollPush_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollPush_part_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollPush_encode_part_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(wire_EnrollPush_part_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert wire_EnrollPush_own{Pre,Here}(m); */
	/*@ assert _off + \at(wire_EnrollPush_chunk_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = wire_EnrollPush_encode_chunk_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(wire_EnrollPush_chunk_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(wire_EnrollPush_tsize(m), Pre); */
	return _off;
}

/*@ requires wire_EnrollPush_valid(m) && wire_EnrollPush_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires wire_EnrollPush_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
wire_EnrollPush_encode(const wire_EnrollPush *m, struct gremlin_writer *w)
{
	w->offset = wire_EnrollPush_encode_at(m, w->buf, w->offset);
}

typedef struct wire_EnrollPush_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	nonce : 1;
		unsigned	sender : 1;
		unsigned	generation : 1;
		unsigned	cookie : 1;
		unsigned	tag : 1;
		unsigned	part : 1;
		unsigned	chunk : 1;
	} _has;
	struct gremlin_bytes	nonce;
	struct gremlin_bytes	sender;
	struct gremlin_bytes	generation;
	struct gremlin_bytes	cookie;
	struct gremlin_bytes	tag;
	wire_SealedPart	part;
	struct gremlin_bytes	chunk;
} wire_EnrollPush_reader;

/*@ predicate wire_EnrollPush_reader_spans{L}(wire_EnrollPush_reader *r, uint8_t *s, integer n) =
      (r->_has.nonce ==> gremlin_span_at((uint8_t *)r->nonce.data, r->nonce.len, s, n)) &&
      (r->_has.sender ==> gremlin_span_at((uint8_t *)r->sender.data, r->sender.len, s, n)) &&
      (r->_has.generation ==> gremlin_span_at((uint8_t *)r->generation.data, r->generation.len, s, n)) &&
      (r->_has.cookie ==> gremlin_span_at((uint8_t *)r->cookie.data, r->cookie.len, s, n)) &&
      (r->_has.tag ==> gremlin_span_at((uint8_t *)r->tag.data, r->tag.len, s, n)) &&
      (r->_has.chunk ==> gremlin_span_at((uint8_t *)r->chunk.data, r->chunk.len, s, n));
*/

/*@ predicate wire_EnrollPush_reader_ok{L}(wire_EnrollPush_reader *r, integer n) =
      r->src_len >= n &&
      wire_EnrollPush_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> wire_EnrollPush_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
wire_EnrollPush_reader_init(wire_EnrollPush_reader *r, const uint8_t *src, size_t len)
{
	*r = (wire_EnrollPush_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant wire_EnrollPush_reader_spans: wire_EnrollPush_reader_spans(r, (uint8_t *)src, len);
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
			r->sender.data = d.bytes.data;
			r->sender.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->sender.data, r->sender.len, (uint8_t *)src, len); */
			r->_has.sender = 1;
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
			r->cookie.data = d.bytes.data;
			r->cookie.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->cookie.data, r->cookie.len, (uint8_t *)src, len); */
			r->_has.cookie = 1;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 48u /* field 6, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->part = (wire_SealedPart)(int32_t)(uint32_t)d.value;
			r->_has.part = 1;
			continue;
		}
		if (t.value == 58u /* field 7, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->chunk.data = d.bytes.data;
			r->chunk.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->chunk.data, r->chunk.len, (uint8_t *)src, len); */
			r->_has.chunk = 1;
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
wire_EnrollPush_reader_get_nonce(const wire_EnrollPush_reader *r)
{
	if (r == NULL || !r->_has.nonce) return (struct gremlin_bytes){ NULL, 0 };
	return r->nonce;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.sender ==> \result == r->sender;
    ensures !(r != \null && r->_has.sender) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollPush_reader_get_sender(const wire_EnrollPush_reader *r)
{
	if (r == NULL || !r->_has.sender) return (struct gremlin_bytes){ NULL, 0 };
	return r->sender;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.generation ==> \result == r->generation;
    ensures !(r != \null && r->_has.generation) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollPush_reader_get_generation(const wire_EnrollPush_reader *r)
{
	if (r == NULL || !r->_has.generation) return (struct gremlin_bytes){ NULL, 0 };
	return r->generation;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.cookie ==> \result == r->cookie;
    ensures !(r != \null && r->_has.cookie) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollPush_reader_get_cookie(const wire_EnrollPush_reader *r)
{
	if (r == NULL || !r->_has.cookie) return (struct gremlin_bytes){ NULL, 0 };
	return r->cookie;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.tag ==> \result == r->tag;
    ensures !(r != \null && r->_has.tag) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollPush_reader_get_tag(const wire_EnrollPush_reader *r)
{
	if (r == NULL || !r->_has.tag) return (struct gremlin_bytes){ NULL, 0 };
	return r->tag;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.part ==> \result == r->part;
    ensures !(r != \null && r->_has.part) ==> \result == 0;
*/
static inline wire_SealedPart
wire_EnrollPush_reader_get_part(const wire_EnrollPush_reader *r)
{
	if (r == NULL || !r->_has.part) return 0;
	return r->part;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.chunk ==> \result == r->chunk;
    ensures !(r != \null && r->_has.chunk) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
wire_EnrollPush_reader_get_chunk(const wire_EnrollPush_reader *r)
{
	if (r == NULL || !r->_has.chunk) return (struct gremlin_bytes){ NULL, 0 };
	return r->chunk;
}

#endif
