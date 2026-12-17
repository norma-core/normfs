#ifndef _NORMFS_CONNECTIONS_PROTO_PB_H_
#define _NORMFS_CONNECTIONS_PROTO_PB_H_

#include <stdbool.h>
#include "gremlin.h"

typedef enum normfs_connections_Kind {
	normfs_connections_Kind_CK_UNSPECIFIED = 0,
	normfs_connections_Kind_CK_CONNECTED = 1,
	normfs_connections_Kind_CK_DISCONNECTED = 2,
	normfs_connections_Kind_CK_PATH_CHANGED = 3,
	normfs_connections_Kind_CK_UPGRADED = 4,
	normfs_connections_Kind_CK_STATUS = 5,
	normfs_connections_Kind_CK_STARTED = 6,
} normfs_connections_Kind;

typedef enum normfs_connections_Service {
	normfs_connections_Service_CS_UNSPECIFIED = 0,
	normfs_connections_Service_CS_MESH_SESSION = 1,
	normfs_connections_Service_CS_NORMFS = 2,
	normfs_connections_Service_CS_HTTP = 3,
	normfs_connections_Service_CS_WEBSOCKET = 4,
} normfs_connections_Service;

typedef enum normfs_connections_Transport {
	normfs_connections_Transport_CT_UNKNOWN = 0,
	normfs_connections_Transport_CT_TCP = 1,
	normfs_connections_Transport_CT_DIRECT_UDP = 2,
	normfs_connections_Transport_CT_RELAY_UDP = 3,
	normfs_connections_Transport_CT_RELAY_TCP = 4,
} normfs_connections_Transport;

typedef enum normfs_connections_Probe {
	normfs_connections_Probe_CP_UNSAMPLED = 0,
	normfs_connections_Probe_CP_REPLY = 1,
	normfs_connections_Probe_CP_TIMEOUT = 2,
} normfs_connections_Probe;

typedef enum normfs_connections_CloseReason {
	normfs_connections_CloseReason_CR_UNSPECIFIED = 0,
	normfs_connections_CloseReason_CR_PEER_CLOSED = 1,
	normfs_connections_CloseReason_CR_SERVER_STOPPED = 2,
	normfs_connections_CloseReason_CR_END_OF_STREAM = 3,
	normfs_connections_CloseReason_CR_IO_ERROR = 4,
	normfs_connections_CloseReason_CR_PROTOCOL_ERROR = 5,
	normfs_connections_CloseReason_CR_TIMED_OUT = 6,
	normfs_connections_CloseReason_CR_WEBSOCKET_CLOSE = 7,
} normfs_connections_CloseReason;

typedef enum normfs_connections_ClientTransport {
	normfs_connections_ClientTransport_CCT_UNKNOWN = 0,
	normfs_connections_ClientTransport_CCT_UDP = 1,
	normfs_connections_ClientTransport_CCT_TCP = 2,
	normfs_connections_ClientTransport_CCT_WEBRTC = 3,
} normfs_connections_ClientTransport;

typedef struct normfs_connections_Measurement {
	normfs_connections_Probe	probe;
	uint64_t	rtt_ms;
	uint32_t	loss_bp;
	size_t	_size;
} normfs_connections_Measurement;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
normfs_connections_Measurement_cached_size(const normfs_connections_Measurement *m)
{
	return m->_size;
}

/*@ axiomatic normfs_connections_Measurement_tsize_ax {
    logic integer normfs_connections_Measurement_probe_size{L}(normfs_connections_Measurement *m) =
      m->probe != 0 ? 1 + varint_size(enum_wire(m->probe)) : 0;

    logic integer normfs_connections_Measurement_rtt_ms_size{L}(normfs_connections_Measurement *m) =
      m->rtt_ms != 0 ? 1 + varint_size(m->rtt_ms) : 0;

    logic integer normfs_connections_Measurement_loss_bp_size{L}(normfs_connections_Measurement *m) =
      m->loss_bp != 0 ? 1 + varint_size(m->loss_bp) : 0;

    logic integer normfs_connections_Measurement_tsize{L}(normfs_connections_Measurement *m) =
      normfs_connections_Measurement_probe_size(m) +
      normfs_connections_Measurement_rtt_ms_size(m) +
      normfs_connections_Measurement_loss_bp_size(m);

    predicate normfs_connections_Measurement_own{L1,L2}(normfs_connections_Measurement *m) =
      \at(m->probe, L1) == \at(m->probe, L2) &&
      \at(m->rtt_ms, L1) == \at(m->rtt_ms, L2) &&
      \at(m->loss_bp, L1) == \at(m->loss_bp, L2);

    predicate normfs_connections_Measurement_nown{L1,L2}(normfs_connections_Measurement *m) =
      \at(m->probe, L1) == \at(m->probe, L2) &&
      \at(m->rtt_ms, L1) == \at(m->rtt_ms, L2) &&
      \at(m->loss_bp, L1) == \at(m->loss_bp, L2);

    predicate normfs_connections_Measurement_dsame{L1,L2}(normfs_connections_Measurement *m) =
      normfs_connections_Measurement_own{L1,L2}(m);

    predicate normfs_connections_Measurement_csame{L1,L2}(normfs_connections_Measurement *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate normfs_connections_Measurement_sized{L}(normfs_connections_Measurement *m) =
      m->_size == normfs_connections_Measurement_tsize(m);

    predicate normfs_connections_Measurement_valid{L}(normfs_connections_Measurement *m) =
      \valid(m);

    predicate normfs_connections_Measurement_bufsep{L}(normfs_connections_Measurement *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m));

    lemma normfs_connections_Measurement_probe_size_frame{L1,L2}: \forall normfs_connections_Measurement *m;
      normfs_connections_Measurement_dsame{L1,L2}(m) ==> \at(normfs_connections_Measurement_probe_size(m), L1) == \at(normfs_connections_Measurement_probe_size(m), L2);

    lemma normfs_connections_Measurement_rtt_ms_size_frame{L1,L2}: \forall normfs_connections_Measurement *m;
      normfs_connections_Measurement_dsame{L1,L2}(m) ==> \at(normfs_connections_Measurement_rtt_ms_size(m), L1) == \at(normfs_connections_Measurement_rtt_ms_size(m), L2);

    lemma normfs_connections_Measurement_loss_bp_size_frame{L1,L2}: \forall normfs_connections_Measurement *m;
      normfs_connections_Measurement_dsame{L1,L2}(m) ==> \at(normfs_connections_Measurement_loss_bp_size(m), L1) == \at(normfs_connections_Measurement_loss_bp_size(m), L2);

    lemma normfs_connections_Measurement_tsize_frame{L1,L2}: \forall normfs_connections_Measurement *m;
      normfs_connections_Measurement_dsame{L1,L2}(m) ==> \at(normfs_connections_Measurement_tsize(m), L1) == \at(normfs_connections_Measurement_tsize(m), L2);

    lemma normfs_connections_Measurement_sized_frame{L1,L2}: \forall normfs_connections_Measurement *m;
      normfs_connections_Measurement_dsame{L1,L2}(m) ==> normfs_connections_Measurement_csame{L1,L2}(m) ==> normfs_connections_Measurement_sized{L1}(m) ==> normfs_connections_Measurement_sized{L2}(m);

    lemma normfs_connections_Measurement_dsame_trans{L1,L2,L3}: \forall normfs_connections_Measurement *m;
      normfs_connections_Measurement_dsame{L1,L2}(m) ==> normfs_connections_Measurement_dsame{L2,L3}(m) ==> normfs_connections_Measurement_dsame{L1,L3}(m);

    lemma normfs_connections_Measurement_bufsep_sub{L}: \forall normfs_connections_Measurement *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> normfs_connections_Measurement_bufsep(m, b, lo, hi) ==> normfs_connections_Measurement_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires normfs_connections_Measurement_valid(m);
     assigns \nothing;
     ensures normfs_connections_Measurement_probe_size(m) >= 0;
     ensures normfs_connections_Measurement_rtt_ms_size(m) >= 0;
     ensures normfs_connections_Measurement_loss_bp_size(m) >= 0;
     ensures normfs_connections_Measurement_tsize(m) >= 0;
  @/
  void normfs_connections_Measurement_tsize_nonneg(normfs_connections_Measurement *m)
  {
    /@ assert normfs_connections_Measurement_probe_size(m) >= 0; @/
    /@ assert normfs_connections_Measurement_rtt_ms_size(m) >= 0; @/
    /@ assert normfs_connections_Measurement_loss_bp_size(m) >= 0; @/
  }
*/

/*@ requires normfs_connections_Measurement_valid(m);
    requires normfs_connections_Measurement_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(normfs_connections_Measurement_tsize(m));
    ensures normfs_connections_Measurement_sized(m);
    ensures normfs_connections_Measurement_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
normfs_connections_Measurement_size(const normfs_connections_Measurement *m)
{
	size_t s = 0;
	/*@ ghost normfs_connections_Measurement_tsize_nonneg((normfs_connections_Measurement *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(normfs_connections_Measurement_probe_size(m), Pre) <= \at(normfs_connections_Measurement_tsize(m), Pre); */
	if (m->probe != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->probe));
	}
	/*@ assert s == \at(s, _A0) + \at(normfs_connections_Measurement_probe_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(normfs_connections_Measurement_rtt_ms_size(m), Pre) <= \at(normfs_connections_Measurement_tsize(m), Pre); */
	if (m->rtt_ms != 0) {
		s += 1
		   + gremlin_varint_size(m->rtt_ms);
	}
	/*@ assert s == \at(s, _A1) + \at(normfs_connections_Measurement_rtt_ms_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(normfs_connections_Measurement_loss_bp_size(m), Pre) <= \at(normfs_connections_Measurement_tsize(m), Pre); */
	if (m->loss_bp != 0) {
		s += 1 + gremlin_varint32_size(m->loss_bp);
	}
	/*@ assert s == \at(s, _A2) + \at(normfs_connections_Measurement_loss_bp_size(m), Pre); */
	/*@ assert s == \at(normfs_connections_Measurement_tsize(m), Pre); */
	/*@ assert normfs_connections_Measurement_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((normfs_connections_Measurement *)m)->_size = s;
	/*@ assert \at(m->rtt_ms, _Aw) == m->rtt_ms; */
	/*@ assert normfs_connections_Measurement_nown{_Aw,Here}((normfs_connections_Measurement *)m); */
	/*@ assert normfs_connections_Measurement_own{_Aw,Here}((normfs_connections_Measurement *)m); */
	/*@ assert normfs_connections_Measurement_dsame{_Aw,Here}(m); */
	/*@ assert normfs_connections_Measurement_dsame{Pre,Here}(m); */
	/*@ assert normfs_connections_Measurement_tsize(m) == \at(normfs_connections_Measurement_tsize(m), Pre); */
	return s;
}

/*@ requires normfs_connections_Measurement_valid(m) && normfs_connections_Measurement_sized(m);
    requires _off + normfs_connections_Measurement_probe_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Measurement_probe_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Measurement_probe_size(m) - 1));
    requires normfs_connections_Measurement_bufsep(m, _buf, _off, _off + normfs_connections_Measurement_probe_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Measurement_probe_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Measurement_probe_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Measurement_encode_probe_at(const normfs_connections_Measurement *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Measurement_tsize_nonneg((normfs_connections_Measurement *)m); */
	/*@ ghost _A0: ; */
	if (m->probe != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->probe));
	}
	return _off;
}

/*@ requires normfs_connections_Measurement_valid(m) && normfs_connections_Measurement_sized(m);
    requires _off + normfs_connections_Measurement_rtt_ms_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Measurement_rtt_ms_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Measurement_rtt_ms_size(m) - 1));
    requires normfs_connections_Measurement_bufsep(m, _buf, _off, _off + normfs_connections_Measurement_rtt_ms_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Measurement_rtt_ms_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Measurement_rtt_ms_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Measurement_encode_rtt_ms_at(const normfs_connections_Measurement *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Measurement_tsize_nonneg((normfs_connections_Measurement *)m); */
	/*@ ghost _A1: ; */
	if (m->rtt_ms != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint_encode_at(_buf, _off, m->rtt_ms);
	}
	return _off;
}

/*@ requires normfs_connections_Measurement_valid(m) && normfs_connections_Measurement_sized(m);
    requires _off + normfs_connections_Measurement_loss_bp_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Measurement_loss_bp_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Measurement_loss_bp_size(m) - 1));
    requires normfs_connections_Measurement_bufsep(m, _buf, _off, _off + normfs_connections_Measurement_loss_bp_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Measurement_loss_bp_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Measurement_loss_bp_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Measurement_encode_loss_bp_at(const normfs_connections_Measurement *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Measurement_tsize_nonneg((normfs_connections_Measurement *)m); */
	/*@ ghost _A2: ; */
	if (m->loss_bp != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->loss_bp);
	}
	return _off;
}

/*@ requires normfs_connections_Measurement_valid(m) && normfs_connections_Measurement_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires normfs_connections_Measurement_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
normfs_connections_Measurement_encode_at(const normfs_connections_Measurement *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Measurement_tsize_nonneg((normfs_connections_Measurement *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(normfs_connections_Measurement_probe_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Measurement_encode_probe_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(normfs_connections_Measurement_probe_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert normfs_connections_Measurement_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Measurement_rtt_ms_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Measurement_encode_rtt_ms_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(normfs_connections_Measurement_rtt_ms_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert normfs_connections_Measurement_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Measurement_loss_bp_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Measurement_encode_loss_bp_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(normfs_connections_Measurement_loss_bp_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(normfs_connections_Measurement_tsize(m), Pre); */
	return _off;
}

/*@ requires normfs_connections_Measurement_valid(m) && normfs_connections_Measurement_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires normfs_connections_Measurement_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
normfs_connections_Measurement_encode(const normfs_connections_Measurement *m, struct gremlin_writer *w)
{
	w->offset = normfs_connections_Measurement_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_connections_Measurement_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	probe : 1;
		unsigned	rtt_ms : 1;
		unsigned	loss_bp : 1;
	} _has;
	normfs_connections_Probe	probe;
	uint64_t	rtt_ms;
	uint32_t	loss_bp;
} normfs_connections_Measurement_reader;

/*@ predicate normfs_connections_Measurement_reader_ok{L}(normfs_connections_Measurement_reader *r, integer n) =
      r->src_len >= n;
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_connections_Measurement_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_connections_Measurement_reader_init(normfs_connections_Measurement_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_connections_Measurement_reader){ .src = src, .src_len = len };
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
		if (t.value == 8u /* field 1, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->probe = (normfs_connections_Probe)(int32_t)(uint32_t)d.value;
			r->_has.probe = 1;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->rtt_ms = d.value;
			r->_has.rtt_ms = true;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->loss_bp = d.value;
			r->_has.loss_bp = true;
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
    ensures r != \null && r->_has.probe ==> \result == r->probe;
    ensures !(r != \null && r->_has.probe) ==> \result == 0;
*/
static inline normfs_connections_Probe
normfs_connections_Measurement_reader_get_probe(const normfs_connections_Measurement_reader *r)
{
	if (r == NULL || !r->_has.probe) return 0;
	return r->probe;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.rtt_ms ==> \result == r->rtt_ms;
    ensures !(r != \null && r->_has.rtt_ms) ==> \result == 0;
*/
static inline uint64_t
normfs_connections_Measurement_reader_get_rtt_ms(const normfs_connections_Measurement_reader *r)
{
	if (r == NULL || !r->_has.rtt_ms) return 0;
	return r->rtt_ms;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.loss_bp ==> \result == r->loss_bp;
    ensures !(r != \null && r->_has.loss_bp) ==> \result == 0;
*/
static inline uint32_t
normfs_connections_Measurement_reader_get_loss_bp(const normfs_connections_Measurement_reader *r)
{
	if (r == NULL || !r->_has.loss_bp) return 0;
	return r->loss_bp;
}

typedef struct normfs_connections_Path {
	normfs_connections_Transport	transport;
	struct gremlin_bytes	remote;
	struct gremlin_bytes	local;
	struct gremlin_bytes	peer_id;
	struct gremlin_bytes	local_id;
	struct gremlin_bytes	via;
	uint32_t	tcp_mask;
	normfs_connections_ClientTransport	client_transport;
	size_t	_size;
} normfs_connections_Path;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
normfs_connections_Path_cached_size(const normfs_connections_Path *m)
{
	return m->_size;
}

/*@ axiomatic normfs_connections_Measurement_avoid_normfs_connections_Path_ax {
    predicate normfs_connections_Measurement_avoid_normfs_connections_Path{L}(normfs_connections_Measurement *m, normfs_connections_Path *p) =
      \separated(p, m);
  }
*/

/*@ axiomatic normfs_connections_Path_navoid_normfs_connections_Measurement_ax {
    predicate normfs_connections_Path_navoid_normfs_connections_Measurement{L}(normfs_connections_Path *m, normfs_connections_Measurement *t) =
      normfs_connections_Measurement_avoid_normfs_connections_Path(t, m);
  }
*/

/*@ axiomatic normfs_connections_Path_tsize_ax {
    logic integer normfs_connections_Path_transport_size{L}(normfs_connections_Path *m) =
      m->transport != 0 ? 1 + varint_size(enum_wire(m->transport)) : 0;

    logic integer normfs_connections_Path_remote_size{L}(normfs_connections_Path *m) =
      m->remote.len > 0 ? 1 + varint_size(m->remote.len) + m->remote.len : 0;

    logic integer normfs_connections_Path_local_size{L}(normfs_connections_Path *m) =
      m->local.len > 0 ? 1 + varint_size(m->local.len) + m->local.len : 0;

    logic integer normfs_connections_Path_peer_id_size{L}(normfs_connections_Path *m) =
      m->peer_id.len > 0 ? 1 + varint_size(m->peer_id.len) + m->peer_id.len : 0;

    logic integer normfs_connections_Path_local_id_size{L}(normfs_connections_Path *m) =
      m->local_id.len > 0 ? 1 + varint_size(m->local_id.len) + m->local_id.len : 0;

    logic integer normfs_connections_Path_via_size{L}(normfs_connections_Path *m) =
      m->via.len > 0 ? 1 + varint_size(m->via.len) + m->via.len : 0;

    logic integer normfs_connections_Path_tcp_mask_size{L}(normfs_connections_Path *m) =
      m->tcp_mask != 0 ? 1 + varint_size(m->tcp_mask) : 0;

    logic integer normfs_connections_Path_client_transport_size{L}(normfs_connections_Path *m) =
      m->client_transport != 0 ? 1 + varint_size(enum_wire(m->client_transport)) : 0;

    logic integer normfs_connections_Path_tsize{L}(normfs_connections_Path *m) =
      normfs_connections_Path_transport_size(m) +
      normfs_connections_Path_remote_size(m) +
      normfs_connections_Path_local_size(m) +
      normfs_connections_Path_peer_id_size(m) +
      normfs_connections_Path_local_id_size(m) +
      normfs_connections_Path_via_size(m) +
      normfs_connections_Path_tcp_mask_size(m) +
      normfs_connections_Path_client_transport_size(m);

    predicate normfs_connections_Path_own{L1,L2}(normfs_connections_Path *m) =
      \at(m->transport, L1) == \at(m->transport, L2) &&
      \at(m->remote.len, L1) == \at(m->remote.len, L2) &&
      \at(m->remote.data, L1) == \at(m->remote.data, L2) &&
      \at(m->local.len, L1) == \at(m->local.len, L2) &&
      \at(m->local.data, L1) == \at(m->local.data, L2) &&
      \at(m->peer_id.len, L1) == \at(m->peer_id.len, L2) &&
      \at(m->peer_id.data, L1) == \at(m->peer_id.data, L2) &&
      \at(m->local_id.len, L1) == \at(m->local_id.len, L2) &&
      \at(m->local_id.data, L1) == \at(m->local_id.data, L2) &&
      \at(m->via.len, L1) == \at(m->via.len, L2) &&
      \at(m->via.data, L1) == \at(m->via.data, L2) &&
      \at(m->tcp_mask, L1) == \at(m->tcp_mask, L2) &&
      \at(m->client_transport, L1) == \at(m->client_transport, L2);

    predicate normfs_connections_Path_nown{L1,L2}(normfs_connections_Path *m) =
      \at(m->transport, L1) == \at(m->transport, L2) &&
      \at(m->remote.len, L1) == \at(m->remote.len, L2) &&
      \at(m->remote.data, L1) == \at(m->remote.data, L2) &&
      \at(m->local.len, L1) == \at(m->local.len, L2) &&
      \at(m->local.data, L1) == \at(m->local.data, L2) &&
      \at(m->peer_id.len, L1) == \at(m->peer_id.len, L2) &&
      \at(m->peer_id.data, L1) == \at(m->peer_id.data, L2) &&
      \at(m->local_id.len, L1) == \at(m->local_id.len, L2) &&
      \at(m->local_id.data, L1) == \at(m->local_id.data, L2) &&
      \at(m->via.len, L1) == \at(m->via.len, L2) &&
      \at(m->via.data, L1) == \at(m->via.data, L2) &&
      \at(m->tcp_mask, L1) == \at(m->tcp_mask, L2) &&
      \at(m->client_transport, L1) == \at(m->client_transport, L2);

    predicate normfs_connections_Path_dsame{L1,L2}(normfs_connections_Path *m) =
      normfs_connections_Path_own{L1,L2}(m);

    predicate normfs_connections_Path_csame{L1,L2}(normfs_connections_Path *m) =
      \at(m->_size, L1) == \at(m->_size, L2);

    predicate normfs_connections_Path_sized{L}(normfs_connections_Path *m) =
      m->_size == normfs_connections_Path_tsize(m);

    predicate normfs_connections_Path_valid{L}(normfs_connections_Path *m) =
      \valid(m) &&
      (m->remote.len == 0 || \valid_read(m->remote.data + (0 .. m->remote.len - 1))) &&
      (m->local.len == 0 || \valid_read(m->local.data + (0 .. m->local.len - 1))) &&
      (m->peer_id.len == 0 || \valid_read(m->peer_id.data + (0 .. m->peer_id.len - 1))) &&
      (m->local_id.len == 0 || \valid_read(m->local_id.data + (0 .. m->local_id.len - 1))) &&
      (m->via.len == 0 || \valid_read(m->via.data + (0 .. m->via.len - 1)));

    predicate normfs_connections_Path_bufsep{L}(normfs_connections_Path *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->remote.len == 0 || \separated(b + (lo .. hi), m->remote.data + (0 .. m->remote.len - 1))) &&
      (m->local.len == 0 || \separated(b + (lo .. hi), m->local.data + (0 .. m->local.len - 1))) &&
      (m->peer_id.len == 0 || \separated(b + (lo .. hi), m->peer_id.data + (0 .. m->peer_id.len - 1))) &&
      (m->local_id.len == 0 || \separated(b + (lo .. hi), m->local_id.data + (0 .. m->local_id.len - 1))) &&
      (m->via.len == 0 || \separated(b + (lo .. hi), m->via.data + (0 .. m->via.len - 1))));

    lemma normfs_connections_Path_transport_size_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> \at(normfs_connections_Path_transport_size(m), L1) == \at(normfs_connections_Path_transport_size(m), L2);

    lemma normfs_connections_Path_remote_size_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> \at(normfs_connections_Path_remote_size(m), L1) == \at(normfs_connections_Path_remote_size(m), L2);

    lemma normfs_connections_Path_local_size_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> \at(normfs_connections_Path_local_size(m), L1) == \at(normfs_connections_Path_local_size(m), L2);

    lemma normfs_connections_Path_peer_id_size_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> \at(normfs_connections_Path_peer_id_size(m), L1) == \at(normfs_connections_Path_peer_id_size(m), L2);

    lemma normfs_connections_Path_local_id_size_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> \at(normfs_connections_Path_local_id_size(m), L1) == \at(normfs_connections_Path_local_id_size(m), L2);

    lemma normfs_connections_Path_via_size_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> \at(normfs_connections_Path_via_size(m), L1) == \at(normfs_connections_Path_via_size(m), L2);

    lemma normfs_connections_Path_tcp_mask_size_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> \at(normfs_connections_Path_tcp_mask_size(m), L1) == \at(normfs_connections_Path_tcp_mask_size(m), L2);

    lemma normfs_connections_Path_client_transport_size_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> \at(normfs_connections_Path_client_transport_size(m), L1) == \at(normfs_connections_Path_client_transport_size(m), L2);

    lemma normfs_connections_Path_tsize_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> \at(normfs_connections_Path_tsize(m), L1) == \at(normfs_connections_Path_tsize(m), L2);

    lemma normfs_connections_Path_sized_frame{L1,L2}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> normfs_connections_Path_csame{L1,L2}(m) ==> normfs_connections_Path_sized{L1}(m) ==> normfs_connections_Path_sized{L2}(m);

    lemma normfs_connections_Path_dsame_trans{L1,L2,L3}: \forall normfs_connections_Path *m;
      normfs_connections_Path_dsame{L1,L2}(m) ==> normfs_connections_Path_dsame{L2,L3}(m) ==> normfs_connections_Path_dsame{L1,L3}(m);

    lemma normfs_connections_Path_bufsep_sub{L}: \forall normfs_connections_Path *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> normfs_connections_Path_bufsep(m, b, lo, hi) ==> normfs_connections_Path_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires normfs_connections_Path_valid(m);
     assigns \nothing;
     ensures normfs_connections_Path_transport_size(m) >= 0;
     ensures normfs_connections_Path_remote_size(m) >= 0;
     ensures normfs_connections_Path_local_size(m) >= 0;
     ensures normfs_connections_Path_peer_id_size(m) >= 0;
     ensures normfs_connections_Path_local_id_size(m) >= 0;
     ensures normfs_connections_Path_via_size(m) >= 0;
     ensures normfs_connections_Path_tcp_mask_size(m) >= 0;
     ensures normfs_connections_Path_client_transport_size(m) >= 0;
     ensures normfs_connections_Path_tsize(m) >= 0;
  @/
  void normfs_connections_Path_tsize_nonneg(normfs_connections_Path *m)
  {
    /@ assert normfs_connections_Path_transport_size(m) >= 0; @/
    /@ assert normfs_connections_Path_remote_size(m) >= 0; @/
    /@ assert normfs_connections_Path_local_size(m) >= 0; @/
    /@ assert normfs_connections_Path_peer_id_size(m) >= 0; @/
    /@ assert normfs_connections_Path_local_id_size(m) >= 0; @/
    /@ assert normfs_connections_Path_via_size(m) >= 0; @/
    /@ assert normfs_connections_Path_tcp_mask_size(m) >= 0; @/
    /@ assert normfs_connections_Path_client_transport_size(m) >= 0; @/
  }
*/

/*@ requires normfs_connections_Path_valid(m);
    requires normfs_connections_Path_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size;
    ensures \result == \old(normfs_connections_Path_tsize(m));
    ensures normfs_connections_Path_sized(m);
    ensures normfs_connections_Path_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
normfs_connections_Path_size(const normfs_connections_Path *m)
{
	size_t s = 0;
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A0: ; */
	/*@ assert s + \at(normfs_connections_Path_transport_size(m), Pre) <= \at(normfs_connections_Path_tsize(m), Pre); */
	if (m->transport != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->transport));
	}
	/*@ assert s == \at(s, _A0) + \at(normfs_connections_Path_transport_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(normfs_connections_Path_remote_size(m), Pre) <= \at(normfs_connections_Path_tsize(m), Pre); */
	if (m->remote.len > 0) {
		s += 1
		   + gremlin_varint_size(m->remote.len)
		   + m->remote.len;
	}
	/*@ assert s == \at(s, _A1) + \at(normfs_connections_Path_remote_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(normfs_connections_Path_local_size(m), Pre) <= \at(normfs_connections_Path_tsize(m), Pre); */
	if (m->local.len > 0) {
		s += 1
		   + gremlin_varint_size(m->local.len)
		   + m->local.len;
	}
	/*@ assert s == \at(s, _A2) + \at(normfs_connections_Path_local_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(normfs_connections_Path_peer_id_size(m), Pre) <= \at(normfs_connections_Path_tsize(m), Pre); */
	if (m->peer_id.len > 0) {
		s += 1
		   + gremlin_varint_size(m->peer_id.len)
		   + m->peer_id.len;
	}
	/*@ assert s == \at(s, _A3) + \at(normfs_connections_Path_peer_id_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(normfs_connections_Path_local_id_size(m), Pre) <= \at(normfs_connections_Path_tsize(m), Pre); */
	if (m->local_id.len > 0) {
		s += 1
		   + gremlin_varint_size(m->local_id.len)
		   + m->local_id.len;
	}
	/*@ assert s == \at(s, _A4) + \at(normfs_connections_Path_local_id_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(normfs_connections_Path_via_size(m), Pre) <= \at(normfs_connections_Path_tsize(m), Pre); */
	if (m->via.len > 0) {
		s += 1
		   + gremlin_varint_size(m->via.len)
		   + m->via.len;
	}
	/*@ assert s == \at(s, _A5) + \at(normfs_connections_Path_via_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(normfs_connections_Path_tcp_mask_size(m), Pre) <= \at(normfs_connections_Path_tsize(m), Pre); */
	if (m->tcp_mask != 0) {
		s += 1 + gremlin_varint32_size(m->tcp_mask);
	}
	/*@ assert s == \at(s, _A6) + \at(normfs_connections_Path_tcp_mask_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert s + \at(normfs_connections_Path_client_transport_size(m), Pre) <= \at(normfs_connections_Path_tsize(m), Pre); */
	if (m->client_transport != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->client_transport));
	}
	/*@ assert s == \at(s, _A7) + \at(normfs_connections_Path_client_transport_size(m), Pre); */
	/*@ assert s == \at(normfs_connections_Path_tsize(m), Pre); */
	/*@ assert normfs_connections_Path_dsame{Pre,Here}(m); */
	/*@ ghost _Aw: ; */
	((normfs_connections_Path *)m)->_size = s;
	/*@ assert \at(m->remote.len, _Aw) == m->remote.len; */
	/*@ assert \at(m->local.len, _Aw) == m->local.len; */
	/*@ assert \at(m->peer_id.len, _Aw) == m->peer_id.len; */
	/*@ assert \at(m->local_id.len, _Aw) == m->local_id.len; */
	/*@ assert \at(m->via.len, _Aw) == m->via.len; */
	/*@ assert normfs_connections_Path_nown{_Aw,Here}((normfs_connections_Path *)m); */
	/*@ assert normfs_connections_Path_own{_Aw,Here}((normfs_connections_Path *)m); */
	/*@ assert normfs_connections_Path_dsame{_Aw,Here}(m); */
	/*@ assert normfs_connections_Path_dsame{Pre,Here}(m); */
	/*@ assert normfs_connections_Path_tsize(m) == \at(normfs_connections_Path_tsize(m), Pre); */
	return s;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires _off + normfs_connections_Path_transport_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Path_transport_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Path_transport_size(m) - 1));
    requires normfs_connections_Path_bufsep(m, _buf, _off, _off + normfs_connections_Path_transport_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Path_transport_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Path_transport_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Path_encode_transport_at(const normfs_connections_Path *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A0: ; */
	if (m->transport != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->transport));
	}
	return _off;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires _off + normfs_connections_Path_remote_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Path_remote_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Path_remote_size(m) - 1));
    requires normfs_connections_Path_bufsep(m, _buf, _off, _off + normfs_connections_Path_remote_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Path_remote_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Path_remote_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Path_encode_remote_at(const normfs_connections_Path *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A1: ; */
	if (m->remote.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 18u);
		_off = gremlin_varint_encode_at(_buf, _off, m->remote.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->remote.data, m->remote.len);
	}
	return _off;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires _off + normfs_connections_Path_local_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Path_local_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Path_local_size(m) - 1));
    requires normfs_connections_Path_bufsep(m, _buf, _off, _off + normfs_connections_Path_local_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Path_local_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Path_local_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Path_encode_local_at(const normfs_connections_Path *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A2: ; */
	if (m->local.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 26u);
		_off = gremlin_varint_encode_at(_buf, _off, m->local.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->local.data, m->local.len);
	}
	return _off;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires _off + normfs_connections_Path_peer_id_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Path_peer_id_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Path_peer_id_size(m) - 1));
    requires normfs_connections_Path_bufsep(m, _buf, _off, _off + normfs_connections_Path_peer_id_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Path_peer_id_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Path_peer_id_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Path_encode_peer_id_at(const normfs_connections_Path *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A3: ; */
	if (m->peer_id.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 34u);
		_off = gremlin_varint_encode_at(_buf, _off, m->peer_id.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->peer_id.data, m->peer_id.len);
	}
	return _off;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires _off + normfs_connections_Path_local_id_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Path_local_id_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Path_local_id_size(m) - 1));
    requires normfs_connections_Path_bufsep(m, _buf, _off, _off + normfs_connections_Path_local_id_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Path_local_id_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Path_local_id_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Path_encode_local_id_at(const normfs_connections_Path *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A4: ; */
	if (m->local_id.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 42u);
		_off = gremlin_varint_encode_at(_buf, _off, m->local_id.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->local_id.data, m->local_id.len);
	}
	return _off;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires _off + normfs_connections_Path_via_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Path_via_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Path_via_size(m) - 1));
    requires normfs_connections_Path_bufsep(m, _buf, _off, _off + normfs_connections_Path_via_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Path_via_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Path_via_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Path_encode_via_at(const normfs_connections_Path *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A5: ; */
	if (m->via.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 50u);
		_off = gremlin_varint_encode_at(_buf, _off, m->via.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->via.data, m->via.len);
	}
	return _off;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires _off + normfs_connections_Path_tcp_mask_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Path_tcp_mask_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Path_tcp_mask_size(m) - 1));
    requires normfs_connections_Path_bufsep(m, _buf, _off, _off + normfs_connections_Path_tcp_mask_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Path_tcp_mask_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Path_tcp_mask_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Path_encode_tcp_mask_at(const normfs_connections_Path *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A6: ; */
	if (m->tcp_mask != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 56u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->tcp_mask);
	}
	return _off;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires _off + normfs_connections_Path_client_transport_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Path_client_transport_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Path_client_transport_size(m) - 1));
    requires normfs_connections_Path_bufsep(m, _buf, _off, _off + normfs_connections_Path_client_transport_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Path_client_transport_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Path_client_transport_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Path_encode_client_transport_at(const normfs_connections_Path *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A7: ; */
	if (m->client_transport != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 64u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->client_transport));
	}
	return _off;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires normfs_connections_Path_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
normfs_connections_Path_encode_at(const normfs_connections_Path *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m); */
	/*@ ghost _A0: ; */
	/*@ assert _off + \at(normfs_connections_Path_transport_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Path_encode_transport_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(normfs_connections_Path_transport_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert normfs_connections_Path_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Path_remote_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Path_encode_remote_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(normfs_connections_Path_remote_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert normfs_connections_Path_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Path_local_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Path_encode_local_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(normfs_connections_Path_local_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert normfs_connections_Path_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Path_peer_id_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Path_encode_peer_id_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(normfs_connections_Path_peer_id_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert normfs_connections_Path_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Path_local_id_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Path_encode_local_id_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(normfs_connections_Path_local_id_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert normfs_connections_Path_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Path_via_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Path_encode_via_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(normfs_connections_Path_via_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert normfs_connections_Path_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Path_tcp_mask_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Path_encode_tcp_mask_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(normfs_connections_Path_tcp_mask_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert normfs_connections_Path_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Path_client_transport_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Path_encode_client_transport_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A7) + \at(normfs_connections_Path_client_transport_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(normfs_connections_Path_tsize(m), Pre); */
	return _off;
}

/*@ requires normfs_connections_Path_valid(m) && normfs_connections_Path_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires normfs_connections_Path_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
normfs_connections_Path_encode(const normfs_connections_Path *m, struct gremlin_writer *w)
{
	w->offset = normfs_connections_Path_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_connections_Path_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	transport : 1;
		unsigned	remote : 1;
		unsigned	local : 1;
		unsigned	peer_id : 1;
		unsigned	local_id : 1;
		unsigned	via : 1;
		unsigned	tcp_mask : 1;
		unsigned	client_transport : 1;
	} _has;
	normfs_connections_Transport	transport;
	struct gremlin_bytes	remote;
	struct gremlin_bytes	local;
	struct gremlin_bytes	peer_id;
	struct gremlin_bytes	local_id;
	struct gremlin_bytes	via;
	uint32_t	tcp_mask;
	normfs_connections_ClientTransport	client_transport;
} normfs_connections_Path_reader;

/*@ predicate normfs_connections_Path_reader_spans{L}(normfs_connections_Path_reader *r, uint8_t *s, integer n) =
      (r->_has.remote ==> gremlin_span_at((uint8_t *)r->remote.data, r->remote.len, s, n)) &&
      (r->_has.local ==> gremlin_span_at((uint8_t *)r->local.data, r->local.len, s, n)) &&
      (r->_has.peer_id ==> gremlin_span_at((uint8_t *)r->peer_id.data, r->peer_id.len, s, n)) &&
      (r->_has.local_id ==> gremlin_span_at((uint8_t *)r->local_id.data, r->local_id.len, s, n)) &&
      (r->_has.via ==> gremlin_span_at((uint8_t *)r->via.data, r->via.len, s, n));
*/

/*@ predicate normfs_connections_Path_reader_ok{L}(normfs_connections_Path_reader *r, integer n) =
      r->src_len >= n &&
      normfs_connections_Path_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_connections_Path_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_connections_Path_reader_init(normfs_connections_Path_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_connections_Path_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_connections_Path_reader_spans: normfs_connections_Path_reader_spans(r, (uint8_t *)src, len);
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
			r->transport = (normfs_connections_Transport)(int32_t)(uint32_t)d.value;
			r->_has.transport = 1;
			continue;
		}
		if (t.value == 18u /* field 2, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->remote.data = d.bytes.data;
			r->remote.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->remote.data, r->remote.len, (uint8_t *)src, len); */
			r->_has.remote = 1;
			continue;
		}
		if (t.value == 26u /* field 3, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->local.data = d.bytes.data;
			r->local.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->local.data, r->local.len, (uint8_t *)src, len); */
			r->_has.local = 1;
			continue;
		}
		if (t.value == 34u /* field 4, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->peer_id.data = d.bytes.data;
			r->peer_id.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->peer_id.data, r->peer_id.len, (uint8_t *)src, len); */
			r->_has.peer_id = 1;
			continue;
		}
		if (t.value == 42u /* field 5, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->local_id.data = d.bytes.data;
			r->local_id.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->local_id.data, r->local_id.len, (uint8_t *)src, len); */
			r->_has.local_id = 1;
			continue;
		}
		if (t.value == 50u /* field 6, GREMLIN_WIRE_LEN_PREFIX */) {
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
		if (t.value == 56u /* field 7, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->tcp_mask = d.value;
			r->_has.tcp_mask = true;
			continue;
		}
		if (t.value == 64u /* field 8, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->client_transport = (normfs_connections_ClientTransport)(int32_t)(uint32_t)d.value;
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
    ensures r != \null && r->_has.transport ==> \result == r->transport;
    ensures !(r != \null && r->_has.transport) ==> \result == 0;
*/
static inline normfs_connections_Transport
normfs_connections_Path_reader_get_transport(const normfs_connections_Path_reader *r)
{
	if (r == NULL || !r->_has.transport) return 0;
	return r->transport;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.remote ==> \result == r->remote;
    ensures !(r != \null && r->_has.remote) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_connections_Path_reader_get_remote(const normfs_connections_Path_reader *r)
{
	if (r == NULL || !r->_has.remote) return (struct gremlin_bytes){ NULL, 0 };
	return r->remote;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.local ==> \result == r->local;
    ensures !(r != \null && r->_has.local) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_connections_Path_reader_get_local(const normfs_connections_Path_reader *r)
{
	if (r == NULL || !r->_has.local) return (struct gremlin_bytes){ NULL, 0 };
	return r->local;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.peer_id ==> \result == r->peer_id;
    ensures !(r != \null && r->_has.peer_id) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_connections_Path_reader_get_peer_id(const normfs_connections_Path_reader *r)
{
	if (r == NULL || !r->_has.peer_id) return (struct gremlin_bytes){ NULL, 0 };
	return r->peer_id;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.local_id ==> \result == r->local_id;
    ensures !(r != \null && r->_has.local_id) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_connections_Path_reader_get_local_id(const normfs_connections_Path_reader *r)
{
	if (r == NULL || !r->_has.local_id) return (struct gremlin_bytes){ NULL, 0 };
	return r->local_id;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.via ==> \result == r->via;
    ensures !(r != \null && r->_has.via) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_connections_Path_reader_get_via(const normfs_connections_Path_reader *r)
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
normfs_connections_Path_reader_get_tcp_mask(const normfs_connections_Path_reader *r)
{
	if (r == NULL || !r->_has.tcp_mask) return 0;
	return r->tcp_mask;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.client_transport ==> \result == r->client_transport;
    ensures !(r != \null && r->_has.client_transport) ==> \result == 0;
*/
static inline normfs_connections_ClientTransport
normfs_connections_Path_reader_get_client_transport(const normfs_connections_Path_reader *r)
{
	if (r == NULL || !r->_has.client_transport) return 0;
	return r->client_transport;
}

typedef struct normfs_connections_Event {
	uint64_t	monotonic_stamp_ns;
	uint64_t	local_stamp_ns;
	uint64_t	app_start_id;
	normfs_connections_Kind	kind;
	struct gremlin_bytes	connection_id;
	uint64_t	duration_ns;
	normfs_connections_Service	service;
	uint64_t	stream_id;
	uint32_t	virtual_port;
	const normfs_connections_Path *	path;
	const normfs_connections_Measurement *	measurement;
	normfs_connections_CloseReason	close_reason;
	uint32_t	peer_code;
	uint32_t	active_count;
	struct gremlin_bytes	startup_offset;
	size_t	_size;
} normfs_connections_Event;

/*@ requires \valid_read(m);
    assigns \nothing;
    ensures \result == m->_size;
*/
static inline size_t
normfs_connections_Event_cached_size(const normfs_connections_Event *m)
{
	return m->_size;
}

/*@ axiomatic normfs_connections_Measurement_avoid_normfs_connections_Event_ax {
    predicate normfs_connections_Measurement_avoid_normfs_connections_Event{L}(normfs_connections_Measurement *m, normfs_connections_Event *p) =
      \separated(p, m);
  }
*/

/*@ axiomatic normfs_connections_Path_avoid_normfs_connections_Event_ax {
    predicate normfs_connections_Path_avoid_normfs_connections_Event{L}(normfs_connections_Path *m, normfs_connections_Event *p) =
      \separated(p, m);
  }
*/

/*@ axiomatic normfs_connections_Event_tsize_ax {
    logic integer normfs_connections_Event_monotonic_stamp_ns_size{L}(normfs_connections_Event *m) =
      m->monotonic_stamp_ns != 0 ? 1 + varint_size(m->monotonic_stamp_ns) : 0;

    logic integer normfs_connections_Event_local_stamp_ns_size{L}(normfs_connections_Event *m) =
      m->local_stamp_ns != 0 ? 1 + varint_size(m->local_stamp_ns) : 0;

    logic integer normfs_connections_Event_app_start_id_size{L}(normfs_connections_Event *m) =
      m->app_start_id != 0 ? 1 + varint_size(m->app_start_id) : 0;

    logic integer normfs_connections_Event_kind_size{L}(normfs_connections_Event *m) =
      m->kind != 0 ? 1 + varint_size(enum_wire(m->kind)) : 0;

    logic integer normfs_connections_Event_connection_id_size{L}(normfs_connections_Event *m) =
      m->connection_id.len > 0 ? 1 + varint_size(m->connection_id.len) + m->connection_id.len : 0;

    logic integer normfs_connections_Event_duration_ns_size{L}(normfs_connections_Event *m) =
      m->duration_ns != 0 ? 1 + varint_size(m->duration_ns) : 0;

    logic integer normfs_connections_Event_service_size{L}(normfs_connections_Event *m) =
      m->service != 0 ? 1 + varint_size(enum_wire(m->service)) : 0;

    logic integer normfs_connections_Event_stream_id_size{L}(normfs_connections_Event *m) =
      m->stream_id != 0 ? 1 + varint_size(m->stream_id) : 0;

    logic integer normfs_connections_Event_virtual_port_size{L}(normfs_connections_Event *m) =
      m->virtual_port != 0 ? 1 + varint_size(m->virtual_port) : 0;

    logic integer normfs_connections_Event_path_size{L}(normfs_connections_Event *m) =
      m->path != \null ?
        2 + varint_size(normfs_connections_Path_tsize((normfs_connections_Path *)m->path)) + normfs_connections_Path_tsize((normfs_connections_Path *)m->path) : 0;

    logic integer normfs_connections_Event_measurement_size{L}(normfs_connections_Event *m) =
      m->measurement != \null ?
        2 + varint_size(normfs_connections_Measurement_tsize((normfs_connections_Measurement *)m->measurement)) + normfs_connections_Measurement_tsize((normfs_connections_Measurement *)m->measurement) : 0;

    logic integer normfs_connections_Event_close_reason_size{L}(normfs_connections_Event *m) =
      m->close_reason != 0 ? 2 + varint_size(enum_wire(m->close_reason)) : 0;

    logic integer normfs_connections_Event_peer_code_size{L}(normfs_connections_Event *m) =
      m->peer_code != 0 ? 2 + varint_size(m->peer_code) : 0;

    logic integer normfs_connections_Event_active_count_size{L}(normfs_connections_Event *m) =
      m->active_count != 0 ? 2 + varint_size(m->active_count) : 0;

    logic integer normfs_connections_Event_startup_offset_size{L}(normfs_connections_Event *m) =
      m->startup_offset.len > 0 ? 2 + varint_size(m->startup_offset.len) + m->startup_offset.len : 0;

    logic integer normfs_connections_Event_tsize{L}(normfs_connections_Event *m) =
      normfs_connections_Event_monotonic_stamp_ns_size(m) +
      normfs_connections_Event_local_stamp_ns_size(m) +
      normfs_connections_Event_app_start_id_size(m) +
      normfs_connections_Event_kind_size(m) +
      normfs_connections_Event_connection_id_size(m) +
      normfs_connections_Event_duration_ns_size(m) +
      normfs_connections_Event_service_size(m) +
      normfs_connections_Event_stream_id_size(m) +
      normfs_connections_Event_virtual_port_size(m) +
      normfs_connections_Event_path_size(m) +
      normfs_connections_Event_measurement_size(m) +
      normfs_connections_Event_close_reason_size(m) +
      normfs_connections_Event_peer_code_size(m) +
      normfs_connections_Event_active_count_size(m) +
      normfs_connections_Event_startup_offset_size(m);

    predicate normfs_connections_Event_own{L1,L2}(normfs_connections_Event *m) =
      \at(m->monotonic_stamp_ns, L1) == \at(m->monotonic_stamp_ns, L2) &&
      \at(m->local_stamp_ns, L1) == \at(m->local_stamp_ns, L2) &&
      \at(m->app_start_id, L1) == \at(m->app_start_id, L2) &&
      \at(m->kind, L1) == \at(m->kind, L2) &&
      \at(m->connection_id.len, L1) == \at(m->connection_id.len, L2) &&
      \at(m->connection_id.data, L1) == \at(m->connection_id.data, L2) &&
      \at(m->duration_ns, L1) == \at(m->duration_ns, L2) &&
      \at(m->service, L1) == \at(m->service, L2) &&
      \at(m->stream_id, L1) == \at(m->stream_id, L2) &&
      \at(m->virtual_port, L1) == \at(m->virtual_port, L2) &&
      \at(m->path, L1) == \at(m->path, L2) &&
      \at(m->measurement, L1) == \at(m->measurement, L2) &&
      \at(m->close_reason, L1) == \at(m->close_reason, L2) &&
      \at(m->peer_code, L1) == \at(m->peer_code, L2) &&
      \at(m->active_count, L1) == \at(m->active_count, L2) &&
      \at(m->startup_offset.len, L1) == \at(m->startup_offset.len, L2) &&
      \at(m->startup_offset.data, L1) == \at(m->startup_offset.data, L2);

    predicate normfs_connections_Event_nown{L1,L2}(normfs_connections_Event *m) =
      \at(m->monotonic_stamp_ns, L1) == \at(m->monotonic_stamp_ns, L2) &&
      \at(m->local_stamp_ns, L1) == \at(m->local_stamp_ns, L2) &&
      \at(m->app_start_id, L1) == \at(m->app_start_id, L2) &&
      \at(m->kind, L1) == \at(m->kind, L2) &&
      \at(m->connection_id.len, L1) == \at(m->connection_id.len, L2) &&
      \at(m->connection_id.data, L1) == \at(m->connection_id.data, L2) &&
      \at(m->duration_ns, L1) == \at(m->duration_ns, L2) &&
      \at(m->service, L1) == \at(m->service, L2) &&
      \at(m->stream_id, L1) == \at(m->stream_id, L2) &&
      \at(m->virtual_port, L1) == \at(m->virtual_port, L2) &&
      \at(m->path, L1) == \at(m->path, L2) &&
      \at(m->measurement, L1) == \at(m->measurement, L2) &&
      \at(m->close_reason, L1) == \at(m->close_reason, L2) &&
      \at(m->peer_code, L1) == \at(m->peer_code, L2) &&
      \at(m->active_count, L1) == \at(m->active_count, L2) &&
      \at(m->startup_offset.len, L1) == \at(m->startup_offset.len, L2) &&
      \at(m->startup_offset.data, L1) == \at(m->startup_offset.data, L2);

    predicate normfs_connections_Event_dsame{L1,L2}(normfs_connections_Event *m) =
      normfs_connections_Event_own{L1,L2}(m) &&
      (\at(m->path, L1) != \null ==> normfs_connections_Path_dsame{L1,L2}((normfs_connections_Path *)\at(m->path, L1))) &&
      (\at(m->measurement, L1) != \null ==> normfs_connections_Measurement_dsame{L1,L2}((normfs_connections_Measurement *)\at(m->measurement, L1)));

    predicate normfs_connections_Event_csame{L1,L2}(normfs_connections_Event *m) =
      \at(m->_size, L1) == \at(m->_size, L2) &&
      (\at(m->path, L1) != \null ==> normfs_connections_Path_csame{L1,L2}((normfs_connections_Path *)\at(m->path, L1))) &&
      (\at(m->measurement, L1) != \null ==> normfs_connections_Measurement_csame{L1,L2}((normfs_connections_Measurement *)\at(m->measurement, L1)));

    predicate normfs_connections_Event_sized{L}(normfs_connections_Event *m) =
      m->_size == normfs_connections_Event_tsize(m) &&
      (m->path != \null ==> normfs_connections_Path_sized((normfs_connections_Path *)m->path)) &&
      (m->measurement != \null ==> normfs_connections_Measurement_sized((normfs_connections_Measurement *)m->measurement));

    predicate normfs_connections_Event_valid{L}(normfs_connections_Event *m) =
      \valid(m) &&
      (m->connection_id.len == 0 || \valid_read(m->connection_id.data + (0 .. m->connection_id.len - 1))) &&
      (m->startup_offset.len == 0 || \valid_read(m->startup_offset.data + (0 .. m->startup_offset.len - 1))) &&
      (m->path != \null ==> normfs_connections_Path_valid((normfs_connections_Path *)m->path)) &&
      (m->path != \null ==> normfs_connections_Path_avoid_normfs_connections_Event((normfs_connections_Path *)m->path, m)) &&
      (m->measurement != \null ==> normfs_connections_Measurement_valid((normfs_connections_Measurement *)m->measurement)) &&
      (m->measurement != \null ==> normfs_connections_Measurement_avoid_normfs_connections_Event((normfs_connections_Measurement *)m->measurement, m)) &&
      (m->path != \null && m->measurement != \null ==>
         normfs_connections_Path_navoid_normfs_connections_Measurement((normfs_connections_Path *)m->path, (normfs_connections_Measurement *)m->measurement));

    predicate normfs_connections_Event_bufsep{L}(normfs_connections_Event *m, uint8_t *b, integer lo, integer hi) =
      hi < lo || (\separated(b + (lo .. hi), m) &&
      (m->connection_id.len == 0 || \separated(b + (lo .. hi), m->connection_id.data + (0 .. m->connection_id.len - 1))) &&
      (m->path != \null ==> normfs_connections_Path_bufsep((normfs_connections_Path *)m->path, b, lo, hi)) &&
      (m->measurement != \null ==> normfs_connections_Measurement_bufsep((normfs_connections_Measurement *)m->measurement, b, lo, hi)) &&
      (m->startup_offset.len == 0 || \separated(b + (lo .. hi), m->startup_offset.data + (0 .. m->startup_offset.len - 1))));

    lemma normfs_connections_Event_monotonic_stamp_ns_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_monotonic_stamp_ns_size(m), L1) == \at(normfs_connections_Event_monotonic_stamp_ns_size(m), L2);

    lemma normfs_connections_Event_local_stamp_ns_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_local_stamp_ns_size(m), L1) == \at(normfs_connections_Event_local_stamp_ns_size(m), L2);

    lemma normfs_connections_Event_app_start_id_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_app_start_id_size(m), L1) == \at(normfs_connections_Event_app_start_id_size(m), L2);

    lemma normfs_connections_Event_kind_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_kind_size(m), L1) == \at(normfs_connections_Event_kind_size(m), L2);

    lemma normfs_connections_Event_connection_id_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_connection_id_size(m), L1) == \at(normfs_connections_Event_connection_id_size(m), L2);

    lemma normfs_connections_Event_duration_ns_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_duration_ns_size(m), L1) == \at(normfs_connections_Event_duration_ns_size(m), L2);

    lemma normfs_connections_Event_service_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_service_size(m), L1) == \at(normfs_connections_Event_service_size(m), L2);

    lemma normfs_connections_Event_stream_id_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_stream_id_size(m), L1) == \at(normfs_connections_Event_stream_id_size(m), L2);

    lemma normfs_connections_Event_virtual_port_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_virtual_port_size(m), L1) == \at(normfs_connections_Event_virtual_port_size(m), L2);

    lemma normfs_connections_Event_path_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_path_size(m), L1) == \at(normfs_connections_Event_path_size(m), L2);

    lemma normfs_connections_Event_measurement_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_measurement_size(m), L1) == \at(normfs_connections_Event_measurement_size(m), L2);

    lemma normfs_connections_Event_close_reason_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_close_reason_size(m), L1) == \at(normfs_connections_Event_close_reason_size(m), L2);

    lemma normfs_connections_Event_peer_code_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_peer_code_size(m), L1) == \at(normfs_connections_Event_peer_code_size(m), L2);

    lemma normfs_connections_Event_active_count_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_active_count_size(m), L1) == \at(normfs_connections_Event_active_count_size(m), L2);

    lemma normfs_connections_Event_startup_offset_size_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_startup_offset_size(m), L1) == \at(normfs_connections_Event_startup_offset_size(m), L2);

    lemma normfs_connections_Event_tsize_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> \at(normfs_connections_Event_tsize(m), L1) == \at(normfs_connections_Event_tsize(m), L2);

    lemma normfs_connections_Event_sized_frame{L1,L2}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> normfs_connections_Event_csame{L1,L2}(m) ==> normfs_connections_Event_sized{L1}(m) ==> normfs_connections_Event_sized{L2}(m);

    lemma normfs_connections_Event_dsame_trans{L1,L2,L3}: \forall normfs_connections_Event *m;
      normfs_connections_Event_dsame{L1,L2}(m) ==> normfs_connections_Event_dsame{L2,L3}(m) ==> normfs_connections_Event_dsame{L1,L3}(m);

    lemma normfs_connections_Event_bufsep_sub{L}: \forall normfs_connections_Event *m, uint8_t *b, integer lo, hi, lo2, hi2;
      lo <= lo2 ==> hi2 <= hi ==> normfs_connections_Event_bufsep(m, b, lo, hi) ==> normfs_connections_Event_bufsep(m, b, lo2, hi2);
  }
*/

/*@ ghost
  /@ requires normfs_connections_Event_valid(m);
     assigns \nothing;
     ensures normfs_connections_Event_monotonic_stamp_ns_size(m) >= 0;
     ensures normfs_connections_Event_local_stamp_ns_size(m) >= 0;
     ensures normfs_connections_Event_app_start_id_size(m) >= 0;
     ensures normfs_connections_Event_kind_size(m) >= 0;
     ensures normfs_connections_Event_connection_id_size(m) >= 0;
     ensures normfs_connections_Event_duration_ns_size(m) >= 0;
     ensures normfs_connections_Event_service_size(m) >= 0;
     ensures normfs_connections_Event_stream_id_size(m) >= 0;
     ensures normfs_connections_Event_virtual_port_size(m) >= 0;
     ensures normfs_connections_Event_path_size(m) >= 0;
     ensures normfs_connections_Event_measurement_size(m) >= 0;
     ensures normfs_connections_Event_close_reason_size(m) >= 0;
     ensures normfs_connections_Event_peer_code_size(m) >= 0;
     ensures normfs_connections_Event_active_count_size(m) >= 0;
     ensures normfs_connections_Event_startup_offset_size(m) >= 0;
     ensures m->path != \null ==> normfs_connections_Path_tsize((normfs_connections_Path *)m->path) >= 0;
     ensures m->measurement != \null ==> normfs_connections_Measurement_tsize((normfs_connections_Measurement *)m->measurement) >= 0;
     ensures normfs_connections_Event_tsize(m) >= 0;
  @/
  void normfs_connections_Event_tsize_nonneg(normfs_connections_Event *m)
  {
    if (m->path) normfs_connections_Path_tsize_nonneg((normfs_connections_Path *)m->path);
    if (m->measurement) normfs_connections_Measurement_tsize_nonneg((normfs_connections_Measurement *)m->measurement);
    /@ assert normfs_connections_Event_monotonic_stamp_ns_size(m) >= 0; @/
    /@ assert normfs_connections_Event_local_stamp_ns_size(m) >= 0; @/
    /@ assert normfs_connections_Event_app_start_id_size(m) >= 0; @/
    /@ assert normfs_connections_Event_kind_size(m) >= 0; @/
    /@ assert normfs_connections_Event_connection_id_size(m) >= 0; @/
    /@ assert normfs_connections_Event_duration_ns_size(m) >= 0; @/
    /@ assert normfs_connections_Event_service_size(m) >= 0; @/
    /@ assert normfs_connections_Event_stream_id_size(m) >= 0; @/
    /@ assert normfs_connections_Event_virtual_port_size(m) >= 0; @/
    /@ assert normfs_connections_Event_path_size(m) >= 0; @/
    /@ assert normfs_connections_Event_measurement_size(m) >= 0; @/
    /@ assert normfs_connections_Event_close_reason_size(m) >= 0; @/
    /@ assert normfs_connections_Event_peer_code_size(m) >= 0; @/
    /@ assert normfs_connections_Event_active_count_size(m) >= 0; @/
    /@ assert normfs_connections_Event_startup_offset_size(m) >= 0; @/
  }
*/

/*@ requires normfs_connections_Event_valid(m);
    requires normfs_connections_Event_tsize(m) <= 0x7fffffffffffffff;
    assigns m->_size, m->path->_size, m->measurement->_size;
    ensures \result == \old(normfs_connections_Event_tsize(m));
    ensures normfs_connections_Event_sized(m);
    ensures normfs_connections_Event_dsame{Pre,Post}(m);
*/
__attribute__((noinline, unused)) static size_t
normfs_connections_Event_size(const normfs_connections_Event *m)
{
	size_t s = 0;
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A0: ; */
	/*@ assert (m->path != \null ==> normfs_connections_Path_valid((normfs_connections_Path *)m->path)); */
	/*@ assert (m->measurement != \null ==> normfs_connections_Measurement_valid((normfs_connections_Measurement *)m->measurement)); */
	/*@ assert s + \at(normfs_connections_Event_monotonic_stamp_ns_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->monotonic_stamp_ns != 0) {
		s += 1
		   + gremlin_varint_size(m->monotonic_stamp_ns);
	}
	/*@ assert s == \at(s, _A0) + \at(normfs_connections_Event_monotonic_stamp_ns_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert s + \at(normfs_connections_Event_local_stamp_ns_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->local_stamp_ns != 0) {
		s += 1
		   + gremlin_varint_size(m->local_stamp_ns);
	}
	/*@ assert s == \at(s, _A1) + \at(normfs_connections_Event_local_stamp_ns_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert s + \at(normfs_connections_Event_app_start_id_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->app_start_id != 0) {
		s += 1
		   + gremlin_varint_size(m->app_start_id);
	}
	/*@ assert s == \at(s, _A2) + \at(normfs_connections_Event_app_start_id_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert s + \at(normfs_connections_Event_kind_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->kind != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->kind));
	}
	/*@ assert s == \at(s, _A3) + \at(normfs_connections_Event_kind_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert s + \at(normfs_connections_Event_connection_id_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->connection_id.len > 0) {
		s += 1
		   + gremlin_varint_size(m->connection_id.len)
		   + m->connection_id.len;
	}
	/*@ assert s == \at(s, _A4) + \at(normfs_connections_Event_connection_id_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert s + \at(normfs_connections_Event_duration_ns_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->duration_ns != 0) {
		s += 1
		   + gremlin_varint_size(m->duration_ns);
	}
	/*@ assert s == \at(s, _A5) + \at(normfs_connections_Event_duration_ns_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert s + \at(normfs_connections_Event_service_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->service != 0) {
		s += 1
		   + gremlin_varint_size(gremlin_enum_wire(m->service));
	}
	/*@ assert s == \at(s, _A6) + \at(normfs_connections_Event_service_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert s + \at(normfs_connections_Event_stream_id_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->stream_id != 0) {
		s += 1
		   + gremlin_varint_size(m->stream_id);
	}
	/*@ assert s == \at(s, _A7) + \at(normfs_connections_Event_stream_id_size(m), Pre); */
	/*@ ghost _A8: ; */
	/*@ assert s + \at(normfs_connections_Event_virtual_port_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->virtual_port != 0) {
		s += 1 + gremlin_varint32_size(m->virtual_port);
	}
	/*@ assert s == \at(s, _A8) + \at(normfs_connections_Event_virtual_port_size(m), Pre); */
	/*@ ghost _A9: ; */
	/*@ assert \at(normfs_connections_Event_measurement_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_close_reason_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_peer_code_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_active_count_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_startup_offset_size(m), Pre) >= 0; */
	/*@ assert s + \at(normfs_connections_Event_path_size(m), Pre) + \at(normfs_connections_Event_measurement_size(m), Pre) + \at(normfs_connections_Event_close_reason_size(m), Pre) + \at(normfs_connections_Event_peer_code_size(m), Pre) + \at(normfs_connections_Event_active_count_size(m), Pre) + \at(normfs_connections_Event_startup_offset_size(m), Pre) == \at(normfs_connections_Event_tsize(m), Pre); */
	/*@ assert s + \at(normfs_connections_Event_path_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	/*@ assert m->path != \null ==> normfs_connections_Path_tsize((normfs_connections_Path *)m->path) == \at(normfs_connections_Path_tsize((normfs_connections_Path *)m->path), Pre); */
	/*@ assert m->path != \null ==> \at(normfs_connections_Event_path_size(m), Pre) == 2 + varint_size(normfs_connections_Path_tsize((normfs_connections_Path *)m->path)) + normfs_connections_Path_tsize((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null && m->measurement != \null ==> \separated(m->path, m->measurement); */
	/*@ assert m->path != \null ==> &m->path->_size != &m->_size; */
	/*@ assert m->path != \null ==> &m->path->_size != &m->monotonic_stamp_ns; */
	/*@ assert m->path != \null ==> &m->path->_size != &m->local_stamp_ns; */
	/*@ assert m->path != \null ==> &m->path->_size != &m->app_start_id; */
	/*@ assert m->path != \null ==> &m->path->_size != &m->connection_id.len; */
	/*@ assert m->path != \null ==> &m->path->_size != &m->duration_ns; */
	/*@ assert m->path != \null ==> &m->path->_size != &m->stream_id; */
	/*@ assert m->path != \null ==> &m->path->_size != &m->startup_offset.len; */
	/*@ assert m->path != \null && m->measurement != \null ==> &m->path->_size != &m->measurement->_size; */
	/*@ assert m->path != \null && m->measurement != \null ==> &m->path->_size != &m->measurement->rtt_ms; */
	if (m->path != NULL) {
		size_t _child_size = normfs_connections_Path_size(m->path);
		/*@ assert _child_size == \at(normfs_connections_Path_tsize((normfs_connections_Path *)m->path), Pre); */
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	/*@ assert \at(m->_size, _A9) == m->_size; */
	/*@ assert \at(m->monotonic_stamp_ns, _A9) == m->monotonic_stamp_ns; */
	/*@ assert \at(m->local_stamp_ns, _A9) == m->local_stamp_ns; */
	/*@ assert \at(m->app_start_id, _A9) == m->app_start_id; */
	/*@ assert \at(m->connection_id.len, _A9) == m->connection_id.len; */
	/*@ assert \at(m->duration_ns, _A9) == m->duration_ns; */
	/*@ assert \at(m->stream_id, _A9) == m->stream_id; */
	/*@ assert \at(m->startup_offset.len, _A9) == m->startup_offset.len; */
	/*@ assert normfs_connections_Event_nown{_A9,Here}((normfs_connections_Event *)m); */
	/*@ assert normfs_connections_Event_own{_A9,Here}((normfs_connections_Event *)m); */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert m->path != \null ==> normfs_connections_Path_dsame{Pre,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_sized((normfs_connections_Path *)m->path); */
	/*@ assert m->measurement != \null ==> \at(m->measurement->_size, _A9) == m->measurement->_size; */
	/*@ assert m->measurement != \null ==> \at(m->measurement->rtt_ms, _A9) == m->measurement->rtt_ms; */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_nown{_A9,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_own{_A9,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_dsame{_A9,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_dsame{Pre,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> \valid(m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_valid((normfs_connections_Measurement *)m->measurement); */
	/*@ assert s == \at(s, _A9) + \at(normfs_connections_Event_path_size(m), Pre); */
	/*@ ghost _A10: ; */
	/*@ assert \at(normfs_connections_Event_close_reason_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_peer_code_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_active_count_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_startup_offset_size(m), Pre) >= 0; */
	/*@ assert s + \at(normfs_connections_Event_measurement_size(m), Pre) + \at(normfs_connections_Event_close_reason_size(m), Pre) + \at(normfs_connections_Event_peer_code_size(m), Pre) + \at(normfs_connections_Event_active_count_size(m), Pre) + \at(normfs_connections_Event_startup_offset_size(m), Pre) == \at(normfs_connections_Event_tsize(m), Pre); */
	/*@ assert s + \at(normfs_connections_Event_measurement_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_tsize((normfs_connections_Measurement *)m->measurement) == \at(normfs_connections_Measurement_tsize((normfs_connections_Measurement *)m->measurement), Pre); */
	/*@ assert m->measurement != \null ==> \at(normfs_connections_Event_measurement_size(m), Pre) == 2 + varint_size(normfs_connections_Measurement_tsize((normfs_connections_Measurement *)m->measurement)) + normfs_connections_Measurement_tsize((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null && m->path != \null ==> \separated(m->measurement, m->path); */
	/*@ assert m->measurement != \null ==> &m->measurement->_size != &m->_size; */
	/*@ assert m->measurement != \null ==> &m->measurement->_size != &m->monotonic_stamp_ns; */
	/*@ assert m->measurement != \null ==> &m->measurement->_size != &m->local_stamp_ns; */
	/*@ assert m->measurement != \null ==> &m->measurement->_size != &m->app_start_id; */
	/*@ assert m->measurement != \null ==> &m->measurement->_size != &m->connection_id.len; */
	/*@ assert m->measurement != \null ==> &m->measurement->_size != &m->duration_ns; */
	/*@ assert m->measurement != \null ==> &m->measurement->_size != &m->stream_id; */
	/*@ assert m->measurement != \null ==> &m->measurement->_size != &m->startup_offset.len; */
	/*@ assert m->measurement != \null && m->path != \null ==> &m->measurement->_size != &m->path->_size; */
	/*@ assert m->measurement != \null && m->path != \null ==> &m->measurement->_size != &m->path->remote.len; */
	/*@ assert m->measurement != \null && m->path != \null ==> &m->measurement->_size != &m->path->local.len; */
	/*@ assert m->measurement != \null && m->path != \null ==> &m->measurement->_size != &m->path->peer_id.len; */
	/*@ assert m->measurement != \null && m->path != \null ==> &m->measurement->_size != &m->path->local_id.len; */
	/*@ assert m->measurement != \null && m->path != \null ==> &m->measurement->_size != &m->path->via.len; */
	if (m->measurement != NULL) {
		size_t _child_size = normfs_connections_Measurement_size(m->measurement);
		/*@ assert _child_size == \at(normfs_connections_Measurement_tsize((normfs_connections_Measurement *)m->measurement), Pre); */
		s += 2
		   + gremlin_varint_size(_child_size)
		   + _child_size;
	}
	/*@ assert \at(m->_size, _A10) == m->_size; */
	/*@ assert \at(m->monotonic_stamp_ns, _A10) == m->monotonic_stamp_ns; */
	/*@ assert \at(m->local_stamp_ns, _A10) == m->local_stamp_ns; */
	/*@ assert \at(m->app_start_id, _A10) == m->app_start_id; */
	/*@ assert \at(m->connection_id.len, _A10) == m->connection_id.len; */
	/*@ assert \at(m->duration_ns, _A10) == m->duration_ns; */
	/*@ assert \at(m->stream_id, _A10) == m->stream_id; */
	/*@ assert \at(m->startup_offset.len, _A10) == m->startup_offset.len; */
	/*@ assert normfs_connections_Event_nown{_A10,Here}((normfs_connections_Event *)m); */
	/*@ assert normfs_connections_Event_own{_A10,Here}((normfs_connections_Event *)m); */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert m->path != \null ==> \at(m->path->_size, _A10) == m->path->_size; */
	/*@ assert m->path != \null ==> \at(m->path->remote.len, _A10) == m->path->remote.len; */
	/*@ assert m->path != \null ==> \at(m->path->local.len, _A10) == m->path->local.len; */
	/*@ assert m->path != \null ==> \at(m->path->peer_id.len, _A10) == m->path->peer_id.len; */
	/*@ assert m->path != \null ==> \at(m->path->local_id.len, _A10) == m->path->local_id.len; */
	/*@ assert m->path != \null ==> \at(m->path->via.len, _A10) == m->path->via.len; */
	/*@ assert m->path != \null ==> normfs_connections_Path_nown{_A10,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_own{_A10,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_dsame{_A10,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_dsame{Pre,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_csame{_A10,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_sized((normfs_connections_Path *)m->path); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_dsame{Pre,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_sized((normfs_connections_Measurement *)m->measurement); */
	/*@ assert s == \at(s, _A10) + \at(normfs_connections_Event_measurement_size(m), Pre); */
	/*@ ghost _A11: ; */
	/*@ assert s + \at(normfs_connections_Event_close_reason_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->close_reason != 0) {
		s += 2
		   + gremlin_varint_size(gremlin_enum_wire(m->close_reason));
	}
	/*@ assert s == \at(s, _A11) + \at(normfs_connections_Event_close_reason_size(m), Pre); */
	/*@ ghost _A12: ; */
	/*@ assert s + \at(normfs_connections_Event_peer_code_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->peer_code != 0) {
		s += 2 + gremlin_varint32_size(m->peer_code);
	}
	/*@ assert s == \at(s, _A12) + \at(normfs_connections_Event_peer_code_size(m), Pre); */
	/*@ ghost _A13: ; */
	/*@ assert s + \at(normfs_connections_Event_active_count_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->active_count != 0) {
		s += 2 + gremlin_varint32_size(m->active_count);
	}
	/*@ assert s == \at(s, _A13) + \at(normfs_connections_Event_active_count_size(m), Pre); */
	/*@ ghost _A14: ; */
	/*@ assert s + \at(normfs_connections_Event_startup_offset_size(m), Pre) <= \at(normfs_connections_Event_tsize(m), Pre); */
	if (m->startup_offset.len > 0) {
		s += 2
		   + gremlin_varint_size(m->startup_offset.len)
		   + m->startup_offset.len;
	}
	/*@ assert s == \at(s, _A14) + \at(normfs_connections_Event_startup_offset_size(m), Pre); */
	/*@ assert s == \at(normfs_connections_Event_tsize(m), Pre); */
	/*@ assert normfs_connections_Event_dsame{Pre,Here}(m); */
	/*@ assert m->path != \null ==> \separated(m, m->path); */
	/*@ assert m->measurement != \null ==> \separated(m, m->measurement); */
	/*@ ghost _Aw: ; */
	((normfs_connections_Event *)m)->_size = s;
	/*@ assert \at(m->monotonic_stamp_ns, _Aw) == m->monotonic_stamp_ns; */
	/*@ assert \at(m->local_stamp_ns, _Aw) == m->local_stamp_ns; */
	/*@ assert \at(m->app_start_id, _Aw) == m->app_start_id; */
	/*@ assert \at(m->connection_id.len, _Aw) == m->connection_id.len; */
	/*@ assert \at(m->duration_ns, _Aw) == m->duration_ns; */
	/*@ assert \at(m->stream_id, _Aw) == m->stream_id; */
	/*@ assert \at(m->startup_offset.len, _Aw) == m->startup_offset.len; */
	/*@ assert normfs_connections_Event_nown{_Aw,Here}((normfs_connections_Event *)m); */
	/*@ assert normfs_connections_Event_own{_Aw,Here}((normfs_connections_Event *)m); */
	/*@ assert m->path != \null ==> \at(m->path->_size, _Aw) == m->path->_size; */
	/*@ assert m->path != \null ==> \at(m->path->remote.len, _Aw) == m->path->remote.len; */
	/*@ assert m->path != \null ==> \at(m->path->local.len, _Aw) == m->path->local.len; */
	/*@ assert m->path != \null ==> \at(m->path->peer_id.len, _Aw) == m->path->peer_id.len; */
	/*@ assert m->path != \null ==> \at(m->path->local_id.len, _Aw) == m->path->local_id.len; */
	/*@ assert m->path != \null ==> \at(m->path->via.len, _Aw) == m->path->via.len; */
	/*@ assert m->path != \null ==> normfs_connections_Path_nown{_Aw,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_own{_Aw,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_dsame{_Aw,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_dsame{Pre,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_csame{_Aw,Here}((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Path_sized((normfs_connections_Path *)m->path); */
	/*@ assert m->measurement != \null ==> \at(m->measurement->_size, _Aw) == m->measurement->_size; */
	/*@ assert m->measurement != \null ==> \at(m->measurement->rtt_ms, _Aw) == m->measurement->rtt_ms; */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_nown{_Aw,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_own{_Aw,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_dsame{_Aw,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_dsame{Pre,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_csame{_Aw,Here}((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_sized((normfs_connections_Measurement *)m->measurement); */
	/*@ assert normfs_connections_Event_dsame{_Aw,Here}(m); */
	/*@ assert normfs_connections_Event_dsame{Pre,Here}(m); */
	/*@ assert normfs_connections_Event_tsize(m) == \at(normfs_connections_Event_tsize(m), Pre); */
	return s;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_monotonic_stamp_ns_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_monotonic_stamp_ns_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_monotonic_stamp_ns_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_monotonic_stamp_ns_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_monotonic_stamp_ns_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_monotonic_stamp_ns_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_monotonic_stamp_ns_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A0: ; */
	if (m->monotonic_stamp_ns != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 8u);
		_off = gremlin_varint_encode_at(_buf, _off, m->monotonic_stamp_ns);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_local_stamp_ns_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_local_stamp_ns_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_local_stamp_ns_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_local_stamp_ns_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_local_stamp_ns_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_local_stamp_ns_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_local_stamp_ns_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A1: ; */
	if (m->local_stamp_ns != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 16u);
		_off = gremlin_varint_encode_at(_buf, _off, m->local_stamp_ns);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_app_start_id_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_app_start_id_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_app_start_id_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_app_start_id_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_app_start_id_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_app_start_id_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_app_start_id_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A2: ; */
	if (m->app_start_id != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 24u);
		_off = gremlin_varint_encode_at(_buf, _off, m->app_start_id);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_kind_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_kind_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_kind_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_kind_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_kind_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_kind_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_kind_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A3: ; */
	if (m->kind != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 80u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->kind));
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_connection_id_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_connection_id_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_connection_id_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_connection_id_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_connection_id_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_connection_id_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_connection_id_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A4: ; */
	if (m->connection_id.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 90u);
		_off = gremlin_varint_encode_at(_buf, _off, m->connection_id.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->connection_id.data, m->connection_id.len);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_duration_ns_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_duration_ns_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_duration_ns_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_duration_ns_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_duration_ns_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_duration_ns_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_duration_ns_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A5: ; */
	if (m->duration_ns != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 96u);
		_off = gremlin_varint_encode_at(_buf, _off, m->duration_ns);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_service_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_service_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_service_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_service_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_service_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_service_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_service_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A6: ; */
	if (m->service != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 104u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->service));
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_stream_id_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_stream_id_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_stream_id_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_stream_id_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_stream_id_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_stream_id_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_stream_id_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A7: ; */
	if (m->stream_id != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 112u);
		_off = gremlin_varint_encode_at(_buf, _off, m->stream_id);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_virtual_port_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_virtual_port_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_virtual_port_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_virtual_port_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_virtual_port_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_virtual_port_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_virtual_port_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A8: ; */
	if (m->virtual_port != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 120u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->virtual_port);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_path_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_path_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_path_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_path_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_path_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_path_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_path_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A9: ; */
	/*@ assert m->path != \null ==> normfs_connections_Path_valid((normfs_connections_Path *)m->path) && normfs_connections_Path_sized((normfs_connections_Path *)m->path); */
	/*@ assert m->path != \null ==> normfs_connections_Event_path_size(m) == 2 + varint_size(m->path->_size) + m->path->_size; */
	/*@ assert m->path != \null ==> normfs_connections_Path_bufsep((normfs_connections_Path *)m->path, _buf, _off, _off + normfs_connections_Event_path_size(m) - 1); */
	if (m->path != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 130u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_connections_Path_cached_size(m->path));
		/*@ assert _off == \at(_off, _A9) + 2 + varint_size(m->path->_size); */
		/*@ assert _off + m->path->_size <= \at(_off, Pre) + \at(normfs_connections_Event_path_size(m), Pre); */
		/*@ assert normfs_connections_Path_bufsep((normfs_connections_Path *)m->path, _buf, _off, _off + m->path->_size - 1); */
		_off = normfs_connections_Path_encode_at(m->path, _buf, _off);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_measurement_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_measurement_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_measurement_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_measurement_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_measurement_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_measurement_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_measurement_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A10: ; */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_valid((normfs_connections_Measurement *)m->measurement) && normfs_connections_Measurement_sized((normfs_connections_Measurement *)m->measurement); */
	/*@ assert m->measurement != \null ==> normfs_connections_Event_measurement_size(m) == 2 + varint_size(m->measurement->_size) + m->measurement->_size; */
	/*@ assert m->measurement != \null ==> normfs_connections_Measurement_bufsep((normfs_connections_Measurement *)m->measurement, _buf, _off, _off + normfs_connections_Event_measurement_size(m) - 1); */
	if (m->measurement != NULL) {
		_off = gremlin_varint32_encode_at(_buf, _off, 138u);
		_off = gremlin_varint_encode_at(_buf, _off, normfs_connections_Measurement_cached_size(m->measurement));
		/*@ assert _off == \at(_off, _A10) + 2 + varint_size(m->measurement->_size); */
		/*@ assert _off + m->measurement->_size <= \at(_off, Pre) + \at(normfs_connections_Event_measurement_size(m), Pre); */
		/*@ assert normfs_connections_Measurement_bufsep((normfs_connections_Measurement *)m->measurement, _buf, _off, _off + m->measurement->_size - 1); */
		_off = normfs_connections_Measurement_encode_at(m->measurement, _buf, _off);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_close_reason_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_close_reason_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_close_reason_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_close_reason_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_close_reason_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_close_reason_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_close_reason_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A11: ; */
	if (m->close_reason != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 144u);
		_off = gremlin_varint_encode_at(_buf, _off, gremlin_enum_wire(m->close_reason));
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_peer_code_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_peer_code_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_peer_code_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_peer_code_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_peer_code_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_peer_code_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_peer_code_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A12: ; */
	if (m->peer_code != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 152u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->peer_code);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_active_count_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_active_count_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_active_count_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_active_count_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_active_count_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_active_count_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_active_count_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A13: ; */
	if (m->active_count != 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 160u);
		_off = gremlin_varint32_encode_at(_buf, _off, m->active_count);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + normfs_connections_Event_startup_offset_size(m) <= 0x7fffffffffffffff;
    requires normfs_connections_Event_startup_offset_size(m) == 0 || \valid(_buf + (_off .. _off + normfs_connections_Event_startup_offset_size(m) - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + normfs_connections_Event_startup_offset_size(m) - 1);
    assigns _buf[_off .. _off + normfs_connections_Event_startup_offset_size(m) - 1];
    ensures \result == \old(_off + normfs_connections_Event_startup_offset_size(m));
*/
static inline __attribute__((always_inline)) size_t
normfs_connections_Event_encode_startup_offset_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A14: ; */
	if (m->startup_offset.len > 0) {
		_off = gremlin_varint32_encode_at(_buf, _off, 170u);
		_off = gremlin_varint_encode_at(_buf, _off, m->startup_offset.len);
		_off = gremlin_write_bytes_at(_buf, _off, m->startup_offset.data, m->startup_offset.len);
	}
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires _off + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(_buf + (_off .. _off + m->_size - 1));
    requires normfs_connections_Event_bufsep(m, _buf, _off, _off + m->_size - 1);
    assigns _buf[_off .. _off + m->_size - 1];
    ensures \result == \old(_off + m->_size);
*/
__attribute__((unused)) static size_t
normfs_connections_Event_encode_at(const normfs_connections_Event *m, uint8_t * __restrict__ _buf, size_t _off)
{
	/*@ ghost normfs_connections_Event_tsize_nonneg((normfs_connections_Event *)m); */
	/*@ ghost _A0: ; */
	/*@ assert (m->path != \null ==> normfs_connections_Path_valid((normfs_connections_Path *)m->path)); */
	/*@ assert (m->measurement != \null ==> normfs_connections_Measurement_valid((normfs_connections_Measurement *)m->measurement)); */
	/*@ assert _off + \at(normfs_connections_Event_monotonic_stamp_ns_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_monotonic_stamp_ns_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A0) + \at(normfs_connections_Event_monotonic_stamp_ns_size(m), Pre); */
	/*@ ghost _A1: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_local_stamp_ns_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_local_stamp_ns_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A1) + \at(normfs_connections_Event_local_stamp_ns_size(m), Pre); */
	/*@ ghost _A2: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_app_start_id_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_app_start_id_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A2) + \at(normfs_connections_Event_app_start_id_size(m), Pre); */
	/*@ ghost _A3: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_kind_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_kind_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A3) + \at(normfs_connections_Event_kind_size(m), Pre); */
	/*@ ghost _A4: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_connection_id_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_connection_id_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A4) + \at(normfs_connections_Event_connection_id_size(m), Pre); */
	/*@ ghost _A5: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_duration_ns_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_duration_ns_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A5) + \at(normfs_connections_Event_duration_ns_size(m), Pre); */
	/*@ ghost _A6: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_service_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_service_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A6) + \at(normfs_connections_Event_service_size(m), Pre); */
	/*@ ghost _A7: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_stream_id_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_stream_id_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A7) + \at(normfs_connections_Event_stream_id_size(m), Pre); */
	/*@ ghost _A8: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_virtual_port_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_virtual_port_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A8) + \at(normfs_connections_Event_virtual_port_size(m), Pre); */
	/*@ ghost _A9: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert \at(normfs_connections_Event_measurement_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_close_reason_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_peer_code_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_active_count_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_startup_offset_size(m), Pre) >= 0; */
	/*@ assert _off + \at(normfs_connections_Event_path_size(m), Pre) + \at(normfs_connections_Event_measurement_size(m), Pre) + \at(normfs_connections_Event_close_reason_size(m), Pre) + \at(normfs_connections_Event_peer_code_size(m), Pre) + \at(normfs_connections_Event_active_count_size(m), Pre) + \at(normfs_connections_Event_startup_offset_size(m), Pre) == \at(_off, Pre) + \at(m->_size, Pre); */
	/*@ assert _off + \at(normfs_connections_Event_path_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_path_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A9) + \at(normfs_connections_Event_path_size(m), Pre); */
	/*@ ghost _A10: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert \at(normfs_connections_Event_close_reason_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_peer_code_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_active_count_size(m), Pre) >= 0; */
	/*@ assert \at(normfs_connections_Event_startup_offset_size(m), Pre) >= 0; */
	/*@ assert _off + \at(normfs_connections_Event_measurement_size(m), Pre) + \at(normfs_connections_Event_close_reason_size(m), Pre) + \at(normfs_connections_Event_peer_code_size(m), Pre) + \at(normfs_connections_Event_active_count_size(m), Pre) + \at(normfs_connections_Event_startup_offset_size(m), Pre) == \at(_off, Pre) + \at(m->_size, Pre); */
	/*@ assert _off + \at(normfs_connections_Event_measurement_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_measurement_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A10) + \at(normfs_connections_Event_measurement_size(m), Pre); */
	/*@ ghost _A11: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_close_reason_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_close_reason_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A11) + \at(normfs_connections_Event_close_reason_size(m), Pre); */
	/*@ ghost _A12: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_peer_code_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_peer_code_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A12) + \at(normfs_connections_Event_peer_code_size(m), Pre); */
	/*@ ghost _A13: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_active_count_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_active_count_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A13) + \at(normfs_connections_Event_active_count_size(m), Pre); */
	/*@ ghost _A14: ; */
	/*@ assert normfs_connections_Event_own{Pre,Here}(m); */
	/*@ assert _off + \at(normfs_connections_Event_startup_offset_size(m), Pre) <= \at(_off, Pre) + \at(m->_size, Pre); */
	_off = normfs_connections_Event_encode_startup_offset_at(m, _buf, _off);
	/*@ assert _off == \at(_off, _A14) + \at(normfs_connections_Event_startup_offset_size(m), Pre); */
	/*@ assert _off == \at(_off, Pre) + \at(normfs_connections_Event_tsize(m), Pre); */
	return _off;
}

/*@ requires normfs_connections_Event_valid(m) && normfs_connections_Event_sized(m);
    requires \valid(w);
    requires w->offset + m->_size <= 0x7fffffffffffffff;
    requires m->_size == 0 || \valid(w->buf + (w->offset .. w->offset + m->_size - 1));
    requires normfs_connections_Event_bufsep(m, w->buf, w->offset, w->offset + m->_size - 1);
    requires \separated(w, w->buf + (w->offset .. w->offset + m->_size - 1));
    assigns w->offset, w->buf[w->offset .. w->offset + m->_size - 1];
    ensures w->offset == \old(w->offset + m->_size);
*/
__attribute__((unused)) static void
normfs_connections_Event_encode(const normfs_connections_Event *m, struct gremlin_writer *w)
{
	w->offset = normfs_connections_Event_encode_at(m, w->buf, w->offset);
}

typedef struct normfs_connections_Event_reader {
	const uint8_t	*src;
	size_t		 src_len;
	struct {
		unsigned	monotonic_stamp_ns : 1;
		unsigned	local_stamp_ns : 1;
		unsigned	app_start_id : 1;
		unsigned	kind : 1;
		unsigned	connection_id : 1;
		unsigned	duration_ns : 1;
		unsigned	service : 1;
		unsigned	stream_id : 1;
		unsigned	virtual_port : 1;
		unsigned	path : 1;
		unsigned	measurement : 1;
		unsigned	close_reason : 1;
		unsigned	peer_code : 1;
		unsigned	active_count : 1;
		unsigned	startup_offset : 1;
	} _has;
	uint64_t	monotonic_stamp_ns;
	uint64_t	local_stamp_ns;
	uint64_t	app_start_id;
	normfs_connections_Kind	kind;
	struct gremlin_bytes	connection_id;
	uint64_t	duration_ns;
	normfs_connections_Service	service;
	uint64_t	stream_id;
	uint32_t	virtual_port;
	struct gremlin_bytes	path;
	struct gremlin_bytes	measurement;
	normfs_connections_CloseReason	close_reason;
	uint32_t	peer_code;
	uint32_t	active_count;
	struct gremlin_bytes	startup_offset;
} normfs_connections_Event_reader;

/*@ predicate normfs_connections_Event_reader_spans{L}(normfs_connections_Event_reader *r, uint8_t *s, integer n) =
      (r->_has.connection_id ==> gremlin_span_at((uint8_t *)r->connection_id.data, r->connection_id.len, s, n)) &&
      (r->_has.path ==> gremlin_span_at((uint8_t *)r->path.data, r->path.len, s, n)) &&
      (r->_has.measurement ==> gremlin_span_at((uint8_t *)r->measurement.data, r->measurement.len, s, n)) &&
      (r->_has.startup_offset ==> gremlin_span_at((uint8_t *)r->startup_offset.data, r->startup_offset.len, s, n));
*/

/*@ predicate normfs_connections_Event_reader_ok{L}(normfs_connections_Event_reader *r, integer n) =
      r->src_len >= n &&
      normfs_connections_Event_reader_spans(r, (uint8_t *)r->src, n);
*/

/*@ requires \valid(r);
    requires len == 0 || \valid_read(src + (0 .. len - 1));
    requires \separated(r, src + (0 .. len - 1));
    assigns *r;
    ensures r->src == src && r->src_len == len;
    ensures \result == GREMLIN_OK ==> normfs_connections_Event_reader_ok(r, len);
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_connections_Event_reader_init(normfs_connections_Event_reader *r, const uint8_t *src, size_t len)
{
	*r = (normfs_connections_Event_reader){ .src = src, .src_len = len };
	size_t offset = 0;
	/*@ loop invariant offset_in: 0 <= offset <= len;
	    loop invariant src_kept: r->src == src && r->src_len == len;
	    loop invariant normfs_connections_Event_reader_spans: normfs_connections_Event_reader_spans(r, (uint8_t *)src, len);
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
			r->monotonic_stamp_ns = d.value;
			r->_has.monotonic_stamp_ns = true;
			continue;
		}
		if (t.value == 16u /* field 2, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->local_stamp_ns = d.value;
			r->_has.local_stamp_ns = true;
			continue;
		}
		if (t.value == 24u /* field 3, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->app_start_id = d.value;
			r->_has.app_start_id = true;
			continue;
		}
		if (t.value == 80u /* field 10, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->kind = (normfs_connections_Kind)(int32_t)(uint32_t)d.value;
			r->_has.kind = 1;
			continue;
		}
		if (t.value == 90u /* field 11, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->connection_id.data = d.bytes.data;
			r->connection_id.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->connection_id.data, r->connection_id.len, (uint8_t *)src, len); */
			r->_has.connection_id = 1;
			continue;
		}
		if (t.value == 96u /* field 12, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->duration_ns = d.value;
			r->_has.duration_ns = true;
			continue;
		}
		if (t.value == 104u /* field 13, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->service = (normfs_connections_Service)(int32_t)(uint32_t)d.value;
			r->_has.service = 1;
			continue;
		}
		if (t.value == 112u /* field 14, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->stream_id = d.value;
			r->_has.stream_id = true;
			continue;
		}
		if (t.value == 120u /* field 15, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->virtual_port = d.value;
			r->_has.virtual_port = true;
			continue;
		}
		if (t.value == 130u /* field 16, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->path.data = d.bytes.data;
			r->path.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->path.data, r->path.len, (uint8_t *)src, len); */
			r->_has.path = 1;
			continue;
		}
		if (t.value == 138u /* field 17, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->measurement.data = d.bytes.data;
			r->measurement.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->measurement.data, r->measurement.len, (uint8_t *)src, len); */
			r->_has.measurement = 1;
			continue;
		}
		if (t.value == 144u /* field 18, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint_decode_result d =
				gremlin_varint_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->close_reason = (normfs_connections_CloseReason)(int32_t)(uint32_t)d.value;
			r->_has.close_reason = 1;
			continue;
		}
		if (t.value == 152u /* field 19, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->peer_code = d.value;
			r->_has.peer_code = true;
			continue;
		}
		if (t.value == 160u /* field 20, GREMLIN_WIRE_VARINT */) {
			struct gremlin_varint32_decode_result d =
				gremlin_varint32_decode(src + offset, len - offset);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->active_count = d.value;
			r->_has.active_count = true;
			continue;
		}
		if (t.value == 170u /* field 21, GREMLIN_WIRE_LEN_PREFIX */) {
			struct gremlin_bytes_decode_result d =
				gremlin_bytes_decode_at(src, offset, len);
			if (d.error != GREMLIN_OK) return d.error;
			offset += d.consumed;
			r->startup_offset.data = d.bytes.data;
			r->startup_offset.len = d.bytes.len;
			/*@ assert gremlin_span_at((uint8_t *)r->startup_offset.data, r->startup_offset.len, (uint8_t *)src, len); */
			r->_has.startup_offset = 1;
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
    ensures r != \null && r->_has.monotonic_stamp_ns ==> \result == r->monotonic_stamp_ns;
    ensures !(r != \null && r->_has.monotonic_stamp_ns) ==> \result == 0;
*/
static inline uint64_t
normfs_connections_Event_reader_get_monotonic_stamp_ns(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.monotonic_stamp_ns) return 0;
	return r->monotonic_stamp_ns;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.local_stamp_ns ==> \result == r->local_stamp_ns;
    ensures !(r != \null && r->_has.local_stamp_ns) ==> \result == 0;
*/
static inline uint64_t
normfs_connections_Event_reader_get_local_stamp_ns(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.local_stamp_ns) return 0;
	return r->local_stamp_ns;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.app_start_id ==> \result == r->app_start_id;
    ensures !(r != \null && r->_has.app_start_id) ==> \result == 0;
*/
static inline uint64_t
normfs_connections_Event_reader_get_app_start_id(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.app_start_id) return 0;
	return r->app_start_id;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.kind ==> \result == r->kind;
    ensures !(r != \null && r->_has.kind) ==> \result == 0;
*/
static inline normfs_connections_Kind
normfs_connections_Event_reader_get_kind(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.kind) return 0;
	return r->kind;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.connection_id ==> \result == r->connection_id;
    ensures !(r != \null && r->_has.connection_id) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_connections_Event_reader_get_connection_id(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.connection_id) return (struct gremlin_bytes){ NULL, 0 };
	return r->connection_id;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.duration_ns ==> \result == r->duration_ns;
    ensures !(r != \null && r->_has.duration_ns) ==> \result == 0;
*/
static inline uint64_t
normfs_connections_Event_reader_get_duration_ns(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.duration_ns) return 0;
	return r->duration_ns;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.service ==> \result == r->service;
    ensures !(r != \null && r->_has.service) ==> \result == 0;
*/
static inline normfs_connections_Service
normfs_connections_Event_reader_get_service(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.service) return 0;
	return r->service;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.stream_id ==> \result == r->stream_id;
    ensures !(r != \null && r->_has.stream_id) ==> \result == 0;
*/
static inline uint64_t
normfs_connections_Event_reader_get_stream_id(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.stream_id) return 0;
	return r->stream_id;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.virtual_port ==> \result == r->virtual_port;
    ensures !(r != \null && r->_has.virtual_port) ==> \result == 0;
*/
static inline uint32_t
normfs_connections_Event_reader_get_virtual_port(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.virtual_port) return 0;
	return r->virtual_port;
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_connections_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.path ==>
              out->src == r->path.data && out->src_len == r->path.len;
    ensures r == \null || !r->_has.path ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_connections_Path_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_connections_Event_reader_get_path(const normfs_connections_Event_reader *r, normfs_connections_Path_reader *out)
{
	if (r == NULL || !r->_has.path) {
		return normfs_connections_Path_reader_init(out, NULL, 0);
	}
	return normfs_connections_Path_reader_init(out, r->path.data, r->path.len);
}

/*@ requires \valid(out);
    requires r == \null || (\valid_read(r) && normfs_connections_Event_reader_ok(r, r->src_len) &&
               (r->src_len == 0 ||
                \valid_read(r->src + (0 .. r->src_len - 1))) &&
               \separated(out, r) &&
               \separated(out, r->src + (0 .. r->src_len - 1)));
    assigns *out;
    ensures r != \null && r->_has.measurement ==>
              out->src == r->measurement.data && out->src_len == r->measurement.len;
    ensures r == \null || !r->_has.measurement ==> out->src_len == 0;
    ensures \result == GREMLIN_OK ==>
              normfs_connections_Measurement_reader_ok(out, out->src_len) &&
              (out->src_len == 0 ||
               \valid_read(out->src + (0 .. out->src_len - 1)));
    ensures \result == GREMLIN_OK || \result == GREMLIN_ERROR_TRUNCATED ||
            \result == GREMLIN_ERROR_OVERFLOW ||
            \result == GREMLIN_ERROR_INVALID_WIRE_TYPE ||
            \result == GREMLIN_ERROR_INVALID_FIELD_NUM;
*/
static inline enum gremlin_error
normfs_connections_Event_reader_get_measurement(const normfs_connections_Event_reader *r, normfs_connections_Measurement_reader *out)
{
	if (r == NULL || !r->_has.measurement) {
		return normfs_connections_Measurement_reader_init(out, NULL, 0);
	}
	return normfs_connections_Measurement_reader_init(out, r->measurement.data, r->measurement.len);
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.close_reason ==> \result == r->close_reason;
    ensures !(r != \null && r->_has.close_reason) ==> \result == 0;
*/
static inline normfs_connections_CloseReason
normfs_connections_Event_reader_get_close_reason(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.close_reason) return 0;
	return r->close_reason;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.peer_code ==> \result == r->peer_code;
    ensures !(r != \null && r->_has.peer_code) ==> \result == 0;
*/
static inline uint32_t
normfs_connections_Event_reader_get_peer_code(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.peer_code) return 0;
	return r->peer_code;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.active_count ==> \result == r->active_count;
    ensures !(r != \null && r->_has.active_count) ==> \result == 0;
*/
static inline uint32_t
normfs_connections_Event_reader_get_active_count(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.active_count) return 0;
	return r->active_count;
}

/*@ requires r == \null || \valid_read(r);
    assigns \nothing;
    ensures r != \null && r->_has.startup_offset ==> \result == r->startup_offset;
    ensures !(r != \null && r->_has.startup_offset) ==> \result.data == \null && \result.len == 0;
*/
static inline struct gremlin_bytes
normfs_connections_Event_reader_get_startup_offset(const normfs_connections_Event_reader *r)
{
	if (r == NULL || !r->_has.startup_offset) return (struct gremlin_bytes){ NULL, 0 };
	return r->startup_offset;
}

#endif
