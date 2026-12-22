/*
 * mesh: byte codecs and finite record state for the R2 signed-KEM session
 * profile. This header is the whole public interface of the crypto-free core.
 *
 * ACSL contracts document the verification targets. A parsed message still requires
 * the appropriate signatures, MACs, AEAD checks and admission policy.
 */
#ifndef MESH_MESH_H
#define MESH_MESH_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef enum { MESH_OK = 0, MESH_REJECT = 1 } mesh_status;

#define MESH_UDP_CAP 1200u
#define MESH_FLIGHT_CAP 8192u
#define MESH_TRANSCRIPT_CAP 11432u
#define MESH_CHUNK 1024u
#define MESH_MAX_FRAGMENTS 8u

#define MESH_NONCE_SIZE 32u
#define MESH_HASH_SIZE 48u
#define MESH_SID_SIZE 48u
#define MESH_GENERATION_SIZE 8u
#define MESH_AEAD_NONCE_SIZE 12u
#define MESH_AEAD_TAG_SIZE 16u

#define MESH_KIND_PROBE 1u
#define MESH_KIND_COOKIE 2u
#define MESH_KIND_FRAGMENT 3u
#define MESH_KIND_RECORD 4u

#define MESH_PROBE_SIZE 160u
#define MESH_FRAGMENT_MAX_SIZE 1163u
#define MESH_FLIGHT_CHUNK 1000u
#define MESH_FRAGMENT_HEADER_SIZE 89u /* minimum envelope */
#define MESH_RECORD_HEADER_SIZE 69u
#define MESH_RECORD_OVERHEAD 85u
#define MESH_RECORD_MAX_PLAINTEXT 1115u

#define MESH_RECORD_READY 1u
#define MESH_RECORD_READY_ACK 2u
#define MESH_RECORD_DATA 3u
#define MESH_RECORD_PATH_CHALLENGE 4u
#define MESH_RECORD_PATH_RESPONSE 5u
#define MESH_RECORD_REKEY_REQUEST 6u
#define MESH_RECORD_CLOSE 7u

#define MESH_DATA_HEADER_SIZE 19u

/* PathSample carries a channel and a 16-byte nonce echoed on the same path. */
#define MESH_CHANNEL_PATH_PING 3u
#define MESH_CHANNEL_PATH_PONG 4u
#define MESH_PATH_SAMPLE_SIZE 20u

/* Replay window width. The R2 profile value is 1,024; other values exist only
   so that tests can explore small windows exhaustively. */
#ifndef MESH_REPLAY_WIDTH
#define MESH_REPLAY_WIDTH 1024
#endif

/* ------------------------------------------------------------------ bytes */

/*@
  logic integer mesh_be16{L}(uint8_t *p) = \at(p[0], L) * 256 + \at(p[1], L);
  logic integer mesh_be32{L}(uint8_t *p) =
    mesh_be16{L}(p) * 65536 + mesh_be16{L}(p + 2);
  logic integer mesh_be64{L}(uint8_t *p) =
    mesh_be32{L}(p) * 4294967296 + mesh_be32{L}(p + 4);
*/

/*@ requires \valid_read(p + (0 .. 1));
    assigns \nothing;
    ensures \result == mesh_be16(p); */
uint16_t mesh_get_u16(const uint8_t *p);

/*@ requires \valid_read(p + (0 .. 3));
    assigns \nothing;
    ensures \result == mesh_be32(p); */
uint32_t mesh_get_u32(const uint8_t *p);

/*@ requires \valid_read(p + (0 .. 7));
    assigns \nothing;
    ensures \result == mesh_be64(p); */
uint64_t mesh_get_u64(const uint8_t *p);

/*@ requires \valid(p + (0 .. 1));
    assigns p[0 .. 1];
    ensures mesh_be16(p) == v; */
void mesh_put_u16(uint8_t *p, uint16_t v);

/*@ requires \valid(p + (0 .. 3));
    assigns p[0 .. 3];
    ensures mesh_be32(p) == v; */
void mesh_put_u32(uint8_t *p, uint32_t v);

/*@ requires \valid(p + (0 .. 7));
    assigns p[0 .. 7];
    ensures mesh_be64(p) == v; */
void mesh_put_u64(uint8_t *p, uint64_t v);

/* Early-exit comparison for PUBLIC values only (literals, session
   IDs). Secret comparisons belong to the crypto backend. */
/*@ requires \valid_read(a + (0 .. n - 1));
    requires \valid_read(b + (0 .. n - 1));
    assigns \nothing;
    ensures \result == 0 || \result == 1;
    ensures \result == 1 <==>
      (\forall integer i; 0 <= i < n ==> a[i] == b[i]); */
int mesh_equal(const uint8_t *a, const uint8_t *b, uint32_t n);

/*@ requires \valid_read(p + (0 .. n - 1));
    assigns \nothing;
    ensures \result == 0 || \result == 1;
    ensures \result == 1 <==> (\forall integer i; 0 <= i < n ==> p[i] == 0); */
int mesh_is_zero(const uint8_t *p, uint32_t n);

/*@ requires \valid(dst + (0 .. n - 1));
    requires \valid_read(src + (0 .. n - 1));
    requires \separated(dst + (0 .. n - 1), src + (0 .. n - 1));
    assigns dst[0 .. n - 1];
    ensures \forall integer i; 0 <= i < n ==> dst[i] == src[i]; */
void mesh_copy(uint8_t *dst, const uint8_t *src, uint32_t n);

/* ------------------------------------------------- canonical tuple E(...) */

typedef struct {
    const uint8_t *ptr;
    uint32_t len;
} mesh_slice;

/* A field is a byte string of min..max bytes. A non-null literal fixes its
   exact contents; then min == max == the literal's length. */
typedef struct {
    uint32_t min;
    uint32_t max;
    const uint8_t *literal;
} mesh_field_spec;

typedef struct {
    uint32_t off;
    uint32_t len;
} mesh_span;

/*@
  predicate mesh_schema_ok{L}(mesh_field_spec *s, integer n) =
    \valid_read(s + (0 .. n - 1)) &&
    (\forall integer i; 0 <= i < n ==> s[i].min <= s[i].max) &&
    (\forall integer i; 0 <= i < n ==> s[i].literal != \null ==>
       s[i].min == s[i].max &&
       \valid_read(s[i].literal + (0 .. s[i].max - 1)));

  predicate mesh_field_ok{L}(uint8_t *data, integer len, mesh_field_spec *s,
                           mesh_span *out, integer j) =
    6 <= out[j].off && out[j].off + out[j].len <= len &&
    s[j].min <= out[j].len <= s[j].max &&
    mesh_be32{L}(data + (out[j].off - 4)) == out[j].len &&
    (s[j].literal != \null ==>
       \forall integer k; 0 <= k < out[j].len ==>
         data[out[j].off + k] == s[j].literal[k]);
*/

/* Decodes E(x1..xn) against an exact schema. Accepts only the unique
   canonical layout: the declared count, each length prefix followed by
   exactly that many bytes, and no trailing data. */
/*@ requires \valid_read(data + (0 .. len - 1));
    requires mesh_schema_ok(schema, count);
    requires \valid(out + (0 .. count - 1));
    requires \separated(out + (0 .. count - 1), schema + (0 .. count - 1));
    requires \separated(out + (0 .. count - 1), data + (0 .. len - 1));
    requires \forall integer i; 0 <= i < count ==> schema[i].literal != \null ==>
      \separated(out + (0 .. count - 1),
                 schema[i].literal + (0 .. schema[i].max - 1));
    assigns out[0 .. count - 1];
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> 2 <= len <= MESH_FLIGHT_CAP;
    ensures \result == MESH_OK ==> mesh_be16(data) == count;
    ensures \result == MESH_OK ==>
      \forall integer j; 0 <= j < count ==>
        mesh_field_ok(data, len, schema, out, j);
    ensures \result == MESH_OK ==> count > 0 ==> out[0].off == 6;
    ensures \result == MESH_OK ==>
      \forall integer j; 0 < j < count ==>
        out[j].off == out[j - 1].off + out[j - 1].len + 4;
    ensures \result == MESH_OK ==> count == 0 ==> len == 2;
    ensures \result == MESH_OK ==> count > 0 ==>
      out[count - 1].off + out[count - 1].len == len; */
mesh_status mesh_tuple_decode(const uint8_t *data, uint32_t len,
                          const mesh_field_spec *schema, uint32_t count,
                          mesh_span *out);

/* Encodes E(fields) into out. `limit` is the protocol bound on the encoded
   size (MESH_FLIGHT_CAP for network messages, MESH_TRANSCRIPT_CAP for locally
   assembled transcripts). The contents of out are unspecified on rejection. */
/*@ requires \valid(out + (0 .. cap - 1));
    requires \valid(written);
    requires \valid_read(fields + (0 .. count - 1));
    requires \forall integer i; 0 <= i < count ==>
      \valid_read(fields[i].ptr + (0 .. fields[i].len - 1));
    requires \forall integer i; 0 <= i < count ==>
      \separated(out + (0 .. cap - 1),
                 fields[i].ptr + (0 .. fields[i].len - 1));
    requires \separated(out + (0 .. cap - 1), fields + (0 .. count - 1));
    requires \separated(written, out + (0 .. cap - 1));
    requires \separated(written, fields + (0 .. count - 1));
    assigns out[0 .. cap - 1], *written;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> 2 <= *written <= cap && *written <= limit;
    ensures \result == MESH_OK ==> mesh_be16(out) == count; */
mesh_status mesh_tuple_encode(uint8_t *out, uint32_t cap, const mesh_slice *fields,
                          uint32_t count, uint32_t limit, uint32_t *written);

/* ------------------------------------------------- handshake datagrams */

/*@
  logic integer mesh_flight_len(integer flight) =
    flight == 1 ? 3562 : flight == 2 ? 4537 :
    flight == 3 ? 3425 : flight == 4 ? 112 : 0;

  predicate mesh_geometry_ok(integer total, integer index, integer count,
                           integer length, integer mtu) =
    1 <= total <= 8192 && total <= mtu &&
    count == (total + 1023) / 1024 && 0 <= index < count &&
    length == (total - index * 1024 < 1024 ? total - index * 1024 : 1024);
*/

/* Logical message size of flight 1..4; zero for any other value. */
/*@ assigns \nothing;
    ensures \result == mesh_flight_len(flight); */
uint16_t mesh_flight_length(uint8_t flight);

/* Fragment geometry for application DATA. */
/*@ assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK <==>
      mesh_geometry_ok(total, index, count, length, mtu); */
mesh_status mesh_fragment_geometry(uint32_t total, uint32_t index, uint32_t count,
                               uint32_t length, uint32_t mtu);

/* Readers borrow the input datagram. Their spans live only as long as d. */
/*@ requires \valid_read(d + (0 .. len - 1));
    assigns \nothing;
    ensures 0 <= \result <= 4; */
uint8_t mesh_datagram_kind(const uint8_t *d, uint32_t len);

/* Prefix a TCP frame with its canonical varint length. Zero means invalid. */
/*@ requires \valid(out + (0 .. 1));
    assigns out[0 .. 1];
    ensures 5 <= len <= MESH_UDP_CAP ==> \result == (len < 128 ? 1 : 2);
    ensures len < 5 || len > MESH_UDP_CAP ==> \result == 0; */
uint32_t mesh_tcp_prefix(uint8_t *out, uint32_t len);
/*@ requires 1 <= n <= 2 ==> \valid_read(d + (0 .. n - 1));
    assigns \nothing;
    ensures \result == 0 || 5 <= \result <= MESH_UDP_CAP;
    ensures \result > 0 ==> n == (\result < 128 ? 1 : 2); */
uint32_t mesh_tcp_length(const uint8_t *d, uint32_t n);

typedef struct {
    const uint8_t *nonce, *commitment, *generation, *tag;
} mesh_admission;

mesh_status mesh_admission_read(const uint8_t *d, uint32_t len, uint8_t kind,
                                mesh_admission *out);
mesh_status mesh_probe_check(const uint8_t *d, uint32_t len);
mesh_status mesh_cookie_check(const uint8_t *d, uint32_t len);
void mesh_probe_encode(uint8_t *out, const uint8_t *na, const uint8_t *commitment);
void mesh_cookie_encode(uint8_t *out, const uint8_t *na, const uint8_t *commitment,
                        const uint8_t *generation, const uint8_t *tag);

typedef struct {
    uint8_t flight, index, count;
    uint16_t total, payload_len;
    const uint8_t *nonce, *commitment, *generation, *tag, *payload;
} mesh_fragment;

/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid(out) && \separated(out,d + (0 .. len - 1));
    assigns *out;
    ensures \result == MESH_OK ==> 1 <= out->flight <= 4 &&
      out->total == mesh_flight_len(out->flight) &&
      out->count == (out->total + 999) / 1000 && out->index < out->count &&
      0 < out->payload_len <= 1000 && out->index * 1000 + out->payload_len <= out->total &&
      \valid_read(out->payload + (0 .. out->payload_len - 1)) &&
      \valid_read(out->nonce + (0 .. 31)) && \valid_read(out->commitment + (0 .. 47)) &&
      MESH_FRAGMENT_HEADER_SIZE < len <= MESH_FRAGMENT_MAX_SIZE; */
mesh_status mesh_fragment_decode(const uint8_t *d, uint32_t len, mesh_fragment *out);

/* ------------------------------------------------- authenticated records */

/*@
  predicate mesh_record_fields_ok(integer type, integer direction,
                                integer number, integer plen,
                                integer limit) =
    1 <= type <= 7 && (direction == 0 || direction == 1) &&
    0 <= number < limit && 0 <= plen <= MESH_RECORD_MAX_PLAINTEXT &&
    (type == 1 ==> direction == 0 && plen == 0) &&
    ((type == 2 || type == 6) ==> direction == 1 && plen == 0) &&
    ((type == 4 || type == 5) ==> plen == 32) &&
    (type == 7 ==> plen == 1) &&
    (type == 3 ==> 0 < plen <= 1043);
*/

/*@ assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK <==>
      mesh_record_fields_ok(type, direction, number, plaintext_len, limit); */
mesh_status mesh_record_fields_check(uint8_t type, uint8_t direction,
                                 uint64_t number, uint32_t plaintext_len,
                                 uint64_t limit);

typedef struct {
    uint8_t type;
    uint8_t direction;
    uint64_t number;
    uint16_t plaintext_len;
    const uint8_t *sid, *sealed;
} mesh_record;

/* Maximum header sizes include tags and lengths. Use actual encoded lengths. */
uint32_t mesh_record_prefix(uint8_t *out, uint8_t type, uint8_t direction, const uint8_t *sid,
                            uint64_t number, uint32_t plaintext_len, uint64_t limit);
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid(out);
    requires \separated(out, d + (0 .. len - 1));
    assigns *out;
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_record_read(const uint8_t *d, uint32_t len, mesh_record *out);
mesh_status mesh_record_meta(const uint8_t *d, uint32_t len, uint8_t *sid, uint64_t *number);
int mesh_is_path_sample(const uint8_t *pt, uint32_t len);

/* Only session activation and route checks transport relay diagnostics. */
/*@ requires \valid_read(record + (0 .. len - 1));
    assigns \nothing;
    ensures \result == 0 || \result == 1;
    ensures len > 256 ==> \result == 0; */
int mesh_relay_trace_record(const uint8_t *record, uint32_t len);
mesh_status mesh_record_decode(const uint8_t *d, uint32_t len,
                           const uint8_t *expected_sid,
                           uint8_t expected_direction, uint64_t limit,
                           mesh_record *out);

/* nonce = iv XOR (zero[4] || u64be(number)). */
/*@ requires \valid(out + (0 .. 11));
    requires \valid_read(iv + (0 .. 11));
    requires \separated(out + (0 .. 11), iv + (0 .. 11));
    assigns out[0 .. 11];
    ensures \forall integer i; 0 <= i < 4 ==> out[i] == iv[i]; */
void mesh_nonce(uint8_t *out, const uint8_t *iv, uint64_t number);

/* ------------------------------------------------- DATA adapter envelope */

typedef struct {
    uint64_t base;
    uint16_t total;
    uint8_t index;
    uint8_t count;
    uint16_t payload_len, payload_offset;
} mesh_data;

/*@
  predicate mesh_data_ok(mesh_data *f, integer limit, integer mtu) =
    mesh_geometry_ok(f->total, f->index, f->count, f->payload_len, mtu) &&
    f->base < limit && f->count <= limit - f->base;
*/

/*@ requires \valid_read(pt + (0 .. len - 1));
    requires \valid(out) && \separated(out,pt + (0 .. len - 1));
    assigns *out;
    ensures \result == MESH_OK ==> mesh_data_ok(out,limit,mtu) &&
        out->payload_offset + out->payload_len <= len &&
        packet_number == out->base + out->index; */
mesh_status mesh_data_decode(const uint8_t *pt, uint32_t len, uint64_t packet_number,
                             uint64_t limit, uint32_t mtu, mesh_data *out);
uint32_t mesh_data_encode(uint8_t *out, uint64_t base, const uint8_t *message, uint32_t total,
                          uint32_t index, uint64_t limit);
mesh_status mesh_single_chunk(const uint8_t *pt, uint32_t len, mesh_data *out);

/* ---------------------------------------------------- handshake flights */

/* The signed flight profile pins protobuf fields and order for the transcript. */
#define MESH_ID_SIZE 48u
#define MESH_MAC_SIZE 48u
#define MESH_KEM_PK_SIZE 1184u
#define MESH_KEM_CT_SIZE 1088u
#define MESH_SIG_SIZE 3309u

#define MESH_HEADER_SIZE 237u
#define MESH_HEADER_ASSOCIATION_OFFSET 46u
#define MESH_HEADER_A_OFFSET 96u
#define MESH_HEADER_B_OFFSET 146u
#define MESH_HEADER_SEQ_OFFSET 195u
#define MESH_HEADER_NA_OFFSET 205u

#define MESH_M1_SIZE 3562u
#define MESH_M1_HEADER_OFFSET 13u
#define MESH_M1_SIG_OFFSET 253u

#define MESH_M2_SIZE 4537u
#define MESH_M2_NA_OFFSET 18u
#define MESH_M2_NB_OFFSET 52u
#define MESH_M2_CT_OFFSET 87u
#define MESH_M2_SIG_OFFSET 1178u
#define MESH_M2_FIN_OFFSET 4489u

#define MESH_M3_SIZE 3425u
#define MESH_M3_SID_OFFSET 15u
#define MESH_M3_SIG_OFFSET 66u
#define MESH_M3_FIN_OFFSET 3377u

#define MESH_M4_SIZE 112u
#define MESH_M4_SID_OFFSET 14u
#define MESH_M4_ACK_OFFSET 64u

/* Transcript values, each hashed or carried into the next one. */
#define MESH_M1_INNER_SIZE 3556u  /* E(header,sig0) */
#define MESH_T0_SIZE 4690u        /* E(m1_inner,nb,ct) */
#define MESH_T0_SIGNED_SIZE 8009u /* E(t0,sigB) */
#define MESH_T1_SIZE 8061u        /* E(t0,sigB,finB) */
#define MESH_T1_SIGNED_SIZE 11380u /* E(t1,sigA) */
#define MESH_T1_FINAL_SIZE 11432u /* E(t1,sigA,finA) */

/*@
  predicate mesh_bytes_eq{L}(uint8_t *a, uint8_t *b, integer n) =
    \forall integer i; 0 <= i < n ==> a[i] == b[i];

*/
/* A handshake sequence number is 1 .. UINT64_MAX - 1. */
/*@ requires \valid(out + (0 .. 236));
    requires \valid_read(association + (0 .. 47));
    requires \valid_read(a_id + (0 .. 47));
    requires \valid_read(b_id + (0 .. 47));
    requires \valid_read(na + (0 .. 31));
    requires \separated(out + (0 .. 236), association + (0 .. 47));
    requires \separated(out + (0 .. 236), a_id + (0 .. 47));
    requires \separated(out + (0 .. 236), b_id + (0 .. 47));
    requires \separated(out + (0 .. 236), na + (0 .. 31));
    assigns out[0 .. 236];
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_header_encode(uint8_t *out, const uint8_t *association,
                               const uint8_t *a_id, const uint8_t *b_id,
                               uint64_t seq, const uint8_t *na);

/*@ requires \valid(out + (0 .. 3561));
    requires \valid_read(header + (0 .. 236));
    requires \valid_read(sig0 + (0 .. 3308));
    requires \separated(out + (0 .. 3561), header + (0 .. 236));
    requires \separated(out + (0 .. 3561), sig0 + (0 .. 3308));
    assigns out[0 .. 3561];
*/
void mesh_m1_encode(uint8_t *out, const uint8_t *header, const uint8_t *sig0);

/* Accepts M1 only with the exact layout, the expected association and
   identities, and a sequence number in range. The nonce and
   signature are at their fixed offsets and still unchecked. */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(association + (0 .. 47));
    requires \valid_read(a_id + (0 .. 47));
    requires \valid_read(b_id + (0 .. 47));
    requires \valid(seq);
    requires \separated(seq, d + (0 .. len - 1));
    assigns *seq;
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_m1_check(const uint8_t *d, uint32_t len,
                          const uint8_t *association, const uint8_t *a_id,
                          const uint8_t *b_id, uint64_t *seq);

/*@ requires \valid(out + (0 .. 4536));
    requires \valid_read(na + (0 .. 31));
    requires \valid_read(nb + (0 .. 31));
    requires \valid_read(ct + (0 .. 1087));
    requires \valid_read(sig + (0 .. 3308));
    requires \valid_read(fin + (0 .. 47));
    requires \separated(out + (0 .. 4536), na + (0 .. 31));
    requires \separated(out + (0 .. 4536), nb + (0 .. 31));
    requires \separated(out + (0 .. 4536), ct + (0 .. 1087));
    requires \separated(out + (0 .. 4536), sig + (0 .. 3308));
    requires \separated(out + (0 .. 4536), fin + (0 .. 47));
    assigns out[0 .. 4536];
*/
void mesh_m2_encode(uint8_t *out, const uint8_t *na, const uint8_t *nb,
                    const uint8_t *ct, const uint8_t *sig, const uint8_t *fin);

/* Accepts M2 only with the exact layout and the pending attempt's nonce. */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(na + (0 .. 31));
    assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_m2_check(const uint8_t *d, uint32_t len, const uint8_t *na);

/*@ requires \valid(out + (0 .. 3424));
    requires \valid_read(sid + (0 .. 47));
    requires \valid_read(sig + (0 .. 3308));
    requires \valid_read(fin + (0 .. 47));
    requires \separated(out + (0 .. 3424), sid + (0 .. 47));
    requires \separated(out + (0 .. 3424), sig + (0 .. 3308));
    requires \separated(out + (0 .. 3424), fin + (0 .. 47));
    assigns out[0 .. 3424];
*/
void mesh_m3_encode(uint8_t *out, const uint8_t *sid, const uint8_t *sig,
                    const uint8_t *fin);

/* Accepts M3 only with the exact layout and the pending session id. */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(sid + (0 .. 47));
    assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_m3_check(const uint8_t *d, uint32_t len, const uint8_t *sid);

/*@ requires \valid(out + (0 .. 111));
    requires \valid_read(sid + (0 .. 47));
    requires \valid_read(ack + (0 .. 47));
    requires \separated(out + (0 .. 111), sid + (0 .. 47));
    requires \separated(out + (0 .. 111), ack + (0 .. 47));
    assigns out[0 .. 111];
*/
void mesh_m4_encode(uint8_t *out, const uint8_t *sid, const uint8_t *ack);

/* Accepts M4 only with the exact layout and the pending session id. */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(sid + (0 .. 47));
    assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_m4_check(const uint8_t *d, uint32_t len, const uint8_t *sid);

/* ------------------------------------------------------------ transcript */

/* E(a,b) or E(a,b,c) for the fixed-size transcript values. `cn == 0` with a
   null c writes the two-field form. The sizes are checked against the
   transcript cap; these values never travel on the network as they are. */
/*@ requires 0 < an && 0 < bn;
    requires an + bn + cn <= MESH_TRANSCRIPT_CAP;
    requires \valid(out + (0 .. 10 + an + bn + (cn == 0 ? 0 : 4 + cn) - 1));
    requires \valid_read(a + (0 .. an - 1));
    requires \valid_read(b + (0 .. bn - 1));
    requires cn > 0 ==> \valid_read(c + (0 .. cn - 1));
    requires \separated(out + (0 .. 13 + an + bn + cn), a + (0 .. an - 1));
    requires \separated(out + (0 .. 13 + an + bn + cn), b + (0 .. bn - 1));
    requires cn > 0 ==>
      \separated(out + (0 .. 13 + an + bn + cn), c + (0 .. cn - 1));
    assigns out[0 .. 10 + an + bn + (cn == 0 ? 0 : 4 + cn) - 1];
    ensures \result == 10 + an + bn + (cn == 0 ? 0 : 4 + cn);
    ensures out[0] == 0 && out[1] == (cn == 0 ? 2 : 3);
    ensures mesh_be32(out + 2) == an && mesh_bytes_eq(out + 6, a, an);
    ensures mesh_be32(out + (6 + an)) == bn &&
      mesh_bytes_eq(out + (10 + an), b, bn);
    ensures cn > 0 ==> mesh_be32(out + (10 + an + bn)) == cn &&
      mesh_bytes_eq(out + (14 + an + bn), c, cn); */
uint32_t mesh_transcript_encode(uint8_t *out, const uint8_t *a, uint32_t an,
                                const uint8_t *b, uint32_t bn,
                                const uint8_t *c, uint32_t cn);

/* Local transcript tuple E(Initiation, signature). */
/*@ requires \valid(out + (0 .. 3555));
    requires \valid_read(m1 + (0 .. 3561));
    requires \separated(out + (0 .. 3555),m1 + (0 .. 3561));
    assigns out[0 .. 3555]; */
void mesh_m1_inner(uint8_t *out, const uint8_t *m1);

/* The byte strings that are signed or MACed under a label:
   E("initiation",digest), E("responder",digest), E("initiator",digest) and
   E("accepted",digest). Returns the length written, or zero for an unknown
   label, in which case nothing useful was written. */
#define MESH_BOUND_INITIATION 1u
#define MESH_BOUND_RESPONDER 2u
#define MESH_BOUND_INITIATOR 3u
#define MESH_BOUND_ACCEPTED 4u
#define MESH_BOUND_MAX_SIZE 68u

/*@ requires \valid(out + (0 .. 67));
    requires \valid_read(digest + (0 .. 47));
    requires \separated(out + (0 .. 67), digest + (0 .. 47));
    assigns out[0 .. 67];
    ensures \result == (label == 1 ? 68 : (label == 2 || label == 3) ? 67 :
                        label == 4 ? 66 : 0);
    ensures \result > 0 ==> out[0] == 0 && out[1] == 2 &&
      mesh_be32(out + 2) == \result - 58 &&
      mesh_be32(out + (\result - 52)) == 48 &&
      mesh_bytes_eq(out + (\result - 48), digest, 48);
    ensures label == 1 ==> out[6] == 0x69 && out[7] == 0x6e && out[8] == 0x69 && out[9] == 0x74 &&
      out[10] == 0x69 && out[11] == 0x61 && out[12] == 0x74 && out[13] == 0x69 && out[14] == 0x6f && out[15] == 0x6e;
    ensures label == 2 ==> out[6] == 0x72 && out[7] == 0x65 && out[8] == 0x73 && out[9] == 0x70 &&
      out[10] == 0x6f && out[11] == 0x6e && out[12] == 0x64 && out[13] == 0x65 && out[14] == 0x72;
    ensures label == 3 ==> out[6] == 0x69 && out[7] == 0x6e && out[8] == 0x69 && out[9] == 0x74 &&
      out[10] == 0x69 && out[11] == 0x61 && out[12] == 0x74 && out[13] == 0x6f && out[14] == 0x72;
    ensures label == 4 ==> out[6] == 0x61 && out[7] == 0x63 && out[8] == 0x63 && out[9] == 0x65 &&
      out[10] == 0x70 && out[11] == 0x74 && out[12] == 0x65 && out[13] == 0x64; */
uint32_t mesh_bound_input(uint8_t *out, uint8_t label, const uint8_t *digest);

/* ------------------------------------------------- keys and sealed records */

/* K(secret,label,context,L): HKDF-SHA-384 with salt
   H(E("mesh-r1-extract",context)) and info E("mesh-r1-expand",label,context).
   The context is a 48-byte hash or session id; the output is 1..48 bytes. */
#define MESH_LABEL_FINISHED_B 1u
#define MESH_LABEL_FINISHED_A 2u
#define MESH_LABEL_SESSION_ROOT 3u
#define MESH_LABEL_CONFIRM_B 4u
#define MESH_LABEL_TRAFFIC_A_TO_B 5u
#define MESH_LABEL_TRAFFIC_B_TO_A 6u
#define MESH_LABEL_IV_A_TO_B 7u
#define MESH_LABEL_IV_B_TO_A 8u

#define MESH_ROOT_SIZE 48u
#define MESH_KEY_SIZE 32u

/*@ requires \valid(out + (0 .. out_len - 1));
    requires \valid_read(secret + (0 .. secret_len - 1));
    requires \valid_read(context + (0 .. 47));
    requires \separated(out + (0 .. out_len - 1), secret + (0 .. secret_len - 1));
    requires \separated(out + (0 .. out_len - 1), context + (0 .. 47));
    assigns out[0 .. out_len - 1];
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK <==>
      (1 <= out_len <= 48 && 1 <= secret_len <= 48 && 1 <= label <= 8); */
mesh_status mesh_derive(uint8_t *out, uint32_t out_len, const uint8_t *secret,
                        uint32_t secret_len, uint8_t label,
                        const uint8_t *context);

/* The record keys of one session, indexed by record direction: 0 is from the
   initiator (A) to the responder (B), 1 the reverse. */
typedef struct {
    uint8_t key[2][MESH_KEY_SIZE];
    uint8_t iv[2][MESH_AEAD_NONCE_SIZE];
} mesh_traffic;

/*@ requires \valid(out);
    requires \valid_read(root + (0 .. 47));
    requires \valid_read(sid + (0 .. 47));
    requires \separated(out, root + (0 .. 47));
    requires \separated(out, sid + (0 .. 47));
    assigns *out; */
void mesh_traffic_derive(mesh_traffic *out, const uint8_t *root,
                         const uint8_t *sid);

/* Derives an isolated 32-byte ML-DSA-65 mesh signing seed from a 32-byte root
   seed (e.g. Station/NormFS `.crypto_seed`) using HKDF-SHA-384 with domain
   "mesh.signing.mldsa65.v1". */
/*@ requires \valid(out_seed + (0 .. 31));
    requires \valid_read(root_seed + (0 .. 31));
    requires \separated(out_seed + (0 .. 31), root_seed + (0 .. 31));
    assigns out_seed[0 .. 31]; */
void mesh_seed_derive(uint8_t *out_seed, const uint8_t *root_seed);

/* Builds a Packet with a variable-length Record prefix, ciphertext and tag.
   The caller owns the record number: it must come from mesh_send_reserve
   for this key and never be used twice. */
/*@ requires \valid(out + (0 .. cap - 1));
    requires \valid(written);
    requires \valid_read(key + (0 .. 31));
    requires \valid_read(iv + (0 .. 11));
    requires \valid_read(sid + (0 .. 47));
    requires \valid_read(pt + (0 .. pt_len - 1));
    requires \separated(out + (0 .. cap - 1), key + (0 .. 31));
    requires \separated(out + (0 .. cap - 1), iv + (0 .. 11));
    requires \separated(out + (0 .. cap - 1), sid + (0 .. 47));
    requires \separated(out + (0 .. cap - 1), pt + (0 .. pt_len - 1));
    requires \separated(written, out + (0 .. cap - 1));
    assigns out[0 .. cap - 1], *written;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      pt_len + 16 <= *written <= MESH_RECORD_OVERHEAD + pt_len + 2 && *written <= cap &&
      mesh_record_fields_ok(type, direction, number, pt_len, limit);
    ensures \result == MESH_REJECT ==> *written == \old(*written); */
mesh_status mesh_record_seal(uint8_t *out, uint32_t cap, uint32_t *written,
                             const uint8_t *key, const uint8_t *iv,
                             const uint8_t *sid, uint8_t type,
                             uint8_t direction, uint64_t number,
                             const uint8_t *pt, uint32_t pt_len,
                             uint64_t limit);

/* Checks the syntax of a received record for one session slot, then verifies
   and decrypts it. Success means the record is authentic for this key and
   session id. It says nothing about replay: the caller must still commit
   rec->number with mesh_replay_commit before using the plaintext, and must
   charge the attempt to the key's verification budget. */
/*@ requires \valid(pt + (0 .. cap - 1));
    requires \valid(rec);
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(key + (0 .. 31));
    requires \valid_read(iv + (0 .. 11));
    requires \valid_read(sid + (0 .. 47));
    requires \separated(pt + (0 .. cap - 1), d + (0 .. len - 1));
    requires \separated(pt + (0 .. cap - 1), key + (0 .. 31));
    requires \separated(pt + (0 .. cap - 1), iv + (0 .. 11));
    requires \separated(pt + (0 .. cap - 1), rec);
    requires \separated(rec, d + (0 .. len - 1));
    requires \separated(rec, sid + (0 .. 47));
    requires \separated(rec, key + (0 .. 31));
    requires \separated(rec, iv + (0 .. 11));
    assigns pt[0 .. cap - 1], *rec;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      rec->plaintext_len + 16 <= len <= MESH_UDP_CAP &&
      rec->plaintext_len <= cap && rec->direction == expected_direction &&
      mesh_record_fields_ok(rec->type, rec->direction, rec->number,
                            rec->plaintext_len, limit); */
mesh_status mesh_record_open(uint8_t *pt, uint32_t cap, mesh_record *rec,
                             const uint8_t *d, uint32_t len,
                             const uint8_t *key, const uint8_t *iv,
                             const uint8_t *sid, uint8_t expected_direction,
                             uint64_t limit);

/* --------------------------------------------------------------- handshake */

/* The two ends of one association. Identities are hashes of ML-DSA-65 public
   keys from trusted configuration; the smaller identity is A, the only side
   allowed to initiate. */
#define MESH_PK_SIZE 1952u
#define MESH_SEED_SIZE 32u
#define MESH_TRANSCRIPT_SIZE 11432u

typedef struct {
    uint8_t association[MESH_ID_SIZE];
    uint8_t a_id[MESH_ID_SIZE];
    uint8_t b_id[MESH_ID_SIZE];
    uint8_t local_is_a;
    /* A holds its decryption key. B holds only A's pinned encryption key. */
    uint8_t kem[2400];
} mesh_pair;

/* id = SHA-384(E("mesh-user-id-v1","ML-DSA-65",public_key)) */
/*@ requires \valid(out + (0 .. 47));
    requires \valid_read(pk + (0 .. 1951));
    requires \separated(out + (0 .. 47), pk + (0 .. 1951));
    assigns out[0 .. 47]; */
void mesh_identity(uint8_t *out, const uint8_t *pk);

/* Rejects a peer whose identity equals the local one. */
/*@ requires \valid(out);
    requires \valid_read(local_pk + (0 .. 1951));
    requires \valid_read(peer_pk + (0 .. 1951));
    requires \separated(out, local_pk + (0 .. 1951));
    requires \separated(out, peer_pk + (0 .. 1951));
    requires \valid_read(local_dk + (0 .. 2399));
    requires \valid_read(peer_ek + (0 .. 1183));
    requires \separated(out, local_dk + (0 .. 2399));
    requires \separated(out, peer_ek + (0 .. 1183));
    assigns *out;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> out->local_is_a == 0 || out->local_is_a == 1; */
mesh_status mesh_pair_init(mesh_pair *out, const uint8_t *local_pk,
                           const uint8_t *peer_pk, const uint8_t *local_dk,
                           const uint8_t *peer_ek);

#define MESH_HS_IDLE 0u
#define MESH_HS_WAIT_M2 1u     /* initiator: M1 is ready to send */
#define MESH_HS_WAIT_M4 2u     /* initiator: M3 is ready to send */
#define MESH_HS_WAIT_M3 3u     /* responder: M2 is ready to send */
#define MESH_HS_COMPLETE 4u    /* sid and root are the session */

/* One handshake attempt of the initiator. The flights it produces stay in
   the object so that a retransmission resends the same bytes. */
typedef struct {
    uint8_t state;
    uint8_t na[MESH_NONCE_SIZE];
    uint8_t dk[2400];
    uint8_t ss[32];
    uint8_t sid[MESH_SID_SIZE];
    uint8_t root[MESH_ROOT_SIZE];
    uint8_t m1[MESH_M1_SIZE];
    uint8_t m3[MESH_M3_SIZE];
    uint8_t seen[MESH_HASH_SIZE]; /* commitment of the accepted M2 */
    uint8_t repeats;
    uint8_t transcript[MESH_TRANSCRIPT_SIZE];
} mesh_initiator;

typedef struct {
    uint8_t state;
    uint8_t na[MESH_NONCE_SIZE];
    uint8_t ss[32];
    uint8_t sid[MESH_SID_SIZE];
    uint8_t root[MESH_ROOT_SIZE];
    uint8_t m2[MESH_M2_SIZE];
    uint8_t m4[MESH_M4_SIZE];
    uint8_t seen[MESH_HASH_SIZE]; /* commitment of the accepted M1 or M3 */
    uint8_t repeats;
    uint8_t transcript[MESH_TRANSCRIPT_SIZE];
} mesh_responder;

/* Starts an attempt and writes M1 to h->m1. `seq` is a handshake sequence
   number the caller reserved durably for this association; it must never be
   reused. Only side A may call this. */
/*@ requires \valid(h);
    requires \valid_read(pair);
    requires \valid_read(seed + (0 .. 31));
    requires \separated(h, pair);
    requires \separated(h, seed + (0 .. 31));
    assigns *h;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> h->state == MESH_HS_WAIT_M2;
    ensures \result == MESH_REJECT ==> h->state == MESH_HS_IDLE; */
mesh_status mesh_initiator_start(mesh_initiator *h, const mesh_pair *pair,
                                 const uint8_t *seed, uint64_t seq);

/* Processes M2 and writes M3 to h->m3. A rejected M2 leaves the attempt
   waiting, so forged datagrams cannot cancel it. */
/*@ requires \valid(h);
    requires \valid_read(seed + (0 .. 31));
    requires \valid_read(peer_pk + (0 .. 1951));
    requires \valid_read(m2 + (0 .. len - 1));
    requires \separated(h, seed + (0 .. 31));
    requires \separated(h, peer_pk + (0 .. 1951));
    requires \separated(h, m2 + (0 .. len - 1));
    assigns *h;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> h->state == MESH_HS_WAIT_M4;
    ensures \result == MESH_REJECT ==> h->state == \old(h->state); */
mesh_status mesh_initiator_m2(mesh_initiator *h, const uint8_t *seed,
                              const uint8_t *peer_pk, const uint8_t *m2,
                              uint32_t len);

/* Processes M4. On success h->sid and h->root are the session and the
   initiator may switch to it. */
/*@ requires \valid(h);
    requires \valid_read(m4 + (0 .. len - 1));
    requires \separated(h, m4 + (0 .. len - 1));
    assigns *h;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> h->state == MESH_HS_COMPLETE;
    ensures \result == MESH_REJECT ==> h->state == \old(h->state); */
mesh_status mesh_initiator_m4(mesh_initiator *h, const uint8_t *m4,
                              uint32_t len);

/* Processes M1 and writes M2 to h->m2. Only side B may call this. `floor` is
   the association's durable admission floor: a sequence number below it is
   refused. On success the caller must durably raise the floor to *seq + 1
   before sending M2. The signature is checked before any KEM work; an
   unauthenticated or stale M1 leaves h untouched. */
/*@ requires \valid(h);
    requires \valid(seq);
    requires \valid_read(pair);
    requires \valid_read(seed + (0 .. 31));
    requires \valid_read(peer_pk + (0 .. 1951));
    requires \valid_read(m1 + (0 .. len - 1));
    requires \separated(h, pair);
    requires \separated(h, seq);
    requires \separated(h, seed + (0 .. 31));
    requires \separated(h, peer_pk + (0 .. 1951));
    requires \separated(h, m1 + (0 .. len - 1));
    requires \separated(seq, m1 + (0 .. len - 1));
    requires \separated(seq, pair);
    assigns *h, *seq;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> h->state == MESH_HS_WAIT_M3 &&
      floor <= *seq < 18446744073709551615;
    ensures \result == MESH_REJECT ==>
      h->state == \old(h->state) || h->state == MESH_HS_IDLE; */
mesh_status mesh_responder_m1(mesh_responder *h, const mesh_pair *pair,
                              const uint8_t *seed, const uint8_t *peer_pk,
                              const uint8_t *m1, uint32_t len, uint64_t floor,
                              uint64_t *seq);

/* Processes M3 and writes M4 to h->m4. On success h->sid and h->root are the
   session; the responder may receive on it and switches its own sending only
   after an authenticated READY. A rejected M3 leaves the attempt waiting. */
/*@ requires \valid(h);
    requires \valid_read(peer_pk + (0 .. 1951));
    requires \valid_read(m3 + (0 .. len - 1));
    requires \separated(h, peer_pk + (0 .. 1951));
    requires \separated(h, m3 + (0 .. len - 1));
    assigns *h;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> h->state == MESH_HS_COMPLETE;
    ensures \result == MESH_REJECT ==> h->state == \old(h->state); */
mesh_status mesh_responder_m3(mesh_responder *h, const uint8_t *peer_pk,
                              const uint8_t *m3, uint32_t len);

/* ------------------------------------------------------- replay window */

/* slot[n % WIDTH] holds n + 1 for the most recent accepted number n in that
   residue class, or zero. Inside the window (highest - WIDTH, highest] the
   residues are distinct, so "slot[n % WIDTH] == n + 1" is exactly "n was
   accepted"; an entry for an older number can never match a number that is
   still eligible. One object lives exactly as long as one receive key. */
typedef struct {
    uint64_t highest;
    uint64_t slot[MESH_REPLAY_WIDTH];
    uint32_t nonempty;
} mesh_replay;

/*@
  predicate mesh_replay_valid{L}(mesh_replay *s) =
    \valid(s) && (s->nonempty == 0 || s->nonempty == 1) &&
    (s->nonempty == 0 ==>
       \forall integer i; 0 <= i < MESH_REPLAY_WIDTH ==> s->slot[i] == 0) &&
    (s->nonempty == 1 ==> s->highest < 18446744073709551615 &&
       \forall integer i; 0 <= i < MESH_REPLAY_WIDTH ==>
         s->slot[i] <= s->highest + 1);

  // The abstract state: the set of accepted numbers still inside the window.
  predicate mesh_replay_seen{L}(mesh_replay *s, integer n) =
    0 <= n && s->nonempty == 1 && n <= s->highest &&
    s->highest - n < MESH_REPLAY_WIDTH &&
    s->slot[n % MESH_REPLAY_WIDTH] == n + 1;

  predicate mesh_replay_same{L1, L2}(mesh_replay *s) =
    \at(s->highest, L1) == \at(s->highest, L2) &&
    \at(s->nonempty, L1) == \at(s->nonempty, L2) &&
    (\forall integer i; 0 <= i < MESH_REPLAY_WIDTH ==>
       \at(s->slot[i], L1) == \at(s->slot[i], L2));
*/

/*@ requires \valid(s);
    assigns *s;
    ensures mesh_replay_valid(s) && s->nonempty == 0;
    ensures \forall integer n; !mesh_replay_seen(s, n); */
void mesh_replay_init(mesh_replay *s);

/* Commits one record number. Call only for a record that has already been
   authenticated and is otherwise eligible; the caller serializes access.

   The contract is the whole replay rule in terms of the abstract set:
   a number is rejected exactly when it is at or above the limit, was already
   accepted, or lies below the window; an accepted number joins the set; no
   other number joins it; and a number leaves it only by falling out of the
   window. A rejection leaves the state untouched. */
/*@ requires mesh_replay_valid(s);
    assigns *s;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures mesh_replay_valid(s);
    ensures \result == MESH_REJECT ==> mesh_replay_same{Old, Here}(s);
    ensures \result == MESH_REJECT <==>
      (number >= limit ||
       (\old(s->nonempty) == 1 &&
        (\old(s->highest) >= limit || mesh_replay_seen{Old}(s, number) ||
         (number <= \old(s->highest) &&
          \old(s->highest) - number >= MESH_REPLAY_WIDTH))));
    ensures \result == MESH_OK ==> s->nonempty == 1 &&
      mesh_replay_seen(s, number) &&
      (\old(s->nonempty) == 0 ==> s->highest == number) &&
      (\old(s->nonempty) == 1 ==>
         s->highest == (number > \old(s->highest) ? number : \old(s->highest)));
    ensures \result == MESH_OK ==>
      \forall integer m; m != number ==>
        (mesh_replay_seen(s, m) <==>
           (mesh_replay_seen{Old}(s, m) && s->highest - m < MESH_REPLAY_WIDTH)); */
mesh_status mesh_replay_commit(mesh_replay *s, uint64_t number, uint64_t limit);

/* ------------------------------------------------------- finite counters */

/* One allocator per directional traffic key, shared by control and DATA.
   Numbers are never returned: a cancelled reservation leaves a gap. */
typedef struct {
    uint64_t limit;
    uint64_t next;
} mesh_send;

/*@ predicate mesh_send_valid{L}(mesh_send *s) =
      \valid(s) && 1 <= s->limit && s->next <= s->limit; */

/*@ requires \valid(s);
    requires limit >= 1;
    assigns *s;
    ensures mesh_send_valid(s) && s->limit == limit && s->next == 0; */
void mesh_send_init(mesh_send *s, uint64_t limit);

/*@ requires mesh_send_valid(s);
    requires \valid(base);
    requires \separated(s, base);
    assigns s->next, *base;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures mesh_send_valid(s) && s->limit == \old(s->limit);
    ensures \result == MESH_OK <==>
      (1 <= count <= 8 && count <= \old(s->limit) - \old(s->next));
    ensures \result == MESH_OK ==> *base == \old(s->next) &&
      s->next == \old(s->next) + count;
    ensures \result == MESH_REJECT ==> s->next == \old(s->next); */
mesh_status mesh_send_reserve(mesh_send *s, uint32_t count, uint64_t *base);

/*@ requires mesh_send_valid(s);
    assigns \nothing;
    ensures \result == s->limit - s->next; */
uint64_t mesh_send_remaining(const mesh_send *s);

/* Attempts shared by every key inside one explicitly chosen horizon. */
typedef struct {
    uint64_t limit;
    uint64_t attempts;
} mesh_aggregate;

/* Cumulative failed-verification allowance of one receive key. Renewal,
   migration and grace never reset it. */
typedef struct {
    uint64_t limit;
    uint64_t failed;
    uint64_t pending;
} mesh_verify;

/*@
  predicate mesh_aggregate_valid{L}(mesh_aggregate *a) =
    \valid(a) && 1 <= a->limit && a->attempts <= a->limit;
  predicate mesh_verify_valid{L}(mesh_verify *v) =
    \valid(v) && 1 <= v->limit && v->failed <= v->limit &&
    v->pending <= v->limit - v->failed;
*/

/*@ requires \valid(a);
    requires limit >= 1;
    assigns *a;
    ensures mesh_aggregate_valid(a) && a->limit == limit && a->attempts == 0; */
void mesh_aggregate_init(mesh_aggregate *a, uint64_t limit);

/*@ requires \valid(v);
    requires limit >= 1;
    assigns *v;
    ensures mesh_verify_valid(v) && v->limit == limit && v->failed == 0 &&
      v->pending == 0; */
void mesh_verify_init(mesh_verify *v, uint64_t limit);

/* Reserves one possible failure and charges the aggregate before the AEAD
   call. On rejection nothing is charged and the backend must not run. */
/*@ requires mesh_verify_valid(v);
    requires mesh_aggregate_valid(a);
    requires \separated(v, a);
    assigns v->pending, a->attempts;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures mesh_verify_valid(v) && mesh_aggregate_valid(a);
    ensures \result == MESH_OK <==>
      (\old(v->failed) + \old(v->pending) < \old(v->limit) &&
       \old(a->attempts) < \old(a->limit));
    ensures \result == MESH_OK ==> v->pending == \old(v->pending) + 1 &&
      a->attempts == \old(a->attempts) + 1;
    ensures \result == MESH_REJECT ==> v->pending == \old(v->pending) &&
      a->attempts == \old(a->attempts); */
mesh_status mesh_verify_begin(mesh_verify *v, mesh_aggregate *a);

/* Ends one started attempt. Anything but a clean success, including an
   ambiguous error, consumes the reserved failure. */
/*@ requires mesh_verify_valid(v);
    requires v->pending >= 1;
    assigns v->pending, v->failed;
    ensures mesh_verify_valid(v);
    ensures v->pending == \old(v->pending) - 1;
    ensures success != 0 ==> v->failed == \old(v->failed);
    ensures success == 0 ==> v->failed == \old(v->failed) + 1; */
void mesh_verify_end(mesh_verify *v, int success);

/* ------------------------------------------------------ retransmission */

/* Retransmission. A flight is resent as the same bytes, never rebuilt. The
   side that already answered a flight recognises an exact copy of it by its
   commitment and may send its cached answer again, at most
   MESH_FLIGHT_REPEATS times, without any signature or KEM work and without
   changing the attempt. Anything that is not an exact copy goes to the
   normal step. */
#define MESH_FLIGHT_REPEATS 3u

/* An exact copy of the accepted M2: resend h->m3. */
/*@ requires \valid(h);
    requires \valid_read(m2 + (0 .. len - 1));
    requires \separated(h, m2 + (0 .. len - 1));
    assigns h->repeats;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> h->state == MESH_HS_WAIT_M4 &&
      h->repeats == \old(h->repeats) + 1 && h->repeats <= MESH_FLIGHT_REPEATS;
    ensures \result == MESH_REJECT ==> h->repeats == \old(h->repeats); */
mesh_status mesh_initiator_repeat(mesh_initiator *h, const uint8_t *m2,
                                  uint32_t len);

/* An exact copy of the accepted M1 (resend h->m2, *reply == 2) or of the
   accepted M3 (resend h->m4, *reply == 4). */
/*@ requires \valid(h);
    requires \valid(reply);
    requires \valid_read(flight + (0 .. len - 1));
    requires \separated(h, flight + (0 .. len - 1));
    requires \separated(h, reply);
    assigns h->repeats, *reply;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      ((h->state == MESH_HS_WAIT_M3 && *reply == 2) ||
       (h->state == MESH_HS_COMPLETE && *reply == 4)) &&
      h->repeats == \old(h->repeats) + 1 && h->repeats <= MESH_FLIGHT_REPEATS;
    ensures \result == MESH_REJECT ==> h->repeats == \old(h->repeats); */
mesh_status mesh_responder_repeat(mesh_responder *h, const uint8_t *flight,
                                  uint32_t len, uint8_t *reply);

/* Ends an attempt and overwrites its secrets. Call it when the attempt
   times out, is replaced, or after the session has been installed. */
/*@ requires \valid(h);
    assigns *h;
    ensures h->state == MESH_HS_IDLE; */
void mesh_initiator_wipe(mesh_initiator *h);

/*@ requires \valid(h);
    assigns *h;
    ensures h->state == MESH_HS_IDLE; */
void mesh_responder_wipe(mesh_responder *h);

/* When to send a flight again while waiting for its answer: at most
   MESH_FLIGHT_SENDS sends, the first at once, each wait twice the one
   before, and nothing at or after the attempt's deadline. The deadline is
   fixed at the start; nothing received extends it. */
#define MESH_FLIGHT_SENDS 4u

typedef struct {
    uint8_t left;
    uint64_t next;
    uint64_t wait;
    uint64_t deadline;
} mesh_retry;

/*@ predicate mesh_retry_valid{L}(mesh_retry *r) =
      \valid(r); */

/*@ requires \valid(r);
    requires wait >= 1;
    assigns *r;
    ensures mesh_retry_valid(r) && r->left == MESH_FLIGHT_SENDS &&
      r->deadline == deadline; */
void mesh_retry_start(mesh_retry *r, uint64_t now, uint64_t wait,
                      uint64_t deadline);

/* MESH_OK: send the flight now. This uses up one send. */
/*@ requires mesh_retry_valid(r);
    assigns *r;
    ensures mesh_retry_valid(r) && r->deadline == \old(r->deadline);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      now < r->deadline && r->left == \old(r->left) - 1;
    ensures \result == MESH_REJECT ==> r->left == \old(r->left); */
mesh_status mesh_retry_due(mesh_retry *r, uint64_t now);

/* 1 once the attempt is over, whether or not sends remain. */
/*@ requires mesh_retry_valid(r);
    assigns \nothing;
    ensures \result == 1 <==> now >= r->deadline;
    ensures \result == 0 || \result == 1; */
int mesh_retry_expired(const mesh_retry *r, uint64_t now);

/* ------------------------------------------------- handshake over UDP */

/* What a handshake flight needs to cross an untrusted network: a commitment
   that binds its fragments, fragmenting and bounded reassembly, and cookies
   that make a responder spend nothing on an unvalidated address. None of
   this authenticates anything. A reassembled flight still goes through the
   handshake's own checks. */

/* commitment = SHA-384(E("mesh-flight-r1", u8(flight), logical)) */
/*@ requires 1 <= len <= MESH_FLIGHT_CAP;
    requires \valid(out + (0 .. 47));
    requires \valid_read(logical + (0 .. len - 1));
    requires \separated(out + (0 .. 47), logical + (0 .. len - 1));
    assigns out[0 .. 47]; */
void mesh_flight_commitment(uint8_t *out, uint8_t flight,
                            const uint8_t *logical, uint32_t len);

/* Writes fragment `index` of a whole logical flight as one datagram. The
   generation and tag are the cookie's for flight 1 and zero otherwise. */
/*@ requires \valid(out + (0 .. MESH_FRAGMENT_MAX_SIZE - 1));
    requires \valid(written);
    requires \valid_read(logical + (0 .. len - 1));
    requires \valid_read(na + (0 .. 31));
    requires \valid_read(commitment + (0 .. 47));
    requires \valid_read(generation + (0 .. 7));
    requires \valid_read(tag + (0 .. 47));
    requires \separated(out + (0 .. MESH_FRAGMENT_MAX_SIZE - 1), logical + (0 .. len - 1));
    requires \separated(out + (0 .. MESH_FRAGMENT_MAX_SIZE - 1), na + (0 .. 31));
    requires \separated(out + (0 .. MESH_FRAGMENT_MAX_SIZE - 1), commitment + (0 .. 47));
    requires \separated(out + (0 .. MESH_FRAGMENT_MAX_SIZE - 1), generation + (0 .. 7));
    requires \separated(out + (0 .. MESH_FRAGMENT_MAX_SIZE - 1), tag + (0 .. 47));
    requires \separated(written, out + (0 .. MESH_FRAGMENT_MAX_SIZE - 1));
    assigns out[0 .. MESH_FRAGMENT_MAX_SIZE - 1], *written;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      MESH_FRAGMENT_HEADER_SIZE < *written <= MESH_FRAGMENT_MAX_SIZE; */
mesh_status mesh_fragment_encode(uint8_t *out, uint32_t *written,
                                 uint8_t flight, uint8_t index,
                                 const uint8_t *logical, uint32_t len,
                                 const uint8_t *na, const uint8_t *commitment,
                                 const uint8_t *generation, const uint8_t *tag);

/* Reassembly of one flight. The caller starts it only after admission: for
   flight 1 a valid cookie for the observed path, for the others a pending
   attempt that expects exactly that flight. The deadline is fixed at the
   start; later fragments never extend it. */
typedef struct {
    uint8_t active;
    uint8_t complete;
    uint8_t flight;
    uint8_t count;
    uint16_t total;
    uint8_t have[MESH_MAX_FRAGMENTS];
    uint8_t na[MESH_NONCE_SIZE];
    uint8_t commitment[MESH_HASH_SIZE];
    uint64_t deadline;
    uint8_t data[MESH_M2_SIZE];
} mesh_assembly;

/*@ predicate mesh_assembly_valid{L}(mesh_assembly *a) =
      \valid(a) && (a->active == 0 || a->active == 1) &&
      (a->complete == 0 || a->complete == 1) &&
      (a->active == 1 ==> 1 <= a->flight <= 4 &&
         a->total == mesh_flight_len(a->flight) &&
         a->count == (a->total + 999) / 1000); */

/*@ requires \valid(a);
    assigns *a;
    ensures mesh_assembly_valid(a) && a->active == 0 && a->complete == 0; */
void mesh_assembly_reset(mesh_assembly *a);

/*@ requires \valid(a);
    requires \valid_read(na + (0 .. 31));
    requires \valid_read(commitment + (0 .. 47));
    requires \separated(a, na + (0 .. 31));
    requires \separated(a, commitment + (0 .. 47));
    assigns *a;
    ensures mesh_assembly_valid(a) && a->complete == 0;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK <==> 1 <= flight <= 4;
    ensures \result == MESH_OK ==> a->active == 1 && a->flight == flight;
    ensures \result == MESH_REJECT ==> a->active == 0; */
mesh_status mesh_assembly_start(mesh_assembly *a, uint8_t flight,
                                const uint8_t *na, const uint8_t *commitment,
                                uint64_t deadline);

/* Adds one fragment datagram. It must belong to the started flight: same
   flight number, nonce and commitment. The first bytes received at a
   position are kept; a repeat of the same bytes is accepted, different bytes
   are refused. When the last position arrives the whole flight is checked
   against the commitment: on success a->complete is set and a->data holds
   a->total bytes; on failure the assembly is discarded. */
/*@ requires mesh_assembly_valid(a);
    requires \valid_read(d + (0 .. len - 1));
    requires \separated(a, d + (0 .. len - 1));
    assigns *a;
    ensures mesh_assembly_valid(a);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> a->active == 1 &&
      a->flight == \old(a->flight); */
mesh_status mesh_assembly_add(mesh_assembly *a, const uint8_t *d, uint32_t len,
                              uint64_t now);

/* Keep one loss estimate per path, initially zero. Account for each probe
   once, after its matching echo or timeout. Values are basis points. */
/*@ assigns \nothing;
    ensures \result <= 10000;
    ensures \result == (15 * (previous_bp > 10000 ? 10000 : previous_bp)
                         + (received == 0 ? 10000 : 0)) / 16;
    ensures received != 0 ==> \result <= previous_bp;
    ensures received == 0 && previous_bp <= 10000 ==> \result >= previous_bp; */
uint32_t mesh_path_loss_update(uint32_t previous_bp, uint8_t received);

/* RTT plus 5 ms per percentage point of smoothed loss, rounded to the
   nearest millisecond. Cap at the link-state advertisement limit. */
/*@ assigns \nothing;
    ensures \result <= 10000;
    ensures \result == \min(10000, rtt_ms + (\min(10000, loss_bp) + 10) / 20);
    ensures rtt_ms <= 10000 ==> \result >= rtt_ms;
    ensures loss_bp == 0 && rtt_ms <= 10000 ==> \result == rtt_ms; */
uint32_t mesh_path_score_ms(uint32_t rtt_ms, uint32_t loss_bp);

/* One completed comparison. Require two wins for the same pair and verify
   the alternate with mesh_link_probe_path before moving a live session. */
/*@ assigns \nothing;
    ensures \result == 0 || \result == 1;
    ensures \result == 1 <==>
        alternate_ms + 8 <= active_ms && alternate_ms * 100 <= active_ms * 85;
    ensures alternate_ms >= active_ms ==> \result == 0; */
uint8_t mesh_path_wins(uint32_t active_ms, uint32_t alternate_ms);

/* The route a datagram really took, as the cookie binds it:
   E("mesh-path-r1", socket_id[16], interface[4], local_address,
     local_port[2], remote_address, remote_port[2], relay_label).
   An address is the family byte (4 or 6) and its 4 or 16 bytes. An
   IPv4-mapped IPv6 address must be given as IPv4. The relay label is 0..64
   bytes from local configuration, never from the network. This function
   checks the encoding only, not what kind of address it is. */
#define MESH_PATH_MAX_SIZE 168u
#define MESH_RELAY_LABEL_MAX 64u

/*@ requires \valid(out + (0 .. 167));
    requires \valid(written);
    requires \valid_read(socket_id + (0 .. 15));
    requires \valid_read(local + (0 .. 15));
    requires \valid_read(remote + (0 .. 15));
    requires \valid_read(label + (0 .. label_len - 1));
    requires \separated(out + (0 .. 167), socket_id + (0 .. 15));
    requires \separated(out + (0 .. 167), local + (0 .. 15));
    requires \separated(out + (0 .. 167), remote + (0 .. 15));
    requires \separated(out + (0 .. 167), label + (0 .. label_len - 1));
    requires \separated(written, out + (0 .. 167));
    assigns out[0 .. 167], *written;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK <==>
      ((family == 4 || family == 6) && interface_index > 0 &&
       local_port > 0 && remote_port > 0 && label_len <= 64);
    ensures \result == MESH_OK ==> 80 <= *written <= MESH_PATH_MAX_SIZE; */
mesh_status mesh_path_encode(uint8_t *out, uint32_t *written,
                             const uint8_t *socket_id, uint32_t interface_index,
                             uint8_t family, const uint8_t *local,
                             uint16_t local_port, const uint8_t *remote,
                             uint16_t remote_port, const uint8_t *label,
                             uint32_t label_len);

typedef struct {
    uint8_t socket_id[16];
    uint32_t interface_index;
    uint8_t family;
    uint8_t local[16];
    uint16_t local_port;
    uint8_t remote[16];
    uint16_t remote_port;
    uint8_t label[MESH_RELAY_LABEL_MAX];
    uint32_t label_len;
} mesh_path;

/* Inverse of mesh_path_encode: accepts only the canonical layout of a
   route with matching address families, non-zero interface and ports, and a
   relay label of at most 64 bytes. For IPv4, bytes 4..15 of local and
   remote are zeroed. */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid(out);
    requires \separated(out, d + (0 .. len - 1));
    assigns *out;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      (out->family == 4 || out->family == 6) &&
      out->interface_index > 0 && out->local_port > 0 &&
      out->remote_port > 0 && out->label_len <= MESH_RELAY_LABEL_MAX &&
      len == 72 + 2 * (out->family == 4 ? 4 : 16) + out->label_len &&
      80 <= len <= MESH_PATH_MAX_SIZE; */
mesh_status mesh_path_decode(const uint8_t *d, uint32_t len, mesh_path *out);

/* The responder's cookie secrets: a current and a previous generation, each
   with its own deadline. Restart starts over with new secrets. */
#define MESH_COOKIE_VALID_MS 10000u
#define MESH_COOKIE_ROTATE_MS 5000u
#define MESH_BOOT_ID_SIZE 32u

typedef struct {
    uint8_t secret[2][32]; /* 0 current, 1 previous */
    uint8_t generation[2][MESH_GENERATION_SIZE];
    uint8_t live[2];
    uint64_t expires[2];
    uint64_t born;
    uint64_t issued;
} mesh_cookie_keys;

/*@ predicate mesh_cookie_keys_valid{L}(mesh_cookie_keys *k) =
      \valid(k); */

/*@ requires \valid(k);
    assigns *k;
    ensures mesh_cookie_keys_valid(k) && k->live[0] == 0 && k->live[1] == 0; */
void mesh_cookie_keys_init(mesh_cookie_keys *k);

/* Drops expired generations and creates a new current one when there is
   none or the current one is due for rotation. Rotation never extends the
   older generation's deadline. A clock that went backwards or a failing
   random source leaves no usable generation. */
/*@ requires mesh_cookie_keys_valid(k);
    assigns *k;
    ensures mesh_cookie_keys_valid(k);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> k->live[0] != 0 && now < k->expires[0]; */
mesh_status mesh_cookie_keys_refresh(mesh_cookie_keys *k, uint64_t now);

/* Answers a PROBE with a COOKIE of the same size, bound to the local node,
   this boot and the observed path. Spends no state and no KEM work. The
   caller applies its work budget first. */
/*@ requires mesh_cookie_keys_valid(k);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid(out + (0 .. 159));
    requires \valid_read(probe + (0 .. len - 1));
    requires \valid_read(node_id + (0 .. 47));
    requires \valid_read(boot_id + (0 .. 31));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \separated(out + (0 .. 159), k);
    requires \separated(out + (0 .. 159), probe + (0 .. len - 1));
    assigns out[0 .. 159];
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_cookie_issue(const mesh_cookie_keys *k, uint8_t *out,
                              const uint8_t *probe, uint32_t len,
                              const uint8_t *node_id, const uint8_t *boot_id,
                              const uint8_t *path, uint32_t path_len,
                              uint64_t now);

/* Checks the cookie carried by a fragment of flight 1 for the path it
   arrived on. Success admits the address, not the peer. */
/*@ requires mesh_cookie_keys_valid(k);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(fragment + (0 .. len - 1));
    requires \valid_read(node_id + (0 .. 47));
    requires \valid_read(boot_id + (0 .. 31));
    requires \valid_read(path + (0 .. path_len - 1));
    assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> MESH_FRAGMENT_HEADER_SIZE <= len <= MESH_UDP_CAP; */
mesh_status mesh_cookie_verify(const mesh_cookie_keys *k,
                               const uint8_t *fragment, uint32_t len,
                               const uint8_t *node_id, const uint8_t *boot_id,
                               const uint8_t *path, uint32_t path_len,
                               uint64_t now);

/* A shared allowance for expensive work: at most `capacity` units, one more
   every `interval_ms`. A clock that goes backwards earns nothing. */
typedef struct {
    uint32_t capacity;
    uint32_t tokens;
    uint64_t interval_ms;
    uint64_t last;
} mesh_bucket;

/*@ predicate mesh_bucket_valid{L}(mesh_bucket *b) =
      \valid(b) && 1 <= b->capacity && b->tokens <= b->capacity &&
      1 <= b->interval_ms; */

/*@ requires \valid(b);
    requires capacity >= 1 && interval_ms >= 1;
    assigns *b;
    ensures mesh_bucket_valid(b) && b->tokens == capacity; */
void mesh_bucket_init(mesh_bucket *b, uint32_t capacity, uint64_t interval_ms,
                      uint64_t now);

/* Takes one unit, before the work it pays for. */
/*@ requires mesh_bucket_valid(b);
    assigns *b;
    ensures mesh_bucket_valid(b);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures b->capacity == \old(b->capacity); */
mesh_status mesh_bucket_take(mesh_bucket *b, uint64_t now);

/* High-rate millisecond token bucket (`refill_per_ms == 0` disables limiting),
   used for cheap stateless HMAC cookie admission and open-relay FORWARD caps. */
typedef struct {
    uint32_t capacity;
    uint32_t tokens;
    uint32_t refill_per_ms; /* 0 disables limiting */
    uint64_t last;
} mesh_rate_bucket;

/*@ predicate mesh_rate_bucket_ok{L}(mesh_rate_bucket *b) =
      b->refill_per_ms == 0 ||
      (b->capacity >= 1 && b->tokens <= b->capacity);
    predicate mesh_rate_bucket_valid{L}(mesh_rate_bucket *b) =
      \valid(b) && mesh_rate_bucket_ok(b); */

/*@ requires \valid(b);
    requires refill_per_ms == 0 || capacity >= 1;
    assigns *b;
    ensures mesh_rate_bucket_valid(b); */
void mesh_rate_bucket_init(mesh_rate_bucket *b, uint32_t capacity,
                           uint32_t refill_per_ms, uint64_t now);

/*@ requires mesh_rate_bucket_valid(b);
    assigns b->tokens, b->last;
    ensures mesh_rate_bucket_valid(b);
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_rate_bucket_take(mesh_rate_bucket *b, uint32_t cost,
                                  uint64_t now);

/* ---------------------------------------------------------------- session */

/* The sessions of one association on this boot: at most one current session
   that sends and receives, one candidate that only waits for READY (side B),
   and one previous session that only receives until its grace ends.

   Time is the caller's monotonic clock in milliseconds; it must include time
   spent suspended. A deadline is exclusive: at the deadline the session is
   already expired. The object is not thread-safe. */
#define MESH_SESSION_HARD_MS 180000u
#define MESH_SESSION_SOFT_MS 120000u
#define MESH_SESSION_GRACE_MS 10000u
#define MESH_SESSION_RECORDS 16777216u     /* 2^24 per direction */
#define MESH_SESSION_SOFT_RECORDS 8388608u /* 2^23 */
#define MESH_SESSION_VERIFY_FAILURES 1048576u
#define MESH_READY_SENDS 4u                /* the first and three repeats */
#define MESH_NO_SLOT 3u

typedef struct {
    uint8_t sid[MESH_SID_SIZE];
    mesh_traffic keys;
    mesh_send send;
    mesh_replay replay;
    mesh_verify verify;
    uint64_t created;
    uint64_t deadline;
    uint64_t seq;
} mesh_slot;

typedef struct {
    mesh_slot slot[3];
    uint8_t current;   /* index into slot, or MESH_NO_SLOT */
    uint8_t candidate;
    uint8_t previous;
    uint8_t local_is_a;
    uint8_t ready_left;
    uint8_t ready_sent;
    uint8_t confirmed; /* side A: the peer has used the current session */
    uint64_t activated; /* highest handshake sequence ever activated */
} mesh_session;

/*@
  predicate mesh_slot_valid{L}(mesh_slot *t) =
    mesh_send_valid(&t->send) && mesh_replay_valid(&t->replay) &&
    mesh_verify_valid(&t->verify) && t->verify.pending == 0;

  predicate mesh_session_valid{L}(mesh_session *s) =
    \valid(s) && s->current <= 3 && s->candidate <= 3 && s->previous <= 3 &&
    (s->current < 3 ==> s->current != s->candidate &&
                        s->current != s->previous) &&
    (s->candidate < 3 ==> s->candidate != s->previous) &&
    (s->local_is_a == 0 || s->local_is_a == 1) &&
    (s->local_is_a == 1 ==> s->candidate == 3) &&
    mesh_slot_valid(&s->slot[0]) && mesh_slot_valid(&s->slot[1]) &&
    mesh_slot_valid(&s->slot[2]);
*/

/* Also the way to discard every session, for example on restart. */
/*@ requires \valid(s);
    requires local_is_a == 0 || local_is_a == 1;
    assigns *s;
    ensures mesh_session_valid(s);
    ensures s->current == 3 && s->candidate == 3 && s->previous == 3 &&
      s->activated == 0 && s->local_is_a == local_is_a; */
void mesh_session_init(mesh_session *s, uint8_t local_is_a);

/* Hands a completed handshake to the session. `created` is when that
   handshake attempt began (its M1 was created or admitted); the session's
   hard deadline counts from there, not from now.

   Side A: the session becomes current at once; the old current one keeps
   receiving for the grace period. A READY must be sent before anything else.
   Side B: the session becomes the candidate, replacing an unused one, and
   takes over only when an authentic READY arrives.

   A sequence number that is not above every sequence already activated or
   prepared is refused, so a late completion cannot roll a session back. */
/*@ requires mesh_session_valid(s);
    requires \valid_read(sid + (0 .. 47));
    requires \valid_read(root + (0 .. 47));
    requires \separated(s, sid + (0 .. 47));
    requires \separated(s, root + (0 .. 47));
    assigns *s;
    ensures mesh_session_valid(s);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures s->activated >= \old(s->activated);
    ensures \result == MESH_OK ==> seq > \old(s->activated);
    ensures \result == MESH_OK ==> s->local_is_a == 1 ==>
      s->current < 3 && s->activated == seq; */
mesh_status mesh_session_install(mesh_session *s, const uint8_t *sid,
                                 const uint8_t *root, uint64_t seq,
                                 uint64_t created, uint64_t now);

/* Discards every session whose deadline has passed. */
/*@ requires mesh_session_valid(s);
    assigns *s;
    ensures mesh_session_valid(s);
    ensures s->activated == \old(s->activated); */
void mesh_session_tick(mesh_session *s, uint64_t now);

/* Wipes every current, candidate and previous session slot while preserving
   the highest activated sequence number so old handshakes cannot replay. */
/*@ requires mesh_session_valid(s);
    assigns *s;
    ensures mesh_session_valid(s);
    ensures s->current == 3 && s->candidate == 3 && s->previous == 3 &&
      s->local_is_a == \old(s->local_is_a) &&
      s->activated == \old(s->activated); */
void mesh_session_close(mesh_session *s);

/* Side A: 1 when a new handshake should be started: there is no current
   session, or it has reached its soft age or record count. */
/*@ requires mesh_session_valid(s);
    assigns \nothing;
    ensures \result == 0 || \result == 1; */
int mesh_session_rekey_due(const mesh_session *s, uint64_t now);

/* Seals one record on the current session with the next record number.
   Side A may send READY at most MESH_READY_SENDS times per session and
   nothing else before the first one. */
/*@ requires mesh_session_valid(s);
    requires \valid(out + (0 .. cap - 1));
    requires \valid(written);
    requires \valid_read(pt + (0 .. pt_len - 1));
    requires \separated(s, out + (0 .. cap - 1));
    requires \separated(s, written);
    requires \separated(s, pt + (0 .. pt_len - 1));
    requires \separated(out + (0 .. cap - 1), pt + (0 .. pt_len - 1));
    requires \separated(written, out + (0 .. cap - 1));
    assigns *s, out[0 .. cap - 1], *written;
    ensures mesh_session_valid(s);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      pt_len + 16 <= *written <= MESH_RECORD_OVERHEAD + pt_len + 2 && *written <= cap;
    ensures s->activated == \old(s->activated); */
mesh_status mesh_session_seal(mesh_session *s, uint8_t *out, uint32_t cap,
                              uint32_t *written, uint8_t type,
                              const uint8_t *pt, uint32_t pt_len,
                              uint64_t now);

/* What an accepted record means for the caller. */
#define MESH_EVENT_RECORD 0u    /* rec and pt hold an accepted record */
#define MESH_EVENT_ACTIVATED 1u /* side B switched to the candidate: send READY_ACK */
#define MESH_EVENT_READY 2u     /* side B saw READY again: send READY_ACK */

/* Receives one record datagram: selects the session by its id, checks the
   deadline and the verification budget, authenticates, applies the replay
   window and the rules of that session, all as one step. On success the
   record number is committed and will never be accepted again. On rejection
   nothing but the verification budgets has changed and pt holds no
   plaintext. */
/*@ requires mesh_session_valid(s);
    requires mesh_aggregate_valid(aggregate);
    requires \valid(pt + (0 .. cap - 1));
    requires \valid(rec);
    requires \valid(event);
    requires \valid_read(d + (0 .. len - 1));
    requires \separated(s, aggregate);
    requires \separated(s, pt + (0 .. cap - 1));
    requires \separated(s, rec);
    requires \separated(s, event);
    requires \separated(s, d + (0 .. len - 1));
    requires \separated(aggregate, pt + (0 .. cap - 1));
    requires \separated(aggregate, rec);
    requires \separated(aggregate, event);
    requires \separated(pt + (0 .. cap - 1), d + (0 .. len - 1));
    requires \separated(pt + (0 .. cap - 1), rec);
    requires \separated(pt + (0 .. cap - 1), event);
    requires \separated(rec, d + (0 .. len - 1));
    requires \separated(rec, event);
    assigns *s, *aggregate, pt[0 .. cap - 1], *rec, *event;
    ensures mesh_session_valid(s) && mesh_aggregate_valid(aggregate);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures s->activated >= \old(s->activated);
    ensures \result == MESH_OK ==> *event <= 2 && rec->plaintext_len <= cap &&
      rec->plaintext_len + 16 <= len <= MESH_UDP_CAP;
    ensures \result == MESH_REJECT ==>
      s->current == \old(s->current) && s->candidate == \old(s->candidate) &&
      s->previous == \old(s->previous) && s->activated == \old(s->activated); */
mesh_status mesh_session_open(mesh_session *s, mesh_aggregate *aggregate,
                              uint8_t *pt, uint32_t cap, mesh_record *rec,
                              uint8_t *event, const uint8_t *d, uint32_t len,
                              uint64_t now);

/* ------------------------------------------------------------------ link */

/* One peer, end to end. A link owns the handshake attempt, the reassembly
   of the incoming flight, the timers and the sessions, and is driven by
   two calls: mesh_link_receive for every datagram that arrives and
   mesh_link_poll for the next datagram to send. It does no I/O and keeps
   no clock; the caller owns the socket and passes a monotonic time in
   milliseconds.

   The side with the smaller identity (A) is the only one that starts a
   handshake, so it must know where to reach the other. Side B answers.

   A node holds what all links of one process share. */
#define MESH_ATTEMPT_MS 10000u    /* a handshake attempt, start to finish */
#define MESH_ASSEMBLY_MS 3000u    /* reassembly of an M1 */
#define MESH_FLIGHT_WAIT_MS 500u  /* first wait before a flight is resent */
#define MESH_READY_WAIT_MS 250u
#define MESH_PATH_MS 3000u        /* validation of a post-handshake route */
#define MESH_PATH_WAIT_MS 250u    /* first wait before PATH_CHALLENGE resend */
#define MESH_PATH_HOLD_MS 3000u   /* after a route change, no following a peer */
#define MESH_REKEY_WAIT_MS 1000u  /* first wait before REKEY_REQUEST resend */
#define MESH_DEFAULT_COOKIE_CAP 4096u
#define MESH_DEFAULT_COOKIE_PER_MS 50u /* 50,000 cookie HMACs/sec (~1.5% of 1 core) */

typedef struct {
    uint8_t node_id[MESH_ID_SIZE];
    uint8_t boot_id[MESH_BOOT_ID_SIZE];
    mesh_cookie_keys cookies;
    mesh_bucket work;             /* signature and KEM handshake operations */
    mesh_rate_bucket cookie_work; /* unauthenticated PROBE / M1-cookie HMAC checks */
    mesh_aggregate failures;      /* node-wide AEAD verification-attempt horizon */
} mesh_node;

/*@ predicate mesh_node_valid{L}(mesh_node *n) =
      \valid(n) && mesh_cookie_keys_valid(&n->cookies) &&
      mesh_bucket_valid(&n->work) &&
      mesh_rate_bucket_valid(&n->cookie_work) &&
      mesh_aggregate_valid(&n->failures); */

/* boot_id must be fresh random bytes on every start of the process. */
/*@ requires \valid(n);
    requires \valid_read(local_pk + (0 .. 1951));
    requires \valid_read(boot_id + (0 .. 31));
    requires \separated(n, local_pk + (0 .. 1951));
    requires \separated(n, boot_id + (0 .. 31));
    requires work_capacity >= 1 && work_interval_ms >= 1 && failure_limit >= 1;
    assigns *n;
    ensures mesh_node_valid(n); */
void mesh_node_init(mesh_node *n, const uint8_t *local_pk,
                    const uint8_t *boot_id, uint32_t work_capacity,
                    uint64_t work_interval_ms, uint64_t failure_limit,
                    uint64_t now);

/* Overrides the default unauthenticated PROBE / M1-cookie HMAC rate bucket on
   `n` (`refill_per_ms == 0` disables limiting) without touching `n->work`. */
/*@ requires mesh_node_valid(n);
    requires refill_per_ms == 0 || capacity >= 1;
    assigns n->cookie_work;
    ensures mesh_node_valid(n); */
void mesh_node_set_cookie_limits(mesh_node *n, uint32_t capacity,
                                 uint32_t refill_per_ms, uint64_t now);

#define MESH_LINK_IDLE 0u
#define MESH_LINK_PROBING 1u
#define MESH_LINK_HANDSHAKE 2u

typedef struct {
    mesh_pair pair;
    uint8_t local_is_a;
    uint8_t phase;
    uint8_t out_flight; /* flight being sent, 0 for none */
    uint8_t out_index;  /* next fragment of it; out_count when all are sent */
    uint8_t out_count;
    uint8_t ack_due;
    uint8_t probing;          /* 1 while a PATH_CHALLENGE is live on probe_path */
    uint8_t response_due;     /* 1 when a PATH_RESPONSE is owed on response_path */
    uint8_t tx_route;         /* route selected by the last mesh_link_poll */
    uint8_t rekey_requested;  /* side A: peer sent REKEY_REQUEST on current */
    uint8_t rekey_req_active; /* side B: bounded REKEY_REQUEST schedule active */
    uint8_t seed[MESH_SEED_SIZE];
    uint8_t peer_pk[MESH_PK_SIZE];
    uint8_t out_commitment[MESH_HASH_SIZE];
    uint8_t generation[MESH_GENERATION_SIZE];
    uint8_t tag[MESH_HASH_SIZE];
    uint8_t path[MESH_PATH_MAX_SIZE];          /* route of the pending attempt */
    uint32_t path_len;
    uint8_t cand_path[MESH_PATH_MAX_SIZE];     /* side B: route of candidate session */
    uint32_t cand_path_len;
    uint8_t active_path[MESH_PATH_MAX_SIZE];   /* validated route of current session */
    uint32_t active_path_len;
    uint8_t probe_path[MESH_PATH_MAX_SIZE];    /* candidate route under PATH_CHALLENGE */
    uint32_t probe_path_len;
    uint8_t probe_token[MESH_NONCE_SIZE];
    uint8_t response_path[MESH_PATH_MAX_SIZE]; /* route owed a PATH_RESPONSE */
    uint32_t response_path_len;
    uint8_t response_token[MESH_NONCE_SIZE];
    uint64_t active_num; /* highest record number seen on active_path */
    uint64_t seq;
    uint64_t floor;      /* side B: lowest handshake sequence still acceptable */
    uint64_t started;
    uint64_t deadline;
    mesh_retry timer;
    mesh_retry ready;
    mesh_retry probe;
    mesh_retry rekey_req;
    mesh_assembly in;
    mesh_session session;
    mesh_initiator init;
    mesh_responder resp;
} mesh_link;

/*@ predicate mesh_link_valid{L}(mesh_link *l) =
      \valid(l) && (l->local_is_a == 0 || l->local_is_a == 1) &&
      l->phase <= 2 && l->out_flight <= 4 &&
      l->out_index <= l->out_count <= 8 && l->ack_due <= 1 &&
      l->path_len <= MESH_PATH_MAX_SIZE &&
      mesh_retry_valid(&l->timer) && mesh_retry_valid(&l->ready) &&
      mesh_retry_valid(&l->probe) && mesh_retry_valid(&l->rekey_req) &&
      mesh_assembly_valid(&l->in) && mesh_session_valid(&l->session); */

/* The link keeps its own copy of the signing seed. `floor` is side B's
   stored sequence floor for this peer, 1 for a peer never seen. Rejects a
   peer key equal to the local one. */
/*@ requires \valid(l);
    requires \valid_read(seed + (0 .. 31));
    requires \valid_read(local_pk + (0 .. 1951));
    requires \valid_read(peer_pk + (0 .. 1951));
    requires \separated(l, seed + (0 .. 31));
    requires \separated(l, local_pk + (0 .. 1951));
    requires \separated(l, peer_pk + (0 .. 1951));
    requires \valid_read(local_dk + (0 .. 2399));
    requires \valid_read(peer_ek + (0 .. 1183));
    requires \separated(l, local_dk + (0 .. 2399));
    requires \separated(l, peer_ek + (0 .. 1183));
    assigns *l;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> mesh_link_valid(l) && l->phase == 0; */
mesh_status mesh_link_init(mesh_link *l, const uint8_t *seed,
                           const uint8_t *local_pk, const uint8_t *peer_pk,
                           const uint8_t *local_dk, const uint8_t *peer_ek, uint64_t floor);

/* Overwrites the seed, the attempt and every session. */
/*@ requires mesh_link_valid(l);
    assigns *l;
    ensures mesh_link_valid(l) && l->phase == 0; */
void mesh_link_wipe(mesh_link *l);

/* Side A: starts a handshake to the peer on `path`, replacing a pending
   attempt. `seq` must be above every sequence used with this peer before
   and must be stored durably before this call. */
/*@ requires mesh_link_valid(l);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(path + (0 .. path_len - 1));
    requires \separated(l, path + (0 .. path_len - 1));
    assigns *l;
    ensures mesh_link_valid(l);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> l->phase == MESH_LINK_PROBING; */
mesh_status mesh_link_connect(mesh_link *l, uint64_t seq, const uint8_t *path,
                              uint32_t path_len, uint64_t now);

/* Side A: 1 when mesh_link_connect should be called: no attempt is pending
   and there is no current session or it is due for replacement. */
/*@ requires mesh_link_valid(l);
    assigns \nothing;
    ensures \result == 0 || \result == 1; */
int mesh_link_connect_due(const mesh_link *l, uint64_t now);

/* Writes the next datagram to send, if there is one. Call it after every
   mesh_link_receive and mesh_link_connect and then regularly, until it
   returns MESH_REJECT. It also ends an attempt or path probe whose time is up
   and drops expired sessions. */
/*@ requires mesh_link_valid(l);
    requires \valid(out + (0 .. MESH_UDP_CAP - 1));
    requires \valid(written);
    requires \separated(l, out + (0 .. MESH_UDP_CAP - 1));
    requires \separated(l, written);
    requires \separated(written, out + (0 .. MESH_UDP_CAP - 1));
    assigns *l, out[0 .. MESH_UDP_CAP - 1], *written;
    ensures mesh_link_valid(l);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> 1 <= *written <= MESH_UDP_CAP &&
      ((l->tx_route == 1 && 1 <= l->path_len <= MESH_PATH_MAX_SIZE) ||
       (l->tx_route == 2 && 1 <= l->active_path_len <= MESH_PATH_MAX_SIZE) ||
       (l->tx_route == 3 && 1 <= l->probe_path_len <= MESH_PATH_MAX_SIZE) ||
       (l->tx_route == 4 && 1 <= l->response_path_len <= MESH_PATH_MAX_SIZE)); */
mesh_status mesh_link_poll(mesh_link *l, uint8_t *out, uint32_t *written,
                           uint64_t now);

/* Like mesh_link_poll, and also copies into `path` the route that this
   datagram must be sent on (handshake, active, probed or response route). */
/*@ requires mesh_link_valid(l);
    requires \valid(out + (0 .. MESH_UDP_CAP - 1));
    requires \valid(written);
    requires \valid(path + (0 .. MESH_PATH_MAX_SIZE - 1));
    requires \valid(path_len);
    requires \separated(l, out + (0 .. MESH_UDP_CAP - 1), written,
                        path + (0 .. MESH_PATH_MAX_SIZE - 1), path_len);
    assigns *l, out[0 .. MESH_UDP_CAP - 1], *written,
            path[0 .. MESH_PATH_MAX_SIZE - 1], *path_len;
    ensures mesh_link_valid(l);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> 1 <= *written <= MESH_UDP_CAP &&
      1 <= *path_len <= MESH_PATH_MAX_SIZE; */
mesh_status mesh_link_poll_to(mesh_link *l, uint8_t *out, uint32_t *written,
                              uint8_t *path, uint32_t *path_len, uint64_t now);

/* Copies the validated route of the current session into `path`. Fails when
   there is no current session or no validated route for it. */
/*@ requires mesh_link_valid(l);
    requires \valid(path + (0 .. MESH_PATH_MAX_SIZE - 1));
    requires \valid(path_len);
    requires \separated(l, path + (0 .. MESH_PATH_MAX_SIZE - 1), path_len);
    assigns path[0 .. MESH_PATH_MAX_SIZE - 1], *path_len;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> 1 <= *path_len <= MESH_PATH_MAX_SIZE; */
mesh_status mesh_link_route(const mesh_link *l, uint8_t *path,
                            uint32_t *path_len);

/* Starts a bounded PATH_CHALLENGE probe toward `path` on the current session
   without changing active_path until a matching PATH_RESPONSE arrives. */
/*@ requires mesh_link_valid(l);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(path + (0 .. path_len - 1));
    requires \separated(l, path + (0 .. path_len - 1));
    assigns *l;
    ensures mesh_link_valid(l);
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_link_probe_path(mesh_link *l, const uint8_t *path,
                                 uint32_t path_len, uint64_t now);

#define MESH_LINK_NONE 0u
#define MESH_LINK_DATA 1u      /* pt holds *pt_len bytes of a DATA record */
#define MESH_LINK_CONNECTED 2u /* a new session is in use */
#define MESH_LINK_FLOOR 3u     /* side B: store l->floor durably before the next poll */
#define MESH_LINK_MIGRATED 4u  /* active_path changed after PATH_RESPONSE */
#define MESH_LINK_CLOSED 5u    /* peer closed the current session; pt[0] holds reason */

/* Handles one datagram that arrived on `path` (see mesh_path_encode).
   `reply` receives at most one datagram to send straight back to the
   source, never larger than the one received. MESH_REJECT means the
   datagram was dropped; that is the normal fate of anything unexpected and
   is not an error of the link. */
/*@ requires mesh_node_valid(n);
    requires mesh_link_valid(l);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(pt + (0 .. cap - 1));
    requires \valid(pt_len);
    requires \valid(reply + (0 .. 159));
    requires \valid(reply_len);
    requires \valid(event);
    requires \separated(n, l);
    requires \separated(n, d + (0 .. len - 1));
    requires \separated(n, path + (0 .. path_len - 1));
    requires \separated(n, pt + (0 .. cap - 1));
    requires \separated(n, pt_len);
    requires \separated(n, reply + (0 .. 159));
    requires \separated(n, reply_len);
    requires \separated(n, event);
    requires \separated(l, d + (0 .. len - 1));
    requires \separated(l, path + (0 .. path_len - 1));
    requires \separated(l, pt + (0 .. cap - 1));
    requires \separated(l, pt_len);
    requires \separated(l, reply + (0 .. 159));
    requires \separated(l, reply_len);
    requires \separated(l, event);
    requires \separated(pt + (0 .. cap - 1), d + (0 .. len - 1));
    requires \separated(pt + (0 .. cap - 1), path + (0 .. path_len - 1));
    requires \separated(pt + (0 .. cap - 1), pt_len);
    requires \separated(pt + (0 .. cap - 1), reply_len);
    requires \separated(pt + (0 .. cap - 1), event);
    requires \separated(reply + (0 .. 159), d + (0 .. len - 1));
    requires \separated(reply + (0 .. 159), path + (0 .. path_len - 1));
    requires \separated(reply + (0 .. 159), pt_len);
    requires \separated(reply + (0 .. 159), reply_len);
    requires \separated(reply + (0 .. 159), event);
    requires \separated(d + (0 .. len - 1), pt_len, reply_len, event);
    requires \separated(path + (0 .. path_len - 1), pt_len, reply_len, event);
    requires \separated(pt_len, reply_len);
    requires \separated(pt_len, event);
    requires \separated(reply_len, event);
    assigns *n, *l, pt[0 .. cap - 1], *pt_len, reply[0 .. 159], *reply_len,
            *event;
    ensures mesh_node_valid(n) && mesh_link_valid(l);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures *reply_len == 0 || *reply_len == 160;
    ensures *event <= 5 && *pt_len <= cap; */
mesh_status mesh_link_receive(mesh_node *n, mesh_link *l, const uint8_t *d,
                              uint32_t len, const uint8_t *path,
                              uint32_t path_len, uint8_t *pt, uint32_t cap,
                              uint32_t *pt_len, uint8_t *reply,
                              uint32_t *reply_len, uint8_t *event,
                              uint64_t now);

/* Seals one DATA record for the peer. Fails when there is no usable
   session yet, and for a payload outside 1 .. 1043 bytes. The link does not
   interpret the payload; the protobuf DATA envelope is the caller's. */
/*@ requires mesh_link_valid(l);
    requires \valid(out + (0 .. cap - 1));
    requires \valid(written);
    requires \valid_read(pt + (0 .. pt_len - 1));
    requires \separated(l, out + (0 .. cap - 1));
    requires \separated(l, written);
    requires \separated(l, pt + (0 .. pt_len - 1));
    requires \separated(out + (0 .. cap - 1), written);
    requires \separated(out + (0 .. cap - 1), pt + (0 .. pt_len - 1));
    assigns *l, out[0 .. cap - 1], *written;
    ensures mesh_link_valid(l);
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_link_send(mesh_link *l, uint8_t *out, uint32_t cap,
                           uint32_t *written, const uint8_t *pt,
                           uint32_t pt_len, uint64_t now);

/* Seals a 1-byte CLOSE record on the current session and tears down every
   session slot, pending attempt and path state on this link (preserving
   the highest activated sequence and side B's sequence floor). Send the
   resulting datagram on the route read beforehand via mesh_link_route. */
/*@ requires mesh_link_valid(l);
    requires \valid(out + (0 .. cap - 1));
    requires \valid(written);
    requires \separated(l, out + (0 .. cap - 1));
    requires \separated(l, written);
    requires \separated(out + (0 .. cap - 1), written);
    assigns *l, out[0 .. cap - 1], *written;
    ensures mesh_link_valid(l);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      *written <= MESH_RECORD_OVERHEAD + 3 && *written <= cap &&
      l->phase == 0 && l->session.current == 3; */
mesh_status mesh_link_close(mesh_link *l, uint8_t reason, uint8_t *out,
                            uint32_t cap, uint32_t *written, uint64_t now);

/* ------------------------------------------------------------ many peers */

/* Several links on one socket. Nothing here owns the links: the caller keeps
   them in an array and these functions say which one a datagram is for.

     k = mesh_route(links, count, d, len, path, path_len);
     if (k != MESH_NO_LINK)
         mesh_link_receive(node, &links[k], ...);
     else
         mesh_hub_receive(node, links, count, pool, pool_count, ...);

   mesh_hub_receive does both steps. An M1 names no link until it is whole,
   so its fragments are reassembled in a pool shared by all links and bounded
   per route; a probe is answered by the node alone. */
#define MESH_NO_LINK 0xffffffffu

/* 1 when the datagram is a record of one of this link's sessions, the
   cookie for its pending probe on `path`, or a fragment of the flight its
   pending attempt waits for on `path`. Syntax, route and nonce only;
   nothing is authenticated. */
/*@ requires mesh_link_valid(l);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    assigns \nothing;
    ensures \result == 0 || \result == 1; */
int mesh_link_wants(const mesh_link *l, const uint8_t *d, uint32_t len,
                    const uint8_t *path, uint32_t path_len);

/*@ predicate mesh_links_valid{L}(mesh_link *links, integer count) =
      \forall integer i; 0 <= i < count ==> mesh_link_valid(links + i); */

/* The first link that wants the datagram, or MESH_NO_LINK. */
/*@ requires mesh_links_valid(links, count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    assigns \nothing;
    ensures \result == MESH_NO_LINK || \result < count; */
uint32_t mesh_route(const mesh_link *links, uint32_t count, const uint8_t *d,
                    uint32_t len, const uint8_t *path, uint32_t path_len);

/* The answering link whose association a whole M1 names, or MESH_NO_LINK. */
/*@ requires mesh_links_valid(links, count);
    requires \valid_read(m1 + (0 .. MESH_M1_SIZE - 1));
    assigns \nothing;
    ensures \result == MESH_NO_LINK ||
      (\result < count && links[\result].local_is_a == 0); */
uint32_t mesh_route_m1(const mesh_link *links, uint32_t count,
                       const uint8_t *m1);

/* Answers a probe with a cookie for the route it came on. Syntax is checked
   before taking one unit of cookie_work; keeps no state and leaves n->work
   untouched. */
/*@ requires mesh_node_valid(n);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(reply + (0 .. 159));
    requires \valid(reply_len);
    requires \separated(n, reply + (0 .. 159), reply_len);
    requires \separated(d + (0 .. len - 1), n, reply + (0 .. 159), reply_len);
    requires \separated(path + (0 .. path_len - 1), n, reply + (0 .. 159),
                        reply_len);
    assigns n->cookie_work.tokens, n->cookie_work.last, n->cookies,
            reply[0 .. 159], *reply_len;
    ensures mesh_node_valid(n);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> *reply_len == 160;
    ensures \result == MESH_REJECT ==> *reply_len == \old(*reply_len); */
mesh_status mesh_node_probe(mesh_node *n, const uint8_t *d, uint32_t len,
                            const uint8_t *path, uint32_t path_len,
                            uint8_t *reply, uint32_t *reply_len, uint64_t now);

/* One M1 being reassembled, and the route its fragments come on. */
typedef struct {
    mesh_assembly a;
    uint32_t path_len;
    uint8_t path[MESH_PATH_MAX_SIZE];
} mesh_entry;

/*@ predicate mesh_entry_valid{L}(mesh_entry *e) =
      \valid(e) && mesh_assembly_valid(&e->a) &&
      e->path_len <= MESH_PATH_MAX_SIZE;
    predicate mesh_pool_valid{L}(mesh_entry *pool, integer count) =
      \valid(pool + (0 .. count - 1)) &&
      (\forall integer i; 0 <= i < count ==> mesh_entry_valid(pool + i)); */

/*@ requires \valid(pool + (0 .. count - 1));
    assigns pool[0 .. count - 1];
    ensures mesh_pool_valid(pool, count);
    ensures \forall integer i; 0 <= i < count ==>
      pool[i].a.active == 0 && pool[i].a.complete == 0 &&
      pool[i].path_len == 0; */
void mesh_pool_init(mesh_entry *pool, uint32_t count);

#define MESH_NO_ENTRY 0xffffffffu

/* Adds a fragment of an M1 whose cookie has been checked for `path`. It
   joins the reassembly with the same route, nonce and commitment, or starts
   one in an entry that is free, finished or expired, unless that route
   already has `per_path` reassemblies in progress. Nothing in progress is
   ever evicted, and a refused fragment never claims a fresh entry. Returns
   the entry, or MESH_NO_ENTRY when the fragment was refused. When
   pool[entry].a.complete is set, pool[entry].a.data holds the whole M1 and
   the caller must release the entry after using it. */
/*@ requires mesh_pool_valid(pool, count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \separated(pool + (0 .. count - 1), d + (0 .. len - 1));
    requires \separated(pool + (0 .. count - 1), path + (0 .. path_len - 1));
    assigns pool[0 .. count - 1];
    ensures mesh_pool_valid(pool, count);
    ensures \result == MESH_NO_ENTRY ||
      (\result < count && pool[\result].a.active == 1 &&
       pool[\result].a.flight == 1); */
uint32_t mesh_pool_add(mesh_entry *pool, uint32_t count, uint32_t per_path,
                       const uint8_t *d, uint32_t len, const uint8_t *path,
                       uint32_t path_len, uint64_t now);

/*@ requires mesh_pool_valid(pool, count);
    requires index < count;
    assigns pool[index];
    ensures mesh_pool_valid(pool, count);
    ensures pool[index].a.active == 0 && pool[index].a.complete == 0 &&
      pool[index].path_len == 0; */
void mesh_pool_release(mesh_entry *pool, uint32_t count, uint32_t index);

/* Hands a whole M1 that arrived on `path` to an answering link. On a fresh
   authentic M1 *event is set to MESH_LINK_FLOOR; on a repeat or rejection
   *event is untouched and any in-progress M3 reassembly or pending attempt
   is left intact unless a post-authentication crypto failure occurred. */
/*@ requires mesh_node_valid(n);
    requires mesh_link_valid(l);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(m1 + (0 .. MESH_M1_SIZE - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(event);
    requires \separated(n, l, event);
    requires \separated(l, m1 + (0 .. MESH_M1_SIZE - 1));
    requires \separated(l, path + (0 .. path_len - 1));
    requires \separated(event, m1 + (0 .. MESH_M1_SIZE - 1));
    requires \separated(event, path + (0 .. path_len - 1));
    assigns n->work, *l, *event;
    ensures mesh_node_valid(n);
    ensures mesh_link_valid(l);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures *event == \old(*event) || *event == MESH_LINK_FLOOR; */
mesh_status mesh_link_accept_m1(mesh_node *n, mesh_link *l, const uint8_t *m1,
                                const uint8_t *path, uint32_t path_len,
                                uint8_t *event, uint64_t now);

/*@ predicate mesh_hub_valid{L}(mesh_node *n, mesh_link *links, integer count,
                                mesh_entry *pool, integer pool_count) =
      mesh_node_valid(n) && \valid(links + (0 .. count - 1)) &&
      mesh_links_valid(links, count) && mesh_pool_valid(pool, pool_count) &&
      \separated(n, links + (0 .. count - 1), pool + (0 .. pool_count - 1)); */

/* Receives one datagram for a set of links: routes it, answers a probe,
   or feeds an M1 fragment to the pool and hands a whole M1 to the link it
   names. *which is the link concerned, or MESH_NO_LINK. The other outputs
   are those of mesh_link_receive. */
/*@ requires mesh_hub_valid(n, links, count, pool, pool_count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(pt + (0 .. cap - 1));
    requires \valid(pt_len);
    requires \valid(reply + (0 .. 159));
    requires \valid(reply_len);
    requires \valid(event);
    requires \valid(which);
    requires \separated(n, links + (0 .. count - 1), pool + (0 .. pool_count - 1),
                        pt + (0 .. cap - 1), pt_len, reply + (0 .. 159),
                        reply_len, event, which);
    requires \separated(d + (0 .. len - 1), n, links + (0 .. count - 1),
                        pool + (0 .. pool_count - 1), pt + (0 .. cap - 1),
                        pt_len, reply + (0 .. 159), reply_len, event, which);
    requires \separated(path + (0 .. path_len - 1), n, links + (0 .. count - 1),
                        pool + (0 .. pool_count - 1), pt + (0 .. cap - 1),
                        pt_len, reply + (0 .. 159), reply_len, event, which);
    assigns *n, links[0 .. count - 1], pool[0 .. pool_count - 1],
            pt[0 .. cap - 1], *pt_len, reply[0 .. 159], *reply_len, *event,
            *which;
    ensures mesh_hub_valid(n, links, count, pool, pool_count);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures *which == MESH_NO_LINK || *which < count;
    ensures *reply_len == 0 || *reply_len == 160;
    ensures *event <= 5 && *pt_len <= cap;
    ensures *event != MESH_LINK_NONE ==> *which < count; */
mesh_status mesh_hub_receive(mesh_node *n, mesh_link *links, uint32_t count,
                             mesh_entry *pool, uint32_t pool_count,
                             uint32_t per_path, const uint8_t *d, uint32_t len,
                             const uint8_t *path, uint32_t path_len,
                             uint8_t *pt, uint32_t cap, uint32_t *pt_len,
                             uint8_t *reply, uint32_t *reply_len,
                             uint8_t *event, uint32_t *which, uint64_t now);

/* ------------------------------------------------ untrusted relay & peers */

/* Layer-2 UDP relay and reflexive endpoint discovery (relay). The relay
   holds no signing or session keys: it checks return-routability with cookies,
   assigns 16-byte circuit ids in a non-evicting table capped per client IP,
   reports live candidate circuits and reflexive UDP addresses, and forwards
   opaque datagrams. Base Forward and Trunk headers use at most 26 and
   37 bytes respectively. An optional report on a small activation or
   path check uses at most 36 bytes of fields. A 1,163-byte application
   packet fits both paths. */

#define MESH_RELAY_KIND_HELLO 1u
#define MESH_RELAY_KIND_CHALLENGE 2u
#define MESH_RELAY_KIND_BIND 3u
#define MESH_RELAY_KIND_PEERS 4u
#define MESH_RELAY_KIND_FORWARD 5u
#define MESH_RELAY_KIND_TRUNK_FORWARD 6u

#define MESH_RELAY_CIRCUIT_SIZE 16u
#define MESH_RELAY_TOKEN_SIZE 16u
#define MESH_RELAY_NONCE_SIZE 16u
#define MESH_RELAY_HELLO_SIZE 131u
#define MESH_RELAY_BIND_SIZE 181u
#define MESH_RELAY_BIND_REPORT_SIZE 183u
#define MESH_RELAY_BIND_TOKEN_SIZE 199u
#define MESH_RELAY_BIND_MAX_SIZE 201u
#define MESH_RELAY_MAX_CANDIDATES 4u
#define MESH_RELAY_PEERS_MAX_SIZE 320u
#define MESH_RELAY_FORWARD_HEADER_SIZE 26u
#define MESH_RELAY_MAX_INNER 1174u
#define MESH_RELAY_MAX_HOPS 4u
#define MESH_RELAY_SHORT_ID_SIZE 8u
#define MESH_RELAY_TRUNK_HEADER_SIZE 37u
#define MESH_RELAY_TRUNK_MAX_INNER 1163u
#define MESH_RELAY_TTL_MS 30000u
#define MESH_RELAY_MAX_SLOTS 65536u
#define MESH_RELAY_NO_SLOT 0xffffffffu

typedef struct {
    uint8_t hop_ttl;
    uint16_t inner_len;
    uint8_t src_relay[MESH_RELAY_SHORT_ID_SIZE];
    uint8_t dst_relay[MESH_RELAY_SHORT_ID_SIZE];
    uint16_t src_slot;
    uint16_t dst_slot;
} mesh_relay_trunk;

typedef struct {
    uint8_t circuit_id[MESH_RELAY_CIRCUIT_SIZE];
} mesh_relay_candidate;

typedef struct {
    uint8_t nonce[MESH_RELAY_NONCE_SIZE];
    uint8_t self_circuit[MESH_RELAY_CIRCUIT_SIZE];
    uint8_t self_token[MESH_RELAY_TOKEN_SIZE];
    uint8_t self_family;
    uint8_t self_ip[16];
    uint16_t self_port;
    uint8_t peer_id[MESH_ID_SIZE];
    uint8_t count;
    mesh_relay_candidate candidates[MESH_RELAY_MAX_CANDIDATES];
} mesh_relay_peers;

#define MESH_RELAY_PKT_COST 1000u

typedef struct {
    uint8_t active;
    uint8_t family;
    uint16_t port;
    uint32_t path_len;
    uint64_t expires;
    uint8_t ip[16];
    uint8_t circuit_id[MESH_RELAY_CIRCUIT_SIZE];
    uint8_t token[MESH_RELAY_TOKEN_SIZE];
    uint8_t node_id[MESH_ID_SIZE];
    uint8_t path[MESH_PATH_MAX_SIZE];
    mesh_rate_bucket fwd_pkts;
    mesh_rate_bucket fwd_bytes;
    uint8_t report_path;
} mesh_relay_slot;

typedef struct {
    uint8_t boot_id[MESH_BOOT_ID_SIZE];
    mesh_cookie_keys cookies;
    mesh_bucket work;
    mesh_rate_bucket total_pkts;
    mesh_rate_bucket total_bytes;
    uint32_t slot_pkt_cap;
    uint32_t slot_pkt_per_ms;
    uint32_t slot_byte_cap;
    uint32_t slot_byte_per_ms;
    /* Optional single-hop report. Zero ID disables it. The listener sets
     * trace_transport to the ClientTransport value from relay.proto. */
    uint8_t trace_id[MESH_RELAY_SHORT_ID_SIZE];
    uint8_t trace_transport;
} mesh_relay;

/*@ predicate mesh_relay_valid{L}(mesh_relay *r) =
      \valid(r) && mesh_cookie_keys_valid(&r->cookies) &&
      mesh_bucket_valid(&r->work) &&
      mesh_rate_bucket_ok(&r->total_pkts) &&
      mesh_rate_bucket_ok(&r->total_bytes) &&
      (r->slot_pkt_per_ms == 0 || r->slot_pkt_cap >= 1) &&
      (r->slot_byte_per_ms == 0 || r->slot_byte_cap >= 1);
    predicate mesh_relay_slot_ok{L}(mesh_relay_slot *s) =
      mesh_rate_bucket_ok(&s->fwd_pkts) &&
      mesh_rate_bucket_ok(&s->fwd_bytes);
    predicate mesh_relay_slots_valid{L}(mesh_relay_slot *slots,
                                        integer count) =
      \valid(slots + (0 .. count - 1)) &&
      (\forall integer i; 0 <= i < count ==> mesh_relay_slot_ok(&slots[i])); */

/* Relay datagram kind (1..6) after protobuf dispatch; 0 if not. */
/*@ requires \valid_read(d + (0 .. len - 1));
    assigns \nothing;
    ensures \result == 0 || (1 <= \result <= 6 && len <= MESH_UDP_CAP); */
uint8_t mesh_relay_datagram_kind(const uint8_t *d, uint32_t len);

/* Encodes a 131-byte HELLO request (same size as CHALLENGE: zero amplification). */
/*@ requires \valid(out + (0 .. MESH_RELAY_HELLO_SIZE - 1));
    requires \valid_read(node_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \separated(out + (0 .. MESH_RELAY_HELLO_SIZE - 1),
                        node_id + (0 .. MESH_ID_SIZE - 1),
                        nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    assigns out[0 .. MESH_RELAY_HELLO_SIZE - 1];
    ensures out[0] == 0x5a && out[1] == 0x80 && out[2] == 1; */
void mesh_relay_hello_encode(uint8_t *out, const uint8_t *node_id,
                             const uint8_t *nonce);

/*@ requires \valid_read(d + (0 .. len - 1));
    assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      len == MESH_RELAY_HELLO_SIZE || len == MESH_RELAY_HELLO_SIZE + 2; */
mesh_status mesh_relay_hello_check(const uint8_t *d, uint32_t len);

/* Checks a 131-byte CHALLENGE against the caller's node_id and bind nonce. */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(node_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      len == MESH_RELAY_HELLO_SIZE || len == MESH_RELAY_HELLO_SIZE + 2; */
mesh_status mesh_relay_challenge_check(const uint8_t *d, uint32_t len,
                                       const uint8_t *node_id,
                                       const uint8_t *nonce);

/* Builds a 181-byte BIND from a verified CHALLENGE, requesting live circuits
   and reflexive direct endpoints for `peer_id` (or all-zero to bind only). */
/*@ requires \valid(out + (0 .. MESH_RELAY_BIND_SIZE - 1));
    requires \valid_read(challenge + (0 .. challenge_len - 1));
    requires \valid_read(node_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \valid_read(peer_id + (0 .. MESH_ID_SIZE - 1));
    requires \separated(out + (0 .. MESH_RELAY_BIND_SIZE - 1),
                        challenge + (0 .. challenge_len - 1),
                        node_id + (0 .. MESH_ID_SIZE - 1),
                        nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1),
                        peer_id + (0 .. MESH_ID_SIZE - 1));
    assigns out[0 .. MESH_RELAY_BIND_SIZE - 1];
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> out[0] == 0x6a && out[1] == 0xb2 && out[2] == 1; */
mesh_status mesh_relay_bind_encode(uint8_t *out, const uint8_t *challenge,
                                   uint32_t challenge_len,
                                   const uint8_t *node_id,
                                   const uint8_t *nonce,
                                   const uint8_t *peer_id);

/* Requests inbound hop reports on relays that advertise support. Returns
   the actual BIND datagram size, or zero on an invalid CHALLENGE. */
/*@ requires \valid(out + (0 .. MESH_RELAY_BIND_REPORT_SIZE - 1));
    requires \valid_read(challenge + (0 .. challenge_len - 1));
    requires \valid_read(node_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \valid_read(peer_id + (0 .. MESH_ID_SIZE - 1));
    requires \separated(out + (0 .. MESH_RELAY_BIND_REPORT_SIZE - 1),
                        challenge + (0 .. challenge_len - 1),
                        node_id + (0 .. MESH_ID_SIZE - 1),
                        nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1),
                        peer_id + (0 .. MESH_ID_SIZE - 1));
    assigns out[0 .. MESH_RELAY_BIND_REPORT_SIZE - 1];
    ensures \result == 0 || \result == MESH_RELAY_BIND_SIZE ||
            \result == MESH_RELAY_BIND_REPORT_SIZE; */
uint32_t mesh_relay_bind_request_reports(uint8_t *out, const uint8_t *challenge,
                                         uint32_t challenge_len,
                                         const uint8_t *node_id,
                                         const uint8_t *nonce,
                                         const uint8_t *peer_id);

/* Requests inbound hop reports and, when `token` is non-NULL and non-zero,
   hands over that circuit onto the new path on relays that advertise support.
   Returns the actual BIND datagram size, or zero on an invalid CHALLENGE. */
/*@ requires \valid(out + (0 .. MESH_RELAY_BIND_MAX_SIZE - 1));
    requires \valid_read(challenge + (0 .. challenge_len - 1));
    requires \valid_read(node_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \valid_read(peer_id + (0 .. MESH_ID_SIZE - 1));
    requires token == \null || \valid_read(token + (0 .. MESH_RELAY_TOKEN_SIZE - 1));
    requires \separated(out + (0 .. MESH_RELAY_BIND_MAX_SIZE - 1),
                        challenge + (0 .. challenge_len - 1),
                        node_id + (0 .. MESH_ID_SIZE - 1),
                        nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1),
                        peer_id + (0 .. MESH_ID_SIZE - 1));
    requires token == \null ||
             \separated(out + (0 .. MESH_RELAY_BIND_MAX_SIZE - 1),
                        token + (0 .. MESH_RELAY_TOKEN_SIZE - 1));
    assigns out[0 .. MESH_RELAY_BIND_MAX_SIZE - 1];
    ensures \result == 0 || \result == MESH_RELAY_BIND_SIZE ||
            \result == MESH_RELAY_BIND_REPORT_SIZE ||
            \result == MESH_RELAY_BIND_TOKEN_SIZE ||
            \result == MESH_RELAY_BIND_MAX_SIZE; */
uint32_t mesh_relay_bind_handover(uint8_t *out, const uint8_t *challenge,
                                  uint32_t challenge_len,
                                  const uint8_t *node_id,
                                  const uint8_t *nonce,
                                  const uint8_t *peer_id,
                                  const uint8_t *token);

/* Decodes a PEERS reply matching `expected_nonce`. */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(expected_nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \valid(out);
    requires \separated(out, d + (0 .. len - 1),
                        expected_nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    assigns *out;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      out->count <= MESH_RELAY_MAX_CANDIDATES &&
      (out->self_family == 4 || out->self_family == 6) &&
      out->self_port > 0 &&
      len <= MESH_RELAY_PEERS_MAX_SIZE; */
mesh_status mesh_relay_peers_decode(const uint8_t *d, uint32_t len,
                                    const uint8_t *expected_nonce,
                                    mesh_relay_peers *out);

/* Encodes a canonical PEERS reply with up to four candidates. */
/*@ requires \valid(out + (0 .. MESH_RELAY_PEERS_MAX_SIZE - 1));
    requires \valid(written);
    requires \valid_read(msg);
    requires \separated(out + (0 .. MESH_RELAY_PEERS_MAX_SIZE - 1), written, msg);
    assigns out[0 .. MESH_RELAY_PEERS_MAX_SIZE - 1], *written;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      msg->count <= MESH_RELAY_MAX_CANDIDATES &&
      *written <= MESH_RELAY_PEERS_MAX_SIZE;
    ensures \result == MESH_REJECT ==> *written == \old(*written); */
mesh_status mesh_relay_peers_encode(uint8_t *out, uint32_t *written,
                                    const mesh_relay_peers *msg);

/* Wraps an opaque session or enrollment datagram in a variable-length FORWARD header with
   explicit `hop_ttl` (`0..=MESH_RELAY_MAX_HOPS`). */
/*@ requires \valid(out + (0 .. cap - 1));
    requires \valid(written);
    requires \valid_read(circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1));
    requires \valid_read(inner + (0 .. inner_len - 1));
    requires \separated(out + (0 .. cap - 1), written,
                        circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1),
                        inner + (0 .. inner_len - 1));
    assigns out[0 .. cap - 1], *written;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      hop_ttl <= MESH_RELAY_MAX_HOPS &&
      5 <= inner_len <= MESH_RELAY_MAX_INNER &&
      inner_len < *written <= MESH_RELAY_FORWARD_HEADER_SIZE + inner_len &&
      *written <= cap && *written <= MESH_UDP_CAP;
    ensures \result == MESH_REJECT ==> *written == \old(*written); */
mesh_status mesh_relay_forward_wrap_ttl(uint8_t *out, uint32_t cap,
                                        uint32_t *written,
                                        const uint8_t *circuit_id,
                                        uint8_t hop_ttl, const uint8_t *inner,
                                        uint32_t inner_len);

/* Wraps an opaque session datagram in a variable-length FORWARD header for `circuit_id`
   initialized to `hop_ttl = MESH_RELAY_MAX_HOPS`. */
/*@ requires \valid(out + (0 .. cap - 1));
    requires \valid(written);
    requires \valid_read(circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1));
    requires \valid_read(inner + (0 .. inner_len - 1));
    requires \separated(out + (0 .. cap - 1), written,
                        circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1),
                        inner + (0 .. inner_len - 1));
    assigns out[0 .. cap - 1], *written;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      5 <= inner_len <= MESH_RELAY_MAX_INNER &&
      inner_len < *written <= MESH_RELAY_FORWARD_HEADER_SIZE + inner_len &&
      *written <= cap && *written <= MESH_UDP_CAP;
    ensures \result == MESH_REJECT ==> *written == \old(*written); */
mesh_status mesh_relay_forward_wrap(uint8_t *out, uint32_t cap,
                                    uint32_t *written,
                                    const uint8_t *circuit_id,
                                    const uint8_t *inner, uint32_t inner_len);

/* Unwraps a FORWARD datagram including its bounded `hop_ttl` (`0..=4`). */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid(circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1));
    requires \valid(hop_ttl);
    requires \valid(inner_off);
    requires \valid(inner_len);
    requires \separated(d + (0 .. len - 1),
                        circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1),
                        hop_ttl, inner_off, inner_len);
    assigns circuit_id[0 .. MESH_RELAY_CIRCUIT_SIZE - 1], *hop_ttl, *inner_off,
            *inner_len;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      *hop_ttl <= MESH_RELAY_MAX_HOPS &&
      5 <= *inner_len <= MESH_RELAY_MAX_INNER &&
      *inner_off + *inner_len <= len && len <= MESH_UDP_CAP; */
mesh_status mesh_relay_forward_unwrap_ttl(const uint8_t *d, uint32_t len,
                                          uint8_t *circuit_id, uint8_t *hop_ttl,
                                          uint32_t *inner_off,
                                          uint32_t *inner_len);

/* Unwraps a FORWARD datagram, validating the inner session header and copying
   the 16-byte circuit_id. The inner bytes sit at d[*inner_off .. *inner_off + *inner_len). */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid(circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1));
    requires \valid(inner_off);
    requires \valid(inner_len);
    requires \separated(d + (0 .. len - 1),
                        circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1),
                        inner_off, inner_len);
    assigns circuit_id[0 .. MESH_RELAY_CIRCUIT_SIZE - 1], *inner_off,
            *inner_len;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      5 <= *inner_len <= MESH_RELAY_MAX_INNER &&
      *inner_off + *inner_len <= len && len <= MESH_UDP_CAP; */
mesh_status mesh_relay_forward_unwrap(const uint8_t *d, uint32_t len,
                                      uint8_t *circuit_id, uint32_t *inner_off,
                                      uint32_t *inner_len);

/* Encodes a TRUNK_FORWARD frame with at most 37 bytes of overhead (`37 + inner_len <= 1200`),
   enforcing `1 <= hop_ttl <= MESH_RELAY_MAX_HOPS`, non-zero 64-bit relay prefixes,
   and `src_relay != dst_relay`. */
/*@ requires \valid(out + (0 .. cap - 1));
    requires \valid(written);
    requires \valid_read(hdr);
    requires \valid_read(inner + (0 .. inner_len - 1));
    requires \separated(out + (0 .. cap - 1), written, hdr,
                        inner + (0 .. inner_len - 1));
    assigns out[0 .. cap - 1], *written;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      1 <= hdr->hop_ttl <= MESH_RELAY_MAX_HOPS &&
      5 <= inner_len <= MESH_RELAY_TRUNK_MAX_INNER &&
      hdr->inner_len == inner_len &&
      inner_len < *written <= MESH_RELAY_TRUNK_HEADER_SIZE + inner_len &&
      *written <= cap && *written <= MESH_UDP_CAP;
    ensures \result == MESH_REJECT ==> *written == \old(*written); */
mesh_status mesh_relay_trunk_encode(uint8_t *out, uint32_t cap,
                                    uint32_t *written,
                                    const mesh_relay_trunk *hdr,
                                    const uint8_t *inner, uint32_t inner_len);

/* Decodes and strictly validates an inter-relay TRUNK_FORWARD datagram. */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid(hdr);
    requires \valid(inner_off);
    requires \separated(d + (0 .. len - 1), hdr, inner_off);
    assigns *hdr, *inner_off;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      1 <= hdr->hop_ttl <= MESH_RELAY_MAX_HOPS &&
      5 <= hdr->inner_len <= MESH_RELAY_TRUNK_MAX_INNER &&
      *inner_off + hdr->inner_len <= len && len <= MESH_UDP_CAP; */
mesh_status mesh_relay_trunk_decode(const uint8_t *d, uint32_t len,
                                    mesh_relay_trunk *hdr,
                                    uint32_t *inner_off);

/* Intermediate transit relay step: validates `d[0..len)`, enforces `hop_ttl >= 2`
   (reserving >= 1 hop for final egress delivery), forwards the opaque inner datagram, and
   strictly decrements the decoded hop count. */
/*@ requires \valid(out + (0 .. cap - 1));
    requires \valid(written);
    requires \valid_read(d + (0 .. len - 1));
    requires \valid(hdr);
    requires \separated(out + (0 .. cap - 1), written, d + (0 .. len - 1), hdr);
    assigns out[0 .. cap - 1], *written, *hdr;
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      1 <= hdr->hop_ttl < MESH_RELAY_MAX_HOPS &&
      *written <= cap && *written <= MESH_UDP_CAP && len <= MESH_UDP_CAP;
    ensures \result == MESH_REJECT ==> *written == \old(*written); */
mesh_status mesh_relay_trunk_step(uint8_t *out, uint32_t cap,
                                  uint32_t *written, const uint8_t *d,
                                  uint32_t len, mesh_relay_trunk *hdr);

/*@ requires \valid(r);
    requires \valid_read(boot_id + (0 .. MESH_BOOT_ID_SIZE - 1));
    requires \separated(r, boot_id + (0 .. MESH_BOOT_ID_SIZE - 1));
    requires work_cap >= 1 && work_interval_ms >= 1;
    assigns *r;
    ensures mesh_relay_valid(r); */
void mesh_relay_init(mesh_relay *r, const uint8_t *boot_id, uint32_t work_cap,
                     uint64_t work_interval_ms, uint64_t now);

/* Configures per-circuit and global FORWARD packet and byte rate limits on an
   initialized open relay. Any `*_per_ms == 0` disables that specific cap. */
/*@ requires mesh_relay_valid(r);
    requires slot_pkt_per_ms == 0 || slot_pkt_cap >= 1;
    requires slot_byte_per_ms == 0 || slot_byte_cap >= 1;
    requires total_pkt_per_ms == 0 || total_pkt_cap >= 1;
    requires total_byte_per_ms == 0 || total_byte_cap >= 1;
    assigns *r;
    ensures mesh_relay_valid(r); */
void mesh_relay_set_limits(mesh_relay *r, uint32_t slot_pkt_cap,
                           uint32_t slot_pkt_per_ms, uint32_t slot_byte_cap,
                           uint32_t slot_byte_per_ms, uint32_t total_pkt_cap,
                           uint32_t total_pkt_per_ms, uint32_t total_byte_cap,
                           uint32_t total_byte_per_ms, uint64_t now);

/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires \valid(slots + (0 .. slot_count - 1));
    assigns slots[0 .. slot_count - 1];
    ensures \forall integer j; 0 <= j < slot_count ==> slots[j].report_path == 0;
    ensures mesh_relay_slots_valid(slots, slot_count);
    ensures \forall integer i; 0 <= i < slot_count ==>
      slots[i].active == 0 && slots[i].path_len == 0; */
void mesh_relay_slots_init(mesh_relay_slot *slots, uint32_t slot_count);

/* Handles one relay datagram arriving at the relay on `path`. On MESH_OK,
   `out` holds `*out_len` bytes to send on `dst_path` (`*dst_path_len` bytes). */
/*@ requires mesh_relay_valid(r);
    requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(out + (0 .. MESH_UDP_CAP - 1));
    requires \valid(out_len);
    requires \valid(dst_path + (0 .. MESH_PATH_MAX_SIZE - 1));
    requires \valid(dst_path_len);
    requires \separated(r, slots + (0 .. slot_count - 1),
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    requires \separated(d + (0 .. len - 1), r, slots + (0 .. slot_count - 1),
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    requires \separated(path + (0 .. path_len - 1), r,
                        slots + (0 .. slot_count - 1),
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    assigns *r, slots[0 .. slot_count - 1], out[0 .. MESH_UDP_CAP - 1],
            *out_len, dst_path[0 .. MESH_PATH_MAX_SIZE - 1], *dst_path_len;
    ensures mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      1 <= *out_len <= MESH_UDP_CAP &&
      1 <= *dst_path_len <= MESH_PATH_MAX_SIZE;
    ensures \result == MESH_REJECT ==>
      *out_len == 0 && *dst_path_len == 0; */
mesh_status mesh_relay_receive(mesh_relay *r, mesh_relay_slot *slots,
                               uint32_t slot_count, uint32_t per_ip,
                               const uint8_t *d, uint32_t len,
                               const uint8_t *path, uint32_t path_len,
                               uint8_t *out, uint32_t *out_len,
                               uint8_t *dst_path, uint32_t *dst_path_len,
                               uint64_t now);

/* Verifies that `path[0..path_len)` owns an active, unexpired local slot with a
   non-zero circuit_id, charges its per-slot and global FORWARD packet/byte rate
   buckets for `bytes`, and writes the slot index (`< slot_count`) to `*out_slot_idx`. */
/*@ requires mesh_relay_valid(r);
    requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(out_slot_idx);
    requires \separated(r, slots + (0 .. slot_count - 1),
                        path + (0 .. path_len - 1), out_slot_idx);
    assigns *r, slots[0 .. slot_count - 1], *out_slot_idx;
    ensures mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      *out_slot_idx < slot_count &&
      slots[*out_slot_idx].active != 0 &&
      now < slots[*out_slot_idx].expires;
    ensures \result == MESH_REJECT ==> *out_slot_idx == \old(*out_slot_idx); */
mesh_status mesh_relay_charge_path(mesh_relay *r, mesh_relay_slot *slots,
                                   uint32_t slot_count, const uint8_t *path,
                                   uint32_t path_len, uint32_t bytes,
                                   uint32_t *out_slot_idx, uint64_t now);

/* Clears every slot bound from `path[0..path_len)` and returns how many
   there were. A relay calls it when the connection behind the path is closed:
   nothing can reach the client there any more, and the client's next
   connection needs room under the limit of slots for one node at one
   address. */
/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(path + (0 .. path_len - 1));
    requires \separated(slots + (0 .. slot_count - 1),
                        path + (0 .. path_len - 1));
    assigns slots[0 .. slot_count - 1];
    ensures mesh_relay_slots_valid(slots, slot_count);
    ensures \result <= slot_count; */
uint32_t mesh_relay_release_path(mesh_relay_slot *slots, uint32_t slot_count,
                                 const uint8_t *path, uint32_t path_len);

/* ------------------------------------ decentralized peer key exchange */

/* Cookie-gated, one-way sealed contact delivery
   (enrollment), usable directly over UDP or inside relay FORWARD frames.
   Every accepted key is checked against its self-certifying 48-byte SHA-384
   NodeId (`mesh_identity(pk) == expected_id`). */

#define MESH_ENROLL_KIND_PROBE 1u
#define MESH_ENROLL_KIND_COOKIE 2u
#define MESH_ENROLL_KIND_PUSH 3u

#define MESH_ENROLL_NONCE_SIZE 16u
#define MESH_ENROLL_HELLO_SIZE 182u
#define MESH_INVITE_SECRET_SIZE 32u

/* A sealed introduction occupies five 1035-byte EnrollPush packets. */
#define MESH_CONTACT_SIZE (MESH_PK_SIZE + MESH_KEM_PK_SIZE)
#define MESH_INTRO_SIZE (MESH_KEM_CT_SIZE + MESH_CONTACT_SIZE + 16u)
#define MESH_INTRO_PARTS 5u
#define MESH_INTRO_PART_SIZE (MESH_INTRO_SIZE / MESH_INTRO_PARTS)
#define MESH_INTRO_PUSH_SIZE (187u + MESH_INTRO_PART_SIZE)

/* All buffers have their fixed protocol lengths and must be disjoint.
   Seal writes MESH_INTRO_SIZE bytes. Open writes MESH_CONTACT_SIZE bytes.
   Use only after cookie and fragment authentication. */
/*@ requires \valid(out + (0 .. 4239));
    requires \valid_read(ek + (0 .. 1183));
    requires \valid_read(nonce + (0 .. 15));
    requires \valid_read(sender + (0 .. 47));
    requires \valid_read(target + (0 .. 47));
    requires \valid_read(pk + (0 .. 3135));
    requires \separated(out + (0 .. 4239), ek + (0 .. 1183));
    requires \separated(out + (0 .. 4239), nonce + (0 .. 15));
    requires \separated(out + (0 .. 4239), sender + (0 .. 47));
    requires \separated(out + (0 .. 4239), target + (0 .. 47));
    requires \separated(out + (0 .. 4239), pk + (0 .. 3135));
    assigns out[0 .. 4239];
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_intro_seal(uint8_t *out, const uint8_t *ek, const uint8_t *nonce,
                            const uint8_t *sender, const uint8_t *target, const uint8_t *pk);
/*@ requires \valid(pk + (0 .. 3135));
    requires \valid_read(dk + (0 .. 2399));
    requires \valid_read(nonce + (0 .. 15));
    requires \valid_read(sender + (0 .. 47));
    requires \valid_read(target + (0 .. 47));
    requires \valid_read(box + (0 .. 4239));
    requires \separated(pk + (0 .. 3135), dk + (0 .. 2399));
    requires \separated(pk + (0 .. 3135), nonce + (0 .. 15));
    requires \separated(pk + (0 .. 3135), sender + (0 .. 47));
    requires \separated(pk + (0 .. 3135), target + (0 .. 47));
    requires \separated(pk + (0 .. 3135), box + (0 .. 4239));
    assigns pk[0 .. 3135];
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_intro_open(uint8_t *pk, const uint8_t *dk, const uint8_t *nonce,
                            const uint8_t *sender, const uint8_t *target, const uint8_t *box);
/*@ requires \valid(tag + (0 .. 47));
    requires \valid_read(secret + (0 .. 31));
    requires \valid_read(nonce + (0 .. 15));
    requires \valid_read(sender + (0 .. 47));
    requires \valid_read(target + (0 .. 47));
    requires \valid_read(chunk + (0 .. 847));
    requires \separated(tag + (0 .. 47), secret + (0 .. 31));
    requires \separated(tag + (0 .. 47), nonce + (0 .. 15));
    requires \separated(tag + (0 .. 47), sender + (0 .. 47));
    requires \separated(tag + (0 .. 47), target + (0 .. 47));
    requires \separated(tag + (0 .. 47), chunk + (0 .. 847));
    assigns tag[0 .. 47]; */
void mesh_intro_tag(uint8_t *tag, const uint8_t *secret, const uint8_t *nonce,
                    const uint8_t *sender, const uint8_t *target,
                    uint8_t part, const uint8_t *chunk);
/*@ requires \valid(out + (0 .. 1034));
    requires \valid_read(cookie + (0 .. 181));
    requires \valid_read(nonce + (0 .. 15));
    requires \valid_read(sender + (0 .. 47));
    requires \valid_read(target + (0 .. 47));
    requires \valid_read(box + (0 .. 4239));
    requires \valid_read(secret + (0 .. 31));
    requires \separated(out + (0 .. 1034), cookie + (0 .. 181));
    requires \separated(out + (0 .. 1034), nonce + (0 .. 15));
    requires \separated(out + (0 .. 1034), sender + (0 .. 47));
    requires \separated(out + (0 .. 1034), target + (0 .. 47));
    requires \separated(out + (0 .. 1034), box + (0 .. 4239));
    requires \separated(out + (0 .. 1034), secret + (0 .. 31));
    assigns out[0 .. 1034];
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_intro_push(uint8_t *out, uint8_t part, const uint8_t *cookie,
                            const uint8_t *sender, const uint8_t *target,
                            const uint8_t *nonce, const uint8_t *box, const uint8_t *secret);

/* Returns 1..3 when `d[0..len)` is a syntactically sized enrollment packet, else 0. */
/*@ requires \valid_read(d + (0 .. len - 1));
    assigns \nothing;
    ensures \result == 0 || (1 <= \result <= 3 && len <= MESH_RELAY_MAX_INNER); */
uint8_t mesh_enroll_datagram_kind(const uint8_t *d, uint32_t len);

/* Encodes a 182-byte PROBE (same size as COOKIE: 1.00x zero amplification). */
/*@ requires \valid(out + (0 .. MESH_ENROLL_HELLO_SIZE - 1));
    requires \valid_read(nonce + (0 .. MESH_ENROLL_NONCE_SIZE - 1));
    requires \valid_read(sender_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(target_id + (0 .. MESH_ID_SIZE - 1));
    requires \separated(out + (0 .. MESH_ENROLL_HELLO_SIZE - 1),
                        nonce + (0 .. MESH_ENROLL_NONCE_SIZE - 1),
                        sender_id + (0 .. MESH_ID_SIZE - 1),
                        target_id + (0 .. MESH_ID_SIZE - 1));
    assigns out[0 .. MESH_ENROLL_HELLO_SIZE - 1];
    ensures out[0] == 0xaa && out[1] == 1; */
void mesh_enroll_probe_encode(uint8_t *out, const uint8_t *nonce,
                              const uint8_t *sender_id,
                              const uint8_t *target_id);

/* Validates a 182-byte PROBE addressed to `local_id` and issues a stateless
   182-byte COOKIE bound to `boot_id`, `path`, `sender_id`, `local_id` and `nonce`. */
/*@ requires mesh_cookie_keys_valid(k);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid(out + (0 .. MESH_ENROLL_HELLO_SIZE - 1));
    requires \valid_read(probe + (0 .. len - 1));
    requires \valid_read(local_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(boot_id + (0 .. MESH_BOOT_ID_SIZE - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \separated(out + (0 .. MESH_ENROLL_HELLO_SIZE - 1), k,
                        probe + (0 .. len - 1),
                        local_id + (0 .. MESH_ID_SIZE - 1),
                        boot_id + (0 .. MESH_BOOT_ID_SIZE - 1),
                        path + (0 .. path_len - 1));
    assigns out[0 .. MESH_ENROLL_HELLO_SIZE - 1];
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==> out[0] == 0xb2 && out[1] == 1; */
mesh_status mesh_enroll_cookie_issue(const mesh_cookie_keys *k, uint8_t *out,
                                     const uint8_t *probe, uint32_t len,
                                     const uint8_t *local_id,
                                     const uint8_t *boot_id,
                                     const uint8_t *path, uint32_t path_len,
                                     uint64_t now);

/* Verify the cookie before returning the zero-based sealed fragment
   index and ciphertext. Verify the fragment tag before buffering. */
/*@ requires mesh_cookie_keys_valid(k);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(local_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(boot_id + (0 .. MESH_BOOT_ID_SIZE - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(part_out);
    requires \valid(nonce_out + (0 .. MESH_ENROLL_NONCE_SIZE - 1));
    requires \valid(sender_id_out + (0 .. MESH_ID_SIZE - 1));
    requires \valid(invite_tag_out + (0 .. MESH_HASH_SIZE - 1));
    requires \valid(chunk_out + (0 .. MESH_INTRO_PART_SIZE - 1));
    requires \separated(part_out,
                        nonce_out + (0 .. MESH_ENROLL_NONCE_SIZE - 1),
                        sender_id_out + (0 .. MESH_ID_SIZE - 1),
                        invite_tag_out + (0 .. MESH_HASH_SIZE - 1),
                        chunk_out + (0 .. MESH_INTRO_PART_SIZE - 1),
                        d + (0 .. len - 1));
    assigns *part_out,
            nonce_out[0 .. MESH_ENROLL_NONCE_SIZE - 1],
            sender_id_out[0 .. MESH_ID_SIZE - 1],
            invite_tag_out[0 .. MESH_HASH_SIZE - 1],
            chunk_out[0 .. MESH_INTRO_PART_SIZE - 1];
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      *part_out < MESH_INTRO_PARTS; */
mesh_status mesh_enroll_push_verify(
    const mesh_cookie_keys *k, const uint8_t *d, uint32_t len,
    const uint8_t *local_id, const uint8_t *boot_id, const uint8_t *path,
    uint32_t path_len, uint64_t now, uint8_t *part_out,
    uint8_t *nonce_out, uint8_t *sender_id_out,
    uint8_t *invite_tag_out, uint8_t *chunk_out);

/* Verifies that a reassembled 1,952-byte ML-DSA-65 public key hashes to
   `expected_id` (`SHA-384(E("mesh-user-id-v1", "ML-DSA-65", pk)) == expected_id`)
   and does not equal `local_id` (preventing self-peering and R2 key substitution). */
/*@ requires \valid_read(pk + (0 .. MESH_PK_SIZE - 1));
    requires \valid_read(expected_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(local_id + (0 .. MESH_ID_SIZE - 1));
    assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_enroll_key_check(const uint8_t *pk, const uint8_t *expected_id,
                                  const uint8_t *local_id);

/* ------------------------------- multiplexed reliable stream codec */

/* Single-chunk protobuf multiplexed reliable stream header & window guards.
   Every segment is at most `40 + payload_len <= 1,024 == MESH_CHUNK` bytes so each
   segment occupies at most one R2 AEAD record chunk. Sequence numbers are
   strictly bounded below `MESH_STREAM_MAX_SEGS` (2^30, ~1 TiB per stream) so
   32-bit sequence and 64-bit SACK arithmetic never wraps or overflows. */

#define MESH_STREAM_HEADER_SIZE 40u
#define MESH_STREAM_MAX_PAYLOAD 984u /* 40 + 984 == 1024 == MESH_CHUNK */
#define MESH_STREAM_MAX_WINDOW 64u   /* 1:1 coverage by 64-bit SACK bitmap */
#define MESH_STREAM_MAX_SEGS 1073741824u /* 2^30 segments */

#define MESH_STREAM_FLAG_SYN 0x01u
#define MESH_STREAM_FLAG_SYN_ACK 0x02u
#define MESH_STREAM_FLAG_DATA 0x04u
#define MESH_STREAM_FLAG_ACK 0x08u
#define MESH_STREAM_FLAG_FIN 0x10u
#define MESH_STREAM_FLAG_RST 0x20u
#define MESH_STREAM_FLAG_WIN_PROBE 0x40u

typedef struct {
    uint8_t flags;
    uint16_t port;
    uint64_t stream_id;
    uint32_t seq;
    uint32_t ack_next;
    uint64_t sack_bits;
    uint32_t rwnd_segs;
    uint32_t payload_len;
} mesh_stream_header;

/*@
  predicate mesh_stream_fields_valid(integer flags, integer port, integer seq,
                                     integer ack_next, integer sack_bits,
                                     integer rwnd_segs, integer payload_len) =
    (flags == MESH_STREAM_FLAG_RST &&
     port == 0 && seq == 0 && ack_next == 0 && sack_bits == 0 &&
     rwnd_segs == 0 && payload_len == 0) ||
    (flags == MESH_STREAM_FLAG_SYN &&
     1 <= port <= 65535 && seq == 0 && ack_next == 0 && sack_bits == 0 &&
     0 <= rwnd_segs <= MESH_STREAM_MAX_WINDOW && payload_len == 0) ||
    (flags == (MESH_STREAM_FLAG_SYN_ACK | MESH_STREAM_FLAG_ACK) &&
     1 <= port <= 65535 && seq == 0 && ack_next == 1 && sack_bits == 0 &&
     0 <= rwnd_segs <= MESH_STREAM_MAX_WINDOW && payload_len == 0) ||
    (flags == MESH_STREAM_FLAG_ACK &&
     port == 0 && 0 <= seq <= MESH_STREAM_MAX_SEGS &&
     0 <= ack_next <= MESH_STREAM_MAX_SEGS &&
     0 <= rwnd_segs <= MESH_STREAM_MAX_WINDOW && payload_len == 0) ||
    (flags == (MESH_STREAM_FLAG_ACK | MESH_STREAM_FLAG_WIN_PROBE) &&
     port == 0 && 0 <= seq <= MESH_STREAM_MAX_SEGS &&
     0 <= ack_next <= MESH_STREAM_MAX_SEGS &&
     0 <= rwnd_segs <= MESH_STREAM_MAX_WINDOW && payload_len == 0) ||
    (flags == (MESH_STREAM_FLAG_FIN | MESH_STREAM_FLAG_ACK) &&
     port == 0 && 1 <= seq < MESH_STREAM_MAX_SEGS &&
     0 <= ack_next <= MESH_STREAM_MAX_SEGS &&
     0 <= rwnd_segs <= MESH_STREAM_MAX_WINDOW && payload_len == 0) ||
    (flags == (MESH_STREAM_FLAG_DATA | MESH_STREAM_FLAG_ACK) &&
     port == 0 && 1 <= seq < MESH_STREAM_MAX_SEGS &&
     0 <= ack_next <= MESH_STREAM_MAX_SEGS &&
     0 <= rwnd_segs <= MESH_STREAM_MAX_WINDOW &&
     1 <= payload_len <= MESH_STREAM_MAX_PAYLOAD);

  predicate mesh_stream_header_valid(mesh_stream_header *h) =
    \valid_read(h) && h->stream_id != 0 &&
    mesh_stream_fields_valid(h->flags, h->port, h->seq, h->ack_next,
                             h->sack_bits, h->rwnd_segs, h->payload_len);
*/

int mesh_stream_has_protocol(const uint8_t *d, uint32_t len);

/* Validates all header invariants (non-zero stream_id, exact flag grammar,
   bounded non-wrapping sequence numbers, and single-chunk payload bound). */
/*@ requires \valid_read(h);
    assigns \nothing;
    ensures \result == 0 || \result == 1;
    ensures \result == 1 <==> mesh_stream_header_valid(h); */
int mesh_stream_header_check(const mesh_stream_header *h);

/* Encodes a complete segment into a MESH_CHUNK-byte destination. */
uint32_t mesh_stream_encode(uint8_t *out, const mesh_stream_header *h,
                            const uint8_t *payload);
/*@ requires \valid_read(d + (0 .. len-1));
    requires \valid(h) && \valid(offset);
    requires \separated(h,offset,d + (0 .. len-1));
    assigns *h,*offset;
    ensures \result == MESH_OK ==> mesh_stream_header_valid(h) &&
      *offset + h->payload_len <= len && len <= MESH_CHUNK; */
mesh_status mesh_stream_header_decode(const uint8_t *d, uint32_t len, mesh_stream_header *h,
                                      uint32_t *offset);
mesh_status mesh_enroll_peer(const uint8_t *d, uint32_t len, uint8_t *id);

/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid(nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \separated(d + (0 .. len - 1), nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    assigns nonce[0 .. MESH_RELAY_NONCE_SIZE - 1];
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_relay_bind_nonce(const uint8_t *d, uint32_t len, uint8_t *nonce);

/* Lookup only. Validate the complete reply with mesh_relay_peers_decode. */
/*@ requires \valid_read(d + (0 .. len - 1));
    requires \valid(nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \separated(d + (0 .. len - 1), nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    assigns nonce[0 .. MESH_RELAY_NONCE_SIZE - 1];
    ensures \result == MESH_OK || \result == MESH_REJECT; */
mesh_status mesh_relay_peers_nonce(const uint8_t *d, uint32_t len, uint8_t *nonce);

/* Verifies that a remote-initiated `stream_id` has the parity assigned to
   `peer_id` under canonical R2 role ordering (`local_id < peer_id` => local
   owns odd IDs and remote must use even IDs; `local_id > peer_id` => remote
   must use odd IDs; `local_id == peer_id` or `stream_id == 0` => rejected). */
/*@ requires \valid_read(local_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(peer_id + (0 .. MESH_ID_SIZE - 1));
    assigns \nothing;
    ensures \result == 0 || \result == 1;
    ensures stream_id == 0 ==> \result == 0; */
int mesh_stream_id_remote_ok(const uint8_t *local_id, const uint8_t *peer_id,
                             uint64_t stream_id);

/* Overflow-free receive-window membership check for post-handshake DATA/FIN
   segments (`1 <= seq < MESH_STREAM_MAX_SEGS`). */
/*@ assigns \nothing;
    ensures \result == 0 || \result == 1;
    ensures \result == 1 <==>
      (1 <= rcv_nxt <= MESH_STREAM_MAX_SEGS &&
       1 <= seq < MESH_STREAM_MAX_SEGS &&
       rcv_nxt <= seq &&
       seq - rcv_nxt < MESH_STREAM_MAX_WINDOW); */
int mesh_stream_rx_in_window(uint32_t rcv_nxt, uint32_t seq);

/* Overflow-free 64-bit SACK bit-index to sequence translator. Returns the
   SACKed sequence number in `[ack_next + 1, snd_nxt)` when valid, else 0. */
/*@ assigns \nothing;
    ensures \result == 0 ||
      (ack_next < \result && \result < snd_nxt &&
       \result <= MESH_STREAM_MAX_SEGS &&
       \result == ack_next + 1 + bit_index);
    ensures (ack_next <= MESH_STREAM_MAX_SEGS &&
             snd_nxt <= MESH_STREAM_MAX_SEGS &&
             bit_index < 64 &&
             ack_next + 1 + bit_index < snd_nxt) <==>
            (\result != 0 && ack_next <= MESH_STREAM_MAX_SEGS &&
             snd_nxt <= MESH_STREAM_MAX_SEGS && bit_index < 64); */
uint32_t mesh_stream_sack_seq(uint32_t ack_next, uint32_t bit_index,
                              uint32_t snd_nxt);

#ifdef __cplusplus
}
#endif

#endif
