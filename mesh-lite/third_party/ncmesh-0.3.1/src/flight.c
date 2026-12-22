#include "internal.h"

#include "pb.h"
#include "../gremlin/session.pb.h"

static const uint8_t MESH_L_INITIATION[10] = {0x69, 0x6e, 0x69, 0x74, 0x69, 0x61, 0x74, 0x69, 0x6f, 0x6e};
static const uint8_t MESH_L_RESPONDER[9] = {0x72, 0x65, 0x73, 0x70, 0x6f, 0x6e, 0x64, 0x65, 0x72};
static const uint8_t MESH_L_INITIATOR[9] = {0x69, 0x6e, 0x69, 0x74, 0x69, 0x61, 0x74, 0x6f, 0x72};
static const uint8_t MESH_L_ACCEPTED[8] = {0x61, 0x63, 0x63, 0x65, 0x70, 0x74, 0x65, 0x64};

void mesh_put_field(uint8_t *out, uint32_t off, const uint8_t *src, uint32_t n)
{
    mesh_put_u32(out + off, n);
    mesh_copy(out + off + 4, src, n);
}

// Fixed cryptographic profile. Validate exact spans before using the signed
// bytes in the transcript. A different field order is a different transcript.
#define SUITE "mesh/r2/ML-KEM-768/ML-DSA-65/SHA-384/proto"
#define D1 "mesh/sig"
#define D2 "mesh/responder"
#define D3 "mesh/finish"
#define D4 "mesh/ack/1"
#define DOMAIN(r, s) pb_equal((r).domain, (const uint8_t *)(s), sizeof(s) - 1)
#define SPAN(b, p, n) ((b).len == (n) && (b).data == (p))
_Static_assert(sizeof(SUITE) == 43, "suite length");

mesh_status mesh_header_encode(uint8_t *out, const uint8_t *association, const uint8_t *a_id,
                               const uint8_t *b_id, uint64_t seq, const uint8_t *na)
{
    if (!seq || seq == UINT64_MAX)
        return MESH_REJECT;
    wire_Initiation h = {.suite = PB_TEXT(SUITE),
                         .association = PB_BYTES(association, 48),
                         .initiator = PB_BYTES(a_id, 48),
                         .responder = PB_BYTES(b_id, 48),
                         .sequence = seq,
                         .nonce = PB_BYTES(na, 32)};
    return PB_WRITE(Initiation, h, out, MESH_HEADER_SIZE) == MESH_HEADER_SIZE ? MESH_OK
                                                                              : MESH_REJECT;
}

void mesh_m1_encode(uint8_t *out, const uint8_t *header, const uint8_t *sig0)
{
    wire_M1 m = {.domain = PB_TEXT(D1),
                 .initiation = PB_BYTES(header, MESH_HEADER_SIZE),
                 .signature = PB_BYTES(sig0, MESH_SIG_SIZE)};
    (void)PB_WRITE(M1, m, out, MESH_M1_SIZE);
}

mesh_status mesh_m1_check(const uint8_t *d, uint32_t len,
                          const uint8_t *association, const uint8_t *a_id,
                          const uint8_t *b_id, uint64_t *seq)
{
    wire_M1_reader m;
    wire_Initiation_reader h;
    if (len != MESH_M1_SIZE || !PB_READ(M1, m, d, len) || !DOMAIN(m, D1) ||
        !SPAN(m.initiation, d + MESH_M1_HEADER_OFFSET, MESH_HEADER_SIZE) ||
        !SPAN(m.signature, d + MESH_M1_SIG_OFFSET, MESH_SIG_SIZE) ||
        !PB_READ(Initiation, h, m.initiation.data, m.initiation.len) ||
        !pb_equal(h.suite, (const uint8_t *)SUITE, sizeof(SUITE) - 1) ||
        !pb_equal(h.association, association, 48) || !pb_equal(h.initiator, a_id, 48) ||
        !pb_equal(h.responder, b_id, 48) || !h.sequence || h.sequence == UINT64_MAX ||
        !SPAN(h.association, m.initiation.data + MESH_HEADER_ASSOCIATION_OFFSET, 48) ||
        !SPAN(h.initiator, m.initiation.data + MESH_HEADER_A_OFFSET, 48) ||
        !SPAN(h.responder, m.initiation.data + MESH_HEADER_B_OFFSET, 48) ||
        !SPAN(h.nonce, m.initiation.data + MESH_HEADER_NA_OFFSET, 32))
        return MESH_REJECT;
    *seq = h.sequence;
    return MESH_OK;
}

void mesh_m2_encode(uint8_t *out, const uint8_t *na, const uint8_t *nb, const uint8_t *ct,
                    const uint8_t *sig, const uint8_t *fin)
{
    wire_M2 m = {.domain = PB_TEXT(D2),
                 .initiator_nonce = PB_BYTES(na, 32),
                 .responder_nonce = PB_BYTES(nb, 32),
                 .ciphertext = PB_BYTES(ct, MESH_KEM_CT_SIZE),
                 .signature = PB_BYTES(sig, MESH_SIG_SIZE),
                 .finished = PB_BYTES(fin, 48)};
    (void)PB_WRITE(M2, m, out, MESH_M2_SIZE);
}

mesh_status mesh_m2_check(const uint8_t *d, uint32_t len, const uint8_t *na)
{
    wire_M2_reader m;
    return len == MESH_M2_SIZE && PB_READ(M2, m, d, len) && DOMAIN(m, D2) &&
                   pb_equal(m.initiator_nonce, na, 32) &&
                   SPAN(m.responder_nonce, d + MESH_M2_NB_OFFSET, 32) &&
                   SPAN(m.ciphertext, d + MESH_M2_CT_OFFSET, MESH_KEM_CT_SIZE) &&
                   SPAN(m.signature, d + MESH_M2_SIG_OFFSET, MESH_SIG_SIZE) &&
                   SPAN(m.finished, d + MESH_M2_FIN_OFFSET, 48)
               ? MESH_OK
               : MESH_REJECT;
}

void mesh_m3_encode(uint8_t *out, const uint8_t *sid, const uint8_t *sig, const uint8_t *fin)
{
    wire_M3 m = {.domain = PB_TEXT(D3),
                 .session = PB_BYTES(sid, 48),
                 .signature = PB_BYTES(sig, MESH_SIG_SIZE),
                 .finished = PB_BYTES(fin, 48)};
    (void)PB_WRITE(M3, m, out, MESH_M3_SIZE);
}

mesh_status mesh_m3_check(const uint8_t *d, uint32_t len, const uint8_t *sid)
{
    wire_M3_reader m;
    return len == MESH_M3_SIZE && PB_READ(M3, m, d, len) && DOMAIN(m, D3) &&
                   pb_equal(m.session, sid, 48) &&
                   SPAN(m.signature, d + MESH_M3_SIG_OFFSET, MESH_SIG_SIZE) &&
                   SPAN(m.finished, d + MESH_M3_FIN_OFFSET, 48)
               ? MESH_OK
               : MESH_REJECT;
}

void mesh_m4_encode(uint8_t *out, const uint8_t *sid, const uint8_t *ack)
{
    wire_M4 m = {.domain = PB_TEXT(D4),
                 .session = PB_BYTES(sid, 48),
                 .acknowledgement = PB_BYTES(ack, 48)};
    (void)PB_WRITE(M4, m, out, MESH_M4_SIZE);
}

mesh_status mesh_m4_check(const uint8_t *d, uint32_t len, const uint8_t *sid)
{
    wire_M4_reader m;
    return len == MESH_M4_SIZE && PB_READ(M4, m, d, len) && DOMAIN(m, D4) &&
                   pb_equal(m.session, sid, 48) &&
                   SPAN(m.acknowledgement, d + MESH_M4_ACK_OFFSET, 48)
               ? MESH_OK
               : MESH_REJECT;
}

uint32_t mesh_transcript_encode(uint8_t *out, const uint8_t *a, uint32_t an,
                                const uint8_t *b, uint32_t bn,
                                const uint8_t *c, uint32_t cn)
{
    out[0] = 0;
    out[1] = cn == 0 ? 2 : 3;
    mesh_put_field(out, 2, a, an);
    mesh_put_field(out, 6 + an, b, bn);
    if (cn == 0) {
        return 10 + an + bn;
    }
    mesh_put_field(out, 10 + an + bn, c, cn);
    return 14 + an + bn + cn;
}

void mesh_m1_inner(uint8_t *out, const uint8_t *m1)
{
    out[0] = 0;
    out[1] = 2;
    mesh_put_field(out, 2, m1 + MESH_M1_HEADER_OFFSET, MESH_HEADER_SIZE);
    mesh_put_field(out, 243, m1 + MESH_M1_SIG_OFFSET, MESH_SIG_SIZE);
}

uint32_t mesh_bound_input(uint8_t *out, uint8_t label, const uint8_t *digest)
{
    uint32_t n;
    out[0] = 0;
    out[1] = 2;
    if (label == MESH_BOUND_INITIATION) {
        n = 10;
        mesh_put_field(out, 2, MESH_L_INITIATION, n);
        /*@ assert out[6] == 0x69 && out[7] == 0x6e && out[8] == 0x69 && out[9] == 0x74 && out[10] == 0x69 && out[11] == 0x61 && out[12] == 0x74 && out[13] == 0x69 && out[14] == 0x6f && out[15] == 0x6e; */
    } else if (label == MESH_BOUND_RESPONDER) {
        n = 9;
        mesh_put_field(out, 2, MESH_L_RESPONDER, n);
        /*@ assert out[6] == 0x72 && out[7] == 0x65 && out[8] == 0x73 && out[9] == 0x70 && out[10] == 0x6f && out[11] == 0x6e && out[12] == 0x64 && out[13] == 0x65 && out[14] == 0x72; */
    } else if (label == MESH_BOUND_INITIATOR) {
        n = 9;
        mesh_put_field(out, 2, MESH_L_INITIATOR, n);
        /*@ assert out[6] == 0x69 && out[7] == 0x6e && out[8] == 0x69 && out[9] == 0x74 && out[10] == 0x69 && out[11] == 0x61 && out[12] == 0x74 && out[13] == 0x6f && out[14] == 0x72; */
    } else if (label == MESH_BOUND_ACCEPTED) {
        n = 8;
        mesh_put_field(out, 2, MESH_L_ACCEPTED, n);
        /*@ assert out[6] == 0x61 && out[7] == 0x63 && out[8] == 0x63 && out[9] == 0x65 && out[10] == 0x70 && out[11] == 0x74 && out[12] == 0x65 && out[13] == 0x64; */
    } else {
        return 0;
    }
    /*@ ghost kept_from: ; */
    mesh_put_field(out, 6 + n, digest, MESH_HASH_SIZE);
    /*@ assert kept: \forall integer i; 0 <= i < 6 + n ==>
          out[i] == \at(out[i], kept_from); */
    return 10 + n + MESH_HASH_SIZE;
}
