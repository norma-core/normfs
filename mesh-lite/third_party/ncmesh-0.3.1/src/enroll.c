#include "internal.h"
#include "mesh/crypto.h"
#include "pb.h"
#include "../gremlin/relay.pb.h"

static const uint8_t MESH_ENROLL_COOKIE_DOMAIN[21] = {
    'm', 'e', 's', 'h', '-', 'e', 'n', 'r', 'o', 'l', 'l',
    '-', 'c', 'o', 'o', 'k', 'i', 'e', '-', 'r', '1'};

static const uint8_t enrollment_zeros[58] = {0};

static bool read_enroll_probe(wire_EnrollProbe_reader *r, const uint8_t *d, uint32_t n)
{
    return packet_read_EnrollProbe(r, d, n) &&
           packet_size(r->src_len, PACKET_ENROLL_PROBE) == MESH_ENROLL_HELLO_SIZE &&
           r->nonce.len == 16 && r->sender.len == 48 && r->target.len == 48 &&
           pb_equal(r->padding, enrollment_zeros, 58);
}
static bool read_enroll_cookie(wire_EnrollCookie_reader *r, const uint8_t *d, uint32_t n)
{
    return packet_read_EnrollCookie(r, d, n) &&
           packet_size(r->src_len, PACKET_ENROLL_COOKIE) == MESH_ENROLL_HELLO_SIZE &&
           r->nonce.len == 16 && r->sender.len == 48 && r->target.len == 48 &&
           r->generation.len == 8 && r->cookie.len == 48;
}
static bool read_enroll_push(wire_EnrollPush_reader *r, const uint8_t *d, uint32_t n)
{
    return packet_read_EnrollPush(r, d, n) &&
           r->nonce.len == 16 && r->sender.len == 48 && r->generation.len == 8 &&
           r->cookie.len == 48 &&
           r->part >= wire_SealedPart_SEALED_PART_1 && r->part <= wire_SealedPart_SEALED_PART_5 &&
           r->chunk.len == MESH_INTRO_PART_SIZE && r->tag.len == 48 &&
           packet_size(r->src_len, PACKET_ENROLL_PUSH) == MESH_INTRO_PUSH_SIZE;
}

uint8_t mesh_enroll_datagram_kind(const uint8_t *d, uint32_t len)
{
    switch (mesh_packet_kind(d, len)) {
    case PACKET_ENROLL_PROBE: {
        wire_EnrollProbe_reader r;
        return read_enroll_probe(&r, d, len) ? MESH_ENROLL_KIND_PROBE : 0;
    }
    case PACKET_ENROLL_COOKIE: {
        wire_EnrollCookie_reader r;
        return read_enroll_cookie(&r, d, len) ? MESH_ENROLL_KIND_COOKIE : 0;
    }
    case PACKET_ENROLL_PUSH: {
        wire_EnrollPush_reader r;
        return read_enroll_push(&r, d, len) ? MESH_ENROLL_KIND_PUSH : 0;
    }
    default:
        return 0;
    }
}

mesh_status mesh_enroll_peer(const uint8_t *d, uint32_t len, uint8_t *id)
{
    wire_EnrollCookie_reader cookie;
    if (!read_enroll_cookie(&cookie, d, len))
        return MESH_REJECT;
    mesh_copy(id, cookie.target.data, 48);
    return MESH_OK;
}
/* tag = HMAC(secret, E("mesh-enroll-cookie-r1", boot_id, generation, path,
                        sender_id, target_id, nonce)) */
/*@ requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid(tag + (0 .. 47));
    requires \valid_read(secret + (0 .. 31));
    requires \valid_read(boot_id + (0 .. 31));
    requires \valid_read(generation + (0 .. 7));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid_read(sender_id + (0 .. 47));
    requires \valid_read(target_id + (0 .. 47));
    requires \valid_read(nonce + (0 .. 15));
    requires \separated(tag + (0 .. 47), secret + (0 .. 31));
    assigns tag[0 .. 47]; */
static void mesh_enroll_cookie_tag(uint8_t *tag, const uint8_t *secret,
                                   const uint8_t *boot_id,
                                   const uint8_t *generation,
                                   const uint8_t *path, uint32_t path_len,
                                   const uint8_t *sender_id,
                                   const uint8_t *target_id,
                                   const uint8_t *nonce)
{
    uint8_t input[384];
    uint32_t off;

    input[0] = 0;
    input[1] = 7;
    mesh_put_field(input, 2, MESH_ENROLL_COOKIE_DOMAIN, 21);
    mesh_put_field(input, 27, boot_id, MESH_BOOT_ID_SIZE);
    mesh_put_field(input, 63, generation, MESH_GENERATION_SIZE);
    mesh_put_field(input, 75, path, path_len);
    off = 79 + path_len;
    mesh_put_field(input, off, sender_id, MESH_ID_SIZE);
    off += 52;
    mesh_put_field(input, off, target_id, MESH_ID_SIZE);
    off += 52;
    mesh_put_field(input, off, nonce, MESH_ENROLL_NONCE_SIZE);
    off += 20;
    mesh_crypto_hmac_sha384(tag, secret, 32, input, off);
}

void mesh_enroll_probe_encode(uint8_t *out, const uint8_t *nonce, const uint8_t *sender_id,
                              const uint8_t *target_id)
{
    wire_EnrollProbe m = {.nonce = PB_BYTES(nonce, 16),
                          .sender = PB_BYTES(sender_id, 48),
                          .target = PB_BYTES(target_id, 48),
                          .padding = PB_BYTES(enrollment_zeros, 58)};
    (void)packet_write_EnrollProbe(&m, out, MESH_ENROLL_HELLO_SIZE);
}

mesh_status mesh_enroll_cookie_issue(const mesh_cookie_keys *k, uint8_t *out,
                                     const uint8_t *probe, uint32_t len,
                                     const uint8_t *local_id, const uint8_t *boot_id,
                                     const uint8_t *path, uint32_t path_len, uint64_t now)
{
    wire_EnrollProbe_reader r;
    if (!read_enroll_probe(&r, probe, len) || mesh_is_zero(r.nonce.data, 16) ||
        mesh_is_zero(r.sender.data, 48) || !pb_equal(r.target, local_id, 48) ||
        pb_equal(r.sender, local_id, 48) || !k->live[0] || now >= k->expires[0])
        return MESH_REJECT;
    uint8_t tag[48];
    mesh_enroll_cookie_tag(tag, k->secret[0], boot_id, k->generation[0], path, path_len,
                           r.sender.data, local_id, r.nonce.data);
    wire_EnrollCookie m = {.nonce = r.nonce,
                           .sender = r.sender,
                           .target = r.target,
                           .generation = PB_BYTES(k->generation[0], 8),
                           .cookie = PB_BYTES(tag, 48)};
    return packet_write_EnrollCookie(&m, out, MESH_ENROLL_HELLO_SIZE) ==
                   MESH_ENROLL_HELLO_SIZE
               ? MESH_OK
               : MESH_REJECT;
}

mesh_status mesh_enroll_push_verify(const mesh_cookie_keys *k, const uint8_t *d, uint32_t len,
                                    const uint8_t *local_id, const uint8_t *boot_id,
                                    const uint8_t *path, uint32_t path_len, uint64_t now,
                                    uint8_t *part_out,
                                    uint8_t *nonce_out, uint8_t *sender_id_out,
                                    uint8_t *invite_tag_out, uint8_t *chunk_out)
{
    wire_EnrollPush_reader r;
    if (!read_enroll_push(&r, d, len) || mesh_is_zero(r.nonce.data, 16) ||
        mesh_is_zero(r.sender.data, 48) || pb_equal(r.sender, local_id, 48))
        return MESH_REJECT;
    uint32_t g;
    for (g = 0; g < 2; g++)
        if (k->live[g] && now < k->expires[g] && pb_equal(r.generation, k->generation[g], 8))
            break;
    if (g == 2)
        return MESH_REJECT;
    uint8_t tag[48];
    mesh_enroll_cookie_tag(tag, k->secret[g], boot_id, k->generation[g], path, path_len,
                           r.sender.data, local_id, r.nonce.data);
    if (!mesh_crypto_equal(tag, r.cookie.data, 48))
        return MESH_REJECT;
    *part_out = (uint8_t)(r.part - wire_SealedPart_SEALED_PART_1);
    mesh_copy(nonce_out, r.nonce.data, 16);
    mesh_copy(sender_id_out, r.sender.data, 48);
    mesh_copy(invite_tag_out, r.tag.data, 48);
    mesh_copy(chunk_out, r.chunk.data, MESH_INTRO_PART_SIZE);
    return MESH_OK;
}
mesh_status mesh_enroll_key_check(const uint8_t *pk, const uint8_t *expected_id,
                                  const uint8_t *local_id)
{
    uint8_t derived_id[MESH_ID_SIZE];

    if (mesh_is_zero(expected_id, MESH_ID_SIZE) ||
        mesh_equal(expected_id, local_id, MESH_ID_SIZE)) {
        return MESH_REJECT;
    }
    mesh_identity(derived_id, pk);
    return mesh_equal(derived_id, expected_id, MESH_ID_SIZE) ? MESH_OK
                                                             : MESH_REJECT;
}

#define INTRO_CONTEXT (MESH_ENROLL_NONCE_SIZE + 2u * MESH_ID_SIZE)
#define INTRO_AAD (INTRO_CONTEXT + MESH_KEM_CT_SIZE)
/* Each introduction uses a fresh KEM shared secret for one AEAD record.
   Retries reuse the exact same ciphertext. Bind both identities, the probe
   nonce and the encapsulation to the key and authenticated data. */
/*@ requires \valid(ctx + (0 .. 111));
    requires \valid_read(nonce + (0 .. 15));
    requires \valid_read(sender + (0 .. 47));
    requires \valid_read(target + (0 .. 47));
    requires \separated(ctx + (0 .. 111), nonce + (0 .. 15));
    requires \separated(ctx + (0 .. 111), sender + (0 .. 47));
    requires \separated(ctx + (0 .. 111), target + (0 .. 47));
    assigns ctx[0 .. 111]; */
static void intro_context(uint8_t *ctx, const uint8_t *nonce, const uint8_t *sender,
                          const uint8_t *target)
{
    mesh_copy(ctx, nonce, MESH_ENROLL_NONCE_SIZE);
    mesh_copy(ctx + 16, sender, MESH_ID_SIZE);
    mesh_copy(ctx + 64, target, MESH_ID_SIZE);
}

/*@ requires \valid(key + (0 .. 47));
    requires \valid(aad + (0 .. 1199));
    requires \valid_read(ct + (0 .. 1087));
    requires \valid_read(ss + (0 .. 31));
    requires \valid_read(nonce + (0 .. 15));
    requires \valid_read(sender + (0 .. 47));
    requires \valid_read(target + (0 .. 47));
    requires \separated(key + (0 .. 47), aad + (0 .. 1199));
    requires \separated(key + (0 .. 47), ct + (0 .. 1087));
    requires \separated(key + (0 .. 47), ss + (0 .. 31));
    requires \separated(key + (0 .. 47), nonce + (0 .. 15));
    requires \separated(key + (0 .. 47), sender + (0 .. 47));
    requires \separated(key + (0 .. 47), target + (0 .. 47));
    requires \separated(aad + (0 .. 1199), ct + (0 .. 1087));
    requires \separated(aad + (0 .. 1199), ss + (0 .. 31));
    requires \separated(aad + (0 .. 1199), nonce + (0 .. 15));
    requires \separated(aad + (0 .. 1199), sender + (0 .. 47));
    requires \separated(aad + (0 .. 1199), target + (0 .. 47));
    assigns key[0 .. 47], aad[0 .. 1199]; */
static void intro_key(uint8_t *key, uint8_t *aad, const uint8_t *ct,
                      const uint8_t *ss, const uint8_t *nonce,
                      const uint8_t *sender, const uint8_t *target)
{
    static const uint8_t info[] = "mesh-introduction-key-v1\x01";
    uint8_t salt[48], prk[48];
    intro_context(aad, nonce, sender, target);
    mesh_copy(aad + INTRO_CONTEXT, ct, MESH_KEM_CT_SIZE);
    mesh_crypto_sha384(salt, aad, INTRO_AAD);
    mesh_crypto_hmac_sha384(prk, salt, 48, ss, MESH_KEM_SS_SIZE);
    mesh_crypto_hmac_sha384(key, prk, 48, info, sizeof(info) - 1);
    mesh_crypto_wipe(prk, sizeof prk);
}

mesh_status mesh_intro_seal(uint8_t *out, const uint8_t *ek, const uint8_t *nonce,
                            const uint8_t *sender, const uint8_t *target, const uint8_t *pk)
{
    uint8_t ss[MESH_KEM_SS_SIZE], key[48], aad[INTRO_AAD];
    mesh_status status = mesh_crypto_kem_encaps(out, ss, ek);
    if (status == MESH_OK) {
        intro_key(key, aad, out, ss, nonce, sender, target);
        status = mesh_crypto_aead_seal(out + MESH_KEM_CT_SIZE, key, enrollment_zeros,
                                       aad, INTRO_AAD, pk, MESH_CONTACT_SIZE);
    }
    mesh_crypto_wipe(key, sizeof key);
    mesh_crypto_wipe(ss, sizeof ss);
    return status;
}

mesh_status mesh_intro_open(uint8_t *pk, const uint8_t *dk, const uint8_t *nonce,
                            const uint8_t *sender, const uint8_t *target, const uint8_t *box)
{
    uint8_t ss[MESH_KEM_SS_SIZE], key[48], aad[INTRO_AAD];
    mesh_status status = mesh_crypto_kem_decaps(ss, box, dk);
    if (status == MESH_OK) {
        intro_key(key, aad, box, ss, nonce, sender, target);
        status = mesh_crypto_aead_open(pk, key, enrollment_zeros, aad, INTRO_AAD,
                                       box + MESH_KEM_CT_SIZE, MESH_CONTACT_SIZE);
    }
    mesh_crypto_wipe(key, sizeof key);
    mesh_crypto_wipe(ss, sizeof ss);
    if (status != MESH_OK)
        return MESH_REJECT;
    return mesh_enroll_key_check(pk, sender, target);
}

/* Check each fragment before buffering it or doing a decapsulation. */
void mesh_intro_tag(uint8_t *tag, const uint8_t *secret, const uint8_t *nonce,
                    const uint8_t *sender, const uint8_t *target,
                    uint8_t part, const uint8_t *chunk)
{
    uint8_t context[INTRO_CONTEXT + 1 + MESH_INTRO_PART_SIZE];
    intro_context(context, nonce, sender, target);
    context[INTRO_CONTEXT] = part;
    mesh_copy(context + INTRO_CONTEXT + 1, chunk, MESH_INTRO_PART_SIZE);
    mesh_crypto_hmac_sha384(tag, secret, MESH_INVITE_SECRET_SIZE, context, sizeof context);
}

mesh_status mesh_intro_push(uint8_t *out, uint8_t part, const uint8_t *cookie,
                            const uint8_t *sender, const uint8_t *target,
                            const uint8_t *nonce, const uint8_t *box, const uint8_t *secret)
{
    wire_EnrollCookie_reader r;
    if (part >= MESH_INTRO_PARTS || !read_enroll_cookie(&r, cookie, MESH_ENROLL_HELLO_SIZE) ||
        !pb_equal(r.nonce, nonce, 16) || !pb_equal(r.sender, sender, 48) ||
        !pb_equal(r.target, target, 48))
        return MESH_REJECT;
    const uint8_t *chunk = box + part * MESH_INTRO_PART_SIZE;
    uint8_t tag[48];
    mesh_intro_tag(tag, secret, nonce, sender, target, part, chunk);
    wire_EnrollPush m = {.nonce = r.nonce, .sender = r.sender, .generation = r.generation,
                         .cookie = r.cookie, .tag = PB_BYTES(tag, 48),
                         .part = part + wire_SealedPart_SEALED_PART_1, .chunk = PB_BYTES(chunk, MESH_INTRO_PART_SIZE)};
    return packet_write_EnrollPush(&m, out, MESH_INTRO_PUSH_SIZE) == MESH_INTRO_PUSH_SIZE
               ? MESH_OK : MESH_REJECT;
}
