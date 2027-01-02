#include "internal.h"
#include "pb.h"
#include "../gremlin/session.pb.h"
#include "mesh/crypto.h"

static const uint8_t MESH_K_EXTRACT[15] = {
    0x6d, 0x65, 0x73, 0x68, 0x2d, 0x72, 0x31, 0x2d, 0x65, 0x78, 0x74, 0x72, 0x61, 0x63, 0x74};
static const uint8_t MESH_K_EXPAND[14] = {
    0x6d, 0x65, 0x73, 0x68, 0x2d, 0x72, 0x31, 0x2d, 0x65, 0x78, 0x70, 0x61, 0x6e, 0x64};
static const uint8_t MESH_K_FINISHED_B[10] = {
    0x66, 0x69, 0x6e, 0x69, 0x73, 0x68, 0x65, 0x64, 0x2d, 0x42};
static const uint8_t MESH_K_FINISHED_A[10] = {
    0x66, 0x69, 0x6e, 0x69, 0x73, 0x68, 0x65, 0x64, 0x2d, 0x41};
static const uint8_t MESH_K_SESSION_ROOT[12] = {
    0x73, 0x65, 0x73, 0x73, 0x69, 0x6f, 0x6e, 0x2d, 0x72, 0x6f, 0x6f, 0x74};
static const uint8_t MESH_K_CONFIRM_B[9] = {
    0x63, 0x6f, 0x6e, 0x66, 0x69, 0x72, 0x6d, 0x2d, 0x42};
static const uint8_t MESH_K_TRAFFIC_A_TO_B[14] = {
    0x74, 0x72, 0x61, 0x66, 0x66, 0x69, 0x63, 0x2d, 0x41, 0x2d, 0x74, 0x6f, 0x2d, 0x42};
static const uint8_t MESH_K_TRAFFIC_B_TO_A[14] = {
    0x74, 0x72, 0x61, 0x66, 0x66, 0x69, 0x63, 0x2d, 0x42, 0x2d, 0x74, 0x6f, 0x2d, 0x41};
static const uint8_t MESH_K_IV_A_TO_B[9] = {
    0x69, 0x76, 0x2d, 0x41, 0x2d, 0x74, 0x6f, 0x2d, 0x42};
static const uint8_t MESH_K_IV_B_TO_A[9] = {
    0x69, 0x76, 0x2d, 0x42, 0x2d, 0x74, 0x6f, 0x2d, 0x41};
static const uint8_t MESH_K_SUBKEY[23] = {
    'm', 'e', 's', 'h', '.', 's', 'i', 'g', 'n', 'i', 'n', 'g',
    '.', 'm', 'l', 'd', 's', 'a', '6', '5', '.', 'v', '1'};

mesh_status mesh_derive(uint8_t *out, uint32_t out_len, const uint8_t *secret,
                        uint32_t secret_len, uint8_t label,
                        const uint8_t *context)
{
    uint8_t info[96];
    uint8_t salt_input[73];
    uint8_t salt[48];
    uint8_t prk[48];
    uint8_t okm[48];
    uint32_t n;

    if (out_len < 1 || out_len > 48 || secret_len < 1 || secret_len > 48) {
        return MESH_REJECT;
    }
    info[0] = 0;
    info[1] = 3;
    mesh_put_field(info, 2, MESH_K_EXPAND, 14);
    if (label == MESH_LABEL_FINISHED_B) {
        n = 10;
        mesh_put_field(info, 20, MESH_K_FINISHED_B, n);
    } else if (label == MESH_LABEL_FINISHED_A) {
        n = 10;
        mesh_put_field(info, 20, MESH_K_FINISHED_A, n);
    } else if (label == MESH_LABEL_SESSION_ROOT) {
        n = 12;
        mesh_put_field(info, 20, MESH_K_SESSION_ROOT, n);
    } else if (label == MESH_LABEL_CONFIRM_B) {
        n = 9;
        mesh_put_field(info, 20, MESH_K_CONFIRM_B, n);
    } else if (label == MESH_LABEL_TRAFFIC_A_TO_B) {
        n = 14;
        mesh_put_field(info, 20, MESH_K_TRAFFIC_A_TO_B, n);
    } else if (label == MESH_LABEL_TRAFFIC_B_TO_A) {
        n = 14;
        mesh_put_field(info, 20, MESH_K_TRAFFIC_B_TO_A, n);
    } else if (label == MESH_LABEL_IV_A_TO_B) {
        n = 9;
        mesh_put_field(info, 20, MESH_K_IV_A_TO_B, n);
    } else if (label == MESH_LABEL_IV_B_TO_A) {
        n = 9;
        mesh_put_field(info, 20, MESH_K_IV_B_TO_A, n);
    } else {
        return MESH_REJECT;
    }
    mesh_put_field(info, 24 + n, context, MESH_HASH_SIZE);
    /* One HKDF-Expand block is enough: the output never exceeds 48 bytes. */
    info[76 + n] = 1;

    salt_input[0] = 0;
    salt_input[1] = 2;
    mesh_put_field(salt_input, 2, MESH_K_EXTRACT, 15);
    mesh_put_field(salt_input, 21, context, MESH_HASH_SIZE);
    mesh_crypto_sha384(salt, salt_input, 73);

    mesh_crypto_hmac_sha384(prk, salt, 48, secret, secret_len);
    mesh_crypto_hmac_sha384(okm, prk, 48, info, 77 + n);
    mesh_copy(out, okm, out_len);
    mesh_crypto_wipe(prk, 48);
    mesh_crypto_wipe(okm, 48);
    return MESH_OK;
}

void mesh_traffic_derive(mesh_traffic *out, const uint8_t *root,
                         const uint8_t *sid)
{
    /* These calls cannot be refused: every length and label is a constant
       that mesh_derive accepts, which its contract states and WP checks. */
    (void)mesh_derive(out->key[0], MESH_KEY_SIZE, root, MESH_ROOT_SIZE,
                      MESH_LABEL_TRAFFIC_A_TO_B, sid);
    (void)mesh_derive(out->key[1], MESH_KEY_SIZE, root, MESH_ROOT_SIZE,
                      MESH_LABEL_TRAFFIC_B_TO_A, sid);
    (void)mesh_derive(out->iv[0], MESH_AEAD_NONCE_SIZE, root, MESH_ROOT_SIZE,
                      MESH_LABEL_IV_A_TO_B, sid);
    (void)mesh_derive(out->iv[1], MESH_AEAD_NONCE_SIZE, root, MESH_ROOT_SIZE,
                      MESH_LABEL_IV_B_TO_A, sid);
}

void mesh_seed_derive(uint8_t *out_seed, const uint8_t *root_seed)
{
    uint8_t salt_input[48];
    uint8_t info[48];
    uint8_t salt[48];
    uint8_t prk[48];
    uint8_t okm[48];

    salt_input[0] = 0;
    salt_input[1] = 2;
    mesh_put_field(salt_input, 2, MESH_K_EXTRACT, 15);
    mesh_put_field(salt_input, 21, MESH_K_SUBKEY, 23);
    mesh_crypto_sha384(salt, salt_input, 48);

    info[0] = 0;
    info[1] = 2;
    mesh_put_field(info, 2, MESH_K_EXPAND, 14);
    mesh_put_field(info, 20, MESH_K_SUBKEY, 23);
    info[47] = 1;

    mesh_crypto_hmac_sha384(prk, salt, 48, root_seed, MESH_SEED_SIZE);
    mesh_crypto_hmac_sha384(okm, prk, 48, info, 48);
    mesh_copy(out_seed, okm, MESH_SEED_SIZE);
    mesh_crypto_wipe(prk, 48);
    mesh_crypto_wipe(okm, 48);
}

mesh_status mesh_record_seal(uint8_t *out, uint32_t cap, uint32_t *written,
                             const uint8_t *key, const uint8_t *iv,
                             const uint8_t *sid, uint8_t type,
                             uint8_t direction, uint64_t number,
                             const uint8_t *pt, uint32_t pt_len,
                             uint64_t limit)
{
    uint8_t nonce[12];

    if (pt_len > MESH_RECORD_MAX_PLAINTEXT ||
        cap < MESH_RECORD_OVERHEAD + pt_len + mesh_control_overhead(type)) {
        return MESH_REJECT;
    }
    uint32_t hdr = mesh_record_prefix(out, type, direction, sid, number, pt_len, limit);
    if (!hdr)
        return MESH_REJECT;
    uint8_t control[MESH_NONCE_SIZE + 2];
    if (mesh_control_overhead(type)) {
        wire_RecordControl m = {0};
        if (type == MESH_RECORD_CLOSE)
            m.reason = PB_BYTES(pt, pt_len);
        else
            m.nonce = PB_BYTES(pt, pt_len);
        if (PB_WRITE(RecordControl, m, control, sizeof control) != pt_len + 2u)
            return MESH_REJECT;
        pt = control;
        pt_len += 2u;
    }
    mesh_nonce(nonce, iv, number);
    if (mesh_crypto_aead_seal(out + hdr, key, nonce, out, hdr, pt, pt_len) != MESH_OK) {
        return MESH_REJECT;
    }
    *written = hdr + MESH_AEAD_TAG_SIZE + pt_len;
    return MESH_OK;
}

mesh_status mesh_record_open(uint8_t *pt, uint32_t cap, mesh_record *rec,
                             const uint8_t *d, uint32_t len,
                             const uint8_t *key, const uint8_t *iv,
                             const uint8_t *sid, uint8_t expected_direction,
                             uint64_t limit)
{
    uint8_t nonce[12];

    if (mesh_record_decode(d, len, sid, expected_direction, limit, rec) !=
        MESH_OK) {
        return MESH_REJECT;
    }
    if (cap < rec->plaintext_len) {
        return MESH_REJECT;
    }
    mesh_nonce(nonce, iv, rec->number);
    uint32_t aad = (uint32_t)(rec->sealed - d);
    if (!mesh_control_overhead(rec->type)) {
        return mesh_crypto_aead_open(pt, key, nonce, d, aad, rec->sealed, rec->plaintext_len);
    }
    uint8_t control[MESH_NONCE_SIZE + 2];
    uint32_t n = rec->plaintext_len + 2u;
    wire_RecordControl_reader r;
    if (n > sizeof control ||
        mesh_crypto_aead_open(control, key, nonce, d, aad, rec->sealed, n) != MESH_OK ||
        !PB_READ(RecordControl, r, control, n))
        return MESH_REJECT;
    struct gremlin_bytes value = rec->type == MESH_RECORD_CLOSE ? r.reason : r.nonce;
    if (value.len != rec->plaintext_len)
        return MESH_REJECT;
    mesh_copy(pt, value.data, rec->plaintext_len);
    return MESH_OK;
}
