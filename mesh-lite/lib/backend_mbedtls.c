// The primitives of mesh/crypto.h with mbedTLS (SHA-2, ChaCha20-Poly1305), mlkem-native and mldsa-native. It must give the same bytes as
// ncmesh's backend_awslc.c: test/run_all.sh compares the two. ML-DSA signing needs about 20 kB of stack: call it from a task that has it.
#include <stdlib.h>
#include <string.h>
#include "mbedtls/chachapoly.h"
#include "mbedtls/constant_time.h"
#include "mbedtls/platform_util.h"
#include "mbedtls/sha512.h"
#include "mesh/crypto.h"
#include "mlkem_native.h"
#include "mldsa_native.h"

#ifdef ESP_PLATFORM
#include "esp_random.h"
static int fill_random(uint8_t *out, size_t n) { esp_fill_random(out, n); return 0; }   // true random only while Wi-Fi or Bluetooth is on
#else
#include <sys/random.h>
static int fill_random(uint8_t *out, size_t n)
{
    while (n > 0) { ssize_t k = getrandom(out, n, 0); if (k <= 0) return -1; out += k; n -= (size_t)k; }
    return 0;
}
#endif

int randombytes(uint8_t *out, size_t n) { return fill_random(out, n); }        // both libraries ask for it by this name

struct part { const uint8_t *p; size_t n; };

// Stops the program when hashing fails: going on would mean weak keys.
static void sha2(uint8_t *out, int is384, const struct part *parts, int count)
{
    uint8_t full[64];
    mbedtls_sha512_context c;
    mbedtls_sha512_init(&c);
    int e = mbedtls_sha512_starts(&c, is384);
    for (int i = 0; i < count && e == 0; i++)
        if (parts[i].n > 0) e = mbedtls_sha512_update(&c, parts[i].p, parts[i].n);
    if (e == 0) e = mbedtls_sha512_finish(&c, full);
    mbedtls_sha512_free(&c);
    if (e != 0) abort();
    memcpy(out, full, is384 ? 48 : 64);
    mbedtls_platform_zeroize(full, sizeof full);
}

static void hmac(uint8_t *out, int is384, const uint8_t *key, size_t key_len, const uint8_t *data, size_t len)
{
    uint8_t pad[128] = {0}, inner[64];
    if (key_len > sizeof pad) sha2(pad, is384, &(struct part){key, key_len}, 1);
    else if (key_len > 0) memcpy(pad, key, key_len);
    for (size_t i = 0; i < sizeof pad; i++) pad[i] ^= 0x36;
    sha2(inner, is384, (struct part[]){{pad, sizeof pad}, {data, len}}, 2);
    for (size_t i = 0; i < sizeof pad; i++) pad[i] ^= 0x36 ^ 0x5c;
    sha2(out, is384, (struct part[]){{pad, sizeof pad}, {inner, is384 ? 48 : 64}}, 2);
    mbedtls_platform_zeroize(pad, sizeof pad);
    mbedtls_platform_zeroize(inner, sizeof inner);
}

void mesh_crypto_sha384(uint8_t *out, const uint8_t *data, uint32_t len) { sha2(out, 1, &(struct part){data, len}, 1); }

void mesh_crypto_sha384_2(uint8_t *out, const uint8_t *a, uint32_t a_len, const uint8_t *b, uint32_t b_len)
{
    sha2(out, 1, (struct part[]){{a, a_len}, {b, b_len}}, 2);
}

void mesh_crypto_hmac_sha384(uint8_t *out, const uint8_t *key, uint32_t key_len, const uint8_t *data, uint32_t len)
{
    hmac(out, 1, key, key_len, data, len);
}

mesh_status mesh_crypto_aead_seal(uint8_t *out, const uint8_t *key, const uint8_t *nonce, const uint8_t *aad, uint32_t aad_len, const uint8_t *pt,
                                  uint32_t len)
{
    mbedtls_chachapoly_context c;
    mbedtls_chachapoly_init(&c);
    int e = mbedtls_chachapoly_setkey(&c, key);
    if (e == 0) e = mbedtls_chachapoly_encrypt_and_tag(&c, len, nonce, aad, aad_len, pt, out, out + len);
    mbedtls_chachapoly_free(&c);
    if (e != 0) mbedtls_platform_zeroize(out, (size_t)len + 16);
    return e == 0 ? MESH_OK : MESH_REJECT;
}

mesh_status mesh_crypto_aead_open(uint8_t *out, const uint8_t *key, const uint8_t *nonce, const uint8_t *aad, uint32_t aad_len, const uint8_t *ct,
                                  uint32_t len)
{
    mbedtls_chachapoly_context c;
    mbedtls_chachapoly_init(&c);
    int e = mbedtls_chachapoly_setkey(&c, key);
    if (e == 0) e = mbedtls_chachapoly_auth_decrypt(&c, len, nonce, aad, aad_len, ct + len, ct, out);
    mbedtls_chachapoly_free(&c);
    if (e != 0 && len > 0) mbedtls_platform_zeroize(out, len);
    return e == 0 ? MESH_OK : MESH_REJECT;
}

void mesh_crypto_wipe(uint8_t *p, uint32_t n) { if (n > 0) mbedtls_platform_zeroize(p, n); }
int mesh_crypto_equal(const uint8_t *a, const uint8_t *b, uint32_t n) { return n == 0 || mbedtls_ct_memcmp(a, b, n) == 0; }
mesh_status mesh_crypto_random(uint8_t *out, uint32_t n) { return n == 0 || fill_random(out, n) == 0 ? MESH_OK : MESH_REJECT; }

static mesh_status kem_from(uint8_t *ek, uint8_t *dk, uint8_t seed[64])
{
    int e = nl_mlkem_keypair_derand(ek, dk, seed);
    mbedtls_platform_zeroize(seed, 64);
    if (e != 0) mbedtls_platform_zeroize(dk, MESH_KEM_SK_SIZE);
    return e == 0 ? MESH_OK : MESH_REJECT;
}

mesh_status mesh_crypto_kem_keygen(uint8_t *ek, uint8_t *dk)
{
    uint8_t seed[64];
    return fill_random(seed, sizeof seed) == 0 ? kem_from(ek, dk, seed) : MESH_REJECT;
}

mesh_status mesh_crypto_kem_identity(uint8_t *ek, uint8_t *dk, const uint8_t *root)
{
    static const char label[] = "mesh.encryption.mlkem768.v1";
    uint8_t seed[64];
    hmac(seed, 0, root, MESH_SEED_SIZE, (const uint8_t *)label, sizeof label - 1);
    return kem_from(ek, dk, seed);
}

mesh_status mesh_crypto_kem_encaps(uint8_t *ct, uint8_t *ss, const uint8_t *ek)
{
    if (nl_mlkem_enc(ct, ss, ek) == 0) return MESH_OK;      // it checks the key too
    mbedtls_platform_zeroize(ss, MESH_KEM_SS_SIZE);
    return MESH_REJECT;
}

mesh_status mesh_crypto_kem_decaps(uint8_t *ss, const uint8_t *ct, const uint8_t *dk)
{
    if (nl_mlkem_dec(ss, ct, dk) == 0) return MESH_OK;
    mbedtls_platform_zeroize(ss, MESH_KEM_SS_SIZE);
    return MESH_REJECT;
}

static const uint8_t CONTEXT[15] = "mesh-session-r1";       // no zero at the end

mesh_status mesh_crypto_sign_public_key(uint8_t *pk, const uint8_t *seed)
{
    uint8_t sk[MLDSA65_SECRETKEYBYTES];
    int e = nl_mldsa_keypair_internal(pk, sk, seed);
    mbedtls_platform_zeroize(sk, sizeof sk);
    return e == 0 ? MESH_OK : MESH_REJECT;
}

mesh_status mesh_crypto_sign(uint8_t *sig, const uint8_t *seed, const uint8_t *msg, uint32_t len)
{
    uint8_t sk[MLDSA65_SECRETKEYBYTES], pk[MLDSA65_PUBLICKEYBYTES];
    int e = nl_mldsa_keypair_internal(pk, sk, seed);
    if (e == 0) e = nl_mldsa_signature(sig, msg, len, CONTEXT, sizeof CONTEXT, sk);
    mbedtls_platform_zeroize(sk, sizeof sk);
    if (e != 0) mbedtls_platform_zeroize(sig, MESH_SIG_SIZE);
    return e == 0 ? MESH_OK : MESH_REJECT;
}

mesh_status mesh_crypto_verify(const uint8_t *pk, const uint8_t *msg, uint32_t len, const uint8_t *sig)
{
    return nl_mldsa_verify(sig, msg, len, CONTEXT, sizeof CONTEXT, pk) == 0 ? MESH_OK : MESH_REJECT;
}
