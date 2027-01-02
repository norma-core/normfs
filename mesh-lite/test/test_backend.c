// Our crypto against AWS-LC, the library of the real Station (its functions are renamed to aws_...): same bytes, and each opens the other's.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "mesh/crypto.h"
void aws_sha384(uint8_t *, const uint8_t *, uint32_t);
void aws_sha384_2(uint8_t *, const uint8_t *, uint32_t, const uint8_t *, uint32_t);
void aws_hmac_sha384(uint8_t *, const uint8_t *, uint32_t, const uint8_t *, uint32_t);
mesh_status aws_aead_seal(uint8_t *, const uint8_t *, const uint8_t *, const uint8_t *, uint32_t, const uint8_t *, uint32_t);
mesh_status aws_aead_open(uint8_t *, const uint8_t *, const uint8_t *, const uint8_t *, uint32_t, const uint8_t *, uint32_t);
mesh_status aws_kem_identity(uint8_t *, uint8_t *, const uint8_t *);
mesh_status aws_kem_encaps(uint8_t *, uint8_t *, const uint8_t *);
mesh_status aws_kem_decaps(uint8_t *, const uint8_t *, const uint8_t *);
mesh_status aws_sign_public_key(uint8_t *, const uint8_t *);
mesh_status aws_sign(uint8_t *, const uint8_t *, const uint8_t *, uint32_t);
mesh_status aws_verify(const uint8_t *, const uint8_t *, uint32_t, const uint8_t *);
static long checks;
#define OK(c) do { checks++; if (!(c)) { printf("FAIL line %d, round %d: %s\n", __LINE__, round_, #c); exit(1); } } while (0)
static uint8_t m[20000], a[20100], b[20100], c1[20100], ek[1184], dk[2400], ek2[1184], dk2[2400], ct[1088], s1[32], s2[32], pk[1952], pk2[1952], sig[3309];
int main(int argc, char **argv)
{
    int rounds = argc > 1 ? atoi(argv[1]) : 200, round_ = 0;
    for (; round_ < rounds; round_++) {
        uint8_t key[300], nonce[12]; uint32_t r[4];
        mesh_crypto_random((uint8_t *)r, sizeof r); mesh_crypto_random(m, sizeof m); mesh_crypto_random(key, sizeof key); mesh_crypto_random(nonce, 12);
        uint32_t len = round_ < 300 ? (uint32_t)round_ : r[0] % 20000, kl = r[1] % 301, al = r[2] % 200, at = r[3];
        mesh_crypto_sha384(a, m, len); aws_sha384(b, m, len); OK(!memcmp(a, b, 48));
        mesh_crypto_sha384_2(a, key, kl, m, len); aws_sha384_2(b, key, kl, m, len); OK(!memcmp(a, b, 48));
        mesh_crypto_hmac_sha384(a, key, kl, m, len); aws_hmac_sha384(b, key, kl, m, len); OK(!memcmp(a, b, 48));
        OK(mesh_crypto_aead_seal(a, key, nonce, key + 40, al, m, len) == MESH_OK); OK(aws_aead_seal(b, key, nonce, key + 40, al, m, len) == MESH_OK);
        OK(!memcmp(a, b, len + 16)); OK(mesh_crypto_aead_open(c1, key, nonce, key + 40, al, b, len) == MESH_OK); OK(!memcmp(c1, m, len));
        a[at % (len + 16)] ^= (uint8_t)(1 << at % 8); memset(c1, 7, sizeof c1);
        OK(mesh_crypto_aead_open(c1, key, nonce, key + 40, al, a, len) == MESH_REJECT); for (uint32_t i = 0; i < len; i++) if (c1[i]) OK(!"text left");
        OK(mesh_crypto_kem_identity(ek, dk, key) == MESH_OK); OK(aws_kem_identity(ek2, dk2, key) == MESH_OK); OK(!memcmp(ek, ek2, 1184)); OK(!memcmp(dk, dk2, 2400));
        OK(mesh_crypto_kem_encaps(ct, s1, ek) == MESH_OK); OK(aws_kem_decaps(s2, ct, dk) == MESH_OK); OK(!memcmp(s1, s2, 32));
        OK(aws_kem_encaps(ct, s1, ek) == MESH_OK); OK(mesh_crypto_kem_decaps(s2, ct, dk) == MESH_OK); OK(!memcmp(s1, s2, 32));
        ct[at % 1088] ^= 1; OK(mesh_crypto_kem_decaps(s2, ct, dk) == aws_kem_decaps(s1, ct, dk)); OK(!memcmp(s1, s2, 32));      // a damaged one gives the same false secret
        memset(ek2, 0xff, 1152); OK(mesh_crypto_kem_encaps(ct, s1, ek2) == MESH_REJECT); OK(aws_kem_encaps(ct, s1, ek2) == MESH_REJECT);
        OK(mesh_crypto_kem_keygen(ek, dk) == MESH_OK); OK(aws_kem_encaps(ct, s1, ek) == MESH_OK); OK(mesh_crypto_kem_decaps(s2, ct, dk) == MESH_OK); OK(!memcmp(s1, s2, 32));
        OK(mesh_crypto_sign_public_key(pk, key) == MESH_OK); OK(aws_sign_public_key(pk2, key) == MESH_OK); OK(!memcmp(pk, pk2, 1952));
        OK(mesh_crypto_sign(sig, key, m, len) == MESH_OK); OK(aws_verify(pk, m, len, sig) == MESH_OK); OK(mesh_crypto_verify(pk, m, len, sig) == MESH_OK);
        OK(aws_sign(sig, key, m, len) == MESH_OK); OK(mesh_crypto_verify(pk, m, len, sig) == MESH_OK);
        sig[at % 3309] ^= (uint8_t)(1 << at % 8); OK(mesh_crypto_verify(pk, m, len, sig) == MESH_REJECT); OK(aws_verify(pk, m, len, sig) == MESH_REJECT);
    }
    printf("%d rounds, %ld checks passed\n", rounds, checks);
}
