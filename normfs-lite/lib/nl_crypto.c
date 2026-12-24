#include "nl_crypto.h"
#include <string.h>
#include "mbedtls/sha256.h"
#include "mbedtls/sha512.h"
#include "nl_math.h"

// ---- SHAKE256 (FIPS 202)

static inline uint64_t rol(uint64_t v, unsigned n) { return v << n | v >> (64 - n); }

static void __attribute__((optimize("O2"))) keccak(uint64_t *s)
{
    static const uint64_t rc[24] = {
        0x0000000000000001, 0x0000000000008082, 0x800000000000808a, 0x8000000080008000, 0x000000000000808b, 0x0000000080000001,
        0x8000000080008081, 0x8000000000008009, 0x000000000000008a, 0x0000000000000088, 0x0000000080008009, 0x000000008000000a,
        0x000000008000808b, 0x800000000000008b, 0x8000000000008089, 0x8000000000008003, 0x8000000000008002, 0x8000000000000080,
        0x000000000000800a, 0x800000008000000a, 0x8000000080008081, 0x8000000000008080, 0x0000000080000001, 0x8000000080008008};
    static const uint8_t to[24] = {10, 7, 11, 17, 18, 3, 5, 16, 8, 21, 24, 4, 15, 23, 19, 13, 12, 2, 20, 14, 22, 9, 6, 1};
    static const uint8_t by[24] = {1, 3, 6, 10, 15, 21, 28, 36, 45, 55, 2, 14, 27, 41, 56, 8, 25, 43, 62, 18, 39, 61, 20, 44};
    uint64_t c[5];
    for (int r = 0; r < 24; r++) {
        for (int x = 0; x < 5; x++) c[x] = s[x] ^ s[x + 5] ^ s[x + 10] ^ s[x + 15] ^ s[x + 20];
        for (int x = 0; x < 5; x++) {
            uint64_t d = c[(x + 4) % 5] ^ rol(c[(x + 1) % 5], 1);
            for (int y = 0; y < 25; y += 5) s[y + x] ^= d;
        }
        uint64_t t = s[1];
        for (int i = 0; i < 24; i++) { uint64_t n = s[to[i]]; s[to[i]] = rol(t, by[i]); t = n; }
        for (int y = 0; y < 25; y += 5) {
            uint64_t a = s[y], b = s[y + 1];
            s[y] ^= ~b & s[y + 2];
            s[y + 1] ^= ~s[y + 2] & s[y + 3];
            s[y + 2] ^= ~s[y + 3] & s[y + 4];
            s[y + 3] ^= ~s[y + 4] & a;
            s[y + 4] ^= ~a & b;
        }
        s[0] ^= rc[r];
    }
}

#define RATE 136
void nl_shake_init(struct nl_shake *s) { memset(s, 0, sizeof *s); }
void nl_shake_in(struct nl_shake *s, const void *data, size_t len)       // both the ESP32 and the PC are little-endian
{
    const uint8_t *p = data;
    while (len > 0) {
        if (s->at == 0 && len >= RATE) {
            for (int i = 0; i < RATE / 8; i++) { uint64_t w; memcpy(&w, p + 8 * i, 8); s->a[i] ^= w; }
            p += RATE;
            len -= RATE;
            keccak(s->a);
            continue;
        }
        ((uint8_t *)s->a)[s->at++] ^= *p++;
        len--;
        if (s->at == RATE) { keccak(s->a); s->at = 0; }
    }
}
void nl_shake_out(struct nl_shake *s, uint8_t *out, size_t len)
{
    ((uint8_t *)s->a)[s->at] ^= 0x1f;
    ((uint8_t *)s->a)[RATE - 1] ^= 0x80;
    keccak(s->a);
    memcpy(out, s->a, len);
}

// ---- ChaCha20 with a zero nonce: how rand_chacha turns a seed into bytes. One block is enough here.

static void chacha(const uint8_t seed[32], uint8_t out[64])
{
    uint32_t in[16] = {0x61707865, 0x3320646e, 0x79622d32, 0x6b206574}, x[16];
    memcpy(in + 4, seed, 32);
    memcpy(x, in, sizeof x);
#define Q(a, b, c, d) \
    x[a] += x[b]; x[d] ^= x[a]; x[d] = x[d] << 16 | x[d] >> 16; x[c] += x[d]; x[b] ^= x[c]; x[b] = x[b] << 12 | x[b] >> 20; \
    x[a] += x[b]; x[d] ^= x[a]; x[d] = x[d] << 8 | x[d] >> 24; x[c] += x[d]; x[b] ^= x[c]; x[b] = x[b] << 7 | x[b] >> 25;
    for (int i = 0; i < 10; i++) {
        Q(0, 4, 8, 12) Q(1, 5, 9, 13) Q(2, 6, 10, 14) Q(3, 7, 11, 15)
        Q(0, 5, 10, 15) Q(1, 6, 11, 12) Q(2, 7, 8, 13) Q(3, 4, 9, 14)
    }
    for (int i = 0; i < 16; i++) x[i] += in[i];
    memcpy(out, x, 64);
}

// ---- HKDF-SHA256 without salt, 32 bytes out

static void hmac(const uint8_t key[32], const uint8_t *m, size_t len, uint8_t out[32])
{
    uint8_t pad[64], in[32];
    mbedtls_sha256_context c;
    for (int k = 0; k < 2; k++) {
        for (int i = 0; i < 64; i++) pad[i] = (uint8_t)((i < 32 ? key[i] : 0) ^ (k ? 0x5c : 0x36));
        mbedtls_sha256_init(&c);
        mbedtls_sha256_starts(&c, 0);
        mbedtls_sha256_update(&c, pad, 64);
        mbedtls_sha256_update(&c, k ? in : m, k ? 32 : len);
        mbedtls_sha256_finish(&c, k ? out : in);
        mbedtls_sha256_free(&c);
    }
}
static void hkdf(const uint8_t seed[32], uint8_t *info, size_t len, uint8_t out[32])     // info has room for one more byte
{
    static const uint8_t none[32];
    uint8_t prk[32];
    hmac(none, seed, 32, prk);
    info[len] = 1;
    hmac(prk, info, len + 1, out);
}

void nl_file_key(const uint8_t seed[32], const char *queue, size_t queue_len, uint64_t file, uint8_t key[32], uint8_t nonce[12])
{
    uint8_t info[256 + 9], stream[64], s[32], raw[8];
    if (queue_len > 256) queue_len = 256;                // names are at most NL_NAME_MAX long
    nl_id_bytes(file, raw);
    memcpy(info, queue, queue_len);
    memcpy(info + queue_len, raw, nl_id_size(file));
    hkdf(seed, info, queue_len + nl_id_size(file), s);
    chacha(s, stream);
    memcpy(key, stream, 32);
    memcpy(nonce, stream + 32, 12);
}

void nl_sign_seed(const uint8_t seed[32], uint8_t out[32])
{
    uint8_t info[32] = "normfs.signing.mldsa65.v1";
    hkdf(seed, info, 25, out);
}

// ---- Ed25519 public key, only for the instance id. Once per start, so small and simple: 16 limbs of 16 bits (after TweetNaCl).

typedef int64_t fe[16];
static void carry(fe o)
{
    for (int i = 0; i < 16; i++) {
        o[i] += 1LL << 16;
        int64_t c = o[i] >> 16;
        o[(i + 1) * (i < 15)] += c - 1 + 37 * (c - 1) * (i == 15);
        o[i] -= c * 65536;
    }
}
static void swap(fe p, fe q, int b) { for (int i = 0; i < 16; i++) { int64_t t = -(int64_t)b & (p[i] ^ q[i]); p[i] ^= t; q[i] ^= t; } }
static void add(fe o, const fe a, const fe b) { for (int i = 0; i < 16; i++) o[i] = a[i] + b[i]; }
static void sub(fe o, const fe a, const fe b) { for (int i = 0; i < 16; i++) o[i] = a[i] - b[i]; }
static void mul(fe o, const fe a, const fe b)
{
    int64_t t[31] = {0};
    for (int i = 0; i < 16; i++) for (int j = 0; j < 16; j++) t[i + j] += a[i] * b[j];
    for (int i = 0; i < 15; i++) t[i] += 38 * t[i + 16];
    memcpy(o, t, sizeof(fe));
    carry(o);
    carry(o);
}
static void invert(fe o, const fe in)
{
    fe c;
    memcpy(c, in, sizeof c);
    for (int a = 253; a >= 0; a--) { mul(c, c, c); if (a != 2 && a != 4) mul(c, c, in); }
    memcpy(o, c, sizeof c);
}
static void pack(uint8_t *o, const fe n)
{
    fe m, t;
    memcpy(t, n, sizeof t);
    carry(t); carry(t); carry(t);
    for (int j = 0; j < 2; j++) {
        m[0] = t[0] - 0xffed;
        for (int i = 1; i < 15; i++) { m[i] = t[i] - 0xffff - (m[i - 1] >> 16 & 1); m[i - 1] &= 0xffff; }
        m[15] = t[15] - 0x7fff - (m[14] >> 16 & 1);
        int b = m[15] >> 16 & 1;
        m[14] &= 0xffff;
        swap(t, m, 1 - b);
    }
    for (int i = 0; i < 16; i++) { o[2 * i] = (uint8_t)t[i]; o[2 * i + 1] = (uint8_t)(t[i] >> 8); }
}
static void point_add(fe p[4], fe q[4])
{
    static const fe D2 = {0xf159, 0x26b2, 0x9b94, 0xebd6, 0xb156, 0x8283, 0x149a, 0x00e0, 0xd130, 0xeef3, 0x80f2, 0x198e, 0xfce7, 0x56df, 0xd9dc, 0x2406};
    fe a, b, c, d, t, e, f, g, h;
    sub(a, p[1], p[0]); sub(t, q[1], q[0]); mul(a, a, t);
    add(b, p[0], p[1]); add(t, q[0], q[1]); mul(b, b, t);
    mul(c, p[3], q[3]); mul(c, c, D2);
    mul(d, p[2], q[2]); add(d, d, d);
    sub(e, b, a); sub(f, d, c); add(g, d, c); add(h, b, a);
    mul(p[0], e, f); mul(p[1], h, g); mul(p[2], g, f); mul(p[3], e, h);
}

void nl_instance_id(const uint8_t seed[32], uint8_t id[32])
{
    static const fe X = {0xd51a, 0x8f25, 0x2d60, 0xc956, 0xa7b2, 0x9525, 0xc760, 0x692c, 0xdc5c, 0xfdd6, 0xe231, 0xc0a4, 0x53fe, 0xcd6e, 0x36d3, 0x2169};
    static const fe Y = {0x6658, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666, 0x6666};
    uint8_t stream[64], h[64], pub[32], px[32];
    chacha(seed, stream);
    mbedtls_sha512(stream, 32, h, 0);
    h[0] &= 248;
    h[31] = (uint8_t)((h[31] & 127) | 64);
    static fe p[4], q[4];                                // 1 kB, and this runs once
    memset(p, 0, sizeof p);
    p[1][0] = p[2][0] = 1;
    memset(q, 0, sizeof q);
    memcpy(q[0], X, sizeof X);
    memcpy(q[1], Y, sizeof Y);
    q[2][0] = 1;
    mul(q[3], X, Y);
    for (int i = 255; i >= 0; i--) {
        int b = h[i / 8] >> (i & 7) & 1;
        for (int k = 0; k < 4; k++) swap(p[k], q[k], b);
        point_add(q, p);
        point_add(p, p);
        for (int k = 0; k < 4; k++) swap(p[k], q[k], b);
    }
    fe zi, x, y;
    invert(zi, p[2]);
    mul(x, p[0], zi);
    mul(y, p[1], zi);
    pack(pub, y);
    pack(px, x);
    pub[31] ^= (uint8_t)((px[0] & 1) << 7);
    mbedtls_sha256(pub, 32, id, 0);
    memset(stream, 0, sizeof stream);
    memset(h, 0, sizeof h);
}

// ---- AES-256-GCM

static void counter(const struct nl_cipher *c, uint32_t n, uint8_t b[16])
{
    memcpy(b, c->nonce, 12);
    for (int i = 0; i < 4; i++) b[12 + i] = (uint8_t)(n >> (24 - 8 * i));
}
void nl_cipher_start(struct nl_cipher *c, const uint8_t key[32], const uint8_t nonce[12])
{
    mbedtls_aes_init(&c->aes);
    mbedtls_aes_setkey_enc(&c->aes, key, 256);
    memcpy(c->nonce, nonce, 12);
}
void nl_cipher_do(struct nl_cipher *c, uint32_t at, uint8_t *data, uint32_t len)
{
    uint8_t ctr[16], block[16];
    size_t off = at % 16;
    counter(c, 2 + at / 16, ctr);
    if (off) {                                           // in the middle of a block: its key stream first
        mbedtls_aes_crypt_ecb(&c->aes, MBEDTLS_AES_ENCRYPT, ctr, block);
        counter(c, 3 + at / 16, ctr);
    }
    mbedtls_aes_crypt_ctr(&c->aes, len, &off, ctr, block, data, data);
}

static uint64_t be64(const uint8_t *p) { uint64_t v; memcpy(&v, p, 8); return __builtin_bswap64(v); }
static void put64(uint8_t *p, uint64_t v) { v = __builtin_bswap64(v); memcpy(p, &v, 8); }

void nl_tag_start(struct nl_tag *t, struct nl_cipher *c)         // Shoup's tables of 4 bits
{
    uint8_t h[16] = {0};
    mbedtls_aes_crypt_ecb(&c->aes, MBEDTLS_AES_ENCRYPT, h, h);
    uint64_t hi = be64(h), lo = be64(h + 8);
    memset(t, 0, sizeof *t);
    t->hi[8] = hi;
    t->lo[8] = lo;
    for (int i = 4; i > 0; i >>= 1) {
        uint64_t low = lo & 1 ? 0xe100000000000000u : 0;
        lo = hi << 63 | lo >> 1;
        hi = hi >> 1 ^ low;
        t->hi[i] = hi;
        t->lo[i] = lo;
    }
    for (int i = 2; i < 16; i *= 2) for (int j = 1; j < i; j++) { t->hi[i + j] = t->hi[i] ^ t->hi[j]; t->lo[i + j] = t->lo[i] ^ t->lo[j]; }
}
static void __attribute__((optimize("O2"))) times(struct nl_tag *t)
{
    static const uint16_t last[16] = {0x0000, 0x1c20, 0x3840, 0x2460, 0x7080, 0x6ca0, 0x48c0, 0x54e0, 0xe100, 0xfd20, 0xd940, 0xc560, 0x9180, 0x8da0, 0xa9c0, 0xb5e0};
    uint64_t hi = 0, lo = 0;
    for (int w = 1; w >= 0; w--) {
        uint64_t y = t->y[w];
        for (int i = 0; i < 16; i++, y >>= 4) {
            unsigned out = lo & 15, k = y & 15;
            lo = hi << 60 | lo >> 4;
            hi = hi >> 4 ^ (uint64_t)last[out] << 48;
            hi ^= t->hi[k];
            lo ^= t->lo[k];
        }
    }
    t->y[0] = hi;
    t->y[1] = lo;
}
static void block(struct nl_tag *t, const uint8_t *b) { t->y[0] ^= be64(b); t->y[1] ^= be64(b + 8); times(t); }
void nl_tag_in(struct nl_tag *t, const uint8_t *data, uint32_t len)
{
    while (len > 0) {
        if (t->have == 0 && len >= 16) { block(t, data); data += 16; len -= 16; continue; }
        t->part[t->have++] = *data++;
        len--;
        if (t->have == 16) { block(t, t->part); t->have = 0; }
    }
}
void nl_tag_out(struct nl_tag *t, struct nl_cipher *c, uint32_t total, uint8_t out[16])
{
    uint8_t j[16];
    if (t->have) { memset(t->part + t->have, 0, 16 - t->have); block(t, t->part); }
    t->y[1] ^= (uint64_t)total * 8;                      // no additional data
    times(t);
    counter(c, 1, j);
    mbedtls_aes_crypt_ecb(&c->aes, MBEDTLS_AES_ENCRYPT, j, j);
    put64(out, t->y[0] ^ be64(j));
    put64(out + 8, t->y[1] ^ be64(j + 8));
}
