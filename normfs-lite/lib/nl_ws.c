#include "nl_ws.h"
#include <string.h>

static uint32_t rol(uint32_t v, int n) { return v << n | v >> (32 - n); }

// SHA-1 of up to 119 bytes: all the handshake needs.
static void sha1_short(const uint8_t *p, size_t n, uint8_t out[20])
{
    uint8_t b[128] = {0};
    memcpy(b, p, n);
    b[n] = 0x80;
    size_t total = n + 9 <= 64 ? 64 : 128;
    b[total - 2] = (uint8_t)(n * 8 >> 8);
    b[total - 1] = (uint8_t)(n * 8);
    uint32_t h[5] = {0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0};
    for (size_t o = 0; o < total; o += 64) {
        uint32_t w[80];
        for (int i = 0; i < 16; i++) w[i] = (uint32_t)b[o + 4 * i] << 24 | (uint32_t)b[o + 4 * i + 1] << 16 | (uint32_t)b[o + 4 * i + 2] << 8 | b[o + 4 * i + 3];
        for (int i = 16; i < 80; i++) w[i] = rol(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
        uint32_t a = h[0], c = h[1], d = h[2], e = h[3], f = h[4];
        for (int i = 0; i < 80; i++) {
            uint32_t g = i < 20 ? ((c & d) | (~c & e)) + 0x5A827999 : i < 40 ? (c ^ d ^ e) + 0x6ED9EBA1
                       : i < 60 ? ((c & d) | (c & e) | (d & e)) + 0x8F1BBCDC : (c ^ d ^ e) + 0xCA62C1D6;
            uint32_t t = rol(a, 5) + g + f + w[i];
            f = e; e = d; d = rol(c, 30); c = a; a = t;
        }
        h[0] += a; h[1] += c; h[2] += d; h[3] += e; h[4] += f;
    }
    for (int i = 0; i < 20; i++) out[i] = (uint8_t)(h[i / 4] >> (24 - 8 * (i % 4)));
}

void nl_ws_accept(const char *key, size_t key_len, char out[29])
{
    static const char guid[] = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11", b64[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    uint8_t in[100], d[21] = {0};
    if (key_len > 64) key_len = 64;
    memcpy(in, key, key_len);
    memcpy(in + key_len, guid, 36);
    sha1_short(in, key_len + 36, d);
    for (int i = 0; i < 7; i++) {
        uint32_t v = (uint32_t)d[3 * i] << 16 | (uint32_t)d[3 * i + 1] << 8 | d[3 * i + 2];
        for (int k = 0; k < 4; k++) out[4 * i + k] = b64[v >> (18 - 6 * k) & 63];
    }
    out[27] = '=';
    out[28] = 0;
}

int nl_ws_head_read(const uint8_t *p, size_t n, struct nl_ws_head *h)
{
    if (n < 2) return 0;
    h->fin = p[0] & 0x80;
    h->opcode = p[0] & 0x0F;
    if ((p[0] & 0x70) || !(p[1] & 0x80)) return -1;      // no extensions were agreed; a client must mask
    size_t at = 2;
    h->len = p[1] & 0x7F;
    int more = h->len == 126 ? 2 : h->len == 127 ? 8 : 0;
    if (h->opcode >= 8 && (more || !h->fin)) return -1;
    if (n < 2u + (size_t)more + 4u) return 0;
    if (more) h->len = 0;
    for (int i = 0; i < more; i++) h->len = h->len << 8 | p[at++];
    if (h->len >> 63) return -1;
    memcpy(h->mask, p + at, 4);
    h->size = at + 4;
    return 1;
}

size_t nl_ws_head_write(uint8_t *out, uint8_t opcode, uint64_t len)
{
    out[0] = 0x80 | opcode;
    int more = len < 126 ? 0 : len < 65536 ? 2 : 8;
    out[1] = more == 0 ? (uint8_t)len : more == 2 ? 126 : 127;
    for (int i = 0; i < more; i++) out[2 + i] = (uint8_t)(len >> (8 * (more - 1 - i)));
    return 2 + (size_t)more;
}
