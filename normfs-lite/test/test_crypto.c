// Prints what test_crypto.py compares: test_crypto <seed file> <queue name> <file number> ; shake <hex>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "nl_crypto.h"
static void hex(const uint8_t *p, size_t n) { while (n--) printf("%02x", *p++); printf("\n"); }
int main(int c, char **v)
{
    uint8_t s[32], a[136], b[12];
    if (c == 3) {                                        // shake <file>
        static uint8_t d[70000];
        FILE *f = fopen(v[2], "rb"); size_t n = fread(d, 1, sizeof d, f), at = 0; fclose(f);
        struct nl_shake k; nl_shake_init(&k);
        for (size_t step = 1; at < n; step = step * 7 % 1009 + 1) { size_t m = n - at < step ? n - at : step; nl_shake_in(&k, d + at, m); at += m; }
        nl_shake_out(&k, a, 136); hex(a, 136); return 0;
    }
    if (c == 5) {                                        // gcm <key file> <nonce file> <data file>: ciphertext and tag, then read back in odd pieces
        static uint8_t d[70000], e[70016], g[70000]; uint8_t t[16];
        FILE *f = fopen(v[2], "rb"); if (fread(s, 1, 32, f) != 32) return 1; fclose(f);
        f = fopen(v[3], "rb"); if (fread(b, 1, 12, f) != 12) return 1; fclose(f);
        f = fopen(v[4], "rb"); uint32_t n = (uint32_t)fread(d, 1, sizeof d, f), at = 0; fclose(f);
        struct nl_cipher k; struct nl_tag m; nl_cipher_start(&k, s, b); nl_tag_start(&m, &k); memcpy(e, d, n);
        for (uint32_t p = 7; at < n; p = p * 3 % 4001 + 1) { uint32_t q = n - at < p ? n - at : p; nl_cipher_do(&k, at, e + at, q); nl_tag_in(&m, e + at, q); at += q; }
        nl_tag_out(&m, &k, n, t); hex(e, n); hex(t, 16);
        for (uint32_t i = 0; i < 200 && n; i++) { uint32_t o = i * 7919 % n, l = i * 131 % 5000; if (l > n - o) l = n - o; memcpy(g, e + o, l); nl_cipher_do(&k, o, g, l); if (memcmp(g, d + o, l)) return 3; }
        return 0;
    }
    FILE *f = fopen(v[1], "rb"); if (!f || fread(s, 1, 32, f) != 32) return 1; fclose(f);
    nl_instance_id(s, a); hex(a, 32);
    nl_file_key(s, v[2], strlen(v[2]), strtoull(v[3], 0, 10), a, b); hex(a, 32); hex(b, 12);
    nl_sign_seed(s, a); hex(a, 32);
    return 0;
}
