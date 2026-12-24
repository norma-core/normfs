// CRC32C (Castagnoli) in software, eight bytes per step, for chips without a CRC32C instruction.
// Same function and result as NormFS's crc32c.c. Call crc32c_soft_init() once before the first use.
#include "crc32c_soft.h"
#include "normfs/crc32c.h"

static uint32_t t[8][256];               // 8 kB, filled at start-up

void crc32c_soft_init(void)
{
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) c = (c >> 1) ^ (0x82F63B78u & (0u - (c & 1u)));
        t[0][i] = c;
    }
    for (uint32_t i = 0; i < 256; i++)
        for (int k = 1; k < 8; k++) t[k][i] = (t[k - 1][i] >> 8) ^ t[0][t[k - 1][i] & 0xFFu];
}

uint32_t normfs_crc32c(uint32_t crc, const uint8_t *data, size_t len)
{
    uint32_t c = ~crc;
    size_t i = 0;
    while (i < len && ((uintptr_t)(data + i) & 3u) != 0) {
        c = (c >> 8) ^ t[0][(c ^ data[i]) & 0xFFu];
        i++;
    }
    while (len - i >= 8) {
        const uint32_t *w = (const uint32_t *)(const void *)(data + i);   // aligned above; little-endian chips only
        uint32_t a = w[0] ^ c, b = w[1];
        c = t[7][a & 0xFFu] ^ t[6][(a >> 8) & 0xFFu] ^ t[5][(a >> 16) & 0xFFu] ^ t[4][a >> 24] ^
            t[3][b & 0xFFu] ^ t[2][(b >> 8) & 0xFFu] ^ t[1][(b >> 16) & 0xFFu] ^ t[0][b >> 24];
        i += 8;
    }
    for (; i < len; i++) c = (c >> 8) ^ t[0][(c ^ data[i]) & 0xFFu];
    return ~c;
}
