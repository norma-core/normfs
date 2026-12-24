#include "nl_math.h"

/*@ lemma mul_pos: \forall integer x, y; x >= 0 && y >= 0 ==> x * y >= 0;
    lemma mul_shift: \forall integer a, d, c; (a + 1 + d) * c == a * c + c + d * c;
    lemma mul_next: \forall integer a, b, c; a < b && c >= 1 ==> a * c + c + (b - a - 1) * c == b * c && a * c + c <= b * c; */

size_t nl_id_size(uint64_t v)
{
    if (v <= 0xFFu) return 1;
    if (v <= 0xFFFFu) return 2;
    if (v <= 0xFFFFFFFFu) return 4;
    return 8;
}

void nl_id_bytes(uint64_t v, uint8_t *out)
{
    out[0] = (uint8_t)(v % 256u);
    out[1] = (uint8_t)((v / 0x100u) % 256u);
    out[2] = (uint8_t)((v / 0x10000u) % 256u);
    out[3] = (uint8_t)((v / 0x1000000u) % 256u);
    out[4] = (uint8_t)((v / 0x100000000u) % 256u);
    out[5] = (uint8_t)((v / 0x10000000000u) % 256u);
    out[6] = (uint8_t)((v / 0x1000000000000u) % 256u);
    out[7] = (uint8_t)((v / 0x100000000000000u) % 256u);
}

uint64_t nl_id_read(const uint8_t *p, size_t len)
{
    /*@ loop invariant 8 <= i;
        loop invariant \forall integer j; 8 <= j < i && j < len ==> p[j] == 0;
        loop assigns i;
        loop variant len - i;
    */
    for (size_t i = 8; i < len; i++)
        if (p[i] != 0) return NL_NEVER;
    uint64_t v = 0;
    size_t n = len < 8 ? len : 8;
    /*@ loop invariant 0 <= n <= 8 && n <= len;
        loop invariant n == \at(n, LoopEntry) ==> v == 0;
        loop invariant n == 0 && len == 1 ==> v == p[0];
        loop assigns n, v;
        loop variant n;
    */
    while (n > 0) {
        n--;
        v = (v % 0x100000000000000u) * 256u + p[n];
    }
    return v;
}

uint64_t nl_add(uint64_t a, uint64_t b)
{
    return a > UINT64_MAX - b ? NL_NEVER : a + b;
}

uint64_t nl_read_end(uint64_t start, uint64_t limit, uint64_t step)
{
    uint64_t n = limit - 1;
    uint64_t room = UINT64_MAX - start, most = room / step;
    /*@ assert fits: most * step <= room; */
    /*@ assert full: room < (most + 1) * step; */
    if (n > most) {
        /*@ assert over: (most + 1) * step <= n * step; */
        return NL_NEVER;
    }
    /*@ assert under: n * step <= most * step; */
    return start + n * step;
}

uint64_t nl_tail_start(uint64_t last, uint64_t offset)
{
    return offset > last ? 0 : last - offset;
}

uint64_t nl_catch_up(uint64_t cursor, uint64_t step, uint64_t min)
{
    if (cursor >= min) return cursor;
    uint64_t k = (min - cursor - 1) / step + 1;
    /*@ assert low: k * step >= min - cursor; */
    /*@ assert high: (k - 1) * step <= min - cursor - 1; */
    uint64_t most = (UINT64_MAX - cursor) / step;
    /*@ assert fits: most * step <= UINT64_MAX - cursor; */
    if (k > most) return NL_NEVER;
    /*@ assert under: k * step <= most * step; */
    return cursor + k * step;
}
