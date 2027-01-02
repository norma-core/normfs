#include "nl_cover.h"
#include <string.h>

enum { PART = 1, PROBE = 3, PROBE_ACK = 5 };
#define ACK_LEN (NL_COVER + 11)
#define HALF 600
#define NARROW_MS 60000                  // so long after the last half from a peer we send halves too

static bool same(const struct nl_mesh_addr *a, const struct nl_mesh_addr *b) { return a->port == b->port && memcmp(a->ip, b->ip, 4) == 0; }

static int flow_of(struct nl_cover *c, const struct nl_mesh_addr *a, uint64_t now)
{
    int old = 0;
    for (int i = 0; i < 16; i++) {
        if (c->flow[i].used && same(&c->flow[i].a, a)) { c->flow[i].at = now; return i; }
        if (!c->flow[i].used || (c->flow[old].used && c->flow[i].at < c->flow[old].at)) old = i;
    }
    memset(&c->flow[old], 0, sizeof c->flow[old]);
    c->flow[old].used = true;
    c->flow[old].a = *a;
    c->flow[old].at = now;
    return old;
}

static uint32_t head(const struct nl_mesh_addr *to, uint8_t *out, uint8_t vary)
{
    uint8_t b = (uint8_t)(0x40 | (vary & 0x3f));
    if ((b & 7) == 0 || (b & 7) == 2) b |= 1;                    // so it is never taken for a packet without this layer
    out[0] = b;
    memcpy(out + 1, "nl", 2);
    memcpy(out + 3, to->ip, 4);
    out[7] = (uint8_t)(to->port >> 8);
    out[8] = (uint8_t)to->port;
    return NL_COVER;
}

enum nl_cover_kind nl_cover_in(struct nl_cover *c, const struct nl_mesh_addr *from, const uint8_t *d, uint32_t len, uint8_t *out, uint32_t *n, uint64_t now)
{
    if (len <= NL_COVER || len > NL_COVER_CAP || (d[0] & 0xc0) != 0x40 || (d[0] & 7) == 0 || (d[0] & 7) == 2) return NL_COVER_NONE;
    int f = flow_of(c, from, now);
    if (len >= c->flow[f].top || now - c->flow[f].top_at >= 3000) { c->flow[f].top = (uint16_t)len; c->flow[f].top_at = now; }
    const uint8_t *p = d + NL_COVER;
    uint32_t pl = len - NL_COVER;
    if (p[0] == PROBE && len >= ACK_LEN) {
        memcpy(out, d, NL_COVER + 9);
        out[NL_COVER] = PROBE_ACK;
        out[NL_COVER + 9] = (uint8_t)(c->flow[f].top >> 8);
        out[NL_COVER + 10] = (uint8_t)c->flow[f].top;
        *n = ACK_LEN;
        return NL_COVER_ANSWER;
    }
    if (p[0] == PROBE || p[0] == PROBE_ACK) return NL_COVER_NONE;
    if (p[0] != PART) { memcpy(out, p, pl); *n = pl; return NL_COVER_PACKET; }
    if (pl < 5 || p[3] > 1 || pl - 4 > HALF) return NL_COVER_NONE;
    c->flow[f].narrow_at = now;
    uint16_t number = (uint16_t)(p[1] << 8 | p[2]), hl = (uint16_t)(pl - 4);
    int put = 0;
    for (int i = 0; i < 8; i++) {
        if (c->half[i].used && now - c->half[i].at >= 5000) c->half[i].used = false;
        if (c->half[i].used && c->half[i].number == number && same(&c->half[i].a, from)) {
            if (c->half[i].index == p[3]) return NL_COVER_NONE;
            const uint8_t *one = p[3] ? c->half[i].d : p + 4, *two = p[3] ? p + 4 : c->half[i].d;
            uint32_t ol = p[3] ? c->half[i].len : hl, tl = p[3] ? hl : c->half[i].len;
            memcpy(out, one, ol);
            memcpy(out + ol, two, tl);
            *n = ol + tl;
            c->half[i].used = false;
            return NL_COVER_PACKET;
        }
        if (!c->half[i].used || (c->half[put].used && c->half[i].at < c->half[put].at)) put = i;
    }
    c->half[put].used = true;
    c->half[put].a = *from;
    c->half[put].index = p[3];
    c->half[put].number = number;
    c->half[put].len = hl;
    c->half[put].at = now;
    memcpy(c->half[put].d, p + 4, hl);
    return NL_COVER_NONE;
}

void nl_cover_out(struct nl_cover *c, const struct nl_mesh_addr *to, const uint8_t *d, uint32_t len, uint8_t *out, uint32_t *first, uint32_t *second, uint64_t now)
{
    int f = flow_of(c, to, now);
    *second = 0;
    if (len <= HALF || c->flow[f].narrow_at == 0 || now - c->flow[f].narrow_at > NARROW_MS) {
        *first = head(to, out, d[len - 1] ^ d[len / 2]) + len;
        memcpy(out + NL_COVER, d, len);
        return;
    }
    uint16_t number = c->flow[f].part++;
    uint32_t k = (len + 1) / 2, at = 0;
    for (uint32_t i = 0; i < 2; i++) {
        const uint8_t *p = i ? d + k : d;
        uint32_t n = i ? len - k : k, h = at + head(to, out + at, p[n - 1]);
        out[h] = PART;
        out[h + 1] = (uint8_t)(number >> 8);
        out[h + 2] = (uint8_t)number;
        out[h + 3] = (uint8_t)i;
        memcpy(out + h + 4, p, n);
        at = h + 4 + n;
        if (i == 0) *first = at; else *second = at - *first;
    }
}
