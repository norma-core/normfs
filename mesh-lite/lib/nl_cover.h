#pragma once
// ncmesh's outer layer on UDP (rust/cover.rs): [first byte][8 bytes connection id][packet]. A packet may come in two halves, and a peer
// asks now and then how large the datagrams are that arrive. Peers may also open with a made-up QUIC hello for firewalls: we skip those
// and send none, they carry nothing.
#include <stdbool.h>
#include <stdint.h>
#include "nl_mesh.h"
#define NL_COVER 9
#define NL_COVER_CAP (1200 + NL_COVER)

struct nl_cover {
    struct { struct nl_mesh_addr a; bool used; uint16_t top, part; uint64_t at, top_at, narrow_at; } flow[16];
    struct { struct nl_mesh_addr a; bool used; uint8_t index; uint16_t number, len; uint64_t at; uint8_t d[600]; } half[8];
};
enum nl_cover_kind { NL_COVER_NONE, NL_COVER_PACKET, NL_COVER_ANSWER };
// Takes one datagram. PACKET: a mesh packet in out (1200 bytes). ANSWER: send out back as it is.
enum nl_cover_kind nl_cover_in(struct nl_cover *c, const struct nl_mesh_addr *from, const uint8_t *d, uint32_t len, uint8_t *out, uint32_t *n, uint64_t now);
// Wraps one mesh packet. Two datagrams when *second > 0; out has 2 * NL_COVER_CAP bytes, the second begins at out + *first.
void nl_cover_out(struct nl_cover *c, const struct nl_mesh_addr *to, const uint8_t *d, uint32_t len, uint8_t *out, uint32_t *first, uint32_t *second, uint64_t now);
