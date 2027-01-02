#ifndef MESH_PB_H
#define MESH_PB_H
#include "mesh/mesh.h"
#include <stdbool.h>
#include "../gremlin/packet.pb.h"

#define PB_BYTES(p, n) ((struct gremlin_bytes){(p), (n)})
#define PB_TEXT(s) PB_BYTES((const uint8_t *)(s), sizeof(s) - 1u)
#define PB_READ(T, r, d, n) (wire_##T##_reader_init(&(r), (d), (n)) == GREMLIN_OK)
// Always size after the last edit, before entering the unchecked writer.
#define PB_WRITE(T, m, dst, cap)                                                             \
    (wire_##T##_size(&(m)) <= (cap) ? (uint32_t)wire_##T##_encode_at(&(m), (dst), 0) : 0u)

// Size when writing the default version. The version field costs no bytes.
/*@ requires payload <= MESH_UDP_CAP && tag <= 0x1fffffff;
    assigns \nothing;
    ensures \result == payload + varint_size(tag * 8 + 2) + varint_size(payload);
    ensures payload + 2 <= \result <= payload + 7; */
static inline size_t packet_size(size_t payload, uint32_t tag)
{
    return payload + gremlin_varint32_size(tag * 8u + 2u) +
           gremlin_varint32_size((uint32_t)payload);
}

// Every extra field or duplicate occupies space outside the selected span.
// Accept an explicit version zero (two bytes) as well as an absent version.
/*@ requires \valid_read(p) && tag <= 0x1fffffff;
    assigns \nothing;
    ensures \result ==> p->version == 0 && 0 < b.len <= MESH_UDP_CAP;
    ensures \result ==> b.len + 2 <= p->src_len <= b.len + 9; */
static inline bool packet_single(const wire_Packet_reader *p, struct gremlin_bytes b,
                                 uint32_t tag)
{
    return p->version == 0 && b.len > 0 && b.len <= MESH_UDP_CAP &&
           packet_size(b.len, tag) + (p->_has.version ? 2u : 0u) == p->src_len;
}

#include "packets.h"

/*@ requires b.len != len || \valid_read(b.data + (0 .. len - 1));
    requires \valid_read(p + (0 .. len - 1));
    assigns \nothing;
    ensures \result == 0 || \result == 1; */
static inline int pb_equal(struct gremlin_bytes b, const uint8_t *p, uint32_t len)
{
    return b.len == len && mesh_equal(b.data, p, len);
}
/*@ assigns \nothing;
    ensures \result == 0 || \result == 2; */
static inline uint32_t mesh_control_overhead(uint8_t type)
{
    return (type == MESH_RECORD_PATH_CHALLENGE || type == MESH_RECORD_PATH_RESPONSE ||
            type == MESH_RECORD_CLOSE)
               ? 2u
               : 0u;
}
/*@ requires \valid_read(d + (0 .. len - 1));
    assigns \nothing;
    ensures len == 0 || len > MESH_UDP_CAP ==> \result == 0; */
uint32_t mesh_packet_kind(const uint8_t *d, uint32_t len);
#endif
