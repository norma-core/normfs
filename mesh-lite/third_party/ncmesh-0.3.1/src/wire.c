#include "pb.h"
#include "../gremlin/session.pb.h"
#include "../gremlin/control.pb.h"

uint8_t mesh_datagram_kind(const uint8_t *d, uint32_t len)
{
    uint32_t k = mesh_packet_kind(d, len);
    switch (k) {
    case PACKET_PROBE:
        return MESH_KIND_PROBE;
    case PACKET_COOKIE:
        return MESH_KIND_COOKIE;
    case PACKET_FRAGMENT:
        return MESH_KIND_FRAGMENT;
    case PACKET_RECORD:
        return MESH_KIND_RECORD;
    default:
        return 0;
    }
}

static const uint8_t padding[71] = {0};

void mesh_probe_encode(uint8_t *out, const uint8_t *na, const uint8_t *commitment)
{
    wire_Probe m = {.nonce = PB_BYTES(na, 32),
                    .commitment = PB_BYTES(commitment, 48),
                    .padding = PB_BYTES(padding, 71)};
    (void)packet_write_Probe(&m, out, MESH_PROBE_SIZE);
}

void mesh_cookie_encode(uint8_t *out, const uint8_t *na, const uint8_t *commitment,
                        const uint8_t *generation, const uint8_t *tag)
{
    wire_Cookie m = {.nonce = PB_BYTES(na, 32),
                     .commitment = PB_BYTES(commitment, 48),
                     .generation = PB_BYTES(generation, 8),
                     .tag = PB_BYTES(tag, 48),
                     .padding = PB_BYTES(padding, 11)};
    (void)packet_write_Cookie(&m, out, MESH_PROBE_SIZE);
}

mesh_status mesh_admission_read(const uint8_t *d, uint32_t len, uint8_t kind,
                                mesh_admission *out)
{
    if (kind == MESH_KIND_PROBE) {
        wire_Probe_reader r;
        if (!packet_read_Probe(&r, d, len) ||
            packet_size(r.src_len, PACKET_PROBE) != MESH_PROBE_SIZE || r.nonce.len != 32 ||
            r.commitment.len != 48 || !pb_equal(r.padding, padding, 71))
            return MESH_REJECT;
        *out = (mesh_admission){r.nonce.data, r.commitment.data, NULL, NULL};
    } else {
        wire_Cookie_reader r;
        if (kind != MESH_KIND_COOKIE || !packet_read_Cookie(&r, d, len) ||
            packet_size(r.src_len, PACKET_COOKIE) != MESH_PROBE_SIZE || r.nonce.len != 32 ||
            r.commitment.len != 48 || r.generation.len != 8 || r.tag.len != 48 ||
            !pb_equal(r.padding, padding, 11))
            return MESH_REJECT;
        *out =
            (mesh_admission){r.nonce.data, r.commitment.data, r.generation.data, r.tag.data};
    }
    return MESH_OK;
}

mesh_status mesh_probe_check(const uint8_t *d, uint32_t len)
{
    mesh_admission a;
    return mesh_admission_read(d, len, MESH_KIND_PROBE, &a);
}
mesh_status mesh_cookie_check(const uint8_t *d, uint32_t len)
{
    mesh_admission a;
    return mesh_admission_read(d, len, MESH_KIND_COOKIE, &a);
}

uint16_t mesh_flight_length(uint8_t flight)
{
    switch (flight) {
    case 1:
        return 3562;
    case 2:
        return 4537;
    case 3:
        return 3425;
    case 4:
        return 112;
    default:
        return 0;
    }
}

mesh_status mesh_fragment_geometry(uint32_t total, uint32_t index, uint32_t count,
                               uint32_t length, uint32_t mtu)
{
    if (total < 1 || total > MESH_FLIGHT_CAP || total > mtu) {
        return MESH_REJECT;
    }
    if (count != (total + (MESH_CHUNK - 1)) / MESH_CHUNK || index >= count) {
        return MESH_REJECT;
    }
    uint32_t rest = total - index * MESH_CHUNK;
    uint32_t want = rest < MESH_CHUNK ? rest : MESH_CHUNK;
    return length == want ? MESH_OK : MESH_REJECT;
}

mesh_status mesh_fragment_encode(uint8_t *out, uint32_t *written, uint8_t flight,
                                 uint8_t index, const uint8_t *logical, uint32_t len,
                                 const uint8_t *na, const uint8_t *commitment,
                                 const uint8_t *generation, const uint8_t *tag)
{
    uint32_t off = (uint32_t)index * MESH_FLIGHT_CHUNK;
    if (len != mesh_flight_length(flight) || off >= len)
        return MESH_REJECT;
    uint32_t n = len - off;
    if (n > MESH_FLIGHT_CHUNK)
        n = MESH_FLIGHT_CHUNK;
    wire_Fragment m = {.flight = flight,
                       .index = index,
                       .nonce = PB_BYTES(na, 32),
                       .commitment = PB_BYTES(commitment, 48),
                       .payload = PB_BYTES(logical + off, n)};
    if (flight == 1) {
        m.generation = PB_BYTES(generation, 8);
        m.tag = PB_BYTES(tag, 48);
    } else if (!mesh_is_zero(generation, 8) || !mesh_is_zero(tag, 48))
        return MESH_REJECT;
    *written = packet_write_Fragment(&m, out, MESH_FRAGMENT_MAX_SIZE);
    return *written ? MESH_OK : MESH_REJECT;
}

mesh_status mesh_fragment_decode(const uint8_t *d, uint32_t len, mesh_fragment *out)
{
    wire_Fragment_reader r;
    if (len > MESH_FRAGMENT_MAX_SIZE || !packet_read_Fragment(&r, d, len) || r.flight < 1 ||
        r.flight > 4 || r.nonce.len != 32 || r.commitment.len != 48 ||
        (r.flight == 1 ? (r.generation.len != 8 || r.tag.len != 48)
                       : (r.generation.len || r.tag.len)))
        return MESH_REJECT;
    uint16_t total = mesh_flight_length((uint8_t)r.flight);
    uint32_t count = (total + MESH_FLIGHT_CHUNK - 1) / MESH_FLIGHT_CHUNK;
    if (r.index >= count)
        return MESH_REJECT;
    uint32_t n = total - r.index * MESH_FLIGHT_CHUNK;
    if (r.payload.len != (n < MESH_FLIGHT_CHUNK ? n : MESH_FLIGHT_CHUNK))
        return MESH_REJECT;
    *out = (mesh_fragment){.flight = (uint8_t)r.flight,
                           .index = (uint8_t)r.index,
                           .count = (uint8_t)count,
                           .total = total,
                           .payload_len = (uint16_t)r.payload.len,
                           .nonce = r.nonce.data,
                           .commitment = r.commitment.data,
                           .generation = r.generation.data,
                           .tag = r.tag.data,
                           .payload = r.payload.data};
    return MESH_OK;
}

mesh_status mesh_record_fields_check(uint8_t type, uint8_t direction,
                                 uint64_t number, uint32_t plaintext_len,
                                 uint64_t limit)
{
    if (type < MESH_RECORD_READY || type > MESH_RECORD_CLOSE || direction > 1) {
        return MESH_REJECT;
    }
    if (number >= limit || plaintext_len > MESH_RECORD_MAX_PLAINTEXT) {
        return MESH_REJECT;
    }
    if (type == MESH_RECORD_READY) {
        return (direction == 0 && plaintext_len == 0) ? MESH_OK : MESH_REJECT;
    }
    if (type == MESH_RECORD_READY_ACK || type == MESH_RECORD_REKEY_REQUEST) {
        return (direction == 1 && plaintext_len == 0) ? MESH_OK : MESH_REJECT;
    }
    if (type == MESH_RECORD_PATH_CHALLENGE ||
        type == MESH_RECORD_PATH_RESPONSE) {
        return plaintext_len == 32 ? MESH_OK : MESH_REJECT;
    }
    if (type == MESH_RECORD_CLOSE) {
        return plaintext_len == 1 ? MESH_OK : MESH_REJECT;
    }
    return (plaintext_len > 0 && plaintext_len <= MESH_DATA_HEADER_SIZE + MESH_CHUNK)
               ? MESH_OK
               : MESH_REJECT;
}

// Leave the last bytes field open so the AEAD writes directly into it.
uint32_t mesh_record_prefix(uint8_t *out, uint8_t type, uint8_t direction, const uint8_t *sid,
                            uint64_t number, uint32_t plaintext_len, uint64_t limit)
{
    if (mesh_record_fields_check(type, direction, number, plaintext_len, limit) != MESH_OK)
        return 0;
    wire_Record m = {.record_type = (wire_RecordType)type,
                     .sender = (wire_Sender)(direction + 1u),
                     .session = PB_BYTES(sid, 48),
                     .number = number};
    // Reserve the last field for direct AEAD output. Its size must also
    // be counted in the enclosing Packet.record length before sealing.
    uint32_t sealed = plaintext_len + MESH_AEAD_TAG_SIZE + mesh_control_overhead(type);
    size_t body = wire_Record_size(&m) + 1u + gremlin_varint32_size(sealed) + sealed;
    if (body + 3u > sealed + MESH_RECORD_HEADER_SIZE)
        return 0;
    size_t off = gremlin_varint32_encode_at(out, 0, (PACKET_RECORD << 3) | 2u);
    off = gremlin_varint32_encode_at(out, off, (uint32_t)body);
    off = wire_Record_encode_at(&m, out, off);
    off = gremlin_varint32_encode_at(out, off, (5u << 3) | 2u);
    return (uint32_t)gremlin_varint32_encode_at(out, off, sealed);
}

mesh_status mesh_record_read(const uint8_t *d, uint32_t len, mesh_record *out)
{
    wire_Record_reader r;
    if (len > MESH_UDP_CAP || !packet_read_Record(&r, d, len) || r.record_type == 0 ||
        r.record_type > MESH_RECORD_CLOSE || r.sender < 1 || r.sender > 2 ||
        r.session.len != 48 || r.sealed.len < MESH_AEAD_TAG_SIZE || r.sealed.len > len ||
        r.sealed.data + r.sealed.len != d + len)
        return MESH_REJECT;
    uint32_t overhead = MESH_AEAD_TAG_SIZE + mesh_control_overhead((uint8_t)r.record_type);
    if (r.sealed.len < overhead)
        return MESH_REJECT;
    *out = (mesh_record){.type = (uint8_t)r.record_type,
                         .direction = (uint8_t)(r.sender - 1u),
                         .number = r.number,
                         .plaintext_len = (uint16_t)(r.sealed.len - overhead),
                         .sid = r.session.data,
                         .sealed = r.sealed.data};
    return MESH_OK;
}

mesh_status mesh_record_meta(const uint8_t *d, uint32_t len, uint8_t *sid, uint64_t *number)
{
    mesh_record r;
    if (mesh_record_read(d, len, &r) != MESH_OK)
        return MESH_REJECT;
    mesh_copy(sid, r.sid, 48);
    *number = r.number;
    return MESH_OK;
}

mesh_status mesh_record_decode(const uint8_t *d, uint32_t len, const uint8_t *expected_sid,
                               uint8_t expected_direction, uint64_t limit, mesh_record *out)
{
    if (mesh_record_read(d, len, out) != MESH_OK || out->direction != expected_direction ||
        !mesh_equal(out->sid, expected_sid, 48))
        return MESH_REJECT;
    return mesh_record_fields_check(out->type, out->direction, out->number,
                                    out->plaintext_len, limit);
}

int mesh_is_path_sample(const uint8_t *pt, uint32_t len)
{
    wire_PathSample_reader r;
    return len <= MESH_RECORD_MAX_PLAINTEXT && PB_READ(PathSample, r, pt, len) &&
           (r.channel == MESH_CHANNEL_PATH_PING || r.channel == MESH_CHANNEL_PATH_PONG) &&
           r.nonce.len == 16;
}

void mesh_nonce(uint8_t *out, const uint8_t *iv, uint64_t number)
{
    uint8_t counter[8];
    mesh_put_u64(counter, number);
    /*@ loop invariant 0 <= i <= 4;
        loop invariant \forall integer j; 0 <= j < i ==> out[j] == iv[j];
        loop assigns i, out[0 .. 3];
        loop variant 4 - i; */
    for (uint32_t i = 0; i < 4; i++) {
        out[i] = iv[i];
    }
    /*@ loop invariant 0 <= i <= 8;
        loop invariant \forall integer j; 0 <= j < 4 ==> out[j] == iv[j];
        loop assigns i, out[4 .. 11];
        loop variant 8 - i; */
    for (uint32_t i = 0; i < 8; i++) {
        out[4 + i] = (uint8_t)((uint32_t)(iv[4 + i] ^ counter[i]) & 0xffu);
    }
}

mesh_status mesh_data_decode(const uint8_t *pt, uint32_t len, uint64_t packet_number,
                             uint64_t limit, uint32_t mtu, mesh_data *out)
{
    wire_Chunk_reader r;
    if (len > MESH_DATA_HEADER_SIZE + MESH_CHUNK || !PB_READ(Chunk, r, pt, len) ||
        r.channel != 1 || !r.total || r.total > MESH_FLIGHT_CAP)
        return MESH_REJECT;
    uint32_t count = (r.total + MESH_CHUNK - 1) / MESH_CHUNK;
    if (mesh_fragment_geometry(r.total, r.index, count, (uint32_t)r.payload.len, mtu) !=
            MESH_OK ||
        r.base >= limit || count > limit - r.base || packet_number < r.base ||
        packet_number - r.base != r.index)
        return MESH_REJECT;
    *out = (mesh_data){.base = r.base,
                       .total = (uint16_t)r.total,
                       .index = (uint8_t)r.index,
                       .count = (uint8_t)count,
                       .payload_len = (uint16_t)r.payload.len,
                       .payload_offset = (uint16_t)(r.payload.data - pt)};
    return MESH_OK;
}

uint32_t mesh_data_encode(uint8_t *out, uint64_t base, const uint8_t *message, uint32_t total,
                          uint32_t index, uint64_t limit)
{
    if (!total || total > MESH_FLIGHT_CAP || base >= limit)
        return 0;
    uint32_t count = (total + MESH_CHUNK - 1) / MESH_CHUNK;
    if (index >= count || count > limit - base)
        return 0;
    uint32_t n = total - index * MESH_CHUNK;
    wire_Chunk m = {
        .channel = 1,
        .base = base,
        .total = total,
        .index = index,
        .payload = PB_BYTES(message + index * MESH_CHUNK, n < MESH_CHUNK ? n : MESH_CHUNK)};
    return PB_WRITE(Chunk, m, out, MESH_DATA_HEADER_SIZE + MESH_CHUNK);
}

mesh_status mesh_single_chunk(const uint8_t *pt, uint32_t len, mesh_data *out)
{
    wire_Chunk_reader r;
    if (len > MESH_DATA_HEADER_SIZE + MESH_CHUNK || !PB_READ(Chunk, r, pt, len) ||
        r.total > MESH_CHUNK)
        return MESH_REJECT;
    return mesh_data_decode(pt, len, r.base, UINT64_MAX, MESH_CHUNK, out);
}

// Canonical protobuf-delimited TCP records need at most two prefix bytes.
uint32_t mesh_tcp_prefix(uint8_t *out, uint32_t len)
{
    if (len < 5 || len > MESH_UDP_CAP)
        return 0;
    return (uint32_t)gremlin_varint32_encode_at(out, 0, len);
}
uint32_t mesh_tcp_length(const uint8_t *d, uint32_t n)
{
    if (n == 0 || n > 2)
        return 0;
    struct gremlin_varint32_decode_result r = gremlin_varint32_decode(d, n);
    if (r.error != GREMLIN_OK || r.consumed != n || gremlin_varint32_size(r.value) != n ||
        r.value < 5 || r.value > MESH_UDP_CAP)
        return 0;
    return r.value;
}
