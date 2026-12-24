#include "internal.h"
#include "mesh/crypto.h"
#include "pb.h"
#include "../gremlin/relay.pb.h"

static const uint8_t MESH_RY_COOKIE[20] = {
    'm', 'e', 's', 'h', '-', 'r', 'e', 'l', 'a', 'y',
    '-', 'c', 'o', 'o', 'k', 'i', 'e', '-', 'v', '1'};

/*@ assigns \nothing; */
static uint64_t mesh_ry_after(uint64_t now, uint64_t delta)
{
    return now <= UINT64_MAX - delta ? now + delta : UINT64_MAX;
}

/*@ requires from <= to <= MESH_UDP_CAP;
    requires \valid(p + (from .. to - 1));
    assigns p[from .. to - 1];
    ensures \forall integer i; from <= i < to ==> p[i] == 0; */
static void mesh_ry_zero_range(uint8_t *p, uint32_t from, uint32_t to)
{
    /*@ loop invariant from <= i <= to;
        loop invariant \forall integer j; from <= j < i ==> p[j] == 0;
        loop assigns i, p[from .. to - 1];
        loop variant to - i; */
    for (uint32_t i = from; i < to; i++) {
        p[i] = 0;
    }
}

static const uint8_t relay_zeros[58] = {0};

/* Reserve the top bits of the relay-only cookie counter for capability offers:
 * bit 63 for inbound hop reports, bit 62 for circuit hand-over.
 * All eight generation bytes are still echoed and MACed. */
#define RELAY_REPORT_GENERATION (UINT64_C(1) << 63)
#define RELAY_HANDOVER_GENERATION (UINT64_C(1) << 62)

uint8_t mesh_relay_datagram_kind(const uint8_t *d, uint32_t len)
{
    uint32_t k = mesh_packet_kind(d, len);
    return k >= PACKET_HELLO && k <= PACKET_TRUNK ? (uint8_t)(k - PACKET_HELLO + 1) : 0;
}

static bool read_hello(wire_Hello_reader *r, const uint8_t *d, uint32_t len)
{
    return packet_read_Hello(r, d, len) &&
           packet_size(r->src_len, PACKET_HELLO) == MESH_RELAY_HELLO_SIZE &&
           r->node.len == 48 && r->nonce.len == 16 && pb_equal(r->padding, relay_zeros, 58);
}

/*@ requires \valid(r);
    requires len == 0 || \valid_read(d + (0 .. len - 1));
    requires \separated(r, d + (0 .. len - 1));
    assigns *r;
    ensures \result ==> r->node.len == 48 && r->nonce.len == 16 &&
            r->generation.len == 8 && r->tag.len == 48;
    ensures \result ==> gremlin_span_in(r->node, (uint8_t *)d, len) &&
            gremlin_span_in(r->nonce, (uint8_t *)d, len) &&
            gremlin_span_in(r->generation, (uint8_t *)d, len) &&
            gremlin_span_in(r->tag, (uint8_t *)d, len);
    ensures \result ==> \valid_read(r->node.data + (0 .. 47)) &&
            \valid_read(r->nonce.data + (0 .. 15)) &&
            \valid_read(r->generation.data + (0 .. 7)) &&
            \valid_read(r->tag.data + (0 .. 47)); */
static bool read_challenge(wire_Challenge_reader *r, const uint8_t *d, uint32_t len)
{
    return packet_read_Challenge(r, d, len) &&
           r->_has.node && r->_has.nonce && r->_has.generation && r->_has.tag &&
           packet_size(r->src_len, PACKET_CHALLENGE) == MESH_RELAY_HELLO_SIZE &&
           r->node.len == 48 && r->nonce.len == 16 && r->generation.len == 8 &&
           r->tag.len == 48;
}

/*@ requires \valid(r);
    requires len == 0 || \valid_read(d + (0 .. len - 1));
    requires \separated(r, d + (0 .. len - 1));
    assigns *r;
    ensures \result ==> r->node.len == 48 && r->nonce.len == 16 &&
            r->generation.len == 8 && r->tag.len == 48 && r->peer.len == 48 &&
            (!r->_has.token || r->token.len == 16);
    ensures \result ==> gremlin_span_in(r->node, (uint8_t *)d, len) &&
            gremlin_span_in(r->nonce, (uint8_t *)d, len) &&
            gremlin_span_in(r->generation, (uint8_t *)d, len) &&
            gremlin_span_in(r->tag, (uint8_t *)d, len) &&
            gremlin_span_in(r->peer, (uint8_t *)d, len) &&
            (!r->_has.token || gremlin_span_in(r->token, (uint8_t *)d, len));
    ensures \result ==> \valid_read(r->node.data + (0 .. 47)) &&
            \valid_read(r->nonce.data + (0 .. 15)) &&
            \valid_read(r->generation.data + (0 .. 7)) &&
            \valid_read(r->tag.data + (0 .. 47)) &&
            \valid_read(r->peer.data + (0 .. 47)) &&
            (!r->_has.token || \valid_read(r->token.data + (0 .. 15))); */
static bool read_bind(wire_Bind_reader *r, const uint8_t *d, uint32_t len)
{
    if (!packet_read_Bind(r, d, len) || !r->_has.node || !r->_has.nonce || !r->_has.generation ||
        !r->_has.tag || !r->_has.peer || r->node.len != 48 || r->nonce.len != 16 ||
        r->generation.len != 8 || r->tag.len != 48 || r->peer.len != 48) {
        return false;
    }
    if (r->reports != wire_RelayReports_RELAY_REPORTS_NONE &&
        r->reports != wire_RelayReports_RELAY_REPORTS_PATH) {
        return false;
    }
    if (r->_has.token &&
        (r->token.len != MESH_RELAY_TOKEN_SIZE ||
         mesh_is_zero(r->token.data, MESH_RELAY_TOKEN_SIZE))) {
        return false;
    }
    uint32_t expected = MESH_RELAY_BIND_SIZE;
    if (r->reports == wire_RelayReports_RELAY_REPORTS_PATH) {
        expected += 2u;
    }
    if (r->_has.token) {
        expected += 18u;
    }
    return packet_size(r->src_len, PACKET_BIND) == expected;
}

void mesh_relay_hello_encode(uint8_t *out, const uint8_t *node_id, const uint8_t *nonce)
{
    wire_Hello m = {.node = PB_BYTES(node_id, 48),
                    .nonce = PB_BYTES(nonce, 16),
                    .padding = PB_BYTES(relay_zeros, 58)};
    (void)packet_write_Hello(&m, out, MESH_RELAY_HELLO_SIZE);
}

mesh_status mesh_relay_hello_check(const uint8_t *d, uint32_t len)
{
    wire_Hello_reader r;
    return read_hello(&r, d, len) ? MESH_OK : MESH_REJECT;
}

mesh_status mesh_relay_challenge_check(const uint8_t *d, uint32_t len, const uint8_t *node_id,
                                       const uint8_t *nonce)
{
    wire_Challenge_reader r;
    return read_challenge(&r, d, len) && pb_equal(r.node, node_id, 48) &&
                   pb_equal(r.nonce, nonce, 16)
               ? MESH_OK
               : MESH_REJECT;
}

/*@ requires \valid(out + (0 .. cap - 1));
    requires \valid_read(challenge + (0 .. challenge_len - 1));
    requires \valid_read(node_id + (0 .. MESH_ID_SIZE - 1));
    requires \valid_read(nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \valid_read(peer_id + (0 .. MESH_ID_SIZE - 1));
    requires token == \null || \valid_read(token + (0 .. MESH_RELAY_TOKEN_SIZE - 1));
    requires \separated(out + (0 .. cap - 1),
                        challenge + (0 .. challenge_len - 1),
                        node_id + (0 .. MESH_ID_SIZE - 1),
                        nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1),
                        peer_id + (0 .. MESH_ID_SIZE - 1));
    requires token == \null ||
             \separated(out + (0 .. cap - 1),
                        token + (0 .. MESH_RELAY_TOKEN_SIZE - 1));
    assigns out[0 .. cap - 1];
    ensures \result == 0 || \result == MESH_RELAY_BIND_SIZE ||
            (\result == MESH_RELAY_BIND_REPORT_SIZE && cap >= MESH_RELAY_BIND_REPORT_SIZE) ||
            (\result == MESH_RELAY_BIND_TOKEN_SIZE && cap >= MESH_RELAY_BIND_TOKEN_SIZE) ||
            (\result == MESH_RELAY_BIND_MAX_SIZE && cap >= MESH_RELAY_BIND_MAX_SIZE);
    ensures \result == MESH_RELAY_BIND_SIZE ==>
            out[0] == 0x6a && out[1] == 0xb2 && out[2] == 1; */
static uint32_t relay_write_bind(uint8_t *out, uint32_t cap,
                                 const uint8_t *challenge, uint32_t challenge_len,
                                 const uint8_t *node_id, const uint8_t *nonce,
                                 const uint8_t *peer_id, const uint8_t *token)
{
    wire_Challenge_reader r;
    if (!read_challenge(&r, challenge, challenge_len) || !pb_equal(r.node, node_id, 48) ||
        !pb_equal(r.nonce, nonce, 16))
        return 0;
    wire_Bind m = {.node = PB_BYTES(r.node.data, MESH_ID_SIZE),
                   .nonce = PB_BYTES(r.nonce.data, MESH_RELAY_NONCE_SIZE),
                   .generation = PB_BYTES(r.generation.data, MESH_GENERATION_SIZE),
                   .tag = PB_BYTES(r.tag.data, MESH_MAC_SIZE),
                   .peer = PB_BYTES(peer_id, MESH_ID_SIZE)};
    uint32_t size = MESH_RELAY_BIND_SIZE;
    if (cap >= size + 2u && (r.generation.data[0] & 0x80u) != 0) {
        m.reports = wire_RelayReports_RELAY_REPORTS_PATH;
        size += 2u;
    }
    if (token != NULL && !mesh_is_zero(token, MESH_RELAY_TOKEN_SIZE) &&
        cap >= size + 18u && (r.generation.data[0] & 0x40u) != 0) {
        m.token = PB_BYTES(token, MESH_RELAY_TOKEN_SIZE);
        size += 18u;
    }
    return packet_write_Bind(&m, out, cap) == size ? size : 0;
}

mesh_status mesh_relay_bind_encode(uint8_t *out, const uint8_t *challenge,
                                   uint32_t challenge_len, const uint8_t *node_id,
                                   const uint8_t *nonce, const uint8_t *peer_id)
{
    return relay_write_bind(out, MESH_RELAY_BIND_SIZE, challenge, challenge_len,
                            node_id, nonce, peer_id, NULL) ? MESH_OK : MESH_REJECT;
}

uint32_t mesh_relay_bind_request_reports(uint8_t *out, const uint8_t *challenge,
                                         uint32_t challenge_len, const uint8_t *node_id,
                                         const uint8_t *nonce, const uint8_t *peer_id)
{
    return relay_write_bind(out, MESH_RELAY_BIND_REPORT_SIZE, challenge, challenge_len,
                            node_id, nonce, peer_id, NULL);
}

uint32_t mesh_relay_bind_handover(uint8_t *out, const uint8_t *challenge,
                                  uint32_t challenge_len, const uint8_t *node_id,
                                  const uint8_t *nonce, const uint8_t *peer_id,
                                  const uint8_t *token)
{
    return relay_write_bind(out, MESH_RELAY_BIND_MAX_SIZE, challenge, challenge_len,
                            node_id, nonce, peer_id, token);
}

mesh_status mesh_relay_bind_nonce(const uint8_t *d, uint32_t len, uint8_t *nonce)
{
    wire_Bind_reader r;
    if (!read_bind(&r, d, len))
        return MESH_REJECT;
    mesh_copy(nonce, r.nonce.data, 16);
    return MESH_OK;
}

mesh_status mesh_relay_peers_nonce(const uint8_t *d, uint32_t len, uint8_t *nonce)
{
    wire_Peers_reader r;
    if (len > MESH_RELAY_PEERS_MAX_SIZE || !packet_read_Peers(&r, d, len) ||
        !r._has.nonce || r.nonce.len != MESH_RELAY_NONCE_SIZE)
        return MESH_REJECT;
    mesh_copy(nonce, r.nonce.data, MESH_RELAY_NONCE_SIZE);
    return MESH_OK;
}

static int read_self_endpoint(struct gremlin_bytes cid, struct gremlin_bytes ip, uint32_t port,
                              uint8_t *circuit, uint8_t *family, uint8_t *addr, uint16_t *p)
{
    if (cid.len != 16 || mesh_is_zero(cid.data, 16) || (ip.len != 4 && ip.len != 16) ||
        !port || port > UINT16_MAX)
        return 0;
    mesh_copy(circuit, cid.data, 16);
    *family = ip.len == 4 ? 4 : 6;
    mesh_copy(addr, ip.data, (uint32_t)ip.len);
    *p = (uint16_t)port;
    return 1;
}

static int read_candidate_circuit(struct gremlin_bytes cid, uint8_t *circuit)
{
    if (cid.len != 16 || mesh_is_zero(cid.data, 16))
        return 0;
    mesh_copy(circuit, cid.data, 16);
    return 1;
}

mesh_status mesh_relay_peers_decode(const uint8_t *d, uint32_t len,
                                    const uint8_t *expected_nonce, mesh_relay_peers *out)
{
    wire_Peers_reader r;
    if (len > MESH_RELAY_PEERS_MAX_SIZE || !packet_read_Peers(&r, d, len) ||
        !pb_equal(r.nonce, expected_nonce, 16) || r.peer.len != 48 ||
        r.candidates_count > MESH_RELAY_MAX_CANDIDATES)
        return MESH_REJECT;
    *out = (mesh_relay_peers){0};
    if (!read_self_endpoint(r.circuit, r.ip, r.port, out->self_circuit, &out->self_family,
                            out->self_ip, &out->self_port))
        return MESH_REJECT;
    if (r._has.token) {
        if (r.token.len != MESH_RELAY_TOKEN_SIZE ||
            mesh_is_zero(r.token.data, MESH_RELAY_TOKEN_SIZE))
            return MESH_REJECT;
        mesh_copy(out->self_token, r.token.data, MESH_RELAY_TOKEN_SIZE);
    }
    mesh_copy(out->nonce, r.nonce.data, 16);
    mesh_copy(out->peer_id, r.peer.data, 48);
    out->count = (uint8_t)r.candidates_count;
    wire_Peers_reader_candidates_iter it = wire_Peers_reader_candidates_begin(&r);
    for (uint32_t i = 0; i < out->count; i++) {
        wire_Candidate_reader c;
        mesh_relay_candidate *a = &out->candidates[i];
        if (wire_Peers_reader_candidates_next(&it, &c) != GREMLIN_OK ||
            !read_candidate_circuit(c.circuit, a->circuit_id))
            return MESH_REJECT;
    }
    return MESH_OK;
}

mesh_status mesh_relay_peers_encode(uint8_t *out, uint32_t *written,
                                    const mesh_relay_peers *msg)
{
    if (msg->count > MESH_RELAY_MAX_CANDIDATES ||
        (msg->self_family != 4 && msg->self_family != 6) || !msg->self_port ||
        mesh_is_zero(msg->self_circuit, 16))
        return MESH_REJECT;
    wire_Candidate entries[MESH_RELAY_MAX_CANDIDATES] = {0};
    const wire_Candidate *items[MESH_RELAY_MAX_CANDIDATES];
    for (uint32_t i = 0; i < msg->count; i++) {
        const mesh_relay_candidate *c = &msg->candidates[i];
        if (mesh_is_zero(c->circuit_id, 16))
            return MESH_REJECT;
        entries[i] = (wire_Candidate){.circuit = PB_BYTES(c->circuit_id, 16)};
        items[i] = &entries[i];
    }
    wire_Peers m = {.nonce = PB_BYTES(msg->nonce, 16),
                    .circuit = PB_BYTES(msg->self_circuit, 16),
                    .ip = PB_BYTES(msg->self_ip, msg->self_family == 4 ? 4 : 16),
                    .port = msg->self_port,
                    .peer = PB_BYTES(msg->peer_id, 48),
                    .candidates = items,
                    .candidates_count = msg->count};
    if (!mesh_is_zero(msg->self_token, MESH_RELAY_TOKEN_SIZE)) {
        m.token = PB_BYTES(msg->self_token, MESH_RELAY_TOKEN_SIZE);
    }
    uint32_t n = packet_write_Peers(&m, out, MESH_RELAY_PEERS_MAX_SIZE);
    if (!n)
        return MESH_REJECT;
    *written = n;
    return MESH_OK;
}

/*@ requires \valid_read(d + (0 .. n - 1));
    assigns \nothing;
    ensures \result != 0 ==> n >= 5; */
static int valid_inner(const uint8_t *d, uint32_t n)
{
    return n >= 5 && (mesh_datagram_kind(d, n) || mesh_enroll_datagram_kind(d, n));
}

/*@ assigns \nothing;
    ensures \result == 0 || \result == 1;
    ensures \result == 1 <==> type == 1 || type == 2 || type == 4 || type == 5;
    ensures type == MESH_RECORD_DATA ==> \result == 0; */
static int mesh_relay_trace_type(uint32_t type)
{
    return type == MESH_RECORD_READY || type == MESH_RECORD_READY_ACK ||
           type == MESH_RECORD_PATH_CHALLENGE || type == MESH_RECORD_PATH_RESPONSE;
}

int mesh_relay_trace_record(const uint8_t *record, uint32_t len)
{
    mesh_record r;
    return len <= 256 && mesh_record_read(record, len, &r) == MESH_OK &&
           mesh_relay_trace_type(r.type);
}

/*@ requires relay == \null || \valid_read(relay);
    requires \valid(out + (0 .. cap - 1));
    requires \valid_read(circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1));
    requires \valid_read(inner + (0 .. inner_len - 1));
    requires inner_len <= MESH_RELAY_MAX_INNER;
    requires relay == \null || \separated(out + (0 .. cap - 1), relay);
    requires \separated(out + (0 .. cap - 1),
                        circuit_id + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1),
                        inner + (0 .. inner_len - 1));
    assigns out[0 .. cap - 1];
    ensures \result <= cap && \result <= MESH_UDP_CAP;
    ensures relay == \null && hop_ttl <= MESH_RELAY_MAX_HOPS && \result > 0 ==>
            inner_len < \result <= MESH_RELAY_FORWARD_HEADER_SIZE + inner_len; */
static uint32_t mesh_relay_write_forward(const mesh_relay *relay,
                                         uint8_t *out, uint32_t cap,
                                         const uint8_t *circuit_id, uint8_t hop_ttl,
                                         const uint8_t *inner, uint32_t inner_len)
{
    wire_Forward m = {.ttl = hop_ttl,
                      .circuit = PB_BYTES(circuit_id, 16),
                      .inner = PB_BYTES(inner, inner_len)};
    /* Build a fresh report before charging the sender for the encoded size.
     * Never copy the client's claimed prefix into a local delivery. */
    if (relay && hop_ttl == MESH_RELAY_MAX_HOPS - 1 &&
        !mesh_is_zero(relay->trace_id, MESH_RELAY_SHORT_ID_SIZE) &&
        mesh_relay_trace_record(inner, inner_len)) {
        m.via = PB_BYTES(relay->trace_id, MESH_RELAY_SHORT_ID_SIZE);
        m.client_transport = (wire_ClientTransport)relay->trace_transport;
        m.tcp_mask = m.client_transport == wire_ClientTransport_CLIENT_TRANSPORT_TCP;
    }
    return packet_write_Forward(&m, out, cap);
}

mesh_status mesh_relay_forward_wrap_ttl(uint8_t *out, uint32_t cap, uint32_t *written,
                                        const uint8_t *circuit_id, uint8_t hop_ttl,
                                        const uint8_t *inner, uint32_t inner_len)
{
    if (hop_ttl > MESH_RELAY_MAX_HOPS || inner_len > MESH_RELAY_MAX_INNER ||
        mesh_is_zero(circuit_id, 16) || !valid_inner(inner, inner_len))
        return MESH_REJECT;
    uint32_t n = mesh_relay_write_forward(NULL, out, cap, circuit_id, hop_ttl, inner, inner_len);
    if (!n)
        return MESH_REJECT;
    *written = n;
    return MESH_OK;
}

mesh_status mesh_relay_forward_wrap(uint8_t *out, uint32_t cap, uint32_t *written,
                                    const uint8_t *circuit_id, const uint8_t *inner,
                                    uint32_t inner_len)
{
    return mesh_relay_forward_wrap_ttl(out, cap, written, circuit_id, MESH_RELAY_MAX_HOPS,
                                       inner, inner_len);
}

mesh_status mesh_relay_forward_unwrap_ttl(const uint8_t *d, uint32_t len, uint8_t *circuit_id,
                                          uint8_t *hop_ttl, uint32_t *inner_off,
                                          uint32_t *inner_len)
{
    wire_Forward_reader r;
    if (len > MESH_UDP_CAP || !packet_read_Forward(&r, d, len) ||
        r.ttl > MESH_RELAY_MAX_HOPS || r.circuit.len != 16 ||
        mesh_is_zero(r.circuit.data, 16) || r.inner.len > MESH_RELAY_MAX_INNER ||
        !valid_inner(r.inner.data, (uint32_t)r.inner.len))
        return MESH_REJECT;
    mesh_copy(circuit_id, r.circuit.data, 16);
    *hop_ttl = (uint8_t)r.ttl;
    *inner_off = (uint32_t)(r.inner.data - d);
    *inner_len = (uint32_t)r.inner.len;
    return MESH_OK;
}

mesh_status mesh_relay_forward_unwrap(const uint8_t *d, uint32_t len, uint8_t *circuit_id,
                                      uint32_t *inner_off, uint32_t *inner_len)
{
    uint8_t ttl;
    return mesh_relay_forward_unwrap_ttl(d, len, circuit_id, &ttl, inner_off, inner_len);
}

mesh_status mesh_relay_trunk_encode(uint8_t *out, uint32_t cap, uint32_t *written,
                                    const mesh_relay_trunk *hdr, const uint8_t *inner,
                                    uint32_t inner_len)
{
    if (hdr->inner_len != inner_len || !hdr->hop_ttl || hdr->hop_ttl > MESH_RELAY_MAX_HOPS ||
        inner_len > MESH_RELAY_TRUNK_MAX_INNER || mesh_is_zero(hdr->src_relay, 8) ||
        mesh_is_zero(hdr->dst_relay, 8) || mesh_equal(hdr->src_relay, hdr->dst_relay, 8) ||
        !valid_inner(inner, inner_len))
        return MESH_REJECT;
    wire_Trunk m = {.ttl = hdr->hop_ttl,
                    .source = PB_BYTES(hdr->src_relay, 8),
                    .destination = PB_BYTES(hdr->dst_relay, 8),
                    .source_slot = hdr->src_slot,
                    .destination_slot = hdr->dst_slot,
                    .inner = PB_BYTES(inner, inner_len)};
    uint32_t n = packet_write_Trunk(&m, out, cap);
    if (!n)
        return MESH_REJECT;
    *written = n;
    return MESH_OK;
}

mesh_status mesh_relay_trunk_decode(const uint8_t *d, uint32_t len, mesh_relay_trunk *hdr,
                                    uint32_t *inner_off)
{
    wire_Trunk_reader r;
    if (len > MESH_UDP_CAP || !packet_read_Trunk(&r, d, len) ||
        !r._has.source || !r._has.destination || !r._has.inner ||
        !r.ttl || r.ttl > MESH_RELAY_MAX_HOPS ||
        r.source.len != 8 || r.destination.len != 8 ||
        r.source_slot > UINT16_MAX || r.destination_slot > UINT16_MAX ||
        r.inner.len > MESH_RELAY_TRUNK_MAX_INNER)
        return MESH_REJECT;
    if (mesh_is_zero(r.source.data, 8) || mesh_is_zero(r.destination.data, 8) ||
        pb_equal(r.source, r.destination.data, 8) ||
        !valid_inner(r.inner.data, (uint32_t)r.inner.len))
        return MESH_REJECT;
    hdr->hop_ttl = (uint8_t)r.ttl;
    hdr->src_slot = (uint16_t)r.source_slot;
    hdr->dst_slot = (uint16_t)r.destination_slot;
    hdr->inner_len = (uint16_t)r.inner.len;
    mesh_copy(hdr->src_relay, r.source.data, 8);
    mesh_copy(hdr->dst_relay, r.destination.data, 8);
    *inner_off = (uint32_t)(r.inner.data - d);
    return MESH_OK;
}

mesh_status mesh_relay_trunk_step(uint8_t *out, uint32_t cap, uint32_t *written,
                                  const uint8_t *d, uint32_t len, mesh_relay_trunk *hdr)
{
    uint32_t off;
    if (mesh_relay_trunk_decode(d, len, hdr, &off) != MESH_OK || hdr->hop_ttl < 2)
        return MESH_REJECT;
    hdr->hop_ttl--;
    return mesh_relay_trunk_encode(out, cap, written, hdr, d + off, hdr->inner_len);
}


void mesh_rate_bucket_init(mesh_rate_bucket *b, uint32_t capacity,
                           uint32_t refill_per_ms, uint64_t now)
{
    if (refill_per_ms == 0) {
        b->capacity = 0;
        b->tokens = 0;
        b->refill_per_ms = 0;
        b->last = now;
    } else {
        b->capacity = capacity;
        b->tokens = capacity;
        b->refill_per_ms = refill_per_ms;
        b->last = now;
    }
}

mesh_status mesh_rate_bucket_take(mesh_rate_bucket *b, uint32_t cost,
                                  uint64_t now)
{
    if (b->refill_per_ms == 0) {
        return MESH_OK;
    }
    if (cost > b->capacity) {
        return MESH_REJECT;
    }
    if (now > b->last) {
        uint64_t elapsed = now - b->last;
        uint32_t deficit = b->capacity - b->tokens;
        if (elapsed >= (uint64_t)deficit) {
            b->tokens = b->capacity;
        } else {
            uint64_t earned = elapsed * (uint64_t)b->refill_per_ms;
            if (earned >= (uint64_t)deficit) {
                b->tokens = b->capacity;
            } else {
                b->tokens += (uint32_t)earned;
            }
        }
        b->last = now;
    }
    if (b->tokens < cost) {
        return MESH_REJECT;
    }
    b->tokens -= cost;
    return MESH_OK;
}

void mesh_relay_init(mesh_relay *r, const uint8_t *boot_id, uint32_t work_cap,
                     uint64_t work_interval_ms, uint64_t now)
{
    mesh_copy(r->boot_id, boot_id, MESH_BOOT_ID_SIZE);
    mesh_cookie_keys_init(&r->cookies);
    r->cookies.issued = RELAY_REPORT_GENERATION | RELAY_HANDOVER_GENERATION;
    mesh_bucket_init(&r->work, work_cap, work_interval_ms, now);
    mesh_rate_bucket_init(&r->total_pkts, 0, 0, now);
    mesh_rate_bucket_init(&r->total_bytes, 0, 0, now);
    r->slot_pkt_cap = 0;
    r->slot_pkt_per_ms = 0;
    r->slot_byte_cap = 0;
    r->slot_byte_per_ms = 0;
    mesh_ry_zero_range(r->trace_id, 0, MESH_RELAY_SHORT_ID_SIZE);
    r->trace_transport = 0;
}

void mesh_relay_set_limits(mesh_relay *r, uint32_t slot_pkt_cap,
                           uint32_t slot_pkt_per_ms, uint32_t slot_byte_cap,
                           uint32_t slot_byte_per_ms, uint32_t total_pkt_cap,
                           uint32_t total_pkt_per_ms, uint32_t total_byte_cap,
                           uint32_t total_byte_per_ms, uint64_t now)
{
    mesh_rate_bucket_init(&r->total_pkts, total_pkt_cap, total_pkt_per_ms, now);
    mesh_rate_bucket_init(&r->total_bytes, total_byte_cap, total_byte_per_ms,
                          now);
    r->slot_pkt_cap = slot_pkt_per_ms == 0 ? 0 : slot_pkt_cap;
    r->slot_pkt_per_ms = slot_pkt_per_ms;
    r->slot_byte_cap = slot_byte_per_ms == 0 ? 0 : slot_byte_cap;
    r->slot_byte_per_ms = slot_byte_per_ms;
}

/*@ requires \valid(s);
    assigns *s;
    ensures s->active == 0 && s->path_len == 0 && s->report_path == 0 &&
            mesh_relay_slot_ok(s); */
static void mesh_relay_slot_clear(mesh_relay_slot *s)
{
    s->active = 0;
    s->report_path = 0;
    s->family = 0;
    s->port = 0;
    s->path_len = 0;
    s->expires = 0;
    mesh_ry_zero_range(s->ip, 0, 16);
    mesh_ry_zero_range(s->circuit_id, 0, MESH_RELAY_CIRCUIT_SIZE);
    mesh_crypto_wipe(s->token, MESH_RELAY_TOKEN_SIZE);
    mesh_ry_zero_range(s->node_id, 0, MESH_ID_SIZE);
    mesh_ry_zero_range(s->path, 0, MESH_PATH_MAX_SIZE);
    mesh_rate_bucket_init(&s->fwd_pkts, 0, 0, 0);
    mesh_rate_bucket_init(&s->fwd_bytes, 0, 0, 0);
}

void mesh_relay_slots_init(mesh_relay_slot *slots, uint32_t slot_count)
{
    /*@ loop invariant 0 <= i <= slot_count;
        loop invariant \forall integer j; 0 <= j < i ==>
          slots[j].active == 0 && slots[j].path_len == 0 && slots[j].report_path == 0 &&
          mesh_relay_slot_ok(&slots[j]);
        loop assigns i, slots[0 .. slot_count - 1];
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        mesh_relay_slot_clear(&slots[i]);
    }
}

/* tag = HMAC(secret, E("mesh-relay-cookie-v1", boot_id, generation, path,
                        node_id, nonce)) */
/*@ requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid(tag + (0 .. 47));
    requires \valid_read(secret + (0 .. 31));
    requires \valid_read(boot_id + (0 .. 31));
    requires \valid_read(generation + (0 .. 7));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid_read(node_id + (0 .. 47));
    requires \valid_read(nonce + (0 .. 15));
    requires \separated(tag + (0 .. 47), secret + (0 .. 31));
    assigns tag[0 .. 47]; */
static void mesh_relay_cookie_tag(uint8_t *tag, const uint8_t *secret,
                                  const uint8_t *boot_id,
                                  const uint8_t *generation,
                                  const uint8_t *path, uint32_t path_len,
                                  const uint8_t *node_id, const uint8_t *nonce)
{
    uint8_t input[320];
    uint32_t off;

    input[0] = 0;
    input[1] = 6;
    mesh_put_field(input, 2, MESH_RY_COOKIE, 20);
    mesh_put_field(input, 26, boot_id, MESH_BOOT_ID_SIZE);
    mesh_put_field(input, 62, generation, MESH_GENERATION_SIZE);
    mesh_put_field(input, 74, path, path_len);
    off = 78 + path_len;
    mesh_put_field(input, off, node_id, MESH_ID_SIZE);
    off += 52;
    mesh_put_field(input, off, nonce, MESH_RELAY_NONCE_SIZE);
    off += 20;
    mesh_crypto_hmac_sha384(tag, secret, 32, input, off);
}

/*@ requires \valid(out + (0 .. MESH_RELAY_HELLO_SIZE - 1));
    requires \valid_read(node_id + (0 .. 47));
    requires \valid_read(nonce + (0 .. 15));
    requires \valid_read(generation + (0 .. 7));
    requires \valid_read(tag + (0 .. 47));
    requires \separated(out + (0 .. MESH_RELAY_HELLO_SIZE - 1),
                        node_id + (0 .. 47), nonce + (0 .. 15),
                        generation + (0 .. 7), tag + (0 .. 47));
    assigns out[0 .. MESH_RELAY_HELLO_SIZE - 1]; */
static void mesh_relay_challenge_encode(uint8_t *out, const uint8_t *node_id,
                                        const uint8_t *nonce,
                                        const uint8_t *generation,
                                        const uint8_t *tag)
{
    wire_Challenge m = {.node = PB_BYTES(node_id, 48),
                        .nonce = PB_BYTES(nonce, 16),
                        .generation = PB_BYTES(generation, 8),
                        .tag = PB_BYTES(tag, 48)};
    (void)packet_write_Challenge(&m, out, MESH_RELAY_HELLO_SIZE);
}

/*@ requires mesh_relay_valid(r);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(bind_pkt);
    requires \valid_read(bind_pkt->generation.data + (0 .. 7));
    requires \valid_read(bind_pkt->nonce.data + (0 .. 15));
    requires \valid_read(bind_pkt->node.data + (0 .. 47));
    requires \valid_read(bind_pkt->tag.data + (0 .. 47));
    requires \valid_read(path + (0 .. path_len - 1));
    assigns \nothing;
    ensures \result == MESH_OK || \result == MESH_REJECT; */
static mesh_status mesh_relay_cookie_verify(const mesh_relay *r,
                                            const wire_Bind_reader *bind_pkt,
                                            const uint8_t *path, uint32_t path_len,
                                            uint64_t now)
{
    uint8_t tag[48];
    uint32_t g;

    if (r->cookies.live[0] && now < r->cookies.expires[0] &&
        mesh_equal(bind_pkt->generation.data, r->cookies.generation[0],
                   MESH_GENERATION_SIZE)) {
        g = 0;
    } else if (r->cookies.live[1] && now < r->cookies.expires[1] &&
               mesh_equal(bind_pkt->generation.data, r->cookies.generation[1],
                          MESH_GENERATION_SIZE)) {
        g = 1;
    } else {
        return MESH_REJECT;
    }
    mesh_relay_cookie_tag(tag, r->cookies.secret[g], r->boot_id, r->cookies.generation[g],
                          path, path_len, bind_pkt->node.data, bind_pkt->nonce.data);
    return mesh_crypto_equal(tag, bind_pkt->tag.data, MESH_MAC_SIZE) ? MESH_OK : MESH_REJECT;
}

/*@ requires \valid_read(s);
    assigns \nothing;
    ensures \result == 0 || \result == 1;
    ensures \result == 1 <==> (s->active != 0 && now < s->expires); */
static int mesh_relay_slot_live(const mesh_relay_slot *s, uint64_t now)
{
    return (s->active != 0 && now < s->expires) ? 1 : 0;
}

/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid_read(node_id + (0 .. MESH_ID_SIZE - 1));
    assigns \nothing;
    ensures \result == MESH_RELAY_NO_SLOT || \result < slot_count; */
static uint32_t mesh_relay_find_exact(const mesh_relay_slot *slots,
                                      uint32_t slot_count, const uint8_t *path,
                                      uint32_t path_len, const uint8_t *node_id,
                                      uint64_t now)
{
    /*@ loop invariant 0 <= i <= slot_count;
        loop assigns i;
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        if (mesh_relay_slot_live(&slots[i], now) &&
            slots[i].path_len == path_len &&
            mesh_equal(slots[i].path, path, path_len) &&
            mesh_equal(slots[i].node_id, node_id, MESH_ID_SIZE)) {
            return i;
        }
    }
    return MESH_RELAY_NO_SLOT;
}

/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(path + (0 .. path_len - 1));
    assigns \nothing;
    ensures \result == MESH_RELAY_NO_SLOT || \result < slot_count;
    ensures \result < slot_count ==>
      slots[\result].active != 0 && now < slots[\result].expires &&
      slots[\result].path_len == path_len &&
      (\forall integer i; 0 <= i < path_len ==>
         slots[\result].path[i] == path[i]); */
static uint32_t mesh_relay_find_by_path(const mesh_relay_slot *slots,
                                        uint32_t slot_count,
                                        const uint8_t *path, uint32_t path_len,
                                        uint64_t now)
{
    /*@ loop invariant 0 <= i <= slot_count;
        loop assigns i;
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        if (mesh_relay_slot_live(&slots[i], now) &&
            slots[i].path_len == path_len &&
            mesh_equal(slots[i].path, path, path_len)) {
            return i;
        }
    }
    return MESH_RELAY_NO_SLOT;
}

/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires \valid_read(cid + (0 .. MESH_RELAY_CIRCUIT_SIZE - 1));
    assigns \nothing;
    ensures \result == MESH_RELAY_NO_SLOT || \result < slot_count;
    ensures \result < slot_count ==>
      slots[\result].active != 0 && now < slots[\result].expires &&
      (\forall integer i; 0 <= i < MESH_RELAY_CIRCUIT_SIZE ==>
         slots[\result].circuit_id[i] == cid[i]); */
static uint32_t mesh_relay_find_by_circuit(const mesh_relay_slot *slots,
                                           uint32_t slot_count,
                                           const uint8_t *cid, uint64_t now)
{
    /*@ loop invariant 0 <= i <= slot_count;
        loop assigns i;
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        if (mesh_relay_slot_live(&slots[i], now) &&
            mesh_equal(slots[i].circuit_id, cid, MESH_RELAY_CIRCUIT_SIZE)) {
            return i;
        }
    }
    return MESH_RELAY_NO_SLOT;
}

/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires \valid_read(tok + (0 .. MESH_RELAY_TOKEN_SIZE - 1));
    requires \valid_read(node_id + (0 .. MESH_ID_SIZE - 1));
    assigns \nothing;
    ensures \result == MESH_RELAY_NO_SLOT || \result < slot_count; */
static uint32_t mesh_relay_find_by_token(const mesh_relay_slot *slots,
                                         uint32_t slot_count,
                                         const uint8_t *tok,
                                         const uint8_t *node_id, uint64_t now)
{
    /*@ loop invariant 0 <= i <= slot_count;
        loop assigns i;
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        if (mesh_relay_slot_live(&slots[i], now) &&
            mesh_equal(slots[i].node_id, node_id, MESH_ID_SIZE) &&
            !mesh_is_zero(slots[i].circuit_id, MESH_RELAY_CIRCUIT_SIZE) &&
            !mesh_is_zero(slots[i].token, MESH_RELAY_TOKEN_SIZE) &&
            mesh_crypto_equal(slots[i].token, tok, MESH_RELAY_TOKEN_SIZE)) {
            return i;
        }
    }
    return MESH_RELAY_NO_SLOT;
}

/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires \valid_read(tok + (0 .. MESH_RELAY_TOKEN_SIZE - 1));
    assigns \nothing;
    ensures \result == MESH_RELAY_NO_SLOT || \result < slot_count; */
static uint32_t mesh_relay_find_any_token(const mesh_relay_slot *slots,
                                          uint32_t slot_count,
                                          const uint8_t *tok, uint64_t now)
{
    /*@ loop invariant 0 <= i <= slot_count;
        loop assigns i;
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        if (mesh_relay_slot_live(&slots[i], now) &&
            !mesh_is_zero(slots[i].token, MESH_RELAY_TOKEN_SIZE) &&
            mesh_crypto_equal(slots[i].token, tok, MESH_RELAY_TOKEN_SIZE)) {
            return i;
        }
    }
    return MESH_RELAY_NO_SLOT;
}

/* IPv4 circuits are capped per /32; IPv6 circuits are capped per /64 prefix
   (first 8 octets) so a single host's /64 allocation cannot bypass `per_ip`. */
/*@ assigns \nothing;
    ensures \result == 8u || \result == 16u; */
static uint32_t mesh_relay_ip_key_len(uint8_t family)
{
    return (family == 6u) ? 8u : 16u;
}

/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires \valid_read(ip + (0 .. 15));
    assigns \nothing;
    ensures \result <= slot_count; */
static uint32_t mesh_relay_count_ip(const mesh_relay_slot *slots,
                                    uint32_t slot_count, uint8_t family,
                                    const uint8_t *ip, uint64_t now)
{
    uint32_t n = 0;
    uint32_t key_len = mesh_relay_ip_key_len(family);

    /*@ loop invariant 0 <= i <= slot_count;
        loop invariant n <= i;
        loop assigns i, n;
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        if (mesh_relay_slot_live(&slots[i], now) && slots[i].family == family &&
            mesh_equal(slots[i].ip, ip, key_len)) {
            n += 1;
        }
    }
    return n;
}

/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires \valid_read(ip + (0 .. 15));
    requires \valid_read(node_id + (0 .. MESH_ID_SIZE - 1));
    assigns \nothing;
    ensures \result <= slot_count; */
static uint32_t mesh_relay_count_ip_node(const mesh_relay_slot *slots,
                                         uint32_t slot_count, uint8_t family,
                                         const uint8_t *ip,
                                         const uint8_t *node_id, uint64_t now)
{
    uint32_t n = 0;
    uint32_t key_len = mesh_relay_ip_key_len(family);

    /*@ loop invariant 0 <= i <= slot_count;
        loop invariant n <= i;
        loop assigns i, n;
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        if (mesh_relay_slot_live(&slots[i], now) && slots[i].family == family &&
            mesh_equal(slots[i].ip, ip, key_len) &&
            mesh_equal(slots[i].node_id, node_id, MESH_ID_SIZE)) {
            n += 1;
        }
    }
    return n;
}

/*@ requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    assigns \nothing;
    ensures \result == MESH_RELAY_NO_SLOT || \result < slot_count; */
static uint32_t mesh_relay_find_free(const mesh_relay_slot *slots,
                                     uint32_t slot_count, uint64_t now)
{
    /*@ loop invariant 0 <= i <= slot_count;
        loop assigns i;
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        if (!mesh_relay_slot_live(&slots[i], now)) {
            return i;
        }
    }
    return MESH_RELAY_NO_SLOT;
}

/*@ requires \valid(out + (0 .. MESH_UDP_CAP - 1));
    requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires self_idx < slot_count;
    requires \valid_read(client);
    requires \valid_read(nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \valid_read(peer_id + (0 .. MESH_ID_SIZE - 1));
    requires \separated(out + (0 .. MESH_UDP_CAP - 1),
                        slots + (0 .. slot_count - 1), client,
                        nonce + (0 .. MESH_RELAY_NONCE_SIZE - 1));
    requires \separated(out + (0 .. MESH_UDP_CAP - 1),
                        slots + (0 .. slot_count - 1), client,
                        peer_id + (0 .. MESH_ID_SIZE - 1));
    assigns out[0 .. MESH_RELAY_PEERS_MAX_SIZE - 1];
    ensures 0 <= \result <=
      MESH_RELAY_PEERS_MAX_SIZE; */
static uint32_t mesh_relay_write_peers(uint8_t *out,
                                       const mesh_relay_slot *slots,
                                       uint32_t slot_count, uint32_t self_idx,
                                       const mesh_path *client,
                                       const uint8_t *nonce,
                                       const uint8_t *peer_id, uint64_t now)
{
    uint8_t count = 0;

    mesh_relay_peers msg = {.self_family = client->family, .self_port = client->remote_port};
    mesh_copy(msg.nonce, nonce, 16);
    mesh_copy(msg.self_circuit, slots[self_idx].circuit_id, 16);
    mesh_copy(msg.self_token, slots[self_idx].token, MESH_RELAY_TOKEN_SIZE);
    mesh_copy(msg.self_ip, client->remote, 16);
    mesh_copy(msg.peer_id, peer_id, 48);

    if (slot_count > 0 && !mesh_is_zero(peer_id, MESH_ID_SIZE)) {
        uint32_t idx_scan = mesh_get_u32(nonce) % slot_count;

        /*@ loop invariant 0 <= step <= slot_count;
            loop invariant idx_scan < slot_count;
            loop invariant count <= MESH_RELAY_MAX_CANDIDATES;
            loop assigns step, idx_scan, count, msg.candidates[0 .. MESH_RELAY_MAX_CANDIDATES - 1];
            loop variant slot_count - step; */
        for (uint32_t step = 0;
             step < slot_count && count < MESH_RELAY_MAX_CANDIDATES; step++) {
            uint32_t j = idx_scan;
            idx_scan = (j + 1u < slot_count) ? (j + 1u) : 0u;
            if (j != self_idx && mesh_relay_slot_live(&slots[j], now) &&
                mesh_equal(slots[j].node_id, peer_id, MESH_ID_SIZE) &&
                !mesh_is_zero(slots[j].circuit_id, MESH_RELAY_CIRCUIT_SIZE)) {
                mesh_relay_candidate *c = &msg.candidates[count];
                mesh_copy(c->circuit_id, slots[j].circuit_id, 16);
                count = (uint8_t)(count + 1u);
            }
        }
    }
    msg.count = count;
    uint32_t written = 0;
    return mesh_relay_peers_encode(out, &written, &msg) == MESH_OK ? written : 0;
}

/*@ requires mesh_relay_valid(r);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(out + (0 .. MESH_UDP_CAP - 1));
    requires \valid(out_len);
    requires \valid(dst_path + (0 .. MESH_PATH_MAX_SIZE - 1));
    requires \valid(dst_path_len);
    requires \separated(r, out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    requires \separated(d + (0 .. len - 1), r, out + (0 .. MESH_UDP_CAP - 1),
                        out_len, dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    requires \separated(path + (0 .. path_len - 1), r,
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    assigns *r, out[0 .. MESH_RELAY_HELLO_SIZE - 1], *out_len,
            dst_path[0 .. MESH_PATH_MAX_SIZE - 1], *dst_path_len;
    ensures mesh_relay_valid(r);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      *out_len == MESH_RELAY_HELLO_SIZE && *dst_path_len == path_len;
    ensures \result == MESH_REJECT ==>
      *out_len == \old(*out_len) && *dst_path_len == \old(*dst_path_len); */
static mesh_status mesh_relay_on_hello(mesh_relay *r, const uint8_t *d,
                                       uint32_t len, const uint8_t *path,
                                       uint32_t path_len, uint8_t *out,
                                       uint32_t *out_len, uint8_t *dst_path,
                                       uint32_t *dst_path_len, uint64_t now)
{
    mesh_path client;
    uint8_t tag[48];

    wire_Hello_reader pkt;
    if (!read_hello(&pkt, d, len) || mesh_path_decode(path, path_len, &client) != MESH_OK ||
        client.label_len != 0) {
        return MESH_REJECT;
    }
    if (mesh_bucket_take(&r->work, now) != MESH_OK ||
        mesh_cookie_keys_refresh(&r->cookies, now) != MESH_OK) {
        return MESH_REJECT;
    }
    mesh_relay_cookie_tag(tag, r->cookies.secret[0], r->boot_id, r->cookies.generation[0],
                          path, path_len, pkt.node.data, pkt.nonce.data);
    mesh_relay_challenge_encode(out, pkt.node.data, pkt.nonce.data, r->cookies.generation[0],
                                tag);
    *out_len = MESH_RELAY_HELLO_SIZE;
    mesh_copy(dst_path, path, path_len);
    *dst_path_len = path_len;
    return MESH_OK;
}

/*@ requires mesh_relay_valid(r);
    requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires \valid(dst);
    requires \separated(dst, r, slots + (0 .. slot_count - 1));
    assigns *dst;
    ensures *dst == val;
    ensures mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count);
    ensures \forall integer k; 0 <= k < slot_count ==>
              slots[k].path_len == \old(slots[k].path_len); */
static void mesh_relay_put32(const mesh_relay *r, const mesh_relay_slot *slots,
                             uint32_t slot_count, uint32_t *dst, uint32_t val)
{
    (void)r;
    (void)slots;
    (void)slot_count;
    *dst = val;
}

/*@ requires mesh_relay_valid(r);
    requires slot_count <= MESH_RELAY_MAX_SLOTS && idx < slot_count;
    requires \valid(slots + (0 .. slot_count - 1));
    requires \separated(r, slots + (0 .. slot_count - 1));
    requires \forall integer k; 0 <= k < slot_count && k != idx ==>
               mesh_relay_slot_ok(&slots[k]);
    assigns slots[idx].fwd_pkts, slots[idx].fwd_bytes;
    ensures mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count); */
static void mesh_relay_slot_init_limits(const mesh_relay *r,
                                        mesh_relay_slot *slots,
                                        uint32_t slot_count, uint32_t idx,
                                        uint64_t now)
{
    (void)slot_count;
    mesh_rate_bucket_init(&slots[idx].fwd_pkts, r->slot_pkt_cap,
                          r->slot_pkt_per_ms, now);
    /*@ assert mesh_rate_bucket_ok(&slots[idx].fwd_pkts); */
    /*@ assert \forall integer k; 0 <= k < slot_count && k != idx ==>
                 mesh_relay_slot_ok(&slots[k]); */
    mesh_rate_bucket_init(&slots[idx].fwd_bytes, r->slot_byte_cap,
                          r->slot_byte_per_ms, now);
    /*@ assert mesh_relay_slot_ok(&slots[idx]); */
    /*@ assert \forall integer k; 0 <= k < slot_count && k != idx ==>
                 mesh_relay_slot_ok(&slots[k]); */
}

/*@ requires mesh_relay_valid(r);
    requires slot_count <= MESH_RELAY_MAX_SLOTS && src_idx < slot_count;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires \separated(r, slots + (0 .. slot_count - 1));
    assigns r->total_pkts.tokens, r->total_pkts.last,
            r->total_bytes.tokens, r->total_bytes.last,
            slots[src_idx].fwd_pkts.tokens, slots[src_idx].fwd_pkts.last,
            slots[src_idx].fwd_bytes.tokens, slots[src_idx].fwd_bytes.last;
    ensures mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count);
    ensures \forall integer k; 0 <= k < slot_count ==>
              slots[k].expires == \old(slots[k].expires) &&
              slots[k].path_len == \old(slots[k].path_len) &&
              slots[k].active == \old(slots[k].active);
    ensures \result == MESH_OK || \result == MESH_REJECT; */
static mesh_status mesh_relay_take_limits(mesh_relay *r,
                                          mesh_relay_slot *slots,
                                          uint32_t slot_count,
                                          uint32_t src_idx, uint32_t bytes,
                                          uint64_t now)
{
    (void)slot_count;
    if (mesh_rate_bucket_take(&slots[src_idx].fwd_pkts, MESH_RELAY_PKT_COST,
                              now) != MESH_OK) {
        /*@ assert mesh_relay_slot_ok(&slots[src_idx]); */
        /*@ assert mesh_relay_slots_valid(slots, slot_count); */
        return MESH_REJECT;
    }
    /*@ assert mesh_relay_slots_valid(slots, slot_count) && mesh_relay_valid(r); */
    if (mesh_rate_bucket_take(&slots[src_idx].fwd_bytes, bytes, now) !=
        MESH_OK) {
        /*@ assert mesh_relay_slot_ok(&slots[src_idx]); */
        /*@ assert mesh_relay_slots_valid(slots, slot_count); */
        return MESH_REJECT;
    }
    /*@ assert mesh_relay_slots_valid(slots, slot_count) && mesh_relay_valid(r); */
    if (mesh_rate_bucket_take(&r->total_pkts, MESH_RELAY_PKT_COST, now) !=
        MESH_OK) {
        /*@ assert mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count); */
        return MESH_REJECT;
    }
    /*@ assert mesh_relay_slots_valid(slots, slot_count) && mesh_relay_valid(r); */
    if (mesh_rate_bucket_take(&r->total_bytes, bytes, now) != MESH_OK) {
        /*@ assert mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count); */
        return MESH_REJECT;
    }
    /*@ assert mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count); */
    return MESH_OK;
}

/*@ requires mesh_relay_valid(r);
    requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(out + (0 .. MESH_UDP_CAP - 1));
    requires \valid(out_len);
    requires \valid(dst_path + (0 .. MESH_PATH_MAX_SIZE - 1));
    requires \valid(dst_path_len);
    requires \separated(r, slots + (0 .. slot_count - 1),
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    requires \separated(d + (0 .. len - 1), r, slots + (0 .. slot_count - 1),
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    requires \separated(path + (0 .. path_len - 1), r,
                        slots + (0 .. slot_count - 1),
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    assigns slots[0 .. slot_count - 1],
            out[0 .. MESH_RELAY_PEERS_MAX_SIZE - 1], *out_len,
            dst_path[0 .. MESH_PATH_MAX_SIZE - 1], *dst_path_len;
    ensures mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      1 <= *out_len <= MESH_RELAY_PEERS_MAX_SIZE &&
      *dst_path_len == path_len;
    ensures \result == MESH_REJECT ==>
      *out_len == \old(*out_len) && *dst_path_len == \old(*dst_path_len); */
static mesh_status mesh_relay_on_bind(const mesh_relay *r,
                                      mesh_relay_slot *slots,
                                      uint32_t slot_count, uint32_t per_ip,
                                      const uint8_t *d, uint32_t len,
                                      const uint8_t *path, uint32_t path_len,
                                      uint8_t *out, uint32_t *out_len,
                                      uint8_t *dst_path,
                                      uint32_t *dst_path_len, uint64_t now)
{
    mesh_path client;
    uint32_t idx;

    wire_Bind_reader pkt;
    if (!read_bind(&pkt, d, len) || mesh_path_decode(path, path_len, &client) != MESH_OK ||
        client.label_len != 0 ||
        mesh_relay_cookie_verify(r, &pkt, path, path_len, now) != MESH_OK) {
        return MESH_REJECT;
    }
    idx = mesh_relay_find_exact(slots, slot_count, path, path_len, pkt.node.data, now);
    if (idx < slot_count && !mesh_is_zero(slots[idx].circuit_id,
                                          MESH_RELAY_CIRCUIT_SIZE)) {
        slots[idx].family = client.family;
        slots[idx].port = client.remote_port;
        mesh_copy(slots[idx].ip, client.remote, 16);
        slots[idx].expires = mesh_ry_after(now, MESH_RELAY_TTL_MS);
    } else {
        uint32_t moved = MESH_RELAY_NO_SLOT;
        if (pkt._has.token) {
            moved = mesh_relay_find_by_token(slots, slot_count, pkt.token.data,
                                             pkt.node.data, now);
        }
        if (moved < slot_count) {
            uint8_t next_tok[MESH_RELAY_TOKEN_SIZE];
            uint32_t key_len = mesh_relay_ip_key_len(client.family);
            int same_ip = slots[moved].family == client.family &&
                          mesh_equal(slots[moved].ip, client.remote, key_len);
            if (!same_ip &&
                (per_ip == 0 ||
                 mesh_relay_count_ip(slots, slot_count, client.family,
                                     client.remote, now) >= per_ip ||
                 mesh_relay_count_ip_node(slots, slot_count, client.family,
                                          client.remote, pkt.node.data,
                                          now) >= 2u)) {
                return MESH_REJECT;
            }
            if (mesh_crypto_random(next_tok, MESH_RELAY_TOKEN_SIZE) != MESH_OK) {
                return MESH_REJECT;
            }
            if (next_tok[0] == 0) {
                next_tok[0] = 1;
            }
            if (mesh_relay_find_any_token(slots, slot_count, next_tok, now) !=
                MESH_RELAY_NO_SLOT) {
                mesh_crypto_wipe(next_tok, MESH_RELAY_TOKEN_SIZE);
                return MESH_REJECT;
            }
            /* Move the circuit onto the verified new path in place, keeping its
             * circuit_id, slot index, and rate-limit buckets, and rotate the
             * handover token so stale Binds or observers on the old path cannot
             * pull the circuit back. */
            idx = moved;
            slots[idx].family = client.family;
            slots[idx].port = client.remote_port;
            slots[idx].path_len = path_len;
            slots[idx].expires = mesh_ry_after(now, MESH_RELAY_TTL_MS);
            mesh_copy(slots[idx].ip, client.remote, 16);
            mesh_copy(slots[idx].token, next_tok, MESH_RELAY_TOKEN_SIZE);
            mesh_crypto_wipe(next_tok, MESH_RELAY_TOKEN_SIZE);
            mesh_copy(slots[idx].path, path, path_len);
        } else {
            uint8_t cid[MESH_RELAY_CIRCUIT_SIZE];
            uint8_t tok[MESH_RELAY_TOKEN_SIZE];

            if (per_ip == 0 ||
                mesh_relay_count_ip(slots, slot_count, client.family, client.remote, now) >=
                    per_ip ||
                mesh_relay_count_ip_node(slots, slot_count, client.family, client.remote,
                                         pkt.node.data, now) >= 2u) {
                return MESH_REJECT;
            }
            idx = mesh_relay_find_free(slots, slot_count, now);
            if (idx >= slot_count ||
                mesh_crypto_random(cid, MESH_RELAY_CIRCUIT_SIZE) != MESH_OK ||
                mesh_crypto_random(tok, MESH_RELAY_TOKEN_SIZE) != MESH_OK) {
                return MESH_REJECT;
            }
            if (cid[0] == 0) {
                cid[0] = 1;
            }
            if (tok[0] == 0) {
                tok[0] = 1;
            }
            if (mesh_relay_find_by_circuit(slots, slot_count, cid, now) !=
                    MESH_RELAY_NO_SLOT ||
                mesh_relay_find_any_token(slots, slot_count, tok, now) !=
                    MESH_RELAY_NO_SLOT) {
                mesh_crypto_wipe(tok, MESH_RELAY_TOKEN_SIZE);
                return MESH_REJECT;
            }
            slots[idx].active = 1;
            slots[idx].family = client.family;
            slots[idx].port = client.remote_port;
            slots[idx].path_len = path_len;
            slots[idx].expires = mesh_ry_after(now, MESH_RELAY_TTL_MS);
            /*@ assert mesh_relay_valid(r); */
            mesh_copy(slots[idx].ip, client.remote, 16);
            mesh_copy(slots[idx].circuit_id, cid, MESH_RELAY_CIRCUIT_SIZE);
            mesh_copy(slots[idx].token, tok, MESH_RELAY_TOKEN_SIZE);
            mesh_crypto_wipe(tok, MESH_RELAY_TOKEN_SIZE);
            mesh_copy(slots[idx].node_id, pkt.node.data, MESH_ID_SIZE);
            mesh_copy(slots[idx].path, path, path_len);
            /*@ assert \forall integer k; 0 <= k < slot_count && k != idx ==>
                         mesh_relay_slot_ok(&slots[k]); */
            mesh_relay_slot_init_limits(r, slots, slot_count, idx, now);
        }
    }
    /* Every verified bind, including renewal and slot reuse, replaces the
     * receiving endpoint's preference. Never infer it from the sender. */
    slots[idx].report_path = pkt.reports == wire_RelayReports_RELAY_REPORTS_PATH;
    /*@ assert mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count); */
    {
        uint32_t peers_len = mesh_relay_write_peers(out, slots, slot_count, idx, &client,
                                                    pkt.nonce.data, pkt.peer.data, now);
        /*@ assert mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count); */
        if (!peers_len)
            return MESH_REJECT;
        mesh_relay_put32(r, slots, slot_count, out_len, peers_len);
    }
    mesh_copy(dst_path, path, path_len);
    /*@ assert mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count); */
    mesh_relay_put32(r, slots, slot_count, dst_path_len, path_len);
    return MESH_OK;
}

/*@ requires mesh_relay_valid(r);
    requires slot_count <= MESH_RELAY_MAX_SLOTS;
    requires mesh_relay_slots_valid(slots, slot_count);
    requires 1 <= path_len <= MESH_PATH_MAX_SIZE;
    requires \valid_read(d + (0 .. len - 1));
    requires \valid_read(path + (0 .. path_len - 1));
    requires \valid(out + (0 .. MESH_UDP_CAP - 1));
    requires \valid(out_len);
    requires \valid(dst_path + (0 .. MESH_PATH_MAX_SIZE - 1));
    requires \valid(dst_path_len);
    requires \separated(r, slots + (0 .. slot_count - 1),
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    requires \separated(d + (0 .. len - 1), r, slots + (0 .. slot_count - 1),
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    requires \separated(path + (0 .. path_len - 1), r,
                        slots + (0 .. slot_count - 1),
                        out + (0 .. MESH_UDP_CAP - 1), out_len,
                        dst_path + (0 .. MESH_PATH_MAX_SIZE - 1),
                        dst_path_len);
    assigns *r, slots[0 .. slot_count - 1],
            out[0 .. MESH_UDP_CAP - 1], *out_len,
            dst_path[0 .. MESH_PATH_MAX_SIZE - 1], *dst_path_len;
    ensures mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count);
    ensures \result == MESH_OK || \result == MESH_REJECT;
    ensures \result == MESH_OK ==>
      1 <= *out_len <= MESH_UDP_CAP &&
      1 <= *dst_path_len <= MESH_PATH_MAX_SIZE &&
      (\exists integer s, t; 0 <= s < slot_count && 0 <= t < slot_count &&
         s != t &&
         slots[s].active != 0 && now < slots[s].expires &&
         slots[s].path_len == path_len &&
         (\forall integer i; 0 <= i < path_len ==>
            slots[s].path[i] == path[i]) &&
         slots[t].active != 0 && now < slots[t].expires &&
         *dst_path_len == slots[t].path_len &&
         (\forall integer i; 0 <= i < *dst_path_len ==>
            dst_path[i] == slots[t].path[i]));
    ensures \result == MESH_REJECT ==>
      *out_len == \old(*out_len) && *dst_path_len == \old(*dst_path_len); */
static mesh_status mesh_relay_on_forward(mesh_relay *r, mesh_relay_slot *slots,
                                         uint32_t slot_count, const uint8_t *d,
                                         uint32_t len, const uint8_t *path,
                                         uint32_t path_len, uint8_t *out,
                                         uint32_t *out_len, uint8_t *dst_path,
                                         uint32_t *dst_path_len, uint64_t now)
{
    uint8_t dst_cid[MESH_RELAY_CIRCUIT_SIZE];
    uint8_t in_ttl = 0;
    uint32_t inner_off = 0;
    uint32_t inner_len = 0;
    uint32_t src_idx;
    uint32_t dst_idx;
    uint32_t dlen;
    uint32_t fwd_len;

    if (mesh_relay_forward_unwrap_ttl(d, len, dst_cid, &in_ttl, &inner_off,
                                      &inner_len) != MESH_OK ||
        in_ttl < 1u) {
        return MESH_REJECT;
    }
    src_idx = mesh_relay_find_by_path(slots, slot_count, path, path_len, now);
    if (src_idx >= slot_count ||
        mesh_is_zero(slots[src_idx].circuit_id, MESH_RELAY_CIRCUIT_SIZE)) {
        return MESH_REJECT;
    }
    dst_idx = mesh_relay_find_by_circuit(slots, slot_count, dst_cid, now);
    if (dst_idx >= slot_count || dst_idx == src_idx) {
        return MESH_REJECT;
    }
    dlen = slots[dst_idx].path_len;
    if (dlen < 1 || dlen > MESH_PATH_MAX_SIZE) {
        return MESH_REJECT;
    }
    fwd_len = mesh_relay_write_forward(slots[dst_idx].report_path ? r : NULL,
                                       out, MESH_UDP_CAP, slots[src_idx].circuit_id,
                                       (uint8_t)(in_ttl - 1u), d + inner_off, inner_len);
    if (!fwd_len)
        return MESH_REJECT;
    if (mesh_relay_take_limits(r, slots, slot_count, src_idx, fwd_len, now) !=
        MESH_OK) {
        return MESH_REJECT;
    }
    /*@ assert mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count); */
    mesh_relay_put32(r, slots, slot_count, out_len, fwd_len);
    mesh_copy(dst_path, slots[dst_idx].path, dlen);
    /*@ assert mesh_relay_valid(r) && mesh_relay_slots_valid(slots, slot_count); */
    mesh_relay_put32(r, slots, slot_count, dst_path_len, dlen);
    /*@ assert 0 <= src_idx < slot_count && 0 <= dst_idx < slot_count &&
               src_idx != dst_idx; */
    /*@ assert slots[src_idx].active != 0 && now < slots[src_idx].expires &&
               slots[src_idx].path_len == path_len; */
    /*@ assert slots[dst_idx].active != 0 && now < slots[dst_idx].expires &&
               *dst_path_len == slots[dst_idx].path_len; */
    /*@ assert \forall integer i; 0 <= i < path_len ==>
               slots[src_idx].path[i] == path[i]; */
    /*@ assert \forall integer i; 0 <= i < *dst_path_len ==>
               dst_path[i] == slots[dst_idx].path[i]; */
    return MESH_OK;
}

mesh_status mesh_relay_receive(mesh_relay *r, mesh_relay_slot *slots,
                               uint32_t slot_count, uint32_t per_ip,
                               const uint8_t *d, uint32_t len,
                               const uint8_t *path, uint32_t path_len,
                               uint8_t *out, uint32_t *out_len,
                               uint8_t *dst_path, uint32_t *dst_path_len,
                               uint64_t now)
{
    uint8_t kind = mesh_relay_datagram_kind(d, len);

    *out_len = 0;
    *dst_path_len = 0;
    if (kind == MESH_RELAY_KIND_HELLO) {
        return mesh_relay_on_hello(r, d, len, path, path_len, out, out_len,
                                   dst_path, dst_path_len, now);
    }
    if (kind == MESH_RELAY_KIND_BIND) {
        return mesh_relay_on_bind(r, slots, slot_count, per_ip, d, len, path,
                                  path_len, out, out_len, dst_path,
                                  dst_path_len, now);
    }
    if (kind == MESH_RELAY_KIND_FORWARD) {
        return mesh_relay_on_forward(r, slots, slot_count, d, len, path,
                                     path_len, out, out_len, dst_path,
                                     dst_path_len, now);
    }
    return MESH_REJECT;
}

uint32_t mesh_relay_release_path(mesh_relay_slot *slots, uint32_t slot_count,
                                 const uint8_t *path, uint32_t path_len)
{
    uint32_t released = 0;

    /*@ loop invariant 0 <= i <= slot_count;
        loop invariant released <= i;
        loop invariant mesh_relay_slots_valid(slots, slot_count);
        loop assigns i, released, slots[0 .. slot_count - 1];
        loop variant slot_count - i; */
    for (uint32_t i = 0; i < slot_count; i++) {
        if (slots[i].active != 0 && slots[i].path_len == path_len &&
            mesh_equal(slots[i].path, path, path_len)) {
            mesh_relay_slot_clear(&slots[i]);
            released++;
        }
    }
    return released;
}

mesh_status mesh_relay_charge_path(mesh_relay *r, mesh_relay_slot *slots,
                                   uint32_t slot_count, const uint8_t *path,
                                   uint32_t path_len, uint32_t bytes,
                                   uint32_t *out_slot_idx, uint64_t now)
{
    uint32_t src_idx =
        mesh_relay_find_by_path(slots, slot_count, path, path_len, now);

    if (src_idx >= slot_count ||
        mesh_is_zero(slots[src_idx].circuit_id, MESH_RELAY_CIRCUIT_SIZE)) {
        return MESH_REJECT;
    }
    if (mesh_relay_take_limits(r, slots, slot_count, src_idx, bytes, now) !=
        MESH_OK) {
        return MESH_REJECT;
    }
    mesh_relay_put32(r, slots, slot_count, out_slot_idx, src_idx);
    return MESH_OK;
}
