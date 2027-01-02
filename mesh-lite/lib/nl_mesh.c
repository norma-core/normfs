#include "nl_mesh.h"
#include <string.h>
#include "mesh/crypto.h"
#include "../third_party/ncmesh-0.3.1/src/pb.h"

#define KEEPALIVE_MS 2000                // silence before we ask "are you there"
#define PING_MS 250
#define TIMEOUT_MS 8000                  // pings without an answer
#define MIN_PINGS 3
#define CALL_MS 4000                     // our call to a new peer is given this time before the next one
#define PAIR_MS 15000                    // a new peer must finish the handshake in this time
#define PART_MS 10000
#define REDIAL_MS 60000                  // how long we call a lost peer ourselves
#define MAX_REDIAL 5000
#define RELAY_KEEP_MS 10000              // our place at the relay ends 30 s after the last word
#define RELAY_LOST_MS 1000               // the same while we look for a lost peer there
#define RELAY_FIRST_MS 400               // no answer: ask again after this, then twice as long, up to 10 s
#define HINTS 4                          // addresses remembered of a peer
#define SEQ_BATCH 32                     // handshake numbers taken per flash write
#define PARTS 4                          // introductions being received
#define POOL 6
#define GONE 64                          // closed streams remembered
#define GONE_MS 15000
#define OLD 16                           // peers that lost their place: their counters stay, so nothing old can be replayed

#define SYN MESH_STREAM_FLAG_SYN
#define SYNACK MESH_STREAM_FLAG_SYN_ACK
#define DATA MESH_STREAM_FLAG_DATA
#define ACK MESH_STREAM_FLAG_ACK
#define FIN MESH_STREAM_FLAG_FIN
#define RST MESH_STREAM_FLAG_RST
#define PROBE MESH_STREAM_FLAG_WIN_PROBE
#define SEG MESH_STREAM_MAX_PAYLOAD
#define MIN_CWND 4u
#define RTO_MIN 35u
#define RTO_MAX 2000u
#define STALL_MS 30000

struct saved { uint32_t magic; uint8_t pk[MESH_PK_SIZE], ek[MESH_KEM_PK_SIZE], id[MESH_ID_SIZE]; uint64_t floor, seq; struct { uint8_t ip[4]; uint16_t port; } addr; };        // addr: the last direct one
struct counters { uint32_t magic, next; struct { uint8_t id[MESH_ID_SIZE]; uint64_t floor, seq; } old[OLD]; };
#define MAGIC 0x314d4c4eu

struct peer {
    struct saved s;
    uint32_t serial;                     // never used twice
    int slot;                            // where it is saved
    bool stored, connected;
    uint64_t seq, created, last_in, last_ping, silent_since, last_pong, last_dial, lost, used;
    uint32_t pings, syns;                // SYNs allowed now
    uint64_t syn_at;
    struct nl_mesh_addr dial;            // from a fresh introduction
    uint64_t dial_at;
    bool direct_last;                    // the last call went to the direct address: the relay is next
    uint8_t nonce[16];                   // of our path samples
    struct nl_mesh_addr hint[HINTS];     // where the peer says it can be reached directly
    uint32_t hints, tries, sessions;
    int code;
    uint64_t next_try;
};
struct relay {
    struct nl_mesh_addr a, list[NL_MESH_RELAYS];         // a: the one in use, once `chosen`
    uint32_t count;
    bool on, chosen, bound, token_ok, done;
    uint8_t nonce[16], want[MESH_ID_SIZE], token[MESH_RELAY_TOKEN_SIZE];
    uint64_t asked, answered, heard;
    uint32_t wait, turn;
    struct nl_mesh_addr seen;            // our address as the relay sees it
};
struct part { bool used; uint8_t have, sender[MESH_ID_SIZE], nonce[MESH_ENROLL_NONCE_SIZE], buf[MESH_INTRO_SIZE]; uint64_t at; };
struct txseg { uint8_t flags; uint16_t len, tries; bool sacked, needs; uint64_t first, last; };
struct rxseg { uint8_t kind; uint16_t len, taken; };       // kind 0: empty, 1: data, 2: the end
struct stream {
    bool used, fin_queued, fin_got, told, ack_due, probe_reply, confirm, zero_told;
    uint32_t peer;
    uint16_t port;
    uint64_t id;
    uint32_t una, nxt, end;              // [una, nxt) is on its way, [nxt, end) waits
    uint32_t rcv, out;                   // [out, rcv) waits for the application
    uint32_t peer_window, cwnd, srtt, rto, recovery;
    bool ordered;
    uint64_t order_a, order_n;
    uint64_t last_probe, probe_wait, stalled;
    struct txseg t[NL_MESH_TX];
    struct rxseg r[NL_MESH_RX];
    uint8_t tx[NL_MESH_TX][SEG], rx[NL_MESH_RX][SEG];
};
struct gone { uint32_t peer; bool rst; uint64_t id, until; uint32_t rcv; };

struct nl_mesh {
    struct nl_mesh_config c;
    uint8_t seed[MESH_SEED_SIZE], pk[MESH_PK_SIZE], ek[MESH_KEM_PK_SIZE], dk[MESH_KEM_SK_SIZE];
    uint8_t boot[MESH_BOOT_ID_SIZE], secret[MESH_INVITE_SECRET_SIZE], socket_id[16];
    mesh_node node;
    mesh_cookie_keys cookies;
    mesh_entry pool[POOL];
    mesh_link *links;                    // links[i] belongs to peers[i]; the first `count` are in use. These three lie behind this struct
    struct peer *peers;
    struct stream *streams;
    uint32_t max_peers, max_streams;
    uint32_t count, serial;
    struct counters old;
    struct part parts[PARTS];
    struct gone gone[GONE];
    struct relay relay;
    uint8_t local_ip[4];
    bool blocked;                        // `send` had no room
    uint8_t out[MESH_UDP_CAP], in[MESH_UDP_CAP], frame[MESH_UDP_CAP], wrap[MESH_UDP_CAP], seg[MESH_CHUNK];
};

static uint32_t up16(size_t n) { return (uint32_t)(n + 15) & ~15u; }
uint32_t nl_mesh_size(uint32_t peers, uint32_t streams)
{
    return up16(sizeof(struct nl_mesh)) + up16(peers * sizeof(mesh_link)) + up16(peers * sizeof(struct peer)) + up16(streams * sizeof(struct stream));
}
const uint8_t *nl_mesh_id(const struct nl_mesh *m) { return m->node.node_id; }
static bool is_connected(const mesh_link *l) { return l->session.current < MESH_NO_SLOT; }
static uint32_t least(uint32_t a, uint32_t b) { return a < b ? a : b; }
static uint32_t most(uint32_t a, uint32_t b) { return a > b ? a : b; }
int nl_mesh_connected(const struct nl_mesh *m) { int n = 0; for (uint32_t i = 0; i < m->count; i++) n += is_connected(&m->links[i]); return n; }

// ---- routes

static uint32_t route_of(const struct nl_mesh *m, const struct nl_mesh_addr *a, uint8_t *path)
{
    const uint8_t local[16] = {0};
    uint8_t remote[16] = {0};
    uint32_t n = 0;
    memcpy(remote, a->ip, 4);
    return mesh_path_encode(path, &n, m->socket_id, 1, 4, local, m->c.port, remote, a->port, a->circuit, a->relayed ? 16 : 0) == MESH_OK ? n : 0;
}

static bool send_on(struct nl_mesh *m, const uint8_t *path, uint32_t path_len, const uint8_t *d, uint32_t len)
{
    mesh_path p;
    if (mesh_path_decode(path, path_len, &p) != MESH_OK) return true;
    struct nl_mesh_addr a = {.port = p.remote_port};
    memcpy(a.ip, p.remote, 4);
    if (p.label_len == 16) {
        uint32_t n = 0;
        if (mesh_relay_forward_wrap(m->wrap, sizeof m->wrap, &n, p.label, d, len) != MESH_OK) return true;
        d = m->wrap;
        len = n;
    }
    if (m->c.send(m->c.ctx, &a, d, len)) return true;
    m->blocked = true;
    return false;
}

static bool route_now(const struct nl_mesh *m, uint32_t i, struct nl_mesh_addr *a)
{
    uint8_t path[MESH_PATH_MAX_SIZE];
    uint32_t n;
    mesh_path p;
    if (mesh_link_route(&m->links[i], path, &n) != MESH_OK || mesh_path_decode(path, n, &p) != MESH_OK) return false;
    *a = (struct nl_mesh_addr){.port = p.remote_port, .relayed = p.label_len == 16};
    memcpy(a->ip, p.remote, 4);
    if (a->relayed) memcpy(a->circuit, p.label, 16);
    return true;
}

int nl_mesh_relayed(const struct nl_mesh *m)
{
    int n = 0;
    struct nl_mesh_addr a;
    for (uint32_t i = 0; i < m->count; i++) n += is_connected(&m->links[i]) && route_now(m, i, &a) && a.relayed;
    return n;
}
bool nl_mesh_look(const struct nl_mesh *m, int k, struct nl_mesh_view *v)
{
    if (k < 0 || (uint32_t)k >= m->count) return false;
    const struct peer *p = &m->peers[k];
    struct nl_mesh_addr a = {0};
    *v = (struct nl_mesh_view){.peer = p->serial, .session = p->sessions, .connected = p->connected && is_connected(&m->links[k]), .code = p->code};
    memcpy(v->id, p->s.id, MESH_ID_SIZE);
    if (v->connected && route_now(m, (uint32_t)k, &a)) { v->relayed = a.relayed; v->port = a.port; memcpy(v->ip, a.ip, 4); }
    return true;
}
bool nl_mesh_on_relay(const struct nl_mesh *m, uint64_t now) { return m->relay.on && m->relay.answered && now - m->relay.answered < MESH_RELAY_TTL_MS; }

// Seals one plaintext for the peer and sends it.
static bool send_data(struct nl_mesh *m, uint32_t i, const uint8_t *pt, uint32_t len, uint64_t now)
{
    uint8_t path[MESH_PATH_MAX_SIZE];
    uint32_t path_len, n;
    if (mesh_link_route(&m->links[i], path, &path_len) != MESH_OK) return false;
    if (mesh_link_send(&m->links[i], m->out, sizeof m->out, &n, pt, len, now) != MESH_OK) return false;
    return send_on(m, path, path_len, m->out, n);
}

// A small question or answer on one given route: does it work?
static void send_sample(struct nl_mesh *m, uint32_t i, const uint8_t *path, uint32_t path_len, wire_Channel channel, const uint8_t *nonce, uint64_t now)
{
    wire_PathSample w = {0};
    w.channel = channel;
    w.nonce = PB_BYTES(nonce, 16);
    uint8_t b[32];
    uint32_t n = PB_WRITE(PathSample, w, b, sizeof b), len;
    if (n && mesh_link_send(&m->links[i], m->out, sizeof m->out, &len, b, n, now) == MESH_OK) send_on(m, path, path_len, m->out, len);
}

static void send_hints(struct nl_mesh *m, uint32_t i, bool ping, uint64_t now)
{
    wire_Hints h = {0};
    h.channel = wire_Channel_CHANNEL_HINTS;
    h.flags = 2u | ping;                 // 2: we answer path samples
    struct gremlin_bytes direct[2];      // where the peer may try to reach us without the relay
    uint8_t e[2][16], b[80];
    const struct nl_mesh_addr home = {.ip = {m->local_ip[0], m->local_ip[1], m->local_ip[2], m->local_ip[3]}, .port = m->c.port}, *at[2] = {&home, &m->relay.seen};
    for (int k = 0; k < 2; k++) {
        wire_Endpoint w = {0};
        if (m->c.relay_only || at[k]->ip[0] == 0 || at[k]->port == 0) continue;
        w.ip = PB_BYTES(at[k]->ip, 4);
        w.port = at[k]->port;
        direct[h.direct_count++] = PB_BYTES(e[k], PB_WRITE(Endpoint, w, e[k], sizeof e[k]));
    }
    h.direct = direct;
    uint32_t n = PB_WRITE(Hints, h, b, sizeof b);
    if (n) send_data(m, i, b, n, now);
}

// ---- streams

static struct stream *find(struct nl_mesh *m, uint32_t serial, uint64_t id)
{
    for (int k = 0; k < (int)m->max_streams; k++) if (m->streams[k].used && m->streams[k].peer == serial && m->streams[k].id == id) return &m->streams[k];
    return NULL;
}

static uint32_t index_of(const struct nl_mesh *m, uint32_t serial);
uint64_t nl_mesh_stream(const struct nl_mesh *m, int stream, uint8_t id[48])
{
    const struct stream *s = &m->streams[stream];
    uint32_t i = index_of(m, s->peer);
    if (i != MESH_NO_LINK) memcpy(id, m->peers[i].s.id, MESH_ID_SIZE); else memset(id, 0, MESH_ID_SIZE);
    return s->id;
}

static uint32_t index_of(const struct nl_mesh *m, uint32_t serial)
{
    for (uint32_t i = 0; i < m->count; i++) if (m->peers[i].serial == serial) return i;
    return MESH_NO_LINK;
}

static bool send_segment(struct nl_mesh *m, uint32_t i, const mesh_stream_header *h, const uint8_t *payload, uint64_t now)
{
    uint32_t n = mesh_stream_encode(m->seg, h, payload);
    if (n == 0 || !is_connected(&m->links[i])) return false;
    const mesh_session *s = &m->links[i].session;
    uint32_t f = mesh_data_encode(m->frame, s->slot[s->current].send.next, m->seg, n, 0, MESH_SESSION_RECORDS);
    return f > 0 && send_data(m, i, m->frame, f, now);
}

static void send_reset(struct nl_mesh *m, uint32_t i, uint64_t id, uint64_t now)
{
    if (id != 0) send_segment(m, i, &(mesh_stream_header){.flags = RST, .stream_id = id}, m->seg, now);
}

static void remember(struct nl_mesh *m, const struct stream *s, bool rst, uint64_t now)
{
    struct gone *g = &m->gone[0];
    for (int k = 1; k < GONE; k++) if (m->gone[k].until < g->until) g = &m->gone[k];
    *g = (struct gone){s->peer, rst, s->id, now + GONE_MS, s->rcv};
}

static void drop(struct nl_mesh *m, struct stream *s, bool rst, bool tell, uint64_t now)
{
    remember(m, s, rst, now);
    s->used = false;
    if (tell) m->c.closed(m->c.ctx, (int)(s - m->streams));
}

static uint32_t window(const struct stream *s) { return NL_MESH_RX - (s->rcv - s->out); }

static uint64_t sack_bits(const struct stream *s)
{
    uint64_t bits = 0;
    for (uint32_t q = s->rcv + 1; q < s->out + NL_MESH_RX; q++) if (s->r[q % NL_MESH_RX].kind) bits |= 1ull << (q - s->rcv - 1);
    return bits;
}

static struct txseg *queue(struct stream *s, uint8_t flags)
{
    struct txseg *t = &s->t[s->end++ % NL_MESH_TX];
    *t = (struct txseg){.flags = flags, .needs = true};
    return t;
}

uint32_t nl_mesh_space(const struct nl_mesh *m, int stream)
{
    const struct stream *s = &m->streams[stream];
    if (!s->used || s->fin_queued || s->end >= MESH_STREAM_MAX_SEGS - 1) return 0;
    return (NL_MESH_TX - 1 - least(s->end - s->una, NL_MESH_TX - 1)) * SEG;          // one place stays free for the end mark
}

uint32_t nl_mesh_write(struct nl_mesh *m, int stream, const uint8_t *d, uint32_t len)
{
    struct stream *s = &m->streams[stream];
    uint32_t n = least(len, nl_mesh_space(m, stream)), left = n;
    while (left > 0) {
        struct txseg *t = s->end > s->nxt ? &s->t[(s->end - 1) % NL_MESH_TX] : NULL;        // fill up the last one that was not sent yet
        if (!t || t->flags != (DATA | ACK) || t->len == SEG) t = queue(s, DATA | ACK);
        uint32_t k = least(left, SEG - t->len);
        memcpy(s->tx[(s->end - 1) % NL_MESH_TX] + t->len, d, k);
        t->len = (uint16_t)(t->len + k);
        d += k;
        left -= k;
    }
    return n;
}

void nl_mesh_finish(struct nl_mesh *m, int stream)
{
    struct stream *s = &m->streams[stream];
    if (!s->used || s->fin_queued) return;
    s->fin_queued = true;
    queue(s, FIN | ACK);
}

void nl_mesh_abort(struct nl_mesh *m, int stream, uint64_t now)
{
    struct stream *s = &m->streams[stream];
    if (!s->used) return;
    uint32_t i = index_of(m, s->peer);
    uint64_t id = s->id;
    drop(m, s, true, false, now);
    if (i != MESH_NO_LINK) send_reset(m, i, id, now);
}

static bool done(const struct stream *s) { return s->fin_got && s->fin_queued && s->una == s->end && s->told; }

static void new_stream(struct nl_mesh *m, uint32_t i, const mesh_stream_header *h, bool current, uint64_t a, uint64_t n, uint64_t now)
{
    struct peer *p = &m->peers[i];
    uint32_t add = (uint32_t)least((uint32_t)((now - p->syn_at) / 50 > 32 ? 32 : (now - p->syn_at) / 50), 32);        // 20 a second, 32 at once
    if (add > 0) { p->syns = least(p->syns + add, 32); p->syn_at = now; }
    struct stream *s = NULL;
    for (int k = 0; k < (int)m->max_streams && !s; k++) if (!m->streams[k].used) s = &m->streams[k];
    if (p->syns == 0 || (m->c.allowed && !m->c.allowed(p->s.id))) { send_reset(m, i, h->stream_id, now); return; }
    if (!s) return;                      // full: the peer asks again for 15 s, a place may come free
    p->syns--;
    memset(s, 0, offsetof(struct stream, tx));
    *s = (struct stream){.used = true, .peer = p->serial, .port = h->port, .id = h->stream_id, .rcv = 1, .out = 1, .cwnd = 16, .rto = 120,
                         .peer_window = least(h->rwnd_segs, MESH_STREAM_MAX_WINDOW), .ordered = current, .order_a = a, .order_n = n, .probe_wait = 200};
    if (!m->c.open(m->c.ctx, (int)(s - m->streams), h->port)) { s->used = false; send_reset(m, i, h->stream_id, now); return; }
    queue(s, SYNACK | ACK);
    s->nxt = 1;
}

static void on_ack(struct stream *s, const mesh_stream_header *h, uint64_t now)
{
    uint32_t ack = h->ack_next, acked = 0, sample = 0;
    for (; s->una < ack; s->una++, acked++) {
        const struct txseg *t = &s->t[s->una % NL_MESH_TX];
        if (t->tries == 0 && t->last > 0) sample = (uint32_t)(now - t->first < 1 ? 1 : now - t->first);
    }
    s->cwnd = least(s->cwnd + acked, MESH_STREAM_MAX_WINDOW);
    if (sample) {
        s->srtt = s->srtt ? (s->srtt * 7 + sample) / 8 : sample;
        s->rto = most(RTO_MIN, least(s->srtt * 3, RTO_MAX));
    }
    if (h->sack_bits == 0) return;
    uint32_t high = ack;
    for (uint32_t b = 0; b < 64; b++) {
        uint32_t q = h->sack_bits >> b & 1 ? mesh_stream_sack_seq(ack, b, s->nxt) : 0;
        if (q) { s->t[q % NL_MESH_TX].sacked = true; high = q; }
    }
    for (uint32_t q = s->una; q + 3 <= high; q++) {              // three later ones arrived: this one is lost
        struct txseg *t = &s->t[q % NL_MESH_TX];
        if (t->sacked || t->needs || t->last == 0 || now - t->last < most(s->rto / 2, 10)) continue;
        t->needs = true;
        if (s->una >= s->recovery) { s->cwnd = most(s->cwnd / 2, MIN_CWND); s->recovery = s->nxt; }
    }
}

static void on_data(struct stream *s, const mesh_stream_header *h, const uint8_t *payload)
{
    s->ack_due = true;
    if (s->fin_got || h->seq < s->rcv || h->seq >= s->out + NL_MESH_RX) return;          // seen, or no room: it comes again
    for (uint32_t q = s->rcv; q < h->seq; q++) if (s->r[q % NL_MESH_RX].kind == 2) return;       // after the end
    struct rxseg *r = &s->r[h->seq % NL_MESH_RX];
    if (r->kind) return;
    if (h->flags & FIN) for (uint32_t q = h->seq + 1; q < s->out + NL_MESH_RX; q++) s->r[q % NL_MESH_RX].kind = 0;
    *r = (struct rxseg){.kind = h->flags & FIN ? 2 : 1, .len = (uint16_t)h->payload_len};
    memcpy(s->rx[h->seq % NL_MESH_RX], payload, h->payload_len);
    while (!s->fin_got && s->rcv < s->out + NL_MESH_RX && s->r[s->rcv % NL_MESH_RX].kind) s->fin_got = s->r[s->rcv++ % NL_MESH_RX].kind == 2;
}

static void deliver(struct nl_mesh *m, struct stream *s)
{
    int k = (int)(s - m->streams);
    while (s->used && s->out < s->rcv) {
        struct rxseg *r = &s->r[s->out % NL_MESH_RX];
        if (r->kind == 1) {
            r->taken = (uint16_t)(r->taken + m->c.recv(m->c.ctx, k, s->rx[s->out % NL_MESH_RX] + r->taken, r->len - r->taken));
            if (r->taken < r->len) break;
        }
        r->kind = 0;
        s->out++;
    }
    if (s->zero_told && window(s) > 0) { s->ack_due = true; s->zero_told = false; }
    if (s->used && s->fin_got && !s->told && s->out == s->rcv) { s->told = true; m->c.finished(m->c.ctx, k); }
}

static void on_segment(struct nl_mesh *m, uint32_t i, const mesh_stream_header *h, const uint8_t *payload, bool current, uint64_t a, uint64_t n, uint64_t now)
{
    uint32_t serial = m->peers[i].serial;
    struct stream *s = find(m, serial, h->stream_id);
    if (h->flags == RST) { if (s) drop(m, s, true, true, now); return; }
    if (!s) {
        for (int k = 0; k < GONE; k++) {
            const struct gone *g = &m->gone[k];
            if (g->peer != serial || g->id != h->stream_id || now >= g->until) continue;
            if (!g->rst && h->flags & (DATA | FIN | SYN | SYNACK))
                send_segment(m, i, &(mesh_stream_header){.flags = ACK, .stream_id = g->id, .ack_next = g->rcv, .rwnd_segs = 64}, m->seg, now);
            return;
        }
        if (h->flags == SYN && mesh_stream_id_remote_ok(m->node.node_id, m->peers[i].s.id, h->stream_id)) new_stream(m, i, h, current, a, n, now);
        else send_reset(m, i, h->stream_id, now);
        return;
    }
    if (h->flags & SYNACK || (h->flags == SYN && h->port != s->port)) {          // we never open streams, so nobody answers one
        uint64_t id = s->id;
        drop(m, s, true, true, now);
        send_reset(m, i, id, now);
        return;
    }
    if (h->flags == SYN) { if (s->una == 0) s->t[0].needs = true; else s->ack_due = true; }
    if (current) s->confirm = false;
    bool ack = h->flags & ACK && h->ack_next >= s->una && h->ack_next <= s->nxt;
    if (ack && h->ack_next > s->una) s->stalled = 0;
    if (ack && current && (!s->ordered || a > s->order_a || (a == s->order_a && n > s->order_n))) {
        s->ordered = true;
        s->order_a = a;
        s->order_n = n;
        s->peer_window = least(h->rwnd_segs, MESH_STREAM_MAX_WINDOW);
        if (s->peer_window > 0) { s->stalled = 0; s->probe_wait = 200; }
    }
    if (h->flags & PROBE) s->ack_due = s->probe_reply = true;
    if (ack) on_ack(s, h, now);
    if (h->flags & (DATA | FIN)) on_data(s, h, payload);
}

static void stream_timers(struct nl_mesh *m, struct stream *s, uint32_t i, uint64_t now)
{
    bool dead = false;
    for (uint32_t q = s->una; q < s->nxt; q++) {
        struct txseg *t = &s->t[q % NL_MESH_TX];
        if (t->tries >= 5 && now - t->first >= STALL_MS) { dead = true; break; }
        if (t->sacked || t->needs || t->last == 0 || now - t->last < least(s->rto << least(t->tries, 4), RTO_MAX)) continue;
        t->needs = true;                 // one at a time, oldest first
        s->cwnd = most(s->cwnd / 2, MIN_CWND);
        s->recovery = s->nxt;
        break;
    }
    bool shut = s->peer_window == 0 && s->una == s->nxt && s->end > s->nxt;
    if (!dead && (shut || s->confirm) && now - s->last_probe >= s->probe_wait) {
        if (shut && !s->stalled) s->stalled = now;
        if (shut && now - s->stalled >= STALL_MS) dead = true;
        else {
            s->last_probe = now;
            s->probe_wait = s->probe_wait * 2 > RTO_MAX ? RTO_MAX : s->probe_wait * 2;
            send_segment(m, i, &(mesh_stream_header){.flags = ACK | PROBE, .stream_id = s->id, .seq = s->nxt, .ack_next = s->rcv, .sack_bits = sack_bits(s),
                                                     .rwnd_segs = window(s)}, m->seg, now);
        }
    }
    if (dead) { uint64_t id = s->id; drop(m, s, true, true, now); send_reset(m, i, id, now); }
}

// Sends what may go now. At most `quota` segments, so that streams take turns. True: more could go.
static bool stream_send(struct nl_mesh *m, struct stream *s, uint32_t i, uint32_t quota, uint64_t now)
{
    uint32_t may = s->una + most(least(s->cwnd, s->peer_window), s->end > s->nxt && s->t[s->nxt % NL_MESH_TX].flags & FIN ? 1 : 0);
    while (s->nxt < s->end && s->nxt < may) s->nxt++;
    bool sent = false;
    for (uint32_t q = s->una; q < s->nxt; q++) {
        struct txseg *t = &s->t[q % NL_MESH_TX];
        if (!t->needs) continue;
        if (quota-- == 0) return true;
        mesh_stream_header h = {.flags = t->flags, .stream_id = s->id, .seq = q, .ack_next = s->rcv, .sack_bits = sack_bits(s), .rwnd_segs = window(s),
                                .payload_len = t->len};
        if (t->flags & SYNACK) { h.port = s->port; h.seq = 0; h.ack_next = 1; h.sack_bits = 0; }
        if (!send_segment(m, i, &h, s->tx[q % NL_MESH_TX], now)) return false;       // no room in the network: stays marked
        t->needs = false;
        if (t->last == 0) t->first = now; else t->tries++;
        t->last = now;
        sent = true;
    }
    if (!sent && (s->ack_due || s->probe_reply))
        sent = send_segment(m, i, &(mesh_stream_header){.flags = ACK, .stream_id = s->id, .seq = s->nxt, .ack_next = s->rcv, .sack_bits = sack_bits(s),
                                                        .rwnd_segs = window(s)}, m->seg, now);
    if (sent) { s->ack_due = s->probe_reply = false; s->zero_told = window(s) == 0; }
    if (done(s) && !s->ack_due) drop(m, s, false, true, now);
    return false;
}

// ---- peers

static bool store_peer(struct nl_mesh *m, struct peer *p)
{
    p->s.magic = MAGIC;
    p->stored = m->c.save(m->c.ctx, p->slot, &p->s, sizeof p->s);
    return p->stored;
}

static void end_session(struct nl_mesh *m, uint32_t i, uint64_t now)
{
    struct peer *p = &m->peers[i];
    for (int k = 0; k < (int)m->max_streams; k++) if (m->streams[k].used && m->streams[k].peer == p->serial) drop(m, &m->streams[k], true, true, now);
    p->connected = false;
    p->pings = 0;
    p->lost = now;
    p->dial_at = 0;
}

static void remove_peer(struct nl_mesh *m, uint32_t i, uint64_t now)
{
    end_session(m, i, now);
    struct peer *p = &m->peers[i];
    if (p->s.floor > 1 || p->s.seq > 0) {
        uint32_t k = m->old.next++ % OLD;
        memcpy(m->old.old[k].id, p->s.id, MESH_ID_SIZE);
        m->old.old[k].floor = p->s.floor;
        m->old.old[k].seq = p->s.seq;
        m->old.magic = MAGIC;
        m->c.save(m->c.ctx, NL_MESH_PEERS, &m->old, sizeof m->old);
    }
    if (p->stored) { memset(&p->s, 0, sizeof p->s); m->c.save(m->c.ctx, p->slot, &p->s, sizeof p->s); }
    mesh_link_wipe(&m->links[i]);
    m->count--;
    if (i < m->count) { m->links[i] = m->links[m->count]; m->peers[i] = m->peers[m->count]; }
    mesh_crypto_wipe((uint8_t *)&m->links[m->count], sizeof m->links[0]);
}

static bool link_init(struct nl_mesh *m, uint32_t i)
{
    memset(&m->links[i], 0, sizeof m->links[i]);
    return mesh_link_init(&m->links[i], m->seed, m->pk, m->peers[i].s.pk, m->dk, m->peers[i].s.ek, m->peers[i].s.floor) == MESH_OK;
}

// MESH_NO_LINK: no place. A full house makes room by letting the peer go that was not seen for the longest time.
static uint32_t add_peer(struct nl_mesh *m, const uint8_t *id, const uint8_t *contact, uint64_t now)
{
    if (m->count == m->max_peers) {
        uint32_t v = MESH_NO_LINK;
        for (uint32_t i = 0; i < m->count; i++)
            if (!is_connected(&m->links[i]) && (m->peers[i].stored || now - m->peers[i].created > PAIR_MS) && (v == MESH_NO_LINK || m->peers[i].used < m->peers[v].used)) v = i;
        if (v == MESH_NO_LINK) return v;
        remove_peer(m, v, now);
    }
    bool taken[NL_MESH_PEERS] = {0};
    for (uint32_t i = 0; i < m->count; i++) taken[m->peers[i].slot] = true;
    struct peer *p = &m->peers[m->count];
    *p = (struct peer){.serial = ++m->serial, .created = now, .last_in = now, .used = now, .syns = 32, .syn_at = now, .s = {.floor = 1, .seq = m->c.wall_s << 16}};
    while (taken[p->slot]) p->slot++;
    memcpy(p->s.id, id, MESH_ID_SIZE);
    memcpy(p->s.pk, contact, MESH_PK_SIZE);
    memcpy(p->s.ek, contact + MESH_PK_SIZE, MESH_KEM_PK_SIZE);
    for (int k = 0; k < OLD; k++) {
        if (m->old.magic != MAGIC || memcmp(m->old.old[k].id, id, MESH_ID_SIZE) != 0) continue;
        if (m->old.old[k].floor > p->s.floor) p->s.floor = m->old.old[k].floor;
        if (m->old.old[k].seq > p->s.seq) p->s.seq = m->old.old[k].seq;
    }
    p->seq = p->s.seq;
    if (!link_init(m, m->count)) return MESH_NO_LINK;
    return m->count++;
}

// Not too often: a call costs up to a second of signing.
static bool may_dial(const struct peer *p, uint64_t now, uint32_t times)
{
    uint32_t gap = p->connected || now - p->lost < REDIAL_MS ? MAX_REDIAL : 6 * MAX_REDIAL;
    return p->last_dial == 0 || now - p->last_dial >= gap * times;
}

// The peer with the smaller id starts every handshake. When that is us, we need to know where the peer is.
static void dial(struct nl_mesh *m, uint32_t i, uint64_t now)
{
    struct peer *p = &m->peers[i];
    mesh_link *l = &m->links[i];
    if (!l->local_is_a) return;
    struct nl_mesh_addr to;
    bool on = is_connected(l), fresh = p->dial_at && now - p->dial_at < PAIR_MS;
    if (fresh && (!on || p->pings > 0)) {                        // also a connected peer that went silent: it started again
        if (p->last_dial >= p->dial_at && !mesh_link_connect_due(l, now)) return;
        to = p->dial;
    } else if (on) {
        if (!mesh_link_connect_due(l, now) || !route_now(m, i, &to)) return;
    } else {
        if (!mesh_link_connect_due(l, now) || p->s.addr.port == 0) return;
        if (!may_dial(p, now, p->direct_last && nl_mesh_on_relay(m, now) ? 2 : 1)) return;       // the relay gets its turn between
        to = (struct nl_mesh_addr){.port = p->s.addr.port};
        memcpy(to.ip, p->s.addr.ip, 4);
    }
    if (p->seq >= p->s.seq) {                                    // numbers are on flash before they are used, and never come twice
        p->seq = p->s.seq;
        p->s.seq += SEQ_BATCH;
        if (p->stored ? !store_peer(m, p) : false) { p->s.seq -= SEQ_BATCH; return; }
    }
    uint8_t path[MESH_PATH_MAX_SIZE];
    uint32_t n = route_of(m, &to, path);
    p->last_dial = now;
    p->direct_last = !to.relayed;
    if (n) (void)!mesh_link_connect(l, ++p->seq, path, n, now);
}

static void poll_link(struct nl_mesh *m, uint32_t i, uint64_t now)
{
    uint8_t path[MESH_PATH_MAX_SIZE];
    uint32_t n, path_len;
    while (mesh_link_poll_to(&m->links[i], m->out, &n, path, &path_len, now) == MESH_OK) send_on(m, path, path_len, m->out, n);
    if (m->peers[i].connected && !is_connected(&m->links[i])) end_session(m, i, now);
}

// ---- pairing: probe -> cookie -> five sealed parts that carry the peer's public keys, each with a tag only an invite can make

static void on_enroll(struct nl_mesh *m, const struct nl_mesh_addr *from, const uint8_t *path, uint32_t path_len, const uint8_t *d, uint32_t len, uint8_t kind, uint64_t now)
{
    if (mesh_cookie_keys_refresh(&m->cookies, now) != MESH_OK) return;
    if (kind == 1) {
        uint8_t cookie[MESH_ENROLL_HELLO_SIZE];
        if (mesh_enroll_cookie_issue(&m->cookies, cookie, d, len, m->node.node_id, m->boot, path, path_len, now) == MESH_OK) send_on(m, path, path_len, cookie, sizeof cookie);
        return;
    }
    if (kind != 3) return;                                       // we invite, we are never invited
    uint8_t index, nonce[MESH_ENROLL_NONCE_SIZE], sender[MESH_ID_SIZE], tag[MESH_HASH_SIZE], want[MESH_HASH_SIZE], chunk[MESH_INTRO_PART_SIZE];
    if (mesh_enroll_push_verify(&m->cookies, d, len, m->node.node_id, m->boot, path, path_len, now, &index, nonce, sender, tag, chunk) != MESH_OK) return;
    mesh_intro_tag(want, m->secret, nonce, sender, m->node.node_id, index, chunk);
    if (!mesh_crypto_equal(want, tag, MESH_HASH_SIZE)) return;
    struct part *p = NULL, *empty = NULL;
    for (int k = 0; k < PARTS; k++) {
        struct part *x = &m->parts[k];
        if (x->used && now - x->at > PART_MS) x->used = false;
        if (!x->used) empty = x;
        else if (memcmp(x->sender, sender, sizeof sender) == 0 && memcmp(x->nonce, nonce, sizeof nonce) == 0) p = x;
    }
    if (!p) {
        if (!empty) return;
        p = empty;
        p->used = true;
        p->have = 0;
        p->at = now;
        memcpy(p->sender, sender, sizeof sender);
        memcpy(p->nonce, nonce, sizeof nonce);
    }
    memcpy(p->buf + index * MESH_INTRO_PART_SIZE, chunk, MESH_INTRO_PART_SIZE);
    p->have |= (uint8_t)(1u << index);
    if (p->have != (1u << MESH_INTRO_PARTS) - 1) return;
    p->used = false;
    uint8_t contact[MESH_CONTACT_SIZE];
    if (mesh_intro_open(contact, m->dk, nonce, sender, m->node.node_id, p->buf) != MESH_OK) return;
    if (mesh_enroll_key_check(contact, sender, m->node.node_id) != MESH_OK) return;
    uint32_t i = 0;
    while (i < m->count && memcmp(m->peers[i].s.id, sender, MESH_ID_SIZE) != 0) i++;
    if (i == m->count) {
        i = add_peer(m, sender, contact, now);
        if (i == MESH_NO_LINK) return;
    } else if (memcmp(m->peers[i].s.ek, contact + MESH_PK_SIZE, MESH_KEM_PK_SIZE) != 0) return;
    if (is_connected(&m->links[i]) && m->peers[i].pings == 0) return;
    // It asks again every 0.6 s until we are connected, and our side of a handshake may take longer than that: let the one that runs come to its end
    const struct nl_mesh_addr *a = &m->peers[i].dial;
    if (m->links[i].phase != MESH_LINK_IDLE && m->peers[i].dial_at && now - m->peers[i].last_dial < CALL_MS && a->relayed == from->relayed &&
        memcmp(a->ip, from->ip, 4) == 0 && a->port == from->port && (!a->relayed || memcmp(a->circuit, from->circuit, 16) == 0)) return;
    m->peers[i].dial = *from;
    m->peers[i].dial_at = now;
    dial(m, i, now);
    poll_link(m, i, now);
}

// ---- the relay: hello -> challenge -> bind -> peers. That gives us a place ("circuit") there for 30 s, and the places of the peer we ask for

// We have to call it, and it is lost, or silent behind the relay: it may have started again and have a new place there.
static bool missing(const struct nl_mesh *m, uint32_t i)
{
    struct nl_mesh_addr a;
    if (!m->links[i].local_is_a || !m->peers[i].stored) return false;
    return !is_connected(&m->links[i]) || (m->peers[i].pings > 0 && route_now(m, i, &a) && a.relayed);
}

static void relay_ask(struct nl_mesh *m, uint64_t now)
{
    struct relay *r = &m->relay;
    memset(r->want, 0, sizeof r->want);
    for (uint32_t k = 0; k < m->count; k++) {                    // a lost peer that we have to call: is it there?
        uint32_t i = (r->turn + k) % m->count;
        if (!missing(m, i)) continue;
        memcpy(r->want, m->peers[i].s.id, MESH_ID_SIZE);
        r->turn = i + 1;
        break;
    }
    if (mesh_crypto_random(r->nonce, sizeof r->nonce) != MESH_OK) return;
    uint8_t hello[MESH_RELAY_HELLO_SIZE];
    mesh_relay_hello_encode(hello, m->node.node_id, r->nonce);
    r->wait = r->done ? RELAY_FIRST_MS : least(r->wait * 2, RELAY_KEEP_MS);
    r->asked = now;
    r->bound = r->done = false;
    if (r->chosen && now - r->heard >= MESH_RELAY_TTL_MS) { r->chosen = r->token_ok = false; r->wait = RELAY_FIRST_MS; }      // gone: take another one
    for (uint32_t k = 0; k < (r->chosen ? 1 : r->count); k++) m->c.send(m->c.ctx, r->chosen ? &r->a : &r->list[k], hello, sizeof hello);
}

static bool is_relay(const struct nl_mesh *m, const struct nl_mesh_addr *a)
{
    for (uint32_t k = 0; k < m->relay.count; k++) if (a->port == m->relay.list[k].port && memcmp(a->ip, m->relay.list[k].ip, 4) == 0) return true;
    return false;
}

static void relay_poll(struct nl_mesh *m, uint64_t now)
{
    struct relay *r = &m->relay;
    if (!r->on) return;
    bool lost = false;
    for (uint32_t i = 0; i < m->count; i++) lost |= missing(m, i) && (m->peers[i].connected || now - m->peers[i].lost < REDIAL_MS);
    if (now - r->asked >= (r->done ? (lost ? RELAY_LOST_MS : RELAY_KEEP_MS) : r->wait)) relay_ask(m, now);
}

static void on_relay(struct nl_mesh *m, const struct nl_mesh_addr *from, const uint8_t *d, uint32_t len, uint8_t kind, uint64_t now)
{
    struct relay *r = &m->relay;
    mesh_relay_peers x;
    if (kind == MESH_RELAY_KIND_CHALLENGE && !r->bound && !r->done && mesh_relay_challenge_check(d, len, m->node.node_id, r->nonce) == MESH_OK) {
        r->a = *from;                                            // the first to answer is the nearest
        r->chosen = true;
        r->heard = now;
        uint8_t bind[MESH_RELAY_BIND_MAX_SIZE];
        uint32_t n = mesh_relay_bind_handover(bind, d, len, m->node.node_id, r->nonce, r->want, r->token_ok ? r->token : NULL);
        r->bound = n > 0;
        if (n) m->c.send(m->c.ctx, &r->a, bind, n);
        return;
    }
    if (kind != MESH_RELAY_KIND_PEERS || !r->bound || memcmp(from->ip, r->a.ip, 4) != 0 || mesh_relay_peers_decode(d, len, r->nonce, &x) != MESH_OK || memcmp(x.peer_id, r->want, MESH_ID_SIZE) != 0) return;
    r->bound = false;
    r->done = true;
    r->answered = r->heard = now;
    static const uint8_t none[MESH_RELAY_TOKEN_SIZE];
    if (memcmp(x.self_token, none, sizeof none) != 0) { memcpy(r->token, x.self_token, sizeof none); r->token_ok = true; }
    if (x.self_family == 4 && (memcmp(r->seen.ip, x.self_ip, 4) != 0 || r->seen.port != x.self_port)) {
        memcpy(r->seen.ip, x.self_ip, 4);
        r->seen.port = x.self_port;
        for (uint32_t i = 0; i < m->count; i++) if (is_connected(&m->links[i])) send_hints(m, i, false, now);
    }
    uint32_t i = 0;
    while (i < m->count && memcmp(m->peers[i].s.id, r->want, MESH_ID_SIZE) != 0) i++;
    if (i == m->count || x.count == 0 || !missing(m, i)) return;
    struct peer *p = &m->peers[i];
    if ((p->dial_at && now - p->dial_at < PAIR_MS && p->last_dial < p->dial_at) || !may_dial(p, now, 1)) return;
    const uint8_t *place = x.candidates[p->tries++ % x.count].circuit_id;
    struct nl_mesh_addr a;
    if (is_connected(&m->links[i]) && route_now(m, i, &a) && memcmp(a.circuit, place, 16) == 0) return;      // the place we use: only slow
    p->dial = r->a;
    p->dial.relayed = true;
    memcpy(p->dial.circuit, place, 16);
    p->dial_at = now;
    dial(m, i, now);
    poll_link(m, i, now);
}

static void take_hints(struct peer *p, const wire_Hints_reader *h, uint64_t now)
{
    wire_Hints_reader_direct_iter it = wire_Hints_reader_direct_begin(h);
    struct gremlin_bytes b;
    p->hints = 0;
    for (size_t k = 0; k < h->direct_count && p->hints < HINTS; k++) {
        wire_Endpoint_reader e;
        if (wire_Hints_reader_direct_next(&it, &b) != GREMLIN_OK) break;
        if (!PB_READ(Endpoint, e, b.data, b.len) || e.ip.len != 4 || e.port == 0 || e.port > 65535) continue;
        if (e.ip.data[0] == 0 || e.ip.data[0] == 127 || e.ip.data[0] >= 224) continue;
        p->hint[p->hints] = (struct nl_mesh_addr){.port = (uint16_t)e.port};
        memcpy(p->hint[p->hints++].ip, e.ip.data, 4);
    }
    p->tries = 0;
    p->next_try = now;
}

// Through the relay now: is there a direct way? Our question also opens our router for the peer's questions.
static void seek_direct(struct nl_mesh *m, uint32_t i, uint64_t now)
{
    struct peer *p = &m->peers[i];
    struct nl_mesh_addr a;
    if (m->c.relay_only || p->hints == 0 || now < p->next_try || !route_now(m, i, &a) || !a.relayed) return;
    p->next_try = now + (p->tries++ < 8 ? 500 : 10000);
    if (mesh_crypto_random(p->nonce, sizeof p->nonce) != MESH_OK) return;
    for (uint32_t k = 0; k < p->hints; k++) {
        uint8_t path[MESH_PATH_MAX_SIZE];
        uint32_t n = route_of(m, &p->hint[k], path);
        if (n) send_sample(m, i, path, n, wire_Channel_CHANNEL_PATH_PING, p->nonce, now);
    }
}

void nl_mesh_addresses(struct nl_mesh *m, const uint8_t local_ip[4], const struct nl_mesh_addr *relay, uint32_t relays, uint64_t now)
{
    struct relay *r = &m->relay;
    bool moved = local_ip && memcmp(m->local_ip, local_ip, 4) != 0;
    if (local_ip) memcpy(m->local_ip, local_ip, 4);
    relays = least(relays, NL_MESH_RELAYS);
    bool known = r->on && relays > 0;                            // the same relays, in any order?
    for (uint32_t k = 0; k < relays; k++) known = known && is_relay(m, &relay[k]);
    if (known) { if (moved) r->asked = now - RELAY_KEEP_MS; }
    else {
        memset(r, 0, sizeof *r);
        for (uint32_t k = 0; k < relays; k++) { r->list[k] = relay[k]; r->list[k].relayed = false; }
        r->count = relays;
        if (relays) { r->on = r->done = true; relay_ask(m, now); }
    }
    if (moved) for (uint32_t i = 0; i < m->count; i++) if (is_connected(&m->links[i])) send_hints(m, i, false, now);
}

// ---- records

static void on_record(struct nl_mesh *m, uint32_t i, const uint8_t *path, uint32_t path_len, const uint8_t *pt, uint32_t len, bool current, uint64_t number, uint64_t now)
{
    struct peer *p = &m->peers[i];
    if (mesh_is_path_sample(pt, len)) {
        wire_PathSample_reader r;
        struct nl_mesh_addr a;
        mesh_path from;
        if (!current || !PB_READ(PathSample, r, pt, len) || r.nonce.len != 16) return;
        if (r.channel == wire_Channel_CHANNEL_PATH_PING) send_sample(m, i, path, path_len, wire_Channel_CHANNEL_PATH_PONG, r.nonce.data, now);
        else if (r.channel == wire_Channel_CHANNEL_PATH_PONG && memcmp(r.nonce.data, p->nonce, 16) == 0 && route_now(m, i, &a) && a.relayed &&
                 mesh_path_decode(path, path_len, &from) == MESH_OK && from.label_len == 0)
            (void)!mesh_link_probe_path(&m->links[i], path, path_len, now);      // a direct way works: move there
        return;
    }
    if (current) { p->last_in = p->used = now; p->pings = 0; }
    wire_Hints_reader h;
    if (PB_READ(Hints, h, pt, len) && h.channel == wire_Channel_CHANNEL_HINTS) {
        if (current && h.direct_count > 0) take_hints(p, &h, now);
        if (current && h.flags & 1 && (p->last_pong == 0 || now - p->last_pong >= 100)) { p->last_pong = now; send_hints(m, i, false, now); }
        return;
    }
    mesh_data x;
    mesh_stream_header s;
    uint32_t at;
    if (mesh_data_decode(pt, len, number, MESH_SESSION_RECORDS, 8192, &x) != MESH_OK || x.count != 1) return;        // streams never use more than one
    const uint8_t *d = pt + x.payload_offset;
    if (mesh_stream_has_protocol(d, x.payload_len) && mesh_stream_header_decode(d, x.payload_len, &s, &at) == MESH_OK)
        on_segment(m, i, &s, d + at, current, m->links[i].session.activated, number, now);
}

void nl_mesh_receive(struct nl_mesh *m, const struct nl_mesh_addr *from, const uint8_t *d, uint32_t len, uint64_t now)
{
    uint8_t path[MESH_PATH_MAX_SIZE], reply[160], event = MESH_LINK_NONE, sid[MESH_SID_SIZE];
    uint32_t path_len, reply_len = 0, n = 0, i = MESH_NO_LINK;
    uint64_t number = 0;
    if (len == 0 || len > MESH_UDP_CAP || from->port == 0 || (path_len = route_of(m, from, path)) == 0) return;
    if (!from->relayed && is_relay(m, from)) {
        uint8_t k = mesh_relay_datagram_kind(d, len);
        struct nl_mesh_addr a = *from;
        uint32_t at, inner;
        if (k == MESH_RELAY_KIND_CHALLENGE || k == MESH_RELAY_KIND_PEERS) on_relay(m, from, d, len, k, now);
        if (k != MESH_RELAY_KIND_FORWARD || mesh_relay_forward_unwrap(d, len, a.circuit, &at, &inner) != MESH_OK) return;
        a.relayed = true;
        nl_mesh_receive(m, &a, d + at, inner, now);
        return;
    }
    if (m->c.relay_only && !from->relayed) return;
    uint8_t kind = mesh_enroll_datagram_kind(d, len);
    if (kind) { on_enroll(m, from, path, path_len, d, len, kind, now); return; }
    bool record = mesh_record_meta(d, len, sid, &number) == MESH_OK;
    if (mesh_hub_receive(&m->node, m->links, m->count, m->pool, POOL, 2, d, len, path, path_len, m->in, sizeof m->in, &n, reply, &reply_len, &event, &i, now) != MESH_OK) return;
    if (i != MESH_NO_LINK && event == MESH_LINK_FLOOR) {         // the counter must be safe before we answer: an old handshake may never work again
        struct peer *p = &m->peers[i];
        uint64_t before = p->s.floor;
        if (m->links[i].floor > before) p->s.floor = m->links[i].floor;
        if (p->stored && !store_peer(m, p)) { p->s.floor = before; end_session(m, i, now); mesh_link_wipe(&m->links[i]); link_init(m, i); return; }
    }
    if (reply_len) send_on(m, path, path_len, reply, reply_len);
    if (i == MESH_NO_LINK) return;
    struct peer *p = &m->peers[i];
    const mesh_session *s = &m->links[i].session;
    bool current = record && s->current < MESH_NO_SLOT && memcmp(sid, s->slot[s->current].sid, MESH_SID_SIZE) == 0;
    if (event == MESH_LINK_CONNECTED) {
        struct nl_mesh_addr a;
        bool move = route_now(m, i, &a) && !a.relayed && (memcmp(a.ip, p->s.addr.ip, 4) != 0 || a.port != p->s.addr.port);
        if (move) { memcpy(p->s.addr.ip, a.ip, 4); p->s.addr.port = a.port; }
        if ((!p->stored || move) && !store_peer(m, p)) {         // not saved: say goodbye, it would be unknown after a restart
            if (mesh_link_close(&m->links[i], 1, m->out, sizeof m->out, &n, now) == MESH_OK) send_on(m, path, path_len, m->out, n);
            end_session(m, i, now);
            return;
        }
        if (!p->connected) { p->sessions++; p->code = -1; }
        p->connected = true;
        p->last_in = p->used = now;
        p->pings = 0;
        p->dial_at = 0;
        p->tries = 0;
        p->next_try = now;
        for (int k = 0; k < (int)m->max_streams; k++) {              // are they still there on the new session?
            struct stream *t = &m->streams[k];
            if (t->used && t->peer == p->serial) { t->confirm = true; t->last_probe = 0; t->probe_wait = 200; }
        }
        poll_link(m, i, now);
        send_hints(m, i, !m->links[i].local_is_a, now);
    } else if (event == MESH_LINK_CLOSED) {
        p->code = n > 0 ? m->in[0] : -1;
        end_session(m, i, now);
    } else if (event == MESH_LINK_DATA) {
        on_record(m, i, path, path_len, m->in, n, current, number, now);
    } else if (event == MESH_LINK_MIGRATED) {                    // a new way: remember it if it is direct
        struct nl_mesh_addr a;
        p->last_in = now;
        p->pings = 0;
        if (route_now(m, i, &a) && !a.relayed && (memcmp(a.ip, p->s.addr.ip, 4) != 0 || a.port != p->s.addr.port)) {
            memcpy(p->s.addr.ip, a.ip, 4);
            p->s.addr.port = a.port;
            store_peer(m, p);
        }
    } else if (current) {
        p->last_in = now;
        p->pings = 0;
    }
    poll_link(m, i, now);
}

bool nl_mesh_poll(struct nl_mesh *m, uint64_t now)
{
    m->blocked = false;
    relay_poll(m, now);
    for (uint32_t i = 0; i < m->count; i++) {
        struct peer *p = &m->peers[i];
        if (!is_connected(&m->links[i]) && !p->stored && now - p->created > PAIR_MS) { remove_peer(m, i--, now); continue; }
        dial(m, i, now);
        poll_link(m, i, now);
        if (is_connected(&m->links[i])) seek_direct(m, i, now);
        if (!is_connected(&m->links[i]) || now - p->last_in < KEEPALIVE_MS || (p->pings > 0 && now - p->last_ping < PING_MS)) continue;
        if (p->pings >= MIN_PINGS && now - p->silent_since >= TIMEOUT_MS) {
            uint32_t n, path_len;
            uint8_t path[MESH_PATH_MAX_SIZE];
            bool ok = mesh_link_route(&m->links[i], path, &path_len) == MESH_OK;
            if (mesh_link_close(&m->links[i], 0, m->out, sizeof m->out, &n, now) == MESH_OK && ok) send_on(m, path, path_len, m->out, n);
            end_session(m, i, now);
            continue;
        }
        if (p->pings++ == 0) p->silent_since = now;
        p->last_ping = now;
        send_hints(m, i, true, now);
    }
    uint32_t busy = 0;
    for (int k = 0; k < (int)m->max_streams; k++) busy += m->streams[k].used;
    bool more = false;
    for (int k = 0; k < (int)m->max_streams && !m->blocked; k++) {
        struct stream *s = &m->streams[k];
        uint32_t i = s->used ? index_of(m, s->peer) : MESH_NO_LINK;
        if (i == MESH_NO_LINK) continue;
        deliver(m, s);
        if (s->used) stream_timers(m, s, i, now);
        if (s->used) more |= stream_send(m, s, i, 32 / busy, now);
    }
    return more && !m->blocked;
}

// ---- start

static uint32_t contact_bytes(const struct nl_mesh *m, uint8_t *out, uint32_t cap)
{
    uint8_t keys[MESH_CONTACT_SIZE + 16];
    wire_ContactKeys k = {0};
    k.verification_key = PB_BYTES(m->pk, MESH_PK_SIZE);
    k.encapsulation_key = PB_BYTES(m->ek, MESH_KEM_PK_SIZE);
    uint32_t n = PB_WRITE(ContactKeys, k, keys, sizeof keys);
    wire_PrivateAddress a = {0};
    a.version = 1;
    a.content = PB_BYTES(keys, n);
    return PB_WRITE(PrivateAddress, a, out, cap);
}

uint32_t nl_mesh_invite(const struct nl_mesh *m, char *out, uint32_t cap)
{
    static const char abc[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    uint8_t b[MESH_CONTACT_SIZE + 32];
    uint32_t n = contact_bytes(m, b, sizeof b), at = 9;
    if (n % 3 != 0 || at + n / 3 * 4 + 1 > cap) return 0;        // the format has a fixed length without padding
    memcpy(out, "ncmesh://", 9);
    for (uint32_t i = 0; i < n; i += 3) {
        uint32_t v = (uint32_t)b[i] << 16 | (uint32_t)b[i + 1] << 8 | b[i + 2];
        for (int k = 18; k >= 0; k -= 6) out[at++] = abc[v >> k & 63];
    }
    out[at] = 0;
    return at;
}

void nl_mesh_keys(const struct nl_mesh *m, const uint8_t **sign, const uint8_t **contact) { *sign = m->pk; *contact = m->ek; }
bool nl_mesh_sign(const struct nl_mesh *m, const uint8_t *d, uint32_t len, uint8_t *sig) { return mesh_crypto_sign(sig, m->seed, d, len) == MESH_OK; }

bool nl_mesh_start(struct nl_mesh *m, const struct nl_mesh_config *cfg, uint64_t now)
{
    if (cfg->peers == 0 || cfg->peers > NL_MESH_PEERS || cfg->streams == 0 || cfg->streams > NL_MESH_STREAMS) return false;
    memset(m, 0, nl_mesh_size(cfg->peers, cfg->streams));
    m->c = *cfg;
    m->max_peers = cfg->peers;
    m->max_streams = cfg->streams;
    m->links = (mesh_link *)((uint8_t *)m + up16(sizeof *m));
    m->peers = (struct peer *)((uint8_t *)m->links + up16(cfg->peers * sizeof(mesh_link)));
    m->streams = (struct stream *)((uint8_t *)m->peers + up16(cfg->peers * sizeof(struct peer)));
    _Static_assert(sizeof(struct saved) <= NL_MESH_SLOT_CAP && sizeof(struct counters) <= NL_MESH_SLOT_CAP, "slot size");
    mesh_seed_derive(m->seed, cfg->root_seed);
    if (mesh_crypto_sign_public_key(m->pk, m->seed) != MESH_OK || mesh_crypto_kem_identity(m->ek, m->dk, cfg->root_seed) != MESH_OK) return false;
    if (mesh_crypto_random(m->boot, sizeof m->boot) != MESH_OK || mesh_crypto_random(m->socket_id, sizeof m->socket_id) != MESH_OK) return false;
    mesh_node_init(&m->node, m->pk, m->boot, 128, 5, 1ull << 50, now);
    mesh_node_set_cookie_limits(&m->node, 256, 1, now);          // the default, 50 000 checks a second, is far more than this chip can do
    mesh_cookie_keys_init(&m->cookies);
    mesh_pool_init(m->pool, POOL);
    uint8_t b[MESH_CONTACT_SIZE + 32], hash[MESH_HASH_SIZE];
    mesh_crypto_hmac_sha384(hash, (const uint8_t *)"mesh-contact-v1", 15, b, contact_bytes(m, b, sizeof b));
    memcpy(m->secret, hash, sizeof m->secret);
    if (!cfg->load(cfg->ctx, NL_MESH_PEERS, &m->old, sizeof m->old) || m->old.magic != MAGIC) memset(&m->old, 0, sizeof m->old);
    for (int slot = 0; slot < (int)m->max_peers; slot++) {
        struct peer *p = &m->peers[m->count];
        *p = (struct peer){.serial = ++m->serial, .slot = slot, .stored = true, .created = now, .last_in = now, .used = now, .lost = now, .syns = 32, .syn_at = now};
        if (!cfg->load(cfg->ctx, slot, &p->s, sizeof p->s) || p->s.magic != MAGIC || p->s.floor == 0) continue;
        bool twice = false;
        for (uint32_t i = 0; i < m->count; i++) twice |= memcmp(m->peers[i].s.id, p->s.id, MESH_ID_SIZE) == 0;
        p->seq = p->s.seq;
        if (!twice && link_init(m, m->count)) m->count++;
    }
    return true;
}

void nl_mesh_stop(struct nl_mesh *m, uint64_t now)
{
    for (uint32_t i = 0; i < m->count; i++) {
        uint32_t n, path_len;
        uint8_t path[MESH_PATH_MAX_SIZE];
        if (is_connected(&m->links[i]) && mesh_link_route(&m->links[i], path, &path_len) == MESH_OK &&
            mesh_link_close(&m->links[i], 1, m->out, sizeof m->out, &n, now) == MESH_OK) send_on(m, path, path_len, m->out, n);
    }
    mesh_crypto_wipe((uint8_t *)m, nl_mesh_size(m->max_peers, m->max_streams));
}
