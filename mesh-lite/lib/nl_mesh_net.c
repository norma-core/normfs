#include "nl_mesh_net.h"
#include "nl_cover.h"
#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <unistd.h>

struct nl_mesh_net {
    struct nl_mesh_net_config c;
    int udp, tcp[NL_MESH_STREAMS];       // -1: none
    bool full[NL_MESH_STREAMS];          // the local side takes no more now
    bool ended[NL_MESH_STREAMS];         // the local side sends no more
    bool finish[NL_MESH_STREAMS];        // the peer sends no more: tell the local side once it is connected
    uint64_t dial[NL_MESH_STREAMS];      // connecting to the local side since then; 0: connected
    uint64_t now;                        // the time of this round
    struct wanted { uint32_t local_ip, relay_ip[NL_MESH_RELAYS], relays, relay_port; } wanted;
    _Atomic bool changed;                // `wanted` belongs to the mesh task while this is set, to the other one while it is not
    struct nl_cover cover;
    uint8_t in[1500], packet[MESH_UDP_CAP + 16], out[2 * NL_COVER_CAP], buf[8 * 984];
    _Alignas(16) uint8_t mesh[];
};
uint32_t nl_mesh_net_size(uint32_t peers, uint32_t streams) { return ((uint32_t)sizeof(struct nl_mesh_net) + nl_mesh_size(peers, streams) + 15) & ~15u; }
struct nl_mesh *nl_mesh_net_mesh(struct nl_mesh_net *n) { return (struct nl_mesh *)n->mesh; }

void nl_mesh_net_addresses(struct nl_mesh_net *n, uint32_t local_ip, const uint32_t *relay_ip, uint32_t relays, uint16_t relay_port)
{
    struct wanted w = {.local_ip = local_ip, .relays = relays < NL_MESH_RELAYS ? relays : NL_MESH_RELAYS, .relay_port = relay_port};
    if (n->changed) return;                                      // the last one was not taken yet: next time
    for (uint32_t k = 0; k < w.relays; k++) w.relay_ip[k] = relay_ip[k];
    if (memcmp(&w, &n->wanted, sizeof w) == 0) return;
    n->wanted = w;
    n->changed = true;
}

static bool on_send(void *ctx, const struct nl_mesh_addr *to, const uint8_t *d, uint32_t len)
{
    struct nl_mesh_net *n = ctx;
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons(to->port)};
    memcpy(&a.sin_addr, to->ip, 4);
    uint32_t one, two;
    nl_cover_out(&n->cover, to, d, len, n->out, &one, &two, n->now);
    ssize_t r = sendto(n->udp, n->out, one, 0, (struct sockaddr *)&a, sizeof a);
    if (r >= 0 && two) r = sendto(n->udp, n->out + one, two, 0, (struct sockaddr *)&a, sizeof a);
    return r >= 0 || (errno != ENOMEM && errno != EAGAIN && errno != ENOBUFS);       // another error: as good as lost on the way
}
static bool on_save(void *ctx, int slot, const void *d, uint32_t len) { struct nl_mesh_net *n = ctx; return n->c.mesh.save(n->c.mesh.ctx, slot, d, len); }
static bool on_load(void *ctx, int slot, void *d, uint32_t len) { struct nl_mesh_net *n = ctx; return n->c.mesh.load(n->c.mesh.ctx, slot, d, len); }

static bool on_open(void *ctx, int k, uint16_t port)
{
    struct nl_mesh_net *n = ctx;
    uint8_t id[48];
    uint64_t stream = nl_mesh_stream(nl_mesh_net_mesh(n), k, id);
    uint16_t to = port == 1 ? n->c.normfs_port : port == 2 ? n->c.web_port : port == 3 && n->c.viewer_allowed && n->c.viewer_allowed(id) ? n->c.viewer_port : 0;
    int s = to ? socket(AF_INET, SOCK_STREAM, 0) : -1, one = 1;
    if (s < 0) return false;
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons(to), .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    fcntl(s, F_SETFL, fcntl(s, F_GETFL, 0) | O_NONBLOCK);        // a local side that does not answer must not stop the mesh
    setsockopt(s, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    if (connect(s, (struct sockaddr *)&a, sizeof a) != 0 && errno != EINPROGRESS) { close(s); return false; }
    socklen_t al = sizeof a;
    if (n->c.opened && port != 3 && getsockname(s, (struct sockaddr *)&a, &al) == 0) n->c.opened(nl_mesh_net_mesh(n), ntohs(a.sin_port), port, id, stream);
    n->tcp[k] = s;
    n->full[k] = n->ended[k] = n->finish[k] = false;
    n->dial[k] = n->now ? n->now : 1;
    return true;
}

static uint32_t on_recv(void *ctx, int k, const uint8_t *d, uint32_t len)
{
    struct nl_mesh_net *n = ctx;
    if (n->dial[k]) return 0;
    ssize_t r = send(n->tcp[k], d, len, MSG_NOSIGNAL);
    if (r < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != ENOMEM) return len;         // broken: the read side will see it and end the stream
    n->full[k] = r < (ssize_t)len;
    return r < 0 ? 0 : (uint32_t)r;
}
static void on_finished(void *ctx, int k) { struct nl_mesh_net *n = ctx; if (n->dial[k]) n->finish[k] = true; else shutdown(n->tcp[k], SHUT_WR); }
static void on_closed(void *ctx, int k) { struct nl_mesh_net *n = ctx; close(n->tcp[k]); n->tcp[k] = -1; }

bool nl_mesh_net_start(struct nl_mesh_net *n, const struct nl_mesh_net_config *cfg, uint64_t now)
{
    memset(n, 0, sizeof *n);
    n->c = *cfg;
    n->now = now;
    for (int k = 0; k < NL_MESH_STREAMS; k++) n->tcp[k] = -1;
    n->udp = socket(AF_INET, SOCK_DGRAM, 0);
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons(cfg->mesh.port), .sin_addr.s_addr = htonl(INADDR_ANY)};
    socklen_t al = sizeof a;
    if (n->udp < 0) return false;
    if (bind(n->udp, (struct sockaddr *)&a, sizeof a) != 0 || getsockname(n->udp, (struct sockaddr *)&a, &al) != 0) { close(n->udp); return false; }
    fcntl(n->udp, F_SETFL, fcntl(n->udp, F_GETFL, 0) | O_NONBLOCK);
    struct nl_mesh_config c = cfg->mesh;
    c.ctx = n;
    c.port = ntohs(a.sin_port);                                  // 0 was asked for: any free one
    c.send = on_send;
    c.save = on_save;
    c.load = on_load;
    c.open = on_open;
    c.recv = on_recv;
    c.finished = on_finished;
    c.closed = on_closed;
    if (nl_mesh_start(nl_mesh_net_mesh(n), &c, now)) return true;
    close(n->udp);
    return false;
}

void nl_mesh_net_stop(struct nl_mesh_net *n, uint64_t now)
{
    n->now = now;
    for (int k = 0; k < NL_MESH_STREAMS; k++) if (n->tcp[k] >= 0) close(n->tcp[k]);
    nl_mesh_stop(nl_mesh_net_mesh(n), now);
    close(n->udp);
    memset(n, 0, sizeof *n);
}

void nl_mesh_net_poll(struct nl_mesh_net *n, uint64_t (*now_ms)(void), int wait_ms)
{
    struct nl_mesh *m = nl_mesh_net_mesh(n);
    fd_set r, w;
    FD_ZERO(&r);
    FD_ZERO(&w);
    FD_SET(n->udp, &r);
    int top = n->udp;
    for (int k = 0; k < NL_MESH_STREAMS; k++) {
        int s = n->tcp[k];
        if (s < 0) continue;
        if (!n->dial[k] && !n->ended[k] && nl_mesh_space(m, k) >= 984) FD_SET(s, &r);
        if (n->dial[k] || n->full[k]) FD_SET(s, &w);
        if (s > top) top = s;
    }
    struct timeval t = {0, wait_ms * 1000};
    int any = select(top + 1, &r, &w, NULL, &t);
    n->now = now_ms();
    if (n->changed) {
        struct nl_mesh_addr a[NL_MESH_RELAYS] = {0};
        for (uint32_t k = 0; k < n->wanted.relays; k++) { memcpy(a[k].ip, &n->wanted.relay_ip[k], 4); a[k].port = (uint16_t)n->wanted.relay_port; }
        nl_mesh_addresses(m, (const uint8_t *)&n->wanted.local_ip, a, n->wanted.relays, n->now);
        n->changed = false;
    }
    for (int k = 0; k < NL_MESH_STREAMS; k++) {
        int s = n->tcp[k], bad = 0;
        socklen_t bl = sizeof bad;
        if (s < 0 || !n->dial[k]) continue;
        if (any > 0 && FD_ISSET(s, &w)) {
            if (getsockopt(s, SOL_SOCKET, SO_ERROR, &bad, &bl) == 0 && bad == 0) {
                n->dial[k] = 0;
                if (n->c.connected) n->c.connected(s);
                if (n->finish[k]) shutdown(s, SHUT_WR);
                continue;
            }
        } else if (n->now - n->dial[k] < 5000) continue;
        nl_mesh_abort(m, k, n->now);
        close(s);
        n->tcp[k] = -1;
    }
    if (any > 0) {
        if (FD_ISSET(n->udp, &r)) {
            for (int i = 0; i < 32; i++) {
                struct sockaddr_in a;
                socklen_t al = sizeof a;
                ssize_t len = recvfrom(n->udp, n->in, sizeof n->in, 0, (struct sockaddr *)&a, &al);
                if (len <= 0) break;
                struct nl_mesh_addr from = {.port = ntohs(a.sin_port)};
                memcpy(from.ip, &a.sin_addr, 4);
                uint32_t pl;
                enum nl_cover_kind k = nl_cover_in(&n->cover, &from, n->in, (uint32_t)len, n->packet, &pl, n->now);
                if (k == NL_COVER_ANSWER) sendto(n->udp, n->packet, pl, 0, (struct sockaddr *)&a, sizeof a);
                if (k != NL_COVER_PACKET) continue;
                nl_mesh_receive(m, &from, n->packet, pl, n->now);
                n->now = now_ms();                               // a handshake step takes up to a second here
            }
        }
        for (int k = 0; k < NL_MESH_STREAMS; k++) {
            int s = n->tcp[k];
            if (s < 0 || !FD_ISSET(s, &r)) continue;             // a stream opened just now is not in the set, or reads nothing: no harm
            uint32_t room = nl_mesh_space(m, k);
            if (room == 0) continue;
            ssize_t len = recv(s, n->buf, room < sizeof n->buf ? room : sizeof n->buf, 0);
            if (len > 0) nl_mesh_write(m, k, n->buf, (uint32_t)len);
            else if (len == 0) { n->ended[k] = true; nl_mesh_finish(m, k); }
            else if (errno != EAGAIN && errno != EWOULDBLOCK) { nl_mesh_abort(m, k, n->now); close(s); n->tcp[k] = -1; }
        }
    }
    for (int i = 0; i < 8 && nl_mesh_poll(m, n->now); i++) n->now = now_ms();
}
