#include "nl_viewer.h"
#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>

#define SILENT_MS 10000                  // the cloud renews an access more often than this
#define RELAY_MS 3000                    // so long to wait for the relay to know us
#define FIRST_MS 30000                   // so long the browser may take to come
#define LONGEST_MS (30 * 60 * 1000)
#define WAIT_MS 10000                    // so long the next browser waits for the place

struct reader { uint8_t b[4 + 128]; uint32_t n; };

static bool varint(const uint8_t *b, uint32_t n, uint32_t *at, uint64_t *v)
{
    *v = 0;
    for (int shift = 0; shift < 64 && *at < n; shift += 7) {
        uint8_t x = b[(*at)++];
        *v |= (uint64_t)(x & 127) << shift;
        if (x < 128) return true;
    }
    return false;
}

// viewer.Lease: field 1 is the browser's id. Other fields may come one day and are passed over.
static bool lease_id(const uint8_t *b, uint32_t n, uint8_t id[48])
{
    static const uint8_t zero[48];
    bool have = false;
    for (uint32_t at = 0; at < n;) {
        uint64_t key, v;
        if (!varint(b, n, &at, &key) || key >> 3 == 0) return false;
        switch (key & 7) {
        case 0: if (!varint(b, n, &at, &v)) return false; continue;
        case 1: v = 8; break;
        case 5: v = 4; break;
        case 2: if (!varint(b, n, &at, &v)) return false; break;
        default: return false;
        }
        if (v > n - at) return false;
        if (key == (1 << 3 | 2)) { have = v == 48; if (have) memcpy(id, b + at, 48); }
        at += (uint32_t)v;
    }
    return have && memcmp(id, zero, 48) != 0;
}

// 1: a whole request, 0: not all here yet, -1: a wrong one, or the cloud has closed
static int read_lease(int fd, struct reader *r, uint8_t id[48])
{
    for (;;) {
        uint32_t len = r->n < 4 ? 0 : (uint32_t)r->b[0] | (uint32_t)r->b[1] << 8 | (uint32_t)r->b[2] << 16 | (uint32_t)r->b[3] << 24;
        if (len > sizeof r->b - 4) return -1;
        if (r->n >= 4 && r->n == 4 + len) {
            r->n = 0;
            return lease_id(r->b + 4, len, id) ? 1 : -1;
        }
        ssize_t k = recv(fd, r->b + r->n, 4 + len - r->n, 0);
        if (k == 0) return -1;
        if (k < 0) return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR ? 0 : -1;
        r->n += (uint32_t)k;
    }
}

static bool ready(int fd, bool to_write, int ms)
{
    fd_set s;
    FD_ZERO(&s);
    FD_SET(fd, &s);
    struct timeval t = {ms / 1000, ms % 1000 * 1000};
    return select(fd + 1, to_write ? NULL : &s, to_write ? &s : NULL, NULL, &t) > 0;
}

static bool send_all(int fd, const uint8_t *d, uint32_t n)
{
    for (int tries = 0; n > 0 && tries < 50;) {
        ssize_t k = send(fd, d, n, MSG_NOSIGNAL);
        if (k > 0) { d += k; n -= (uint32_t)k; continue; }
        if (k == 0 || (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR && errno != ENOMEM)) return false;
        ready(fd, true, 100);
        tries++;
    }
    return n == 0;
}

// viewer.Endpoint { session_address = 1 }, behind its length
static bool send_address(int fd, const struct nl_mesh *m)
{
    static char text[16 + NL_MESH_INVITE_CAP];           // SECRET while the access lasts
    uint32_t n = nl_mesh_invite(m, text + 16, NL_MESH_INVITE_CAP);
    uint8_t head[8], *h = head + 4;
    *h++ = 1 << 3 | 2;
    uint32_t v = n;
    while (v > 127) { *h++ = (uint8_t)(v | 128); v >>= 7; }
    *h++ = (uint8_t)v;
    uint32_t hl = (uint32_t)(h - head), len = hl - 4 + n;
    for (int i = 0; i < 4; i++) head[i] = (uint8_t)(len >> (8 * i));
    memcpy(text + 16 - hl, head, hl);
    bool ok = n > 0 && send_all(fd, (uint8_t *)text + 16 - hl, hl + n);
    memset(text, 0, sizeof text);
    return ok;
}

static uint8_t browser[48];                              // the only one that is let in
static bool only_browser(const uint8_t id[48]) { return memcmp(id, browser, sizeof browser) == 0; }
static bool keep_nothing(void *c, int slot, const void *d, uint32_t n) { (void)c; (void)slot; (void)d; (void)n; return true; }
static bool know_nothing(void *c, int slot, void *d, uint32_t n) { (void)c; (void)slot; (void)d; (void)n; return false; }

static void tell_relays(const struct nl_viewer_config *c, struct nl_mesh_net *net)
{
    uint32_t ip[NL_MESH_RELAYS] = {0};
    uint16_t port = 0;
    uint32_t n = c->relays(ip, &port);
    if (n) nl_mesh_net_addresses(net, 0, ip, n, port);
}

static const char *lease(const struct nl_viewer_config *c, struct nl_mesh_net *net, int fd, int listener, const volatile bool *stop)
{
    struct reader in = {0};
    uint8_t id[48];
    const uint32_t registration = c->registration();
    const uint64_t asked = c->now_ms();
    int k;
    while ((k = read_lease(fd, &in, browser)) == 0) {
        if (*stop || c->now_ms() - asked >= SILENT_MS) return "the cloud asked for nothing";
        ready(fd, false, 100);
    }
    if (k < 0) return "a wrong request";
    struct nl_mesh_net_config nc = {.mesh = {.peers = 1, .streams = c->streams, .relay_only = true, .wall_s = c->wall_s(), .save = keep_nothing, .load = know_nothing,
                                             .allowed = only_browser}, .normfs_port = c->normfs_port, .web_port = c->files_port, .connected = c->connected, .opened = c->opened};
    c->random(nc.mesh.root_seed, sizeof nc.mesh.root_seed);
    bool ok = nl_mesh_net_start(net, &nc, c->now_ms());
    memset(&nc, 0, sizeof nc);
    if (!ok) return "no endpoint for the browser";
    tell_relays(c, net);
    const struct nl_mesh *m = nl_mesh_net_mesh(net);
    // The browser calls at once, and its next call comes seconds later: so first be where it looks for us
    for (uint64_t t = c->now_ms(); !nl_mesh_on_relay(m, c->now_ms()) && c->now_ms() - t < RELAY_MS;) { nl_mesh_net_poll(net, c->now_ms, 10); tell_relays(c, net); }
    const char *why = send_address(fd, m) ? NULL : "the cloud did not take the address";
    uint64_t start = c->now_ms(), until = start + FIRST_MS, renewed = start, next = 0, waits = 0;
    while (!why) {
        nl_mesh_net_poll(net, c->now_ms, 10);
        const uint64_t now = c->now_ms();
        k = read_lease(fd, &in, id);
        if (k < 0) why = "the cloud ended it";
        else if (k == 1) {
            if (memcmp(id, browser, sizeof id) != 0) why = "a request for another browser";
            else if (nl_mesh_connected(m)) until = now + SILENT_MS;
            else if (now >= until) why = "the browser is gone";
            renewed = now;
        } else if (now - renewed >= SILENT_MS) why = "the cloud is silent";
        if (now - start >= LONGEST_MS) why = "30 minutes are over";
        if (*stop || c->registration() != registration) why = "the link with the cloud changed";
        if (why || now < next) continue;
        next = now + 100;
        tell_relays(c, net);
        if (c->watch) c->watch(m);
        if (!ready(listener, false, 0)) waits = 0;
        else if (!waits) waits = now;
        else if (now - waits >= WAIT_MS) {
            int other = accept(listener, NULL, NULL);
            if (other >= 0) close(other);
            waits = 0;
        }
    }
    nl_mesh_net_stop(net, c->now_ms());
    if (c->watch) c->watch(NULL);
    return why;
}

uint32_t nl_viewer_size(uint32_t streams) { return nl_mesh_net_size(1, streams); }

bool nl_viewer_serve(const struct nl_viewer_config *c, void *mem, const volatile bool *stop)
{
    int l = socket(AF_INET, SOCK_STREAM, 0), one = 1;
    if (l < 0) return false;
    setsockopt(l, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons(c->port), .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    if (bind(l, (struct sockaddr *)&a, sizeof a) != 0 || listen(l, 2) != 0) { close(l); return false; }
    fcntl(l, F_SETFL, fcntl(l, F_GETFL, 0) | O_NONBLOCK);
    while (!*stop) {
        if (!ready(l, false, 500)) continue;
        int fd = accept(l, NULL, NULL);
        if (fd < 0) continue;
        fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
        const uint64_t since = c->now_ms();
        const char *why = lease(c, mem, fd, l, stop);
        close(fd);
        memset(browser, 0, sizeof browser);
        if (c->said) c->said(why, (uint32_t)((c->now_ms() - since) / 1000));
    }
    close(l);
    return true;
}
