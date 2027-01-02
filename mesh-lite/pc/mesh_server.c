// The mesh endpoint on a PC, for tests: mesh_server <udp port> <normfs port> <web port> <state folder> [relay ip,ip:port] [own ip to tell peers]. Writes <state folder>/invite.
// VIEWER=<id of the cloud, hex> VIEWER_PORT=<local port> VIEWER_FILES=<port for the browser's files>: mesh port 3 too. SIGUSR1: as if the link with the cloud had changed.
#include <arpa/inet.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/random.h>
#include <unistd.h>
#include <pthread.h>
#include "nl_viewer.h"
static uint64_t now_ms(void)              // begins at 0, as on the board
{
    static uint64_t first;
    struct timespec t;
    clock_gettime(CLOCK_BOOTTIME, &t);
    uint64_t n = (uint64_t)t.tv_sec * 1000 + (uint64_t)t.tv_nsec / 1000000;
    if (!first) first = n;
    return n - first;
}
static const char *dir;
static FILE *file(int slot, const char *mode) { char p[300]; snprintf(p, sizeof p, "%s/slot%d", dir, slot); return fopen(p, mode); }
static bool save(void *c, int slot, const void *d, uint32_t n) { (void)c; FILE *f = file(slot, "wb"); if (!f) return false; bool ok = fwrite(d, 1, n, f) == n; return fclose(f) == 0 && ok; }
static bool load(void *c, int slot, void *d, uint32_t n) { (void)c; FILE *f = file(slot, "rb"); if (!f) return false; bool ok = fread(d, 1, n, f) == n; fclose(f); return ok; }
static volatile sig_atomic_t stop;
static void on_stop(int s) { (void)s; stop = 1; }
// SLOW=<ms>: our side of a handshake takes this much longer in each of its two long steps, as on a small board
#define SLOW(name, args, call) mesh_status __real_##name args; mesh_status __wrap_##name args; \
    mesh_status __wrap_##name args { if (getenv("SLOW")) usleep(1000 * (unsigned)atoi(getenv("SLOW"))); return __real_##name call; }
SLOW(mesh_initiator_start, (mesh_initiator *h, const mesh_pair *p, const uint8_t *seed, uint64_t seq), (h, p, seed, seq))
SLOW(mesh_initiator_m2, (mesh_initiator *h, const uint8_t *seed, const uint8_t *pk, const uint8_t *m2, uint32_t len), (h, seed, pk, m2, len))
static uint8_t cloud[48];
static uint32_t relay[4], relays;
static uint16_t relay_port;
static volatile bool over;
static volatile uint32_t link_no = 1;
static void on_link(int s) { (void)s; link_no++; }
static bool is_cloud(const uint8_t id[48]) { return memcmp(id, cloud, 48) == 0; }
static uint64_t wall(void) { return (uint64_t)time(NULL); }
static void rnd(uint8_t *d, size_t n) { if (getrandom(d, n, 0) != (ssize_t)n) abort(); }
static uint32_t number(void) { return link_no; }
static uint32_t where(uint32_t ip[NL_MESH_RELAYS], uint16_t *port) { memcpy(ip, relay, sizeof relay); *port = relay_port; return relays; }
static void said(const char *what, uint32_t s) { printf("access ended after %u s: %s\n", s, what); fflush(stdout); }
static void *viewer(void *a)
{
    const struct nl_viewer_config *c = a;
    void *mem = aligned_alloc(16, nl_viewer_size(c->streams));
    if (!nl_viewer_serve(c, mem, &over)) fprintf(stderr, "no place for the viewer\n");
    free(mem);
    return NULL;
}
int main(int argc, char **argv)
{
    if (argc < 5) return 2;
    dir = argv[4];
    struct nl_mesh_net_config c = {.mesh = {.port = (uint16_t)atoi(argv[1]), .peers = NL_MESH_PEERS, .streams = NL_MESH_STREAMS, .wall_s = (uint64_t)time(NULL), .save = save, .load = load},
                                   .normfs_port = (uint16_t)atoi(argv[2]), .web_port = (uint16_t)atoi(argv[3])};
    if (!load(NULL, 99, c.mesh.root_seed, 32)) { if (getrandom(c.mesh.root_seed, 32, 0) != 32 || !save(NULL, 99, c.mesh.root_seed, 32)) return 1; }
    const uint32_t size = nl_mesh_net_size(NL_MESH_PEERS, NL_MESH_STREAMS);
    struct nl_mesh_net *n = aligned_alloc(16, size);
    static struct nl_viewer_config vc;
    pthread_t vt;
    if (getenv("VIEWER")) {
        for (int i = 0; i < 48; i++) { unsigned v; if (sscanf(getenv("VIEWER") + 2 * i, "%2x", &v) != 1) return 2; cloud[i] = (uint8_t)v; }
        c.viewer_port = (uint16_t)atoi(getenv("VIEWER_PORT"));
        c.viewer_allowed = is_cloud;
        vc = (struct nl_viewer_config){.port = c.viewer_port, .normfs_port = c.normfs_port, .files_port = (uint16_t)atoi(getenv("VIEWER_FILES")), .streams = 4, .now_ms = now_ms,
                                       .wall_s = wall, .random = rnd, .registration = number, .relays = where, .said = said};
        signal(SIGUSR1, on_link);
    }
    if (!nl_mesh_net_start(n, &c, now_ms())) return fprintf(stderr, "no start\n"), 1;
    if (argc > 5) {
        char ip[80];
        int port;
        uint32_t *r = relay, k = 0;
        if (sscanf(argv[5], "%79[^:]:%d", ip, &port) != 2) return 2;
        for (char *t = strtok(ip, ","); t && k < 4; t = strtok(NULL, ",")) r[k++] = inet_addr(t);
        relays = k;
        relay_port = (uint16_t)port;
        nl_mesh_net_addresses(n, argc > 6 ? inet_addr(argv[6]) : 0, r, k, (uint16_t)port);
    }
    if (vc.port) pthread_create(&vt, NULL, viewer, &vc);
    static char uri[NL_MESH_INVITE_CAP];
    nl_mesh_invite(nl_mesh_net_mesh(n), uri, sizeof uri);
    char p[300];
    snprintf(p, sizeof p, "%s/invite", dir);
    FILE *f = fopen(p, "w");
    fprintf(f, "%s?direct=127.0.0.1:%s\n", uri, argv[1]);
    fclose(f);
    printf("ready, %u bytes, id ", size);
    for (int i = 0; i < 48; i++) printf("%02x", nl_mesh_id(nl_mesh_net_mesh(n))[i]);
    printf("\n");
    fflush(stdout);
    signal(SIGTERM, on_stop);
    int was = -1;
    while (!stop) {
        nl_mesh_net_poll(n, now_ms, 5);
        const struct nl_mesh *m = nl_mesh_net_mesh(n);
        int is = nl_mesh_connected(m) * 100 + nl_mesh_relayed(m) * 10 + nl_mesh_on_relay(m, now_ms());
        if (is != was) { printf("%.1f s: %d connected, %d of them by relay, %s\n", (double)now_ms() / 1000, is / 100, is / 10 % 10, is % 10 ? "on the relay" : "not on a relay"); fflush(stdout); }
        was = is;
    }
    over = true;
    if (vc.port) pthread_join(vt, NULL);
    nl_mesh_net_stop(n, now_ms());
    free(n);
}
