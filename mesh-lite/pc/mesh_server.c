// The mesh endpoint on a PC, for tests: mesh_server <udp port> <normfs port> <web port> <state folder> [relay ip,ip:port] [own ip to tell peers]. Writes <state folder>/invite.
#include <arpa/inet.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/random.h>
#include "nl_mesh_net.h"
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
int main(int argc, char **argv)
{
    if (argc < 5) return 2;
    dir = argv[4];
    struct nl_mesh_net_config c = {.mesh = {.port = (uint16_t)atoi(argv[1]), .wall_s = (uint64_t)time(NULL), .save = save, .load = load},
                                   .normfs_port = (uint16_t)atoi(argv[2]), .web_port = (uint16_t)atoi(argv[3])};
    if (!load(NULL, 99, c.mesh.root_seed, 32)) { if (getrandom(c.mesh.root_seed, 32, 0) != 32 || !save(NULL, 99, c.mesh.root_seed, 32)) return 1; }
    struct nl_mesh_net *n = aligned_alloc(16, (nl_mesh_net_size() + 15) & ~15u);
    if (!nl_mesh_net_start(n, &c, now_ms())) return fprintf(stderr, "no start\n"), 1;
    if (argc > 5) {
        char ip[80];
        int port;
        uint32_t r[4], k = 0;
        if (sscanf(argv[5], "%79[^:]:%d", ip, &port) != 2) return 2;
        for (char *t = strtok(ip, ","); t && k < 4; t = strtok(NULL, ",")) r[k++] = inet_addr(t);
        nl_mesh_net_addresses(n, argc > 6 ? inet_addr(argv[6]) : 0, r, k, (uint16_t)port);
    }
    static char uri[NL_MESH_INVITE_CAP];
    nl_mesh_invite(nl_mesh_net_mesh(n), uri, sizeof uri);
    char p[300];
    snprintf(p, sizeof p, "%s/invite", dir);
    FILE *f = fopen(p, "w");
    fprintf(f, "%s?direct=127.0.0.1:%s\n", uri, argv[1]);
    fclose(f);
    printf("ready, %u bytes, id ", nl_mesh_net_size());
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
    free(n);
}
