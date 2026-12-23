// A mesh relay for tests, made from ncmesh's own relay core: mesh_relay <udp port>. No limits, one socket. DELAY=<ms>: everything waits here this long.
#include <arpa/inet.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#include "mesh/crypto.h"
#include "nl_cover.h"
static uint64_t now_ms(void) { struct timespec t; clock_gettime(CLOCK_BOOTTIME, &t); return (uint64_t)t.tv_sec * 1000 + (uint64_t)t.tv_nsec / 1000000; }

#define HELD 8192                        // datagrams that wait
static struct held { uint64_t due; struct sockaddr_in a; ssize_t n; uint8_t d[1500]; } held[HELD];
static ssize_t take(int s, uint64_t delay, uint8_t *in, struct sockaddr_in *a)
{
    static uint32_t first, end;
    for (;;) {
        uint64_t now = now_ms();
        if (first != end && held[first % HELD].due <= now) {
            struct held *h = &held[first++ % HELD];
            memcpy(in, h->d, (size_t)h->n);
            *a = h->a;
            return h->n;
        }
        struct pollfd p = {.fd = s, .events = POLLIN};
        if (poll(&p, 1, first == end ? -1 : (int)(held[first % HELD].due - now)) <= 0) continue;
        struct held *h = &held[end % HELD];
        socklen_t al = sizeof h->a;
        h->n = recvfrom(s, h->d, sizeof h->d, 0, (struct sockaddr *)&h->a, &al);
        h->due = now_ms() + delay;
        if (h->n > 0 && end - first < HELD - 1) end++;
    }
}
int main(int argc, char **argv)
{
    static mesh_relay r;
    static mesh_relay_slot slots[64];
    static struct nl_cover cover;
    static uint8_t in[1500], pkt[MESH_UDP_CAP + 16], out[MESH_UDP_CAP], wire[2 * NL_COVER_CAP];
    uint8_t boot[MESH_BOOT_ID_SIZE], sid[16] = {1}, zero[16] = {0};
    if (argc < 2 || mesh_crypto_random(boot, sizeof boot) != MESH_OK) return 2;
    mesh_relay_init(&r, boot, 1000, 1, now_ms());
    mesh_relay_slots_init(slots, 64);
    int s = socket(AF_INET, SOCK_DGRAM, 0), big = 4 << 20;
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons((uint16_t)atoi(argv[1]))};
    setsockopt(s, SOL_SOCKET, SO_RCVBUF, &big, sizeof big);
    if (bind(s, (struct sockaddr *)&a, sizeof a) != 0) return perror("bind"), 1;
    const uint64_t delay = getenv("DELAY") ? (uint64_t)atoi(getenv("DELAY")) : 0;
    printf("relay ready\n");
    fflush(stdout);
    for (;;) {
        ssize_t n = take(s, delay, in, &a);
        uint64_t now = now_ms();
        struct nl_mesh_addr from = {.port = ntohs(a.sin_port)};
        memcpy(from.ip, &a.sin_addr, 4);
        uint32_t pl, one, two, ol = 0, pathLen = 0, dstLen = 0;
        enum nl_cover_kind k = nl_cover_in(&cover, &from, in, (uint32_t)n, pkt, &pl, now);
        if (k == NL_COVER_ANSWER) sendto(s, pkt, pl, 0, (struct sockaddr *)&a, sizeof a);
        if (k != NL_COVER_PACKET) continue;
        uint8_t path[MESH_PATH_MAX_SIZE], dst[MESH_PATH_MAX_SIZE], remote[16] = {0};
        memcpy(remote, from.ip, 4);
        if (mesh_path_encode(path, &pathLen, sid, 1, 4, zero, 1, remote, from.port, zero, 0) != MESH_OK) continue;
        if (mesh_relay_receive(&r, slots, 64, 32, pkt, pl, path, pathLen, out, &ol, dst, &dstLen, now) != MESH_OK) continue;
        mesh_path to;
        if (mesh_path_decode(dst, dstLen, &to) != MESH_OK) continue;
        struct sockaddr_in b = {.sin_family = AF_INET, .sin_port = htons(to.remote_port)};
        memcpy(&b.sin_addr, to.remote, 4);
        struct nl_mesh_addr t = {.port = to.remote_port};
        memcpy(t.ip, to.remote, 4);
        nl_cover_out(&cover, &t, out, ol, wire, &one, &two, now);
        sendto(s, wire, one, 0, (struct sockaddr *)&b, sizeof b);
        if (two) sendto(s, wire + one, two, 0, (struct sockaddr *)&b, sizeof b);
    }
}
