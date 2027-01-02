// Asks a relay who is there: relay_probe <ip> <port> <zero | random | file with an invite>. Shows each answer.
#include <arpa/inet.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include "mesh/crypto.h"
#include "mesh/mesh.h"
#include "nl_cover.h"
static double ms(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return (double)t.tv_sec * 1000 + (double)t.tv_nsec / 1e6; }
int main(int c, char **v)
{
    static struct nl_cover cover;
    uint8_t id[48], want[48] = {0}, nonce[16], out[2 * NL_COVER_CAP], pkt[1300], in[1500], bind_[MESH_RELAY_BIND_MAX_SIZE], hello[MESH_RELAY_HELLO_SIZE];
    if (c < 4) return 2;
    (void)!mesh_crypto_random(id, 48);
    if (strcmp(v[3], "random") == 0) (void)!mesh_crypto_random(want, 48);
    else if (strcmp(v[3], "zero") != 0) for (int i = 0; i < 48; i++) { unsigned x; sscanf(v[3] + 2 * i, "%2x", &x); want[i] = (uint8_t)x; }
    struct nl_mesh_addr a = {.port = (uint16_t)atoi(v[2])};
    struct sockaddr_in s = {.sin_family = AF_INET, .sin_port = htons(a.port)};
    inet_aton(v[1], &s.sin_addr);
    memcpy(a.ip, &s.sin_addr, 4);
    int f = socket(AF_INET, SOCK_DGRAM, 0);
    struct timeval t = {2, 0};
    setsockopt(f, SOL_SOCKET, SO_RCVTIMEO, &t, sizeof t);
    for (int turn = 0; turn < 3; turn++) {
        uint32_t one, two, n;
        (void)!mesh_crypto_random(nonce, 16);
        mesh_relay_hello_encode(hello, id, nonce);
        nl_cover_out(&cover, &a, hello, sizeof hello, out, &one, &two, 1);
        double t0 = ms();
        sendto(f, out, one, 0, (struct sockaddr *)&s, sizeof s);
        for (;;) {
            ssize_t r = recv(f, in, sizeof in, 0);
            if (r <= 0) { printf("  no answer\n"); break; }
            if (nl_cover_in(&cover, &a, in, (uint32_t)r, pkt, &n, 1) != NL_COVER_PACKET) { printf("  %.0f ms: %zd bytes, no packet\n", ms() - t0, r); continue; }
            int k = mesh_relay_datagram_kind(pkt, n);
            printf("  %.0f ms: kind %d, %u bytes", ms() - t0, k, n);
            if (k == MESH_RELAY_KIND_CHALLENGE) {
                uint32_t b = mesh_relay_bind_handover(bind_, pkt, n, id, nonce, want, NULL);
                printf(", bind of %u bytes sent\n", b);
                nl_cover_out(&cover, &a, bind_, b, out, &one, &two, 1);
                sendto(f, out, one, 0, (struct sockaddr *)&s, sizeof s);
            } else if (k == MESH_RELAY_KIND_PEERS) {
                mesh_relay_peers x;
                bool ok = mesh_relay_peers_decode(pkt, n, nonce, &x) == MESH_OK;
                printf(", %s, %d places of the peer\n", ok ? "right" : "WRONG", ok ? x.count : -1);
                break;
            } else printf("\n");
        }
    }
}
