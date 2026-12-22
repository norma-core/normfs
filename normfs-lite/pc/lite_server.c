// The lite NormFS on a PC, for tests: lite_server <tcp port> <web port> <instance id, 64 hex> [web root] [page size] [pages]
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "crc32c_soft.h"
#include "nl_net.h"

static uint64_t stamp(clockid_t c) { struct timespec t; clock_gettime(c, &t); return (uint64_t)t.tv_sec * 1000000000u + (uint64_t)t.tv_nsec; }
static uint64_t wall(void) { return stamp(CLOCK_REALTIME); }
static uint64_t mono(void) { return stamp(CLOCK_BOOTTIME); }

int main(int argc, char **argv)
{
    if (argc < 4 || strlen(argv[3]) != 64) return fprintf(stderr, "usage\n"), 2;
    uint8_t id[32];
    for (int i = 0; i < 32; i++) { unsigned v; if (sscanf(argv[3] + 2 * i, "%2x", &v) != 1) return 2; id[i] = (uint8_t)v; }
    crc32c_soft_init();
    struct nl_rule rules[] = {{"", argc > 5 ? (uint32_t)atoi(argv[5]) : 262144, argc > 6 ? (uint32_t)atoi(argv[6]) : 4}};
    size_t len = (size_t)rules[0].page_size * rules[0].pages * NL_QUEUES;
    static struct nl_store s;
    nl_store_init(&s, malloc(len), len, rules, 1, id);
    static const struct nl_clock clock = {wall, mono};
    struct nl_net_config cfg = {.tcp_port = (uint16_t)atoi(argv[1]), .web_port = (uint16_t)atoi(argv[2]), .rx_cap = 1 << 20,
                                .tx_cap = rules[0].page_size + 64, .web_root = argc > 4 && argv[4][0] ? argv[4] : NULL, .clock = &clock};
    struct nl_net *n = nl_net_start(malloc(nl_net_size(&cfg)), &cfg, &s);
    if (!n) return fprintf(stderr, "port taken\n"), 1;
    printf("ready, session %zu bytes, network %zu bytes\n", sizeof(struct nl_conn), nl_net_size(&cfg));
    fflush(stdout);
    for (;;) nl_net_poll(n, 5);
}
