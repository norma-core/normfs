// The lite NormFS on a PC, for tests: lite_server <tcp port> <web port> <instance id, 64 hex> [web root] [page size] [pages] [data folder] [file size] [files]
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "crc32c_soft.h"
#include "nl_disk.h"
#include "nl_net.h"

static bool sometimes(void *a) { static unsigned n; (void)a; return ++n % 50 != 0; }     // as if another task were writing now
static uint64_t stamp(clockid_t c) { struct timespec t; clock_gettime(c, &t); return (uint64_t)t.tv_sec * 1000000000u + (uint64_t)t.tv_nsec; }
static uint64_t wall(void) { return stamp(CLOCK_REALTIME); }
static uint64_t mono(void) { return stamp(CLOCK_BOOTTIME); }

static uint64_t mono_ms(void) { return mono() / 1000000; }
static volatile sig_atomic_t stop;
static void on_stop(int s) { (void)s; stop = 1; }

int main(int argc, char **argv)
{
    if (argc < 4 || strlen(argv[3]) != 64) return fprintf(stderr, "usage\n"), 2;
    uint8_t id[32];
    for (int i = 0; i < 32; i++) { unsigned v; if (sscanf(argv[3] + 2 * i, "%2x", &v) != 1) return 2; id[i] = (uint8_t)v; }
    crc32c_soft_init();
    struct nl_rule rules[] = {{"", argc > 5 ? (uint32_t)atoi(argv[5]) : 262144, argc > 6 ? (uint32_t)atoi(argv[6]) : 4,
                               argc > 8 ? (uint32_t)atoi(argv[8]) : 1 << 20, argc > 7 ? argc > 9 ? (uint32_t)atoi(argv[9]) : 1000000 : 0}};
    size_t len = (size_t)rules[0].page_size * rules[0].pages * NL_QUEUES;
    static struct nl_store s;
    nl_store_init(&s, malloc(len), len, rules, 1, id);
    static struct nl_disk disk;
    if (argc > 7) nl_disk_init(&disk, &(struct nl_disk_config){.root = argv[7], .io = aligned_alloc(512, 16384), .io_cap = 16384, .step_ms = 1, .sync_ms = 200, .mono_ms = mono_ms, .try_lock = sometimes}, &s);
    static const struct nl_clock clock = {wall, mono};
    struct nl_net_config cfg = {.tcp_port = (uint16_t)atoi(argv[1]), .web_port = (uint16_t)atoi(argv[2]), .rx_cap = 1 << 20,
                                .tx_cap = rules[0].page_size + 64, .web_root = argc > 4 && argv[4][0] ? argv[4] : NULL, .clock = &clock};
    void *mem = malloc(nl_net_size(&cfg));
    struct nl_net *n = nl_net_start(mem, &cfg, &s);
    if (!n) return fprintf(stderr, "port taken\n"), 1;
    printf("ready, session %zu bytes, network %zu bytes\n", sizeof(struct nl_conn), nl_net_size(&cfg));
    fflush(stdout);
    signal(SIGTERM, on_stop);
    for (bool more = false; !stop;) {
        nl_net_poll(n, more ? 0 : 5);
        more = nl_disk_step(&s);
    }
    nl_disk_sync(&s);
    if (argc > 7) fprintf(stderr, "disk: %llu bytes, %llu lost, %u errors\n", (unsigned long long)disk.written, (unsigned long long)disk.lost, disk.errors);
    free(mem);
    return 0;
}
