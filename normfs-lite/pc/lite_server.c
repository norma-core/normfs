// The lite NormFS on a PC, for tests: lite_server <tcp port> <web port> <instance id, 64 hex> [web root] [page size] [pages] [data folder] [file size] [files]
// The limit of a queue is file size times files. Environment: ROOM=<bytes> and KEEP=<bytes>: a card of this size, and how much of it stays free.
#include <ftw.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include "crc32c_soft.h"
#include "nl_disk.h"
#include "nl_net.h"

int nl_mldsa_keypair_internal(uint8_t *pk, uint8_t *sk, const uint8_t *seed);
int nl_mldsa_signature_extmu(uint8_t *sig, const uint8_t *mu, const uint8_t *sk);
int randombytes(uint8_t *out, size_t n) { return getentropy(out, n > 256 ? 256 : n); }   // ML-DSA asks for 32
static int sign(void *sk, const uint8_t *mu, uint8_t *sig)               // as if another task did it
{
    static int n;
    if (!getenv("FAST") && ++n % 3) return 0;
    return nl_mldsa_signature_extmu(sig, mu, sk) == 0 ? 1 : -1;
}

static bool sometimes(void *a) { static unsigned n; (void)a; return ++n % 50 != 0; }     // as if another task were writing now
static uint64_t stamp(clockid_t c) { struct timespec t; clock_gettime(c, &t); return (uint64_t)t.tv_sec * 1000000000u + (uint64_t)t.tv_nsec; }
static uint64_t wall(void) { return stamp(CLOCK_REALTIME); }
static uint64_t mono(void) { return stamp(CLOCK_BOOTTIME); }

static uint64_t mono_ms(void) { return mono() / 1000000; }
static uint64_t used;
static int add(const char *p, const struct stat *st, int kind, struct FTW *f) { (void)p; (void)f; if (kind == FTW_F) used += (uint64_t)st->st_size; return 0; }
static const char *folder;
static uint64_t space(void)
{
    used = 0;
    nftw(folder, add, 8, 0);
    uint64_t room = strtoull(getenv("ROOM"), NULL, 10);
    return used < room ? room - used : 0;
}
static volatile sig_atomic_t stop;
static void on_stop(int s) { (void)s; stop = 1; }

int main(int argc, char **argv)
{
    if (argc < 4 || strlen(argv[3]) != 64) return fprintf(stderr, "usage\n"), 2;
    uint8_t id[32];
    for (int i = 0; i < 32; i++) { unsigned v; if (sscanf(argv[3] + 2 * i, "%2x", &v) != 1) return 2; id[i] = (uint8_t)v; }
    crc32c_soft_init();
    static struct nl_vault vault;                        // with <data folder>/.crypto_seed the id comes from there, as in NormFS
    static uint8_t pk[1952], sk[4032];
    char name[512];
    if (argc > 7) {
        snprintf(name, sizeof name, "%s/.crypto_seed", argv[7]);
        FILE *f = fopen(name, "rb");
        uint8_t seed[32], ks[32];
        if (f && fread(seed, 1, 32, f) == 32) {
            nl_instance_id(seed, id);
            nl_sign_seed(seed, ks);
            nl_mldsa_keypair_internal(pk, sk, ks);
            nl_vault_start(&vault, seed, pk, sizeof pk);
            vault.work_cap = getenv("SMALL") ? nl_vault_work() : 16 << 20;
            vault.work = aligned_alloc(64, vault.work_cap);
            vault.sign = sign;
            vault.arg = sk;
        }
        if (f) fclose(f);
    }
    struct nl_rule rules[] = {{"", argc > 5 ? (uint32_t)atoi(argv[5]) : 262144, argc > 6 ? (uint32_t)atoi(argv[6]) : 4,
                               argc > 8 ? (uint32_t)atoi(argv[8]) : 1 << 20, argc > 7 ? (argc > 9 ? (uint64_t)atoi(argv[9]) : 1000000) * (argc > 8 ? (uint64_t)atoi(argv[8]) : 1 << 20) : 0, true}};
    size_t len = (size_t)rules[0].page_size * rules[0].pages * NL_QUEUES;
    static struct nl_store s;
    static uint8_t *arena;                               // static: not a leak when a signal ends it early
    arena = malloc(len);
    nl_store_init(&s, arena, len, rules, 1, id);
    static struct nl_disk disk;
    if (argc > 7) folder = argv[7];
    if (argc > 7) nl_disk_init(&disk, &(struct nl_disk_config){.root = argv[7], .io = aligned_alloc(512, 16384), .io_cap = 16384, .step_ms = 1, .sync_ms = 200, .gather_ms = getenv("GATHER") ? (uint32_t)atoi(getenv("GATHER")) : 0, .mono_ms = mono_ms, .try_lock = sometimes, .space = getenv("ROOM") ? space : NULL, .keep_free = getenv("KEEP") ? strtoull(getenv("KEEP"), NULL, 10) : 0, .vault = vault.work ? &vault : NULL}, &s);
    static const struct nl_clock clock = {wall, mono};
    struct nl_net_config cfg = {.tcp_port = (uint16_t)atoi(argv[1]), .web_port = (uint16_t)atoi(argv[2]), .rx_cap = 1 << 20,
                                .tx_cap = rules[0].page_size + 64, .web_root = argc > 4 && argv[4][0] ? argv[4] : NULL, .clock = &clock};
    static void *mem;
    mem = malloc(nl_net_size(&cfg));
    struct nl_net *n = nl_net_start(mem, &cfg, &s);
    if (!n) return fprintf(stderr, "port taken\n"), 1;
    printf("ready, session %zu bytes, network %zu bytes\n", sizeof(struct nl_conn), nl_net_size(&cfg));
    fflush(stdout);
    signal(SIGTERM, on_stop);
    for (bool more = false; !stop;) {
        nl_net_poll(n, more ? 0 : 5);
        more = nl_disk_step(&s);
        if (!getenv("NO_PACK")) more |= nl_disk_pack(&s) != 0;
    }
    nl_disk_sync(&s);
    if (argc > 7) fprintf(stderr, "disk: %llu bytes, %llu lost, %u errors, %u packed, %llu -> %llu, %u given up, %u dropped, %u of them for space\n", (unsigned long long)disk.written, (unsigned long long)disk.lost, disk.errors, disk.packed,
                          (unsigned long long)disk.packed_from, (unsigned long long)disk.packed_to, disk.given_up, disk.dropped, disk.cleared);
    free(mem);
    return 0;
}
