// The lite engine with little memory and with damaged requests: what the comparison with the real NormFS cannot show.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "crc32c_soft.h"
#include "nl_disk.h"
#include "nl_math.h"
#include "nl_session.h"
#include "normfs/crc32c.h"

static int checks;
#define OK(c) do { checks++; if (!(c)) { printf("FAIL line %d: %s\n", __LINE__, #c); exit(1); } } while (0)
static uint64_t t1(void) { return 1000; }
static uint64_t t2(void) { return 2000; }
static const struct nl_clock ck = {t1, t2};
static struct nl_store s;
static struct nl_conn c;
static void *scratch;
static uint8_t out[5000];

static size_t get(void) { return nl_conn_output(&c, out, sizeof out, scratch); }
static bool is(size_t n, const char *bytes, size_t len) { return n == len && memcmp(out, bytes, len) == 0; }
#define IS(lit) is(get(), lit, sizeof lit - 1)
#define SEND(lit) nl_conn_input(&c, (const uint8_t *)lit, sizeof lit - 1, scratch)

static void setup(uint32_t page, uint32_t pages, size_t arena)
{
    static struct nl_rule r[2];
    static uint8_t *mem;
    free(mem);
    mem = malloc(arena);                 // exact size, so the sanitizer sees one byte too far
    r[0] = (struct nl_rule){"big", 4096, 2};
    r[1] = (struct nl_rule){"", page, pages};
    uint8_t id[32] = {0xAB, 1};
    nl_store_init(&s, mem, arena, r, 2, id);
    nl_conn_init(&c, &s, &ck);
}

static uint64_t add(const char *q, const char *data, size_t len)
{
    uint64_t id = 999;
    struct nl_record r = {(const uint8_t *)data, (uint32_t)len};
    return nl_append(&s, nl_queue_open(&s, q, strlen(q)), &r, 1, &id) ? id : 999;
}

static uint32_t rnd = 12345;
static uint32_t next(void) { rnd ^= rnd << 13; rnd ^= rnd >> 17; rnd ^= rnd << 5; return rnd; }

int main(void)
{
    crc32c_soft_init();
    scratch = malloc(nl_scratch_size());
    OK(normfs_crc32c(0, (const uint8_t *)"123456789", 9) == 0xE3069283u);
    uint8_t buf[80];
    for (int i = 0; i < 80; i++) buf[i] = (uint8_t)(i * 37);
    for (int o = 0; o < 8; o++)          // every alignment and length gives what a byte-by-byte sum gives
        for (int n = 0; n < 70; n++) {
            uint32_t slow = 0;
            for (int i = 0; i < n; i++) slow = normfs_crc32c(slow, buf + o + i, 1);
            OK(normfs_crc32c(0, buf + o, (size_t)n) == slow);
        }

    OK(nl_catch_up(0, 5, 11) == 15 && nl_catch_up(10, 5, 10) == 10 && nl_catch_up(3, 4, 8) == 11 && nl_catch_up(1, 1, UINT64_MAX - 1) == UINT64_MAX - 1);
    OK(nl_read_end(10, 3, 4) == 18 && nl_read_end(1, UINT64_MAX, 2) == NL_NEVER && nl_tail_start(5, 6) == 0 && nl_tail_start(5, 5) == 0 && nl_tail_start(5, 1) == 4);

    // Pages of 64 bytes: a 20-byte record takes 25 and 4 for its place in the table, so two on a page, 6 in memory.
    setup(64, 3, 64 * 3);
    for (uint64_t i = 0; i < 6; i++) OK(add("q", "aaaaaaaaaaaaaaaaaaa0", 20) == i);
    uint64_t first, last;
    OK(nl_first_id(&s, 0, &first) && first == 0);
    OK(add("q", "aaaaaaaaaaaaaaaaaaa6", 20) == 6 && nl_first_id(&s, 0, &first) && first == 2 && nl_last_id(&s, 0, &last) && last == 6);
    OK(nl_read_copy(&s, 0, 1, out, 100) == -1 && nl_read_copy(&s, 0, 6, out, 100) == 20 && out[19] == '6' && nl_read_copy(&s, 0, 7, out, 100) == -1);
    OK(add("q", (char *)buf, 55) == 7 && add("q", (char *)buf, 56) == 999);      // 55 + 5 + 4 = 64 fits, one more does not
    OK(add("other", "x", 1) == 999);     // no memory left for a second queue

    // read id 1 of queue q from id 0, one record: it is gone
    OK(SEND("\x5a\x07\x08\x01\x12\x01q\x58\x01") == NL_OK && IS("\x5a\x02\x08\x01") && IS("\x5a\x04\x08\x01\x10\x04") && get() == 0);
    // follow from the start with step 2 while memory goes round: goes on at the next id that is there and in step
    setup(64, 3, 64 * 3);
    add("q", "aaaaaaaaaaaaaaaaaaa0", 20);
    OK(SEND("\x5a\x07\x08\x02\x12\x01q\x18\x02") == NL_OK && IS("\x5a\x02\x08\x02"));
    OK(get() > 30 && out[4] == 0x10 && out[9] == 0x01 && out[10] == 0);          // id 0
    OK(get() == 0);
    for (int i = 1; i < 12; i++) add("q", "aaaaaaaaaaaaaaaaaaaa", 20);           // now 6..11 are in memory
    for (int want = 6; want < 12; want += 2) OK(get() > 30 && out[10] == want);
    OK(get() == 0 && c.skipped == 1);

    // An answer that does not fit stays
    setup(256, 2, 512);
    OK(SEND("\x0a\x02\x08\x01") == NL_OK);
    OK(nl_conn_output(&c, out, 10, scratch) > 10 && get() == 4 + 2 + 2 + 32 + 2 + 64 + 2 - 2 && get() == 0);
    // Replies pile up: BUSY, and nothing of the request was done
    int n = 0;
    while (SEND("\x52\x06\x08\x01\x12\x01w\x52") == NL_BAD && n < 1) n++;        // cut short: refused
    while (SEND("\x52\x08\x08\x01\x12\x01w\x52\x01z") == NL_OK) n++;
    OK(n - 1 > 5 && nl_last_id(&s, nl_queue_open(&s, "w", 1), &last) && last == (uint64_t)n - 2);
    while (get()) n--;
    OK(n == 1 && SEND("\x52\x08\x08\x01\x12\x01w\x52\x01z") == NL_OK);

    // Follows: the limit is refused, and normal reads still work beside them
    setup(256, 2, 512);
    add("w", "z", 1);
    int started = 0, refused = 0;
    for (int i = 0; i < NL_FOLLOWS + 3; i++) {
        OK(SEND("\x5a\x05\x08\x01\x12\x01w") == NL_OK);
        while (get()) { if (out[1] == 2) started++; if (out[1] == 4 && out[5] == 5) refused++; }
    }
    OK(started == NL_FOLLOWS && refused == 3);
    OK(SEND("\x5a\x07\x08\x09\x12\x01w\x58\x01") == NL_OK && IS("\x5a\x02\x08\x09") && get() == 16 && IS("\x5a\x04\x08\x09\x10\x02"));

    // How much waits for the disk: nothing without one, all pages when nothing was written, and only what is new after it
    setup(64, 4, 64 * 4);
    char dir[] = "/tmp/nl-waiting-XXXXXX";
    static struct nl_disk d;
    static _Alignas(512) uint8_t io[4096];
    const struct nl_disk_config dc = {.root = mkdtemp(dir), .io = io, .io_cap = sizeof io, .mono_ms = t1};
    add("q", "aaaaaaaaaaaaaaaaaaa0", 20);
    OK(nl_disk_waiting(&s, 0) == 0);
    setup(64, 4, 64 * 4);
    static const struct nl_rule onDisk = {"", 64, 4, 4096, 65536};
    s.rules = &onDisk;
    s.rule_count = 1;
    nl_disk_init(&d, &dc, &s);
    OK(nl_disk_waiting(&s, 0) == 0 && nl_disk_waiting(&s, -1) == 0);
    for (int i = 0; i < 8; i++) OK(add("q", "aaaaaaaaaaaaaaaaaaa0", 20) == (uint64_t)i);       // memory is full once
    nl_disk_sync(&s);
    OK(nl_disk_waiting(&s, 0) == 0);
    for (int i = 0; i < 8; i++) { OK(add("q", "aaaaaaaaaaaaaaaaaaa0", 20) == (uint64_t)i + 8); OK(nl_disk_waiting(&s, 0) == (i / 2 + 1) * 25); }
    nl_disk_sync(&s);
    OK(nl_disk_waiting(&s, 0) == 0 && d.lost == 0);
    OK(add("q", "aaaaaaaaaaaaaaaaaaa0", 20) == 16 && nl_disk_waiting(&s, 0) == 25);
    d.q[0].on = false;                   // the card is gone: nobody has to wait for it
    OK(nl_disk_waiting(&s, 0) == 0);
    nl_disk_sync(&s);
    char rm[80];
    snprintf(rm, sizeof rm, "rm -r %s", dir);
    OK(system(rm) == 0);
    s.disk = NULL;

    // Damaged requests: nothing may crash or hang. The seeds are whole requests with bytes changed.
    static const char *const seed[] = {"\x0a\x02\x08\x01\x12\x04\x08\x07\x10\x05", "\x52\x0b\x08\x01\x12\x01w\x52\x01z\x52\x01y",
                                       "\x5a\x15\x08\x01\x12\x01w\x18\x02\x22\x01\x01\x52\x07\x0a\x03\x0a\x01\x05\x10\x01\x58\x05"};
    static const uint8_t len[] = {10, 13, 23};
    long good = 0, bad = 0, msgs = 0;
    for (int round = 0; round < 300000; round++) {
        if (round % 5000 == 0) setup(64 + next() % 300, 2 + next() % 3, 20000);
        int k = (int)(next() % 3);
        uint8_t *m = malloc(len[k]);
        memcpy(m, seed[k], len[k]);
        size_t l = len[k];
        for (uint32_t j = next() % 4; j > 0; j--) m[next() % l] = (uint8_t)(next() % 3 ? next() % 24 : next());
        if (next() % 8 == 0) l = next() % l;
        enum nl_input r = nl_conn_input(&c, m, l, scratch);
        free(m);
        r == NL_BAD ? bad++ : good++;
        for (int i = 0; i < 40; i++) { size_t g = get(); if (!g) break; OK(g <= sizeof out); msgs++; }
    }
    OK(good > 1000 && bad > 1000);
    printf("%d checks passed; %ld changed requests taken, %ld refused, %ld answers\n", checks, good, bad, msgs);
}
