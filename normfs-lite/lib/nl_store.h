#pragma once
// Queues in memory. Every queue is a NormFS page ring; its pages are cut from one buffer when the first record arrives
// and stay with it. Nothing is freed, nothing is allocated later.
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include "normfs/wal_ring.h"

#define NL_NAME_MAX 160                  // full queue name with the "/<instance id>/" prefix
#ifndef NL_QUEUES
#define NL_QUEUES 64
#define NL_PAGES 256
#endif

struct nl_rule {                         // how much memory a queue gets; the first rule whose prefix fits wins
    const char *prefix;                  // of the name after the instance prefix; "" fits everything
    uint32_t page_size;
    uint32_t pages;                      // at least 2
    uint32_t file_size;                  // on disk: a new file after this many bytes
    uint64_t limit;                      // the most all its files may take; the oldest go. At least 3 files. 0: memory only
    bool archive;                        // finished files are compressed, encrypted and signed. Needs the disk's vault
};

struct nl_queue {
    char name[NL_NAME_MAX];
    uint16_t name_len;
    bool ready;                          // has its pages
    struct normfs_wal_ring ring;
    uint32_t max_record;
    uint64_t start_id;                   // the first id of this life; what is before it is on disk
};

struct nl_disk;
struct nl_store {
    struct nl_queue queues[NL_QUEUES];
    int queue_count;
    int reserved;                        // 1 + a queue that clients may read but not write, 0: none
    struct normfs_wal_page pages[NL_PAGES];
    size_t pages_used;
    uint8_t *arena;
    size_t arena_len, arena_used;
    const struct nl_rule *rules;
    int rule_count;
    uint8_t instance_id[32];
    char instance_hex[65];
    const uint8_t *volatile mesh_id;     // 48 bytes when a mesh endpoint runs next to it, else NULL
    void (*lock)(void *), (*unlock)(void *);     // may be NULL when one task does everything
    void *lock_arg;
    struct nl_disk *disk;                // NULL: everything in memory only
};

struct nl_record { const uint8_t *data; uint32_t len; };

void nl_store_init(struct nl_store *s, uint8_t *arena, size_t arena_len, const struct nl_rule *rules, int rule_count,
                   const uint8_t instance_id[32]);

// All below lock by themselves.
// Finds or adds a queue by the name a client uses: "x" or "/instance/x". -1: bad name or no room.
int nl_queue_open(struct nl_store *s, const char *name, size_t len);
// Appends all records or none. *first_id gets the id of the first. False: a record is too big, or no memory for the queue.
bool nl_append(struct nl_store *s, int queue, const struct nl_record *rec, size_t count, uint64_t *first_id);
bool nl_last_id(struct nl_store *s, int queue, uint64_t *last);          // false: nothing was ever written
bool nl_first_id(struct nl_store *s, int queue, uint64_t *first);        // the oldest record still in memory
// Copies one record out. Returns its length, or -1 when it is not in memory. Nothing is copied when it is longer than cap.
int64_t nl_read_copy(struct nl_store *s, int queue, uint64_t id, uint8_t *out, size_t cap);
