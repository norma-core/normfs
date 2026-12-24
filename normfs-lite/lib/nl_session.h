#pragma once
// One client connection of the NormFS protocol: requests go in, responses come out, both as plain protobuf messages.
// It never blocks and never waits. Answers are made only when the caller asks for the next one, so a slow client costs no memory.
#include "nl_store.h"

#define NL_FOLLOWS 256                   // follows on one connection, as in NormFS
#define NL_READS (NL_FOLLOWS + 64)       // follows and reads at one time; more wait until one ends
#define NL_PENDING 16                    // answers to setup, ping, write and refused reads that wait to go out
#define NL_PACKETS 1024                  // records in one write request

struct nl_clock { uint64_t (*wall_ns)(void); uint64_t (*mono_ns)(void); };

struct nl_reply { uint8_t kind; uint8_t error; uint32_t count; uint64_t id, a, b; };

struct nl_read {
    bool used, started, follow;
    uint8_t fail;                        // the error to answer after RR_START, 0: none
    int16_t queue;
    uint64_t read_id, next, end, step;   // the read is over when next > end
};

struct nl_conn {
    struct nl_store *store;
    const struct nl_clock *clock;
    struct nl_reply replies[NL_PENDING];
    uint8_t reply_head, reply_count;
    struct nl_read reads[NL_READS];
    int top;                             // places from here on were never used
    int turn;                            // reads take turns
    int seeking;                         // the read that searches on disk now, one at a time; -1: none
    int holding;                         // the read that got its last record from disk; the others leave the disk to it for a while; -1: none
    uint64_t held_ns;                    // since then
    bool waiting;                        // the search is not over: ask for output again soon
    uint32_t skipped;                    // times a follower had to jump over records that are gone
};

// BUSY: give the same message again after taking answers out. BAD: not a request (NormFS closes a TCP client for it and
// ignores it on a WebSocket)
enum nl_input { NL_OK, NL_BUSY, NL_BAD };

void nl_conn_init(struct nl_conn *c, struct nl_store *s, const struct nl_clock *clock);
// scratch is shared by all connections of one task: nl_scratch_size() bytes, 8-byte aligned.
size_t nl_scratch_size(void);
enum nl_input nl_conn_input(struct nl_conn *c, const uint8_t *msg, size_t len, void *scratch);
// Writes the next response. Returns its size, 0 when there is none now. More than cap: it did not fit and stays.
size_t nl_conn_output(struct nl_conn *c, uint8_t *out, size_t cap, void *scratch);
