#pragma once
// Queues on disk, in NormFS's own log files (<root>/<queue>/wal/001.wal ...), so the real NormFS can open the folder.
// A page in memory already holds the bytes of the file, so writing is copying. Plain POSIX files: Linux, and FAT on ESP-IDF.
#include "nl_store.h"

#define NL_CURSORS 6                     // places in files that readers keep

struct nl_disk_config {
    const char *root;                    // must exist
    uint8_t *io;                         // work buffer, 512-byte aligned; on the ESP32 in internal memory that DMA can use
    uint32_t io_cap;                     // a multiple of 512, at least 1024
    uint32_t step_ms;                    // a search gives way to the others after this long; 0: after every read
    uint32_t sync_ms;                    // how much may be lost when the power goes
    uint64_t (*mono_ms)(void);
    void (*lock)(void *), (*unlock)(void *);     // the disk's own lock. Order: disk first, then the store's
    bool (*try_lock)(void *);            // may be NULL. With it a search does not wait while the disk is written: it comes back later
    void *lock_arg;
};

struct nl_disk_queue {
    bool on;                             // false: this queue lives in memory only
    bool has_files;
    int fd;                              // the file that grows, -1: closed
    uint64_t first_file, last_file;      // files on disk
    uint64_t new_file;                   // number of the next file to begin
    bool writing;                        // last_file is ours and may grow
    uint64_t first_id;                   // the oldest record on disk
    uint64_t next;                       // the first record that is not on disk yet
    uint32_t part;                       // bytes of record `next` that are
    uint32_t len;                        // of the growing file
    uint32_t file_size, files;           // limits
    bool dirty;
    uint64_t sync_at, used_at;
    int bad;                             // errors in a row
};

struct nl_cursor {
    int queue;                           // -1: free
    bool found;                          // false: still looking for the file
    uint64_t lo, hi, want;               // looking: the file is in [lo, hi)
    uint64_t file, id, limit;            // found: record id begins at off; the next file begins with limit
    uint32_t off;
    bool big;                            // the records are larger than a read: look only at their beginnings
    int fd;                              // -1 for the growing file, which is read through its own
    uint64_t used_at;
    bool busy;                           // somebody waits for the answer
};

struct nl_begin { uint64_t file, before; int queue; };       // file begins with record `before`
#define NL_BEGINS 512

struct nl_disk {
    struct nl_disk_config cfg;
    struct nl_disk_queue q[NL_QUEUES];
    struct nl_cursor cur[NL_CURSORS];
    struct nl_begin begins[NL_BEGINS];   // remembered, so that a search on a full card opens few files
    char path[NL_NAME_MAX + 128];
    int io_queue;                        // which bytes of which file cfg.io holds, -1: something else
    uint64_t io_file;
    uint32_t io_off, io_len;
    bool refused;                        // the last search could not get the lock. Only the readers' task uses these two
    uint64_t refused_at;                 // since then
    uint64_t written, lost;              // bytes written; records that never reached the disk
    uint32_t errors, slowest_ms;
};

// Call after nl_store_init and before the first queue is opened.
void nl_disk_init(struct nl_disk *d, const struct nl_disk_config *cfg, struct nl_store *s);
// Writes what waits. True: something was done, call again soon. Any task, but one is best.
bool nl_disk_step(struct nl_store *s);
void nl_disk_sync(struct nl_store *s);           // everything is on disk when it returns

// Used by nl_store: begins a queue, returns the id its next record gets.
uint64_t nl_disk_open(struct nl_store *s, int queue, uint32_t file_size, uint32_t files);
void nl_disk_make_room(struct nl_store *s, int queue, uint64_t up_to);    // writes until record up_to is on disk

// Reading goes in small steps, so that one reader does not hold up the others.
enum nl_find { NL_FOUND, NL_BUSY_YET, NL_GONE };
// FOUND: *len is the record's size, nl_disk_copy gets it. GONE: *avail is the next id there is.
enum nl_find nl_disk_find(struct nl_store *s, int queue, uint64_t id, uint32_t *len, uint64_t *avail);
enum nl_copy { NL_COPIED, NL_AGAIN, NL_DAMAGED };        // AGAIN: this was the cut end of a file, the record is in the next one: find it again
enum nl_copy nl_disk_copy(struct nl_store *s, int queue, uint64_t id, uint8_t *out, uint32_t len);
bool nl_disk_first(struct nl_store *s, int queue, uint64_t *first);      // the oldest record on disk
