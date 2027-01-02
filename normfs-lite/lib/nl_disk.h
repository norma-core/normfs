#pragma once
// Queues on disk, in NormFS's own files, so the real NormFS can open the folder: log files that grow (<root>/<queue>/wal/001.wal ...),
// and store files (<root>/<queue>/store/001.store ...) that finished log files are packed into.
// A page in memory already holds the bytes of the file, so writing is copying. Plain POSIX files: Linux, and FAT on ESP-IDF.
#include "nl_crypto.h"
#include "nl_store.h"
#include "normfs/store_header.h"

#define NL_CURSORS 6                     // places in files that readers keep

// What store files need: the keys, and memory that the packer and the reader of compressed files share.
struct nl_vault {
    uint8_t seed[32], tr[64];            // filled by nl_vault_start
    uint8_t *work;                       // 64-byte aligned
    size_t work_cap;                     // at least nl_vault_work(). With more, files with a larger zstd window can be read too
    // Signs with the ML-DSA-65 key made from nl_sign_seed ("external mu", see FIPS 204). 1: sig is ready, 0: call again later
    // with the same arguments, they stay valid until then; -1: failed.
    int (*sign)(void *arg, const uint8_t mu[64], uint8_t sig[NL_SIG]);
    void *arg;
};
size_t nl_vault_work(void);
void nl_vault_start(struct nl_vault *v, const uint8_t seed[32], const uint8_t *public_key, size_t len);

struct nl_disk_config {
    const char *root;                    // must exist
    uint8_t *io;                         // work buffer, 512-byte aligned; on the ESP32 in internal memory that DMA can use
    uint32_t io_cap;                     // a multiple of 512, at least 1024
    uint32_t step_ms;                    // a search gives way to the others after this long; 0: after every read
    uint32_t sync_ms;                    // how much may be lost when the power goes
    uint32_t gather_ms;                  // small records wait up to this long for more, 0: no. Adds to sync_ms. A card takes 5 ms for a write of any size
    uint64_t (*mono_ms)(void);
    void (*lock)(void *), (*unlock)(void *);     // the disk's own lock. Order: disk first, then the store's
    bool (*try_lock)(void *);            // may be NULL. With it a search does not wait while the disk is written: it comes back later
    void *lock_arg;
    // Lists a folder with the files' sizes. NULL: opendir and stat, which is slow for big folders on FAT.
    void (*list)(const char *path, void (*seen)(void *arg, const char *name, uint64_t size), void *arg);
    uint64_t (*space)(void);             // free bytes on the card, or NULL. When fewer than keep_free are left, the largest queue
    uint64_t keep_free;                  // loses its oldest file, whatever its limit says
    struct nl_vault *vault;              // may be NULL: no store files; a queue that has some then stays in memory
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
    uint32_t file_size;
    uint64_t limit, bytes;               // of all files of the queue, log and store: the most, and now
    bool dirty;
    uint64_t sync_at, used_at;
    int bad;                             // errors in a row
    uint64_t retry_at;                   // after too many errors: off until then
    uint64_t gather_at;                  // when the first record of the next write was seen
    bool archive;
    uint64_t pack_next;                  // log files before this one are packed, or stay as they are
    uint64_t sent;                       // the next store file to copy to a bucket, 0: not known yet
    uint64_t left_out;                   // the first file before `sent` that was no store file yet, 0: none
    uint64_t born;                       // files from here on were made since the start: no bucket can have them
};

struct nl_cursor {
    int queue;                           // -1: free
    bool found;                          // false: still looking for the file
    uint64_t lo, hi, want;               // looking: the file is in [lo, hi)
    uint64_t file, id, limit;            // found: record id begins at off; the next file begins with limit
    uint32_t off;
    bool big;                            // the records are larger than a read: look only at their beginnings
    bool store, squeezed, encrypted;     // a store file; a compressed one
    uint32_t data_at, data_len;          // where its data is
    int fd;                              // -1 for the growing file, which is read through its own
    uint64_t used_at;
    bool busy;                           // somebody waits for the answer
};

struct nl_unpacker {                     // where the one decoder is
    int queue;                           // -1: nowhere
    uint64_t file;
    void *zstd;
    uint32_t read, in_at, in_len;        // the file: read so far, and what is not decoded yet
    uint32_t win_at, win_len;            // unpacked bytes at hand
    bool end, reached;
    const void *owner;                   // the cursor that uses it
    uint64_t since, used_at;
};

struct nl_packer {
    int phase, queue, turn, in, out, failures;
    uint64_t file, before, guess, records, waits, again_at;
    uint32_t first, in_size, in_at, head_len, data_len, wait, hashed;
    void *zstd;
    uint8_t head[NORMFS_STORE_HEADER_V1_MAX_SIZE];
    uint8_t num[8];                      // counting records: a size or a checksum that comes in pieces
    uint32_t have, left, crc;
    bool stopped, forced;                // forced: it has given way for long enough
    struct nl_tag tag;
    struct nl_shake hash;
    int signs;
    uint8_t mu[2][64], sig[2][NL_SIG];
};

struct nl_upload { int queue, fd, turn; uint64_t file; uint32_t size; bool old; };        // queue -1: none. old: it was there at the start

struct nl_begin { uint64_t file, before; int queue; };       // file begins with record `before`
#define NL_BEGINS 512

struct nl_disk {
    struct nl_disk_config cfg;
    bool (*skip)(const char *queue);     // may be NULL. True: this queue is not copied to the bucket. The full name; must not wait
    struct nl_disk_queue q[NL_QUEUES];
    struct nl_cursor cur[NL_CURSORS];
    struct nl_begin begins[NL_BEGINS];   // remembered, so that a search on a full card opens few files
    char path[NL_NAME_MAX + 128];
    int io_queue;                        // which bytes of which file cfg.io holds, -1: something else
    uint64_t io_file;
    uint32_t io_off, io_len;
    bool refused;                        // the last search could not get the lock. Only the readers' task uses these two
    uint64_t refused_at;                 // since then
    bool from_store;                     // the last record found lies in a store file. The readers' task only
    struct nl_cipher cipher;             // set up for this file
    int key_queue;
    uint64_t key_file;
    struct nl_unpacker un;
    struct nl_packer pk;
    struct nl_upload up;
    bool uploads;                        // a queue over its limit keeps what is not sent yet, until the card is full
    uint64_t read_at;                    // the last search
    uint32_t given_up;                   // times the packer left a file unfinished for a reader
    bool packer_has_work;                // the packer uses the vault's memory now
    bool behind;                         // the last step filled its buffer: more is waiting. Else a caller may let small records gather
    uint32_t packed;                     // store files made
    uint64_t space_at, space_written;    // when the free space was looked at
    uint32_t dropped, cleared;           // oldest files deleted; of them for free space
    uint64_t packed_from, packed_to;     // bytes before and after
    uint64_t written, lost;              // bytes written; records that never reached the disk
    uint32_t errors, slowest_ms;
    uint32_t file_ms, find_ms, pack_ms;  // the longest that beginning a file, a step of a search and of the packer took
};

// Call after nl_store_init and before the first queue is opened.
void nl_disk_init(struct nl_disk *d, const struct nl_disk_config *cfg, struct nl_store *s);
// Writes what waits. True: something was done, call again soon. Any task, but one is best.
bool nl_disk_step(struct nl_store *s);
void nl_disk_sync(struct nl_store *s);           // everything is on disk when it returns

// A small step of turning finished log files into store files. The same task as nl_disk_step.
// Returns 0 when there is nothing to do now, else after how many ms to call again: longer while somebody reads.
uint32_t nl_disk_pack(struct nl_store *s);

// Used by nl_store: begins a queue, returns the id its next record gets.
uint64_t nl_disk_open(struct nl_store *s, int queue, uint32_t file_size, uint64_t limit, bool archive);
void nl_disk_make_room(struct nl_store *s, int queue, uint64_t up_to);    // writes until record up_to is on disk
// How much of the queue's memory holds records that are not on disk yet, in percent. At 100 nl_append has to wait for the disk.
// Does not wait for the disk itself. A writer that can make its records smaller looks here.
int nl_disk_waiting(struct nl_store *s, int queue);

// For the one task that copies store files to a bucket (nl_s3.c). One file at a time; it may be deleted while it is read, then read says false.
void nl_disk_uploads(struct nl_store *s, bool on);       // forgets all positions
uint64_t nl_disk_upload_at(struct nl_store *s, int queue);               // the position to remember, 0: not known yet
void nl_disk_upload_from(struct nl_store *s, int queue, uint64_t file);
uint64_t nl_disk_upload_left(struct nl_store *s);        // about how many files wait
bool nl_disk_upload_next(struct nl_store *s, struct nl_upload *out, char *key, size_t cap, const char *prefix);
bool nl_disk_upload_read(struct nl_store *s, uint32_t off, uint8_t *to, uint32_t n);
void nl_disk_upload_done(struct nl_store *s, bool sent);

// Reading goes in small steps, so that one reader does not hold up the others.
enum nl_find { NL_FOUND, NL_BUSY_YET, NL_GONE };
// FOUND: *len is the record's size, nl_disk_copy gets it. GONE: *avail is the next id there is.
enum nl_find nl_disk_find(struct nl_store *s, int queue, uint64_t id, uint32_t *len, uint64_t *avail);
enum nl_copy { NL_COPIED, NL_AGAIN, NL_DAMAGED };        // AGAIN: this was the cut end of a file, the record is in the next one: find it again
enum nl_copy nl_disk_copy(struct nl_store *s, int queue, uint64_t id, uint8_t *out, uint32_t len);
bool nl_disk_first(struct nl_store *s, int queue, uint64_t *first);      // the oldest record on disk
