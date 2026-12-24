#pragma once
// NormFS store files: authentication, header, then a whole WAL file compressed with zstd and encrypted with AES-256-GCM.
// Inside nl_disk only; everything here runs with the disk's lock held.
#include "nl_crypto.h"
#include "nl_disk.h"

enum nl_kind { NL_WAL, NL_PLAIN, NL_ZSTD };              // PLAIN: a store file that is not compressed
struct nl_info {                                         // what the beginning of a file tells
    enum nl_kind kind;
    bool encrypted;
    uint64_t before, records;                            // records: store files only
    uint32_t size;                                       // of the WAL header; 0 for a store file, there it lies inside
    uint32_t data_at, data_len;                          // store files: where the data is
};
enum nl_head { HEAD_OK, HEAD_EMPTY, HEAD_MISSING, HEAD_BAD };
enum nl_reach { NL_THERE, NL_LATER, NL_BROKEN };

// nl_disk.c
bool nl_read_at(int fd, uint32_t off, uint8_t *out, uint32_t len, uint32_t *got);
const char *nl_path(struct nl_store *s, int queue, uint64_t file, bool store);
bool nl_make_dirs(char *path, size_t from);
enum nl_head nl_wal_head(int fd, uint64_t *before, uint32_t *size);
void nl_forget_cursors(struct nl_disk *d, int queue, uint64_t file);
void nl_remove(struct nl_store *s, int queue, uint64_t file, bool store);

// nl_pack.c
enum nl_head nl_store_head(int fd, struct nl_info *i);
// Bytes of the WAL file inside a store file, from off on; at most `need` are promised, fewer at the end of the file.
// Compressed files are read forward only: a step back begins again. LATER: time is up (or the packer works), call again.
enum nl_reach nl_unpack(struct nl_store *s, const struct nl_cursor *c, int fd, uint32_t off, uint32_t need, bool wait, const uint8_t **p, uint32_t *got);
bool nl_plain(struct nl_store *s, const struct nl_cursor *c, int fd, uint32_t off, uint8_t *out, uint32_t len, uint32_t *got);
void nl_pack_stop(struct nl_store *s, bool again);
