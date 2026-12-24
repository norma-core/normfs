#include "nl_pack.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <unistd.h>
#include "nl_math.h"
#include "normfs/crc32c.h"
#include "normfs/wal_entry.h"
#include "normfs/wal_header.h"
#include "uintn/le.h"

#define HEAD_MAX (NORMFS_WAL_HEADER_V1_MAX_SIZE + 4)     // the header and its checksum
#define BUSY_MS 2000                     // a reader that does not come back this long gives its cursor away
#define TURN_MS 100                      // a search that was refused this long waits for its turn, or a busy writer would shut it out
#define IDLE_MS 10000                    // a file without news this long is closed
#ifndef RETRY_MS
#define RETRY_MS 30000                   // after too many errors a queue lives in memory this long, then the card gets another chance
#endif

static void lock(struct nl_disk *d) { if (d->cfg.lock) d->cfg.lock(d->cfg.lock_arg); }
static void unlock(struct nl_disk *d) { if (d->cfg.unlock) d->cfg.unlock(d->cfg.lock_arg); }
static void slock(struct nl_store *s) { if (s->lock) s->lock(s->lock_arg); }
static void sunlock(struct nl_store *s) { if (s->unlock) s->unlock(s->lock_arg); }

static void list(const char *path, void (*seen)(void *arg, const char *name, uint64_t size), void *arg)
{
    DIR *dir = opendir(path);
    if (!dir) return;
    char full[NL_NAME_MAX + 160];
    for (struct dirent *e; (e = readdir(dir));) {
        struct stat st = {0};
        if (strlen(e->d_name) > 16) continue;            // no file of ours
        if (strchr(e->d_name + 1, '.')) { snprintf(full, sizeof full, "%s/%s", path, e->d_name); stat(full, &st); }
        seen(arg, e->d_name, (uint64_t)st.st_size);
    }
    closedir(dir);
}

static void seen_tmp(void *arg, const char *name, uint64_t size)
{
    struct nl_disk *d = arg;
    size_t n = strlen(d->path), len = strlen(name);
    (void)size;
    if (len < 5 || strcasecmp(name + len - 4, ".tmp") != 0 || n + len + 2 > sizeof d->path) return;
    d->path[n] = '/';
    memcpy(d->path + n + 1, name, len + 1);
    unlink(d->path);
    d->path[n] = 0;
}

void nl_disk_init(struct nl_disk *d, const struct nl_disk_config *cfg, struct nl_store *s)
{
    memset(d, 0, sizeof *d);
    d->cfg = *cfg;
    for (int i = 0; i < NL_QUEUES; i++) d->q[i].fd = -1;
    for (int i = 0; i < NL_BEGINS; i++) d->begins[i].queue = -1;
    for (int i = 0; i < NL_CURSORS; i++) d->cur[i] = (struct nl_cursor){.queue = -1, .fd = -1};
    d->io_queue = d->key_queue = d->un.queue = -1;
    d->pk.in = d->pk.out = -1;
    d->up.queue = d->up.fd = -1;
    s->disk = d;
    if (!d->cfg.list) d->cfg.list = list;
    snprintf(d->path, sizeof d->path, "%s/tmp", cfg->root);
    d->cfg.list(d->path, seen_tmp, d);                   // half-made store files from before the power went
}

// ---- files

static size_t folder(struct nl_store *s, int queue, bool store)
{
    return (size_t)snprintf(s->disk->path, sizeof s->disk->path, "%s%s/%s", s->disk->cfg.root, s->queues[queue].name, store ? "store" : "wal");
}

// 1 -> wal/001.wal, 0x1234 -> wal/001/234.wal
const char *nl_path(struct nl_store *s, int queue, uint64_t file, bool store)
{
    char *p = s->disk->path;
    size_t n = folder(s, queue, store);
    int groups = 1;
    while (groups < 6 && file >> (12 * groups)) groups++;
    for (int g = groups - 1; g >= 0; g--)
        n += (size_t)snprintf(p + n, sizeof s->disk->path - n, "/%03x", (unsigned)(file >> (12 * g) & 0xfff));
    snprintf(p + n, sizeof s->disk->path - n, store ? ".store" : ".wal");
    return p;
}

bool nl_make_dirs(char *path, size_t from)           // every folder of a file's path
{
    for (char *c = path + from + 1; *c; c++) {
        if (*c != '/') continue;
        *c = 0;
        int r = mkdir(path, 0777);
        *c = '/';
        if (r != 0 && errno != EEXIST) return false;
    }
    return true;
}

static int hex3(const char *s)
{
    int v = 0;
    for (int i = 0; i < 3; i++) {
        const char *at = s[i] ? strchr("0123456789abcdef", s[i] | 32) : NULL;
        if (!at) return -1;
        v = v << 4 | (int)(at - "0123456789abcdef");
    }
    return v;
}

// Looks at all files under d->path: the smallest and the largest number, and their size together
struct scan { struct nl_disk *d; const char *end; int depth; uint64_t above, min, max, bytes; };

static void seen(void *arg, const char *name, uint64_t size)
{
    struct scan *a = arg;
    struct nl_disk *d = a->d;
    size_t len = strlen(name), n = strlen(d->path);
    int v = len == 3 || (len > 3 && strcasecmp(name + 3, a->end) == 0) ? hex3(name) : -1;
    if (v < 0) return;
    uint64_t id = a->above << 12 | (unsigned)v;
    if (len > 3) {
        if (id < a->min) a->min = id;
        if (id > a->max) a->max = id;
        a->bytes += size;
    } else if (a->depth < 5 && n + 5 < sizeof d->path) {
        uint64_t above = a->above;
        d->path[n] = '/';
        memcpy(d->path + n + 1, name, 4);
        a->above = id;
        a->depth++;
        d->cfg.list(d->path, seen, a);
        a->depth--;
        a->above = above;
        d->path[n] = 0;
    }
}

static uint64_t size_of(const char *path)
{
    struct stat st;
    return stat(path, &st) == 0 ? (uint64_t)st.st_size : 0;
}

bool nl_read_at(int fd, uint32_t off, uint8_t *out, uint32_t len, uint32_t *got)
{
    *got = 0;
    if (lseek(fd, (off_t)off, SEEK_SET) < 0) return false;
    while (*got < len) {
        ssize_t r = read(fd, out + *got, len - *got);
        if (r < 0 && errno == EINTR) continue;
        if (r < 0) return false;
        if (r == 0) break;
        *got += (uint32_t)r;
    }
    return true;
}

static enum nl_head head_in(const uint8_t *b, uint32_t got, uint64_t *before, uint32_t *size)
{
    struct normfs_wal_header_decode_result r = normfs_wal_header_v1_decode(b, got);
    if (got < 8 || r.status == NORMFS_WAL_HEADER_ERR_TRUNCATED) return HEAD_EMPTY;
    if (r.status != NORMFS_WAL_HEADER_OK) return HEAD_BAD;
    if (r.consumed + 4 > got) return HEAD_EMPTY;
    if (normfs_crc32c(0, b, r.consumed) != normfs_uintn_le32_read(b + r.consumed)) return HEAD_BAD;
    *before = r.header.num_entries_before;
    *size = (uint32_t)r.consumed + 4;
    return HEAD_OK;
}

enum nl_head nl_wal_head(int fd, uint64_t *before, uint32_t *size)
{
    uint8_t b[HEAD_MAX];
    uint32_t got;
    return nl_read_at(fd, 0, b, sizeof b, &got) ? head_in(b, got, before, size) : HEAD_BAD;
}

// What kind of file it is and where it begins. For a moment a file may be there in both forms: any good one will do.
static enum nl_head file_head(struct nl_store *s, int queue, uint64_t file, struct nl_info *i, int *keep)
{
    struct nl_disk_queue *q = &s->disk->q[queue];
    *i = (struct nl_info){.kind = NL_WAL};
    if (q->writing && file == q->last_file && q->fd >= 0) return nl_wal_head(q->fd, &i->before, &i->size);
    enum nl_head bad = HEAD_MISSING;
    for (int k = 0; k < (s->disk->cfg.vault ? 2 : 1); k++) {
        bool store = s->disk->cfg.vault && (k == 0) == (file < q->pack_next);
        int fd = open(nl_path(s, queue, file, store), O_RDONLY);
        if (fd < 0) { if (errno != ENOENT) bad = HEAD_BAD; continue; }
        *i = (struct nl_info){.kind = NL_WAL};
        enum nl_head h = store ? nl_store_head(fd, i) : nl_wal_head(fd, &i->before, &i->size);
        if (keep && h == HEAD_OK) *keep = fd; else close(fd);
        if (h == HEAD_OK) return h;
        if (bad == HEAD_MISSING) bad = h;
    }
    return bad;
}

// Counts the whole records of a file. False: it could not be read to the end of its good part.
static bool count(struct nl_disk *d, int fd, uint32_t off, uint64_t *records)
{
    d->io_queue = -1;
    uint8_t *b = d->cfg.io;
    uint32_t have = 0, at = 0, got;
    *records = 0;
    for (;;) {
        if (have - at < 9) {                             // the longest size and checksum
            memmove(b, b + at, have - at);
            have -= at;
            at = 0;
            if (!nl_read_at(fd, off, b + have, d->cfg.io_cap - have, &got)) return false;
            off += got;
            have += got;
        }
        struct normfs_uintn_varint32_decode_result v = normfs_uintn_varint32_decode(b + at, have - at);
        if (v.status != NORMFS_UINTN_VARINT_OK) return true;
        uint64_t left = (uint64_t)v.consumed + v.value;
        uint32_t crc = 0;
        while (left > 0) {                               // a record may be larger than the buffer
            if (at == have) {
                if (!nl_read_at(fd, off, b, d->cfg.io_cap, &got)) return false;
                if (got == 0) return true;
                off += got;
                have = got;
                at = 0;
            }
            uint32_t n = left < have - at ? (uint32_t)left : have - at;
            crc = normfs_crc32c(crc, b + at, n);
            at += n;
            left -= n;
        }
        if (have - at < 4) {
            memmove(b, b + at, have - at);
            have -= at;
            at = 0;
            if (!nl_read_at(fd, off, b + have, d->cfg.io_cap - have, &got)) return false;
            off += got;
            have += got;
            if (have < 4) return true;
        }
        if (normfs_uintn_le32_read(b + at) != crc) return true;
        at += 4;
        ++*records;
    }
}

// ---- start of a queue

uint64_t nl_disk_open(struct nl_store *s, int queue, uint32_t file_size, uint64_t limit, bool archive)
{
    struct nl_disk *d = s->disk;
    struct nl_disk_queue *q = &d->q[queue];
    *q = (struct nl_disk_queue){.fd = -1, .file_size = file_size, .new_file = 1,
                                  .limit = limit < 3ull * file_size ? 3ull * file_size : limit,
                                  .archive = archive && d->cfg.vault};
    if (limit == 0) return 0;
    struct stat st;
    struct scan a = {.d = d, .end = ".store", .min = UINT64_MAX};
    folder(s, queue, true);
    if (d->cfg.vault) d->cfg.list(d->path, seen, &a);
    else if (stat(d->path, &st) == 0) { d->errors++; return 0; }     // the ids in there are not known, and a wrong id would damage the queue
    uint64_t min = a.min, next = 0;
    a.min = UINT64_MAX;
    a.end = ".wal";
    folder(s, queue, false);
    d->cfg.list(d->path, seen, &a);
    uint64_t log = a.min, max = a.max;
    if (log < min) min = log;
    q->on = true;
    q->bytes = a.bytes;
    q->born = 1;
    if (min > max) return 0;
    q->has_files = true;
    q->first_file = min;
    q->last_file = max;
    q->new_file = q->born = max + 1;
    q->pack_next = log < q->new_file ? log : q->new_file;
    bool any = false, headOnly = false;
    uint64_t start = 0;
    for (uint64_t f = max;; f--) {                       // as NormFS: an empty last file is written again, a damaged one is left alone
        uint64_t records = 0;
        struct nl_info i;
        int fd = -1;
        enum nl_head h = file_head(s, queue, f, &i, &fd);
        bool log = i.kind == NL_WAL, whole = h == HEAD_OK && log && count(d, fd, i.size, &records);
        if (!log) records = i.records;
        if (fd >= 0) close(fd);
        if (f == max && ((h == HEAD_EMPTY && log) || (whole && records == 0))) q->new_file = max;
        if (h == HEAD_OK && !headOnly) { headOnly = true; start = i.before; }
        if (records > 0) { any = true; next = i.before + records; break; }
        if (f == min) break;
    }
    if (!any) next = start;                              // only empty files: go on where they would have
    q->next = next;
    q->first_id = next;
    for (uint64_t f = min; f <= max; f++) {
        struct nl_info i;
        if (file_head(s, queue, f, &i, NULL) == HEAD_OK) { q->first_file = f; q->first_id = i.before; break; }
    }
    return next;
}

// ---- writing

static void close_file(struct nl_disk_queue *q)
{
    if (q->fd >= 0) close(q->fd);
    q->fd = -1;
}

void nl_forget_cursors(struct nl_disk *d, int queue, uint64_t file)
{
    for (int i = 0; i < NL_CURSORS; i++) {
        struct nl_cursor *c = &d->cur[i];
        if (c->queue != queue || (c->found && c->file != file) || (!c->found && c->lo > file)) continue;
        if (c->fd >= 0) close(c->fd);
        *c = (struct nl_cursor){.queue = -1, .fd = -1};
    }
}

void nl_remove(struct nl_store *s, int queue, uint64_t file, bool store)
{
    struct nl_disk_queue *q = &s->disk->q[queue];
    char *p = (char *)nl_path(s, queue, file, store);
    uint64_t size = size_of(p);
    if (unlink(p) != 0) return;
    q->bytes -= size < q->bytes ? size : q->bytes;
    if ((file & 0xfff) == 0xfff && file > 0xfff) { *strrchr(p, '/') = 0; rmdir(p); }
}

static void up_close(struct nl_disk *d)
{
    if (d->up.fd >= 0) close(d->up.fd);
    d->up.fd = d->up.queue = -1;
}

static void drop_oldest(struct nl_store *s, int queue)
{
    struct nl_disk *d = s->disk;
    struct nl_disk_queue *q = &d->q[queue];
    d->dropped++;
    if (d->pk.queue == queue && d->pk.file == q->first_file) nl_pack_stop(s, false);
    nl_forget_cursors(d, queue, q->first_file);
    if (d->up.queue == queue && d->up.file == q->first_file) up_close(d);        // FAT must not delete an open file
    nl_remove(s, queue, q->first_file, false);
    if (d->cfg.vault) nl_remove(s, queue, q->first_file, true);
    while (++q->first_file <= q->last_file) {
        struct nl_info i;
        if (file_head(s, queue, q->first_file, &i, NULL) == HEAD_OK) { q->first_id = i.before; return; }
    }
    q->first_file = q->last_file;
    q->first_id = q->next;
}

// No room on the card: the queue that takes the most of it gives its oldest file. Never the last one, it holds the ids.
static bool clear_some(struct nl_store *s)
{
    struct nl_disk *d = s->disk;
    int most = -1;
    for (int i = 0; i < s->queue_count; i++) {
        const struct nl_disk_queue *q = &d->q[i];
        if (q->has_files && q->first_file < q->last_file && (most < 0 || q->bytes > d->q[most].bytes)) most = i;
    }
    if (most < 0) return false;
    drop_oldest(s, most);
    d->cleared++;
    return true;
}

static bool too_full(struct nl_disk *d)
{
    uint64_t now = d->cfg.mono_ms();
    if (!d->cfg.space || (now - d->space_at < 1000 && d->written - d->space_written < d->cfg.keep_free / 8)) return false;
    if (d->cfg.space() < d->cfg.keep_free) return true;  // looks again at once after a file went
    d->space_at = now;
    d->space_written = d->written;
    return false;
}

// All of it, or false with errno. A full card takes a part and says nothing.
static bool write_all(int fd, const void *p, uint32_t n)
{
    errno = 0;
    ssize_t w = write(fd, p, n);
    if (w >= 0 && w != (ssize_t)n && errno == 0) errno = ENOSPC;
    return w == (ssize_t)n;
}

static void note(struct nl_disk *d, uint64_t since, uint32_t *longest)
{
    uint64_t t = d->cfg.mono_ms() - since;
    if (t > *longest) *longest = (uint32_t)t;
}

static bool begin_file(struct nl_store *s, int queue)
{
    struct nl_disk *d = s->disk;
    struct nl_disk_queue *q = &d->q[queue];
    if (q->fd >= 0 && q->dirty) fsync(q->fd);
    close_file(q);
    q->writing = q->dirty = false;
    uint8_t b[HEAD_MAX];
    struct normfs_wal_header_v1 h = {.data_size_bytes = 8, .id_size_bytes = 4, .num_entries_before = q->next};
    struct normfs_wal_header_encode_result r = normfs_wal_header_v1_encode(&h, b, sizeof b - 4);
    if (r.status != NORMFS_WAL_HEADER_OK) return false;
    normfs_uintn_le32_write(b + r.written, normfs_crc32c(0, b, r.written));
    uint32_t len = (uint32_t)r.written + 4;
    char *p = (char *)nl_path(s, queue, q->new_file, false);
    uint64_t old = size_of(p);                           // an empty one is written again
    q->fd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0666);
    if (q->fd < 0 && nl_make_dirs(p, strlen(d->cfg.root))) q->fd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0666);
    if (q->fd < 0) return false;
    q->bytes -= old < q->bytes ? old : q->bytes;
    if (!write_all(q->fd, b, len)) { int why = errno; close_file(q); errno = why; return false; }        // the same number is tried again
    q->bytes += len;
    if (!q->has_files) { q->first_file = q->new_file; q->first_id = q->next; }
    q->has_files = q->writing = q->dirty = true;
    q->last_file = q->new_file++;
    q->len = len;
    q->part = 0;
    q->sync_at = d->cfg.mono_ms();
    return true;                                         // nl_disk_step deletes the oldest file
}

static void failed(struct nl_store *s, int queue)
{
    struct nl_disk *d = s->disk;
    struct nl_disk_queue *q = &d->q[queue];
    int why = errno;
    d->errors++;
    close_file(q);
    q->writing = false;                                  // whatever is at the end of that file, the next one begins cleanly
    q->part = 0;
    if (why == ENOSPC && clear_some(s)) return;
    if (++q->bad < 5) return;
    q->on = false;                                       // the card is gone: go on in memory for a while
    q->retry_at = d->cfg.mono_ms() + RETRY_MS;
}

// One piece of one queue. False: nothing waits.
static bool write_some(struct nl_store *s, int queue, bool now_)
{
    struct nl_disk *d = s->disk;
    struct nl_disk_queue *q = &d->q[queue];
    struct nl_queue *m = &s->queues[queue];
    if (!m->ready) return false;
    if (!q->on) {
        if (q->retry_at == 0 || d->cfg.mono_ms() < q->retry_at) return false;
        q->on = true;
        q->bad = 4;                                      // the next error turns it off again
        q->retry_at = 0;
    }
    slock(s);
    uint64_t first = q->next;
    bool waits = m->ring.next_entry_id > q->next, there = waits && normfs_wal_ring_seek(&m->ring, q->next).found;
    if (waits && !there) {                               // memory went round before the disk took it
        first = m->ring.next_entry_id;
        for (size_t i = 0; i < m->ring.page_count; i++) {
            const struct normfs_wal_page *p = &m->ring.pages[i];
            if (p->count > 0 && p->first_entry_id > q->next && p->first_entry_id < first) first = p->first_entry_id;
        }
        d->lost += first - q->next;
        q->next = first;
        q->part = 0;
    }
    bool few = false;                                    // little, and its page can still take more
    if (there) {
        struct normfs_wal_ring_seek_result k = normfs_wal_ring_seek(&m->ring, q->next);
        struct normfs_wal_page *p = &m->ring.pages[k.page_index];
        few = p->first_entry_id + p->count == m->ring.next_entry_id && (uint32_t)p->used_bytes - normfs_wal_page_offset(p, k.index) - q->part < d->cfg.io_cap / 2;
    }
    sunlock(s);
    if (!waits) return false;
    if (few && d->cfg.gather_ms && !now_) {
        uint64_t t = d->cfg.mono_ms();
        if (q->gather_at == 0) q->gather_at = t;
        if (t - q->gather_at < d->cfg.gather_ms) return false;
    }
    q->gather_at = 0;
    if (!there) q->writing = false;                      // ids jump: that needs a new file
    if (!q->writing || (q->part == 0 && q->len >= q->file_size)) {
        uint64_t since = d->cfg.mono_ms();
        bool ok = begin_file(s, queue);
        note(d, since, &d->file_ms);
        if (!ok) { failed(s, queue); return true; }
    } else if (q->fd < 0) {
        q->fd = open(nl_path(s, queue, q->last_file, false), O_RDWR);
        if (q->fd < 0) { failed(s, queue); return true; }
    }
    // Sectors of the file and of the buffer lie the same way, so the card gets whole ones straight from the buffer.
    uint32_t shift = q->len % 512, room = d->cfg.io_cap - shift, n = 0, part = 0;
    uint64_t next = q->next;
    slock(s);
    struct normfs_wal_ring_seek_result k = normfs_wal_ring_seek(&m->ring, q->next);
    if (k.found) {
        struct normfs_wal_page *p = &m->ring.pages[k.page_index];
        uint32_t at = normfs_wal_page_offset(p, k.index), from = at + q->part, i = k.index;
        n = (uint32_t)p->used_bytes - from < room ? (uint32_t)p->used_bytes - from : room;
        d->io_queue = -1;
        memcpy(d->cfg.io + shift, p->buf + from, n);
        for (;; i++) {
            uint32_t end = i + 1 < p->count ? normfs_wal_page_offset(p, i + 1) : (uint32_t)p->used_bytes;
            if (end > from + n) { part = from + n - at; break; }
            at = end;
            next++;
            if (i + 1 == p->count) break;
        }
    }
    sunlock(s);
    if (n == 0) return true;                             // it went away just now: the next call sees that
    uint64_t t = d->cfg.mono_ms();
    if (lseek(q->fd, (off_t)q->len, SEEK_SET) < 0 || !write_all(q->fd, d->cfg.io + shift, n)) { failed(s, queue); return true; }
    uint64_t now = d->cfg.mono_ms();
    if (now - t > d->slowest_ms) d->slowest_ms = (uint32_t)(now - t);
    if (!q->dirty) q->sync_at = now;
    q->dirty = true;
    q->used_at = now;
    q->bad = 0;
    q->len += n;
    q->bytes += n;
    d->written += n;
    if (n == room) d->behind = true;
    slock(s);
    q->next = next;
    q->part = part;
    sunlock(s);
    return true;
}

bool nl_disk_step(struct nl_store *s)
{
    struct nl_disk *d = s->disk;
    bool did = false;
    if (d) d->behind = false;
    for (int i = 0; d && i < s->queue_count; i++) {
        struct nl_disk_queue *q = &d->q[i];
        lock(d);
        did |= write_some(s, i, false);
        uint64_t now = d->cfg.mono_ms();
        if (q->dirty && q->fd >= 0 && now - q->sync_at >= d->cfg.sync_ms) {
            if (fsync(q->fd) != 0) failed(s, i);
            q->dirty = false;
        }
        if (!q->dirty && q->fd >= 0 && now - q->used_at > IDLE_MS) close_file(q);
        bool over = q->has_files && q->first_file < q->last_file && q->bytes > q->limit && !(d->uploads && q->archive && q->first_file >= q->sent);
        unlock(d);
        if (!over) continue;
        lock(d);                                         // on its own: in a full folder of a FAT card this takes a third of a second
        now = d->cfg.mono_ms();
        if (q->first_file < q->last_file) drop_oldest(s, i);
        note(d, now, &d->file_ms);
        unlock(d);
        did = true;
    }
    if (!d) return false;
    lock(d);
    if (too_full(d)) {
        uint64_t since = d->cfg.mono_ms();
        did |= clear_some(s);
        note(d, since, &d->file_ms);
    }
    unlock(d);
    return did;
}

void nl_disk_sync(struct nl_store *s)
{
    struct nl_disk *d = s->disk;
    for (int i = 0; d && i < s->queue_count; i++) {
        lock(d);
        while (write_some(s, i, true)) {}
        if (d->q[i].dirty && d->q[i].fd >= 0) fsync(d->q[i].fd);
        d->q[i].dirty = false;
        unlock(d);
    }
    if (!d) return;
    lock(d);
    nl_pack_stop(s, true);                               // the log file is still there: packed after the next start
    unlock(d);
}

void nl_disk_make_room(struct nl_store *s, int queue, uint64_t up_to)
{
    struct nl_disk *d = s->disk;
    lock(d);
    while (d->q[queue].on && d->q[queue].next <= up_to && write_some(s, queue, true)) {}
    unlock(d);
}

int nl_disk_waiting(struct nl_store *s, int queue)
{
    if (!s->disk || queue < 0 || queue >= s->queue_count) return 0;
    const struct normfs_wal_ring *m = &s->queues[queue].ring;
    size_t pages = 0, all = 0;
    slock(s);
    const struct nl_disk_queue *q = &s->disk->q[queue];
    if (s->queues[queue].ready && q->on) {
        all = m->page_count;
        for (size_t i = 0; i < all; i++) pages += m->pages[i].count > 0 && m->pages[i].last_entry_id >= q->next;
    }
    sunlock(s);
    return all ? (int)(pages * 100 / all) : 0;
}

// ---- reading

bool nl_disk_first(struct nl_store *s, int queue, uint64_t *first)
{
    struct nl_disk *d = s->disk;
    if (!d) return false;
    lock(d);
    bool ok = d->q[queue].on && d->q[queue].has_files;
    if (ok) *first = d->q[queue].first_id;
    unlock(d);
    return ok;
}

static struct nl_cursor *take_cursor(struct nl_disk *d, int queue, uint64_t id, uint64_t now)
{
    struct nl_cursor *best = NULL, *old = NULL;
    for (int i = 0; i < NL_CURSORS; i++) {
        struct nl_cursor *c = &d->cur[i];
        if (c->queue == queue && !c->found && c->want == id) return c;
        if (c->queue == queue && c->found && c->id <= id && (c->want == id || id < c->limit || id - c->id <= 64) && (!best || c->id > best->id)) best = c;
    }
    if (best && (!best->busy || best->want == id || now - best->used_at > BUSY_MS)) return best;
    for (int i = 0; i < NL_CURSORS; i++) {
        struct nl_cursor *c = &d->cur[i];
        if (c->queue >= 0 && c->busy && now - c->used_at <= BUSY_MS) continue;
        if (!old || c->queue < 0 || (old->queue >= 0 && c->used_at < old->used_at)) old = c;
    }
    if (!old) return NULL;
    if (old->fd >= 0) close(old->fd);
    struct nl_disk_queue *q = &d->q[queue];
    *old = (struct nl_cursor){.queue = queue, .fd = -1, .lo = q->first_file, .hi = q->last_file + 1, .limit = NL_NEVER};
    return old;
}

static int cursor_fd(struct nl_store *s, struct nl_cursor *c)
{
    struct nl_disk_queue *q = &s->disk->q[c->queue];
    if (q->writing && c->file == q->last_file) {         // on FAT a second handle would not see what is new
        if (q->fd < 0) q->fd = open(nl_path(s, c->queue, c->file, false), O_RDWR);
        q->used_at = s->disk->cfg.mono_ms();
        return q->fd;
    }
    if (c->fd < 0) c->fd = open(nl_path(s, c->queue, c->file, c->store), O_RDONLY);
    return c->fd;
}

// Bytes of the cursor's file from off on, `need` of them at least when the file has them. Small records come many to a read.
// Written bytes never change, so what the buffer holds stays right until it is used for something else.
static enum nl_reach view(struct nl_store *s, const struct nl_cursor *c, int fd, uint32_t off, uint32_t need, uint32_t want, bool wait,
                          const uint8_t **p, uint32_t *got)
{
    struct nl_disk *d = s->disk;
    *got = 0;
    if (fd < 0) return NL_BROKEN;
    if (c->squeezed) return nl_unpack(s, c, fd, off, need, wait, p, got);
    if (d->io_queue != c->queue || d->io_file != c->file || off < d->io_off || off > d->io_off + d->io_len || d->io_off + d->io_len - off < need) {
        d->io_queue = -1;
        if (!(c->store ? nl_plain(s, c, fd, off, d->cfg.io, want, got) : nl_read_at(fd, off, d->cfg.io, want, got))) return NL_BROKEN;
        d->io_queue = c->queue;
        d->io_file = c->file;
        d->io_off = off;
        d->io_len = *got;
    }
    *p = d->cfg.io + (off - d->io_off);
    *got = d->io_len - (off - d->io_off);
    return NL_THERE;
}

static bool enter_file(struct nl_store *s, struct nl_cursor *c, uint64_t file)
{
    struct nl_info i;
    if (c->fd >= 0) close(c->fd);
    c->fd = -1;
    if (file_head(s, c->queue, file, &i, &c->fd) != HEAD_OK) return false;
    c->store = i.kind != NL_WAL;
    c->squeezed = i.kind == NL_ZSTD;
    c->encrypted = i.encrypted;
    c->data_at = i.data_at;
    c->data_len = i.data_len;
    c->file = file;
    c->id = i.before;
    c->off = i.size;
    c->found = true;
    return true;
}

// Where a file begins, from memory when it is known. Only for finished files: their numbers are never used again.
static enum nl_head begin_of(struct nl_store *s, int queue, uint64_t file, uint64_t *before)
{
    struct nl_begin *b = &s->disk->begins[(file * 31 + (unsigned)queue * 97) % NL_BEGINS];
    struct nl_info i;
    if (b->queue == queue && b->file == file) { *before = b->before; return HEAD_OK; }
    enum nl_head h = file_head(s, queue, file, &i, NULL);
    if (h == HEAD_OK) *before = i.before;
    if (h == HEAD_OK && file < s->disk->q[queue].last_file) *b = (struct nl_begin){file, *before, queue};
    return h;
}

// The roundest number between lo and hi: other searches come by the same ones, so they are remembered.
static uint64_t middle(uint64_t lo, uint64_t hi)
{
    uint64_t m = hi - 1;
    while ((m & (m - 1)) > lo) m &= m - 1;
    return m;
}

static enum nl_find find(struct nl_store *s, struct nl_cursor *c, uint64_t id, uint32_t *len, uint64_t *avail)
{
    struct nl_disk *d = s->disk;
    struct nl_disk_queue *q = &d->q[c->queue];
    if (!c->found) {                                     // one file header per call
        if (c->hi - c->lo > 1) {
            uint64_t mid = middle(c->lo, c->hi), f = mid, before = 0;
            while (f > c->lo && begin_of(s, c->queue, f, &before) != HEAD_OK) f--;
            if (f == c->lo) c->hi = mid;
            else if (before <= id) c->lo = f;
            else { c->hi = f; c->limit = before; }
            return NL_BUSY_YET;
        }
        if (!enter_file(s, c, c->lo)) { *avail = nl_add(id, 1); return NL_GONE; }
        if (c->hi > q->last_file) c->limit = q->next;
    }
    int fd = cursor_fd(s, c);
    uint32_t got = 0;
    uint64_t since = d->cfg.mono_ms();
    bool growing = q->writing && c->file == q->last_file, over = false;
    for (int k = 0; !over && (k == 0 || d->cfg.mono_ms() - since < d->cfg.step_ms); k++) {
        // Reads end where a sector ends: one command for the card. From record to record one sector is enough when they are big.
        uint32_t left = 512 - c->off % 512, want = c->big ? (left < 5 ? left + 512 : left) : left + (d->cfg.io_cap < 4096 ? 0 : 3584);
        const uint8_t *io = d->cfg.io;
        enum nl_reach there = view(s, c, fd, c->off, c->off ? 5 : HEAD_MAX, want, false, &io, &got);
        if (there == NL_LATER) return NL_BUSY_YET;
        if (there == NL_BROKEN) { d->errors++; got = 0; }
        uint32_t at = 0;
        if (c->off == 0) {                               // a store file: the log file's header lies inside
            uint64_t before;
            if (head_in(io, got, &before, &at) != HEAD_OK || before != c->id) at = got = 0;
        }
        for (;;) {
            if (growing && c->id >= q->next) { over = true; break; }
            if (at >= got) { over = got == 0; break; }
            struct normfs_uintn_varint32_decode_result v = normfs_uintn_varint32_decode(io + at, got - at);
            if (v.status != NORMFS_UINTN_VARINT_OK) {
                over = at == 0 || v.status != NORMFS_UINTN_VARINT_ERR_TRUNCATED;
                break;
            }
            if (c->id == id) {
                c->off += at;
                *len = v.value;
                d->from_store = c->store;
                return NL_FOUND;
            }
            uint64_t next = (uint64_t)at + v.consumed + v.value + 4;
            if (next > UINT32_MAX - c->off) { over = true; break; }
            c->id++;
            at = (uint32_t)next;
        }
        c->big = got > 0 && at >= got + 512;
        c->off += at;
    }
    if (!over) return NL_BUSY_YET;
    for (uint64_t f = c->file + 1; f <= q->last_file; f++) {     // this file has no more: the next one
        if (!enter_file(s, c, f)) continue;
        c->limit = c->id;
        if (c->id <= id) return NL_BUSY_YET;
        *avail = c->id;                                  // ids are missing between the files
        return NL_GONE;
    }
    *avail = q->next > id ? q->next : nl_add(id, 1);
    return NL_GONE;
}

enum nl_find nl_disk_find(struct nl_store *s, int queue, uint64_t id, uint32_t *len, uint64_t *avail)
{
    struct nl_disk *d = s->disk;
    enum nl_find r = NL_GONE;
    if (d) {
        if (d->cfg.try_lock && !d->cfg.try_lock(d->cfg.lock_arg)) {
            uint64_t t = d->cfg.mono_ms();
            if (!d->refused) d->refused_at = t;
            d->refused = true;
            if (t - d->refused_at < TURN_MS) return NL_BUSY_YET;
            lock(d);
        } else if (!d->cfg.try_lock) lock(d);
        d->refused = false;
        struct nl_disk_queue *q = &d->q[queue];
        if (q->on && q->has_files && id < q->next) {
            if (id < q->first_id) {
                *avail = q->first_id;
            } else {
                uint64_t now = d->cfg.mono_ms();
                d->read_at = now;
                struct nl_cursor *c = take_cursor(d, queue, id, now);
                r = NL_BUSY_YET;
                if (c) {
                    c->want = id;
                    c->used_at = now;
                    r = find(s, c, id, len, avail);
                    note(d, now, &d->find_ms);
                    if (r == NL_BUSY_YET && d->packer_has_work) { d->refused = true; d->refused_at = now; }     // no hurry
                    c->busy = r != NL_GONE;              // FOUND: until the record is taken
                }
            }
            unlock(d);
            return r;
        }
        unlock(d);
    }
    if (!nl_first_id(s, queue, avail) || *avail <= id) *avail = nl_add(id, 1);
    return r;
}

enum nl_copy nl_disk_copy(struct nl_store *s, int queue, uint64_t id, uint8_t *out, uint32_t len)
{
    struct nl_disk *d = s->disk;
    enum nl_copy r = NL_AGAIN;                           // no cursor: the file was packed or removed just now
    lock(d);
    for (int i = 0; i < NL_CURSORS; i++) {
        struct nl_cursor *c = &d->cur[i];
        if (c->queue != queue || !c->found || c->id != id || c->want != id) continue;
        uint32_t head = (uint32_t)normfs_uintn_varint32_size(len), done = 0, got, off = c->off;
        uint32_t crc = 0, all = head + len + 4;
        int fd = cursor_fd(s, c);
        uint8_t tail[4];
        enum nl_reach there = NL_THERE;
        r = NL_DAMAGED;
        while (fd >= 0 && done < all) {                  // through the buffer: out may be memory that the card cannot fill
            uint32_t n = d->cfg.io_cap - (off + done) % 512;             // whole sectors after the first piece
            if (n > all - done) n = all - done;
            const uint8_t *io;
            there = view(s, c, fd, off + done, n, n, true, &io, &got);
            if (there != NL_THERE || got < n) break;
            for (uint32_t k = 0; k < n;) {
                uint32_t p = done + k, m;
                if (p < head) { m = head - p < n - k ? head - p : n - k; crc = normfs_crc32c(crc, io + k, m); }
                else if (p < head + len) {
                    m = head + len - p < n - k ? head + len - p : n - k;
                    crc = normfs_crc32c(crc, io + k, m);
                    memcpy(out + (p - head), io + k, m);
                } else { m = n - k; memcpy(tail + (p - head - len), io + k, m); }
                k += m;
            }
            done += n;
        }
        c->busy = false;
        if (there == NL_LATER) { r = NL_AGAIN; break; }  // the packer has the memory now
        if (done == all && normfs_uintn_le32_read(tail) == crc) {
            r = NL_COPIED;
        } else {                                         // cut off when the power went? Then the next start wrote this id again
            struct nl_disk_queue *q = &d->q[queue];
            uint64_t before = NL_NEVER, f = c->file + 1;
            while (f <= q->last_file && begin_of(s, queue, f, &before) != HEAD_OK) f++;
            if (f <= q->last_file && before <= id && enter_file(s, c, f)) { c->limit = c->id; r = NL_AGAIN; break; }
        }
        c->id++;
        c->off = off + all;
        break;
    }
    unlock(d);
    return r;
}

// ---- copying to a bucket

void nl_disk_uploads(struct nl_store *s, bool on)
{
    struct nl_disk *d = s->disk;
    if (!d) return;
    lock(d);
    up_close(d);
    d->uploads = on;
    for (int i = 0; i < NL_QUEUES; i++) d->q[i].sent = d->q[i].left_out = 0;
    unlock(d);
}

uint64_t nl_disk_upload_at(struct nl_store *s, int queue)
{
    lock(s->disk);
    const struct nl_disk_queue *q = &s->disk->q[queue];
    uint64_t n = !q->on && q->sent == 0 ? 1 : q->left_out ? q->left_out : q->sent;
    unlock(s->disk);
    return n;
}

void nl_disk_upload_from(struct nl_store *s, int queue, uint64_t file)
{
    lock(s->disk);
    if (s->disk->q[queue].on) s->disk->q[queue].sent = file;
    unlock(s->disk);
}

static uint64_t up_begin(const struct nl_disk_queue *q) { return q->sent > q->first_file ? q->sent : q->first_file; }

uint64_t nl_disk_upload_left(struct nl_store *s)
{
    uint64_t n = 0;
    if (!s->disk) return 0;
    lock(s->disk);
    for (int i = 0; i < s->queue_count; i++) {
        const struct nl_disk_queue *q = &s->disk->q[i];
        if (q->has_files && q->archive && !(s->disk->skip && s->disk->skip(s->queues[i].name)) && q->pack_next > up_begin(q)) n += q->pack_next - up_begin(q);
    }
    unlock(s->disk);
    return n;
}

bool nl_disk_upload_next(struct nl_store *s, struct nl_upload *out, char *key, size_t cap, const char *prefix)
{
    struct nl_disk *d = s->disk;
    bool found = false;
    lock(d);
    up_close(d);
    for (int k = 0; k < s->queue_count && !found; k++) {
        int i = (d->up.turn + k) % s->queue_count;
        struct nl_disk_queue *q = &d->q[i];
        if (!q->on || !q->has_files || !q->archive || q->sent == 0 || (d->skip && d->skip(s->queues[i].name))) continue;
        q->sent = up_begin(q);
        if (q->left_out && q->left_out < q->first_file) q->left_out = 0;
        for (int tries = 0; tries < 8 && q->sent < q->pack_next; tries++, q->sent++) {
            struct stat st;
            errno = 0;
            int fd = open(nl_path(s, i, q->sent, true), O_RDONLY);
            if (fd < 0 && errno != ENOENT) break;        // the card has a problem: later
            if (fd < 0) { if (!q->left_out && stat(nl_path(s, i, q->sent, false), &st) == 0) q->left_out = q->sent; continue; }
            if (fstat(fd, &st) != 0) { close(fd); break; }
            d->up = (struct nl_upload){.queue = i, .fd = fd, .turn = i + 1, .file = q->sent, .size = (uint32_t)st.st_size, .old = q->sent < q->born};
            const char *full = nl_path(s, i, q->sent, true), *rel = strstr(full, "/store/");
            for (const char *r = rel; r && (r = strstr(r + 1, "/store/")) != NULL;) rel = r;         // the last one: a queue may have such a name
            snprintf(key, cap, "%s%s%s", prefix, s->queues[i].name + 1, rel + 6);
            *out = d->up;
            found = true;
            break;
        }
    }
    unlock(d);
    return found;
}

bool nl_disk_upload_read(struct nl_store *s, uint32_t off, uint8_t *to, uint32_t n)
{
    struct nl_disk *d = s->disk;
    bool ok = true;
    for (uint32_t got; ok && n > 0; off += got, to += got, n -= got) {
        uint32_t k = n < d->cfg.io_cap ? n : d->cfg.io_cap;
        lock(d);
        d->io_queue = -1;                                // the card reads fast only into this buffer
        ok = d->up.fd >= 0 && nl_read_at(d->up.fd, off, d->cfg.io, k, &got) && got == k;
        if (ok) memcpy(to, d->cfg.io, k);
        unlock(d);
        if (!ok) break;
    }
    return ok;
}

void nl_disk_upload_done(struct nl_store *s, bool sent)
{
    struct nl_disk *d = s->disk;
    lock(d);
    if (sent && d->up.queue >= 0 && d->q[d->up.queue].sent == d->up.file) d->q[d->up.queue].sent++;
    up_close(d);
    unlock(d);
}
