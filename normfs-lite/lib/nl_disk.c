#include "nl_disk.h"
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

static void lock(struct nl_disk *d) { if (d->cfg.lock) d->cfg.lock(d->cfg.lock_arg); }
static void unlock(struct nl_disk *d) { if (d->cfg.unlock) d->cfg.unlock(d->cfg.lock_arg); }
static void slock(struct nl_store *s) { if (s->lock) s->lock(s->lock_arg); }
static void sunlock(struct nl_store *s) { if (s->unlock) s->unlock(s->lock_arg); }

void nl_disk_init(struct nl_disk *d, const struct nl_disk_config *cfg, struct nl_store *s)
{
    memset(d, 0, sizeof *d);
    d->cfg = *cfg;
    for (int i = 0; i < NL_QUEUES; i++) d->q[i].fd = -1;
    for (int i = 0; i < NL_BEGINS; i++) d->begins[i].queue = -1;
    for (int i = 0; i < NL_CURSORS; i++) d->cur[i] = (struct nl_cursor){.queue = -1, .fd = -1};
    d->io_queue = -1;
    s->disk = d;
}

// ---- files

static size_t wal_dir(struct nl_store *s, int queue)
{
    return (size_t)snprintf(s->disk->path, sizeof s->disk->path, "%s%s/wal", s->disk->cfg.root, s->queues[queue].name);
}

// 1 -> wal/001.wal, 0x1234 -> wal/001/234.wal
static const char *wal_path(struct nl_store *s, int queue, uint64_t file)
{
    char *p = s->disk->path;
    size_t n = wal_dir(s, queue);
    int groups = 1;
    while (groups < 6 && file >> (12 * groups)) groups++;
    for (int g = groups - 1; g >= 0; g--)
        n += (size_t)snprintf(p + n, sizeof s->disk->path - n, "/%03x", (unsigned)(file >> (12 * g) & 0xfff));
    snprintf(p + n, sizeof s->disk->path - n, ".wal");
    return p;
}

static bool make_dirs(char *path, size_t from)           // every folder of a file's path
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

// The smallest and the largest file number under d->path
static void scan(struct nl_disk *d, size_t n, uint64_t above, int depth, uint64_t *min, uint64_t *max)
{
    DIR *dir = opendir(d->path);
    if (!dir) return;
    for (struct dirent *e; (e = readdir(dir));) {
        size_t len = strlen(e->d_name);
        int v = len == 3 || (len == 7 && strcasecmp(e->d_name + 3, ".wal") == 0) ? hex3(e->d_name) : -1;
        if (v < 0) continue;
        uint64_t id = above << 12 | (unsigned)v;
        if (len == 7) {
            if (id < *min) *min = id;
            if (id > *max) *max = id;
        } else if (depth < 5 && n + 5 < sizeof d->path) {
            memcpy(d->path + n, "/", 1);
            memcpy(d->path + n + 1, e->d_name, 4);
            scan(d, n + 4, id, depth + 1, min, max);
            d->path[n] = 0;
        }
    }
    closedir(dir);
}

static bool read_at(int fd, uint32_t off, uint8_t *out, uint32_t len, uint32_t *got)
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

enum head { HEAD_OK, HEAD_EMPTY, HEAD_MISSING, HEAD_BAD };

static enum head read_head(int fd, uint64_t *before, uint32_t *size)
{
    uint8_t b[HEAD_MAX];
    uint32_t got;
    if (!read_at(fd, 0, b, sizeof b, &got)) return HEAD_BAD;
    struct normfs_wal_header_decode_result r = normfs_wal_header_v1_decode(b, got);
    if (got < 8 || r.status == NORMFS_WAL_HEADER_ERR_TRUNCATED) return HEAD_EMPTY;
    if (r.status != NORMFS_WAL_HEADER_OK) return HEAD_BAD;
    if (r.consumed + 4 > got) return HEAD_EMPTY;
    if (normfs_crc32c(0, b, r.consumed) != normfs_uintn_le32_read(b + r.consumed)) return HEAD_BAD;
    *before = r.header.num_entries_before;
    *size = (uint32_t)r.consumed + 4;
    return HEAD_OK;
}

static enum head file_head(struct nl_store *s, int queue, uint64_t file, uint64_t *before, uint32_t *size, int *keep)
{
    struct nl_disk_queue *q = &s->disk->q[queue];
    bool growing = q->writing && file == q->last_file && q->fd >= 0;
    int fd = growing ? q->fd : open(wal_path(s, queue, file), O_RDONLY);
    if (fd < 0) return errno == ENOENT ? HEAD_MISSING : HEAD_BAD;
    enum head h = read_head(fd, before, size);
    if (keep && !growing && h == HEAD_OK) *keep = fd;
    else if (!growing) close(fd);
    return h;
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
            if (!read_at(fd, off, b + have, d->cfg.io_cap - have, &got)) return false;
            off += got;
            have += got;
        }
        struct normfs_uintn_varint32_decode_result v = normfs_uintn_varint32_decode(b + at, have - at);
        if (v.status != NORMFS_UINTN_VARINT_OK) return true;
        uint64_t left = (uint64_t)v.consumed + v.value;
        uint32_t crc = 0;
        while (left > 0) {                               // a record may be larger than the buffer
            if (at == have) {
                if (!read_at(fd, off, b, d->cfg.io_cap, &got)) return false;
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
            if (!read_at(fd, off, b + have, d->cfg.io_cap - have, &got)) return false;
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

uint64_t nl_disk_open(struct nl_store *s, int queue, uint32_t file_size, uint32_t files)
{
    struct nl_disk *d = s->disk;
    struct nl_disk_queue *q = &d->q[queue];
    *q = (struct nl_disk_queue){.fd = -1, .file_size = file_size, .files = files < 2 ? 2 : files, .new_file = 1};
    if (files == 0) return 0;
    struct stat st;
    size_t n = wal_dir(s, queue);
    // Archives are part 3. Without reading them the ids are not known, and a wrong id would damage the queue.
    memcpy(d->path + n - 3, "store", 6);
    if (stat(d->path, &st) == 0) { d->errors++; return 0; }
    n = wal_dir(s, queue);
    uint64_t min = UINT64_MAX, max = 0, next = 0;
    scan(d, n, 0, 0, &min, &max);
    q->on = true;
    if (min > max) return 0;
    q->has_files = true;
    q->first_file = min;
    q->last_file = max;
    q->new_file = max + 1;
    bool any = false, headOnly = false;
    uint64_t start = 0;
    for (uint64_t f = max;; f--) {                       // as NormFS: an empty last file is written again, a damaged one is left alone
        uint64_t before = 0, records = 0;
        uint32_t size = 0;
        int fd = -1;
        enum head h = file_head(s, queue, f, &before, &size, &fd);
        bool whole = h == HEAD_OK && count(d, fd, size, &records);
        if (fd >= 0) close(fd);
        if (f == max && (h == HEAD_EMPTY || (whole && records == 0))) q->new_file = max;
        if (h == HEAD_OK && !headOnly) { headOnly = true; start = before; }
        if (records > 0) { any = true; next = before + records; break; }
        if (f == min) break;
    }
    if (!any) next = start;                              // only empty files: go on where they would have
    q->next = next;
    q->first_id = next;
    for (uint64_t f = min; f <= max; f++) {
        uint32_t size;
        if (file_head(s, queue, f, &q->first_id, &size, NULL) == HEAD_OK) { q->first_file = f; break; }
    }
    return next;
}

// ---- writing

static void close_file(struct nl_disk_queue *q)
{
    if (q->fd >= 0) close(q->fd);
    q->fd = -1;
}

static void forget_cursors(struct nl_disk *d, int queue, uint64_t file)
{
    for (int i = 0; i < NL_CURSORS; i++) {
        struct nl_cursor *c = &d->cur[i];
        if (c->queue != queue || (c->found && c->file != file) || (!c->found && c->lo > file)) continue;
        if (c->fd >= 0) close(c->fd);
        *c = (struct nl_cursor){.queue = -1, .fd = -1};
    }
}

static void drop_oldest(struct nl_store *s, int queue)
{
    struct nl_disk_queue *q = &s->disk->q[queue];
    forget_cursors(s->disk, queue, q->first_file);
    char *p = (char *)wal_path(s, queue, q->first_file);
    unlink(p);
    if ((q->first_file & 0xfff) == 0xfff && q->first_file > 0xfff) { *strrchr(p, '/') = 0; rmdir(p); }
    while (++q->first_file <= q->last_file) {
        uint32_t size;
        uint64_t before;
        if (file_head(s, queue, q->first_file, &before, &size, NULL) == HEAD_OK) { q->first_id = before; return; }
    }
    q->first_file = q->last_file;
    q->first_id = q->next;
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
    char *p = (char *)wal_path(s, queue, q->new_file);
    q->fd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0666);
    if (q->fd < 0 && make_dirs(p, strlen(d->cfg.root))) q->fd = open(p, O_RDWR | O_CREAT | O_TRUNC, 0666);
    if (q->fd < 0) return false;
    if (write(q->fd, b, len) != (ssize_t)len) { close_file(q); return false; }       // the same number is tried again
    if (!q->has_files) { q->first_file = q->new_file; q->first_id = q->next; }
    q->has_files = q->writing = q->dirty = true;
    q->last_file = q->new_file++;
    q->len = len;
    q->part = 0;
    q->sync_at = d->cfg.mono_ms();
    while (q->last_file - q->first_file + 1 > q->files) drop_oldest(s, queue);
    return true;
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
    if (why == ENOSPC && q->has_files && q->first_file < q->last_file) { drop_oldest(s, queue); return; }
    if (++q->bad >= 5) q->on = false;                    // the card is gone: go on in memory
}

// One piece of one queue. False: nothing waits.
static bool write_some(struct nl_store *s, int queue)
{
    struct nl_disk *d = s->disk;
    struct nl_disk_queue *q = &d->q[queue];
    struct nl_queue *m = &s->queues[queue];
    if (!q->on || !m->ready) return false;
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
    sunlock(s);
    if (!waits) return false;
    if (!there) q->writing = false;                      // ids jump: that needs a new file
    if (!q->writing || (q->part == 0 && q->len >= q->file_size)) {
        if (!begin_file(s, queue)) { failed(s, queue); return true; }
    } else if (q->fd < 0) {
        q->fd = open(wal_path(s, queue, q->last_file), O_RDWR);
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
    if (lseek(q->fd, (off_t)q->len, SEEK_SET) < 0 || write(q->fd, d->cfg.io + shift, n) != (ssize_t)n) { failed(s, queue); return true; }
    uint64_t now = d->cfg.mono_ms();
    if (now - t > d->slowest_ms) d->slowest_ms = (uint32_t)(now - t);
    if (!q->dirty) q->sync_at = now;
    q->dirty = true;
    q->used_at = now;
    q->bad = 0;
    q->len += n;
    d->written += n;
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
    for (int i = 0; d && i < s->queue_count; i++) {
        struct nl_disk_queue *q = &d->q[i];
        lock(d);
        did |= write_some(s, i);
        uint64_t now = d->cfg.mono_ms();
        if (q->dirty && q->fd >= 0 && now - q->sync_at >= d->cfg.sync_ms) {
            if (fsync(q->fd) != 0) failed(s, i);
            q->dirty = false;
        }
        if (!q->dirty && q->fd >= 0 && now - q->used_at > IDLE_MS) close_file(q);
        unlock(d);
    }
    return did;
}

void nl_disk_sync(struct nl_store *s)
{
    struct nl_disk *d = s->disk;
    for (int i = 0; d && i < s->queue_count; i++) {
        lock(d);
        while (write_some(s, i)) {}
        if (d->q[i].dirty && d->q[i].fd >= 0) fsync(d->q[i].fd);
        d->q[i].dirty = false;
        unlock(d);
    }
}

void nl_disk_make_room(struct nl_store *s, int queue, uint64_t up_to)
{
    struct nl_disk *d = s->disk;
    lock(d);
    while (d->q[queue].on && d->q[queue].next <= up_to && write_some(s, queue)) {}
    unlock(d);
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
        if (q->fd < 0) q->fd = open(wal_path(s, c->queue, c->file), O_RDWR);
        q->used_at = s->disk->cfg.mono_ms();
        return q->fd;
    }
    if (c->fd < 0) c->fd = open(wal_path(s, c->queue, c->file), O_RDONLY);
    return c->fd;
}

// Bytes of the cursor's file from off on, `need` of them at least when the file has them. Small records come many to a read.
// Written bytes never change, so what the buffer holds stays right until it is used for something else.
static bool view(struct nl_disk *d, const struct nl_cursor *c, int fd, uint32_t off, uint32_t need, uint32_t want, const uint8_t **p, uint32_t *got)
{
    if (d->io_queue != c->queue || d->io_file != c->file || off < d->io_off || off > d->io_off + d->io_len || d->io_off + d->io_len - off < need) {
        d->io_queue = -1;
        if (fd < 0 || !read_at(fd, off, d->cfg.io, want, got)) return false;
        d->io_queue = c->queue;
        d->io_file = c->file;
        d->io_off = off;
        d->io_len = *got;
    }
    *p = d->cfg.io + (off - d->io_off);
    *got = d->io_len - (off - d->io_off);
    return true;
}

static bool enter_file(struct nl_store *s, struct nl_cursor *c, uint64_t file)
{
    uint64_t before;
    uint32_t size;
    if (c->fd >= 0) close(c->fd);
    c->fd = -1;
    if (file_head(s, c->queue, file, &before, &size, &c->fd) != HEAD_OK) return false;
    c->file = file;
    c->id = before;
    c->off = size;
    c->found = true;
    return true;
}

// Where a file begins, from memory when it is known. Only for finished files: their numbers are never used again.
static enum head begin_of(struct nl_store *s, int queue, uint64_t file, uint64_t *before)
{
    struct nl_begin *b = &s->disk->begins[(file * 31 + (unsigned)queue * 97) % NL_BEGINS];
    uint32_t size;
    if (b->queue == queue && b->file == file) { *before = b->before; return HEAD_OK; }
    enum head h = file_head(s, queue, file, before, &size, NULL);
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
        if (!view(d, c, fd, c->off, 5, want, &io, &got)) { d->errors++; got = 0; }
        uint32_t at = 0;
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
                struct nl_cursor *c = take_cursor(d, queue, id, now);
                r = NL_BUSY_YET;
                if (c) {
                    c->want = id;
                    c->used_at = now;
                    r = find(s, c, id, len, avail);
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
    enum nl_copy r = NL_DAMAGED;
    lock(d);
    for (int i = 0; i < NL_CURSORS; i++) {
        struct nl_cursor *c = &d->cur[i];
        if (c->queue != queue || !c->found || c->id != id || c->want != id) continue;
        uint32_t head = (uint32_t)normfs_uintn_varint32_size(len), done = 0, got, off = c->off;
        uint32_t crc = 0, all = head + len + 4;
        int fd = cursor_fd(s, c);
        uint8_t tail[4];
        while (fd >= 0 && done < all) {                  // through the buffer: out may be memory that the card cannot fill
            uint32_t n = d->cfg.io_cap - (off + done) % 512;             // whole sectors after the first piece
            if (n > all - done) n = all - done;
            const uint8_t *io;
            if (!view(d, c, fd, off + done, n, n, &io, &got) || got < n) break;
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
