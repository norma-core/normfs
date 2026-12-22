#include "nl_store.h"
#include <string.h>
#include "normfs/queue_name.h"
#include "normfs/wal_entry.h"

static void lock(struct nl_store *s) { if (s->lock) s->lock(s->lock_arg); }
static void unlock(struct nl_store *s) { if (s->unlock) s->unlock(s->lock_arg); }

void nl_store_init(struct nl_store *s, uint8_t *arena, size_t arena_len, const struct nl_rule *rules, int rule_count,
                   const uint8_t instance_id[32])
{
    memset(s, 0, sizeof *s);
    s->arena = arena;
    s->arena_len = arena_len;
    s->rules = rules;
    s->rule_count = rule_count;
    memcpy(s->instance_id, instance_id, 32);
    for (int i = 0; i < 32; i++) {
        s->instance_hex[2 * i] = "0123456789abcdef"[instance_id[i] >> 4];
        s->instance_hex[2 * i + 1] = "0123456789abcdef"[instance_id[i] & 15];
    }
}

// "x" becomes "/<instance>/x", "/a//b/" becomes "/a/b". 0: too long.
static size_t full_name(const struct nl_store *s, const char *name, size_t len, char *out)
{
    char tmp[NL_NAME_MAX];
    size_t n = 0;
    if (len == 0 || name[0] != '/') {
        tmp[n++] = '/';
        memcpy(tmp + n, s->instance_hex, 64);
        n += 64;
        tmp[n++] = '/';
    }
    if (len > sizeof tmp - n) return 0;
    memcpy(tmp + n, name, len);
    return normfs_queue_name_canonical((const uint8_t *)tmp, n + len, (uint8_t *)out);
}

int nl_queue_open(struct nl_store *s, const char *name, size_t len)
{
    char full[NL_NAME_MAX];
    size_t n = full_name(s, name, len, full);
    if (n == 0 || !normfs_queue_name_ok((const uint8_t *)full, n, 0)) return -1;
    lock(s);
    int q = 0;
    while (q < s->queue_count && (s->queues[q].name_len != n || memcmp(s->queues[q].name, full, n) != 0)) q++;
    if (q == s->queue_count) {
        if (q == NL_QUEUES) {
            q = -1;
        } else {
            memcpy(s->queues[q].name, full, n);
            s->queues[q].name_len = (uint16_t)n;
            s->queue_count++;
        }
    }
    unlock(s);
    return q;
}

// Cuts the queue's pages from the arena.
static bool give_pages(struct nl_store *s, struct nl_queue *q)
{
    const char *shortName = q->name;
    size_t n = q->name_len;
    if (n > 66 && q->name[0] == '/' && memcmp(q->name + 1, s->instance_hex, 64) == 0 && q->name[65] == '/') {
        shortName += 66;
        n -= 66;
    }
    const struct nl_rule *r = NULL;
    for (int i = 0; i < s->rule_count && !r; i++) {
        size_t p = strlen(s->rules[i].prefix);
        if (p <= n && memcmp(shortName, s->rules[i].prefix, p) == 0) r = &s->rules[i];
    }
    if (!r || r->pages < 2 || s->pages_used + r->pages > NL_PAGES ||
        (uint64_t)r->pages * r->page_size > s->arena_len - s->arena_used) return false;
    struct normfs_wal_page *pages = &s->pages[s->pages_used];
    uint8_t *mem = s->arena + s->arena_used;
    for (uint32_t i = 0; i < r->pages; i++) normfs_wal_page_init(&pages[i], mem + (size_t)i * r->page_size, r->page_size, i, 0);
    normfs_wal_ring_init(&q->ring, pages, mem, r->pages, r->page_size, 0);
    s->pages_used += r->pages;
    s->arena_used += (size_t)r->pages * r->page_size;
    uint32_t max = r->page_size - 4;     // NormFS's max_record_len: the largest record whose frame fits an empty page
    while (max > 0 && normfs_wal_entry_v1_size(max) + 4 > r->page_size) max--;
    q->max_record = max;
    q->ready = true;
    return true;
}

// Empties the oldest page and goes on there. NormFS keeps what is not on disk yet; here the oldest page may always go.
static bool rotate(struct normfs_wal_ring *ring)
{
    struct normfs_wal_ring_reusable_result f = normfs_wal_ring_find_reusable(ring);
    if (!f.found) {
        size_t oldest = ring->active;
        for (size_t i = 0; i < ring->page_count; i++)
            if (i != ring->active && (oldest == ring->active || ring->pages[i].first_entry_id < ring->pages[oldest].first_entry_id)) oldest = i;
        normfs_wal_ring_set_essential(ring, ring->pages[oldest].last_entry_id + 1);
        f = normfs_wal_ring_find_reusable(ring);
        if (!f.found) return false;
    }
    normfs_wal_ring_rotate_to(ring, f.index);
    return true;
}

bool nl_append(struct nl_store *s, int queue, const struct nl_record *rec, size_t count, uint64_t *first_id)
{
    if (queue < 0 || queue >= s->queue_count) return false;
    struct nl_queue *q = &s->queues[queue];
    lock(s);
    bool ok = q->ready || give_pages(s, q);
    for (size_t i = 0; ok && i < count; i++) ok = rec[i].len <= q->max_record;
    if (ok) *first_id = q->ring.next_entry_id;
    for (size_t i = 0; ok && i < count; i++) {
        struct normfs_wal_ring_append_result r = normfs_wal_ring_try_append(&q->ring, rec[i].data, rec[i].len);
        if (r.status == NORMFS_WAL_RING_NEEDS_ROTATE) {
            ok = rotate(&q->ring);
            if (ok) r = normfs_wal_ring_try_append(&q->ring, rec[i].data, rec[i].len);
        }
        ok = ok && r.status == NORMFS_WAL_RING_OK;       // cannot fail: the size was checked and the page is empty
    }
    unlock(s);
    return ok;
}

bool nl_last_id(struct nl_store *s, int queue, uint64_t *last)
{
    struct nl_queue *q = &s->queues[queue];
    lock(s);
    bool ok = q->ready && q->ring.next_entry_id > 0;
    if (ok) *last = q->ring.next_entry_id - 1;
    unlock(s);
    return ok;
}

bool nl_first_id(struct nl_store *s, int queue, uint64_t *first)
{
    struct nl_queue *q = &s->queues[queue];
    bool ok = false;
    lock(s);
    for (size_t i = 0; q->ready && i < q->ring.page_count; i++) {
        const struct normfs_wal_page *p = &q->ring.pages[i];
        if (p->count == 0) continue;
        if (!ok || p->first_entry_id < *first) *first = p->first_entry_id;
        ok = true;
    }
    unlock(s);
    return ok;
}

int64_t nl_read_copy(struct nl_store *s, int queue, uint64_t id, uint8_t *out, size_t cap)
{
    struct nl_queue *q = &s->queues[queue];
    int64_t len = -1;
    lock(s);
    if (q->ready) {
        struct normfs_wal_ring_seek_result k = normfs_wal_ring_seek(&q->ring, id);
        if (k.found) {
            struct normfs_wal_page *p = &q->ring.pages[k.page_index];
            uint32_t off = normfs_wal_page_offset(p, k.index);
            struct normfs_wal_entry_decode_result d = normfs_wal_entry_v1_decode(p->buf + off, p->used_bytes - off);
            if (d.status == NORMFS_WAL_ENTRY_OK) {
                len = (int64_t)d.record_size;
                if (d.record_size <= cap) memcpy(out, p->buf + off + d.record_offset, d.record_size);
            }
        }
    }
    unlock(s);
    return len;
}
