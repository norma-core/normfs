#include "nl_pack.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#include "nl_math.h"
#include "normfs/crc32c.h"
#include "normfs/store_header.h"
#include "uintn/le.h"
#define ZSTD_STATIC_LINKING_ONLY
#include "zstd.h"

#define AUTH (16 + 2 * NL_SIG)
#define NONCE 12
#define TAG 16
#define IN (16 * 1024)                   // decoder: a piece of the file
#define WIN (48 * 1024)                  // decoder: unpacked bytes at hand
#define OUT (64 * 1024)                  // packer: compressed bytes that wait
#define WINDOW 15                        // zstd's window, 2^x bytes: decides how much memory it takes
#define HOLD_MS 300                      // the packer leaves the memory to a reader that was here so recently ...
#ifndef PATIENCE_MS
#define PATIENCE_MS 30000                // ... but not for ever
#endif
#define AGAIN_MS 10000

static ZSTD_compressionParameters params(void)
{
    ZSTD_compressionParameters p = ZSTD_getCParams(1, ZSTD_CONTENTSIZE_UNKNOWN, 0);
    p.windowLog = WINDOW;
    if (p.hashLog > WINDOW) p.hashLog = WINDOW;
    if (p.chainLog > WINDOW) p.chainLog = WINDOW;
    return p;
}

size_t nl_vault_work(void)
{
    size_t e = ZSTD_estimateCStreamSize_usingCParams(params()) + OUT, d = ZSTD_estimateDStreamSize((size_t)1 << WINDOW) + IN + WIN;
    return ((e > d ? e : d) + 71) & ~(size_t)63;
}

void nl_vault_start(struct nl_vault *v, const uint8_t seed[32], const uint8_t *public_key, size_t len)
{
    struct nl_shake h;
    memcpy(v->seed, seed, 32);
    nl_shake_init(&h);
    nl_shake_in(&h, public_key, len);
    nl_shake_out(&h, v->tr, 64);
}

enum { IDLE, SQUEEZE, HASH, SIGN, PUBLISH };            // the packer's phases

// ---- reading

enum nl_head nl_store_head(int fd, struct nl_info *i)
{
    uint8_t b[NORMFS_STORE_HEADER_V1_MAX_SIZE];
    uint32_t got;
    off_t size = lseek(fd, 0, SEEK_END);
    // Version 0 (Ed25519, before NormFS 0.7) is left alone.
    if (size < AUTH || size > UINT32_MAX || !nl_read_at(fd, 0, b, 16, &got) || got < 16 || normfs_uintn_le64_read(b) != 1) return HEAD_BAD;
    if (!nl_read_at(fd, AUTH, b, sizeof b, &got)) return HEAD_BAD;
    struct normfs_store_header_decode_result r = normfs_store_header_v1_decode(b, got);
    if (r.status != NORMFS_STORE_HEADER_OK || r.header.compression == 2) return HEAD_BAD;        // 2: xz, only in very old files
    uint32_t around = AUTH + (uint32_t)r.consumed + (r.header.encryption ? NONCE + TAG : 0);
    if (size < around) return HEAD_BAD;
    *i = (struct nl_info){.kind = r.header.compression ? NL_ZSTD : NL_PLAIN, .encrypted = r.header.encryption != 0, .before = r.header.num_entries_before,
                          .records = r.header.num_entries, .data_at = AUTH + (uint32_t)r.consumed + (r.header.encryption ? NONCE : 0),
                          .data_len = (uint32_t)size - around};
    return HEAD_OK;
}

static void use_key(struct nl_store *s, int queue, uint64_t file)
{
    struct nl_disk *d = s->disk;
    uint8_t key[32], nonce[12];
    if (d->key_queue == queue && d->key_file == file) return;
    nl_file_key(d->cfg.vault->seed, s->queues[queue].name, s->queues[queue].name_len, file, key, nonce);
    nl_cipher_start(&d->cipher, key, nonce);
    memset(key, 0, sizeof key);
    d->key_queue = queue;
    d->key_file = file;
}

bool nl_plain(struct nl_store *s, const struct nl_cursor *c, int fd, uint32_t off, uint8_t *out, uint32_t len, uint32_t *got)
{
    *got = 0;
    if (off >= c->data_len) return true;
    if (len > c->data_len - off) len = c->data_len - off;
    if (!nl_read_at(fd, c->data_at + off, out, len, got)) return false;
    if (c->encrypted) { use_key(s, c->queue, c->file); nl_cipher_do(&s->disk->cipher, off, out, *got); }
    return true;
}

// A reader needs the memory: the packer drops what it has and begins that file again later.
static bool give_way(struct nl_disk *d)
{
    struct nl_packer *k = &d->pk;
    if (k->forced) return false;
    close(k->in);
    close(k->out);
    k->in = k->out = -1;
    k->phase = IDLE;
    d->packer_has_work = false;
    d->given_up++;
    return true;
}

enum nl_reach nl_unpack(struct nl_store *s, const struct nl_cursor *c, int fd, uint32_t off, uint32_t need, bool wait, const uint8_t **p, uint32_t *got)
{
    struct nl_disk *d = s->disk;
    struct nl_unpacker *u = &d->un;
    if (d->packer_has_work && !give_way(d)) return NL_LATER;
    uint8_t *in = d->cfg.vault->work, *win = in + IN, *ctx = win + WIN;
    uint64_t since = d->cfg.mono_ms();
    // One decoder for all. Who has it keeps it for a while, or two readers of two files would only ever begin again.
    if (u->queue >= 0 && u->owner != c && (u->reached ? since - u->used_at < 50 && since - u->since < 500 : since - u->used_at < 2000)) return NL_LATER;
    if (u->owner != c) { u->owner = c; u->since = since; u->reached = false; }
    u->used_at = since;
    if (u->queue != c->queue || u->file != c->file || off < u->win_at) {
        ZSTD_DCtx *z = ZSTD_initStaticDStream(ctx, (d->cfg.vault->work_cap - IN - WIN) & ~(size_t)7);
        *u = (struct nl_unpacker){.queue = z ? c->queue : -1, .file = c->file, .zstd = z, .owner = c, .since = u->since, .reached = u->reached, .used_at = since};
        if (!z) return NL_BROKEN;
    }
    while (!u->end && u->win_at + u->win_len < (uint64_t)off + need) {
        uint32_t past = off - u->win_at < u->win_len ? off - u->win_at : u->win_len;     // not needed any more
        memmove(win, win + past, u->win_len - past);
        u->win_at += past;
        u->win_len -= past;
        if (u->in_at == u->in_len) {
            uint32_t n = c->data_len - u->read < IN ? c->data_len - u->read : IN, io = d->cfg.io_cap, k;
            for (u->in_at = u->in_len = 0; u->in_len < n; u->in_len += k) {      // through io: the card cannot fill every kind of memory
                uint32_t at = c->data_at + u->read, shift = at % 512, m = io - shift;     // whole sectors to aligned memory: much quicker on the card
                if (m > n - u->in_len) m = n - u->in_len;
                d->io_queue = -1;
                if (!nl_read_at(fd, at, d->cfg.io + shift, m, &k) || k < m) { u->queue = -1; return NL_BROKEN; }
                memcpy(in + u->in_len, d->cfg.io + shift, k);
                u->read += k;
            }
            if (c->encrypted) { use_key(s, c->queue, c->file); nl_cipher_do(&d->cipher, u->read - n, in, n); }
        }
        ZSTD_inBuffer i = {in, u->in_len, u->in_at};
        ZSTD_outBuffer o = {win, WIN, u->win_len};
        size_t r = ZSTD_decompressStream(u->zstd, &o, &i);
        bool moved = i.pos != u->in_at || o.pos != u->win_len;
        u->in_at = (uint32_t)i.pos;
        u->win_len = (uint32_t)o.pos;
        if (ZSTD_isError(r)) { u->queue = -1; return NL_BROKEN; }        // damaged, or its window is larger than our memory
        if (r == 0 || (!moved && u->read == c->data_len)) u->end = true;
        if (!wait && d->cfg.mono_ms() - since >= d->cfg.step_ms && !u->end && u->win_at + u->win_len < (uint64_t)off + need) return NL_LATER;
    }
    u->reached = true;
    u->used_at = d->cfg.mono_ms();
    uint32_t at = off - u->win_at;
    *got = at < u->win_len ? u->win_len - at : 0;
    *p = win + (at < u->win_len ? at : 0);
    return NL_THERE;
}

// ---- packing: one WAL file at a time, in small steps

static void tmp_path(struct nl_disk *d, char *out, size_t cap) { snprintf(out, cap, "%s/tmp/lite.tmp", d->cfg.root); }

// Counts whole records in a stream of pieces, as NormFS does: up to the first one that is cut off or damaged.
static void scan(struct nl_packer *k, const uint8_t *b, uint32_t n)
{
    while (n > 0 && !k->stopped) {
        if (k->left == 0) {                              // the size: up to 5 bytes, 7 bits each
            uint8_t v = *b++;
            n--;
            k->num[k->have++] = v;
            if (v & 0x80) { if (k->have == 5) k->stopped = true; continue; }
            struct normfs_uintn_varint32_decode_result r = normfs_uintn_varint32_decode(k->num, k->have);
            if (r.status != NORMFS_UINTN_VARINT_OK || r.value > UINT32_MAX - 4) { k->stopped = true; continue; }
            k->crc = normfs_crc32c(0, k->num, k->have);
            k->left = r.value + 4;
            k->have = 0;
        }
        if (k->left > 4) {
            uint32_t m = k->left - 4 < n ? k->left - 4 : n;
            k->crc = normfs_crc32c(k->crc, b, m);
            b += m;
            n -= m;
            k->left -= m;
        }
        while (k->left > 0 && k->left <= 4 && n > 0) {
            k->num[k->have++] = *b++;
            n--;
            if (--k->left > 0) continue;
            k->have = 0;
            if (normfs_uintn_le32_read(k->num) == k->crc) k->records++; else k->stopped = true;
        }
    }
}

static uint32_t head(struct nl_packer *k, uint64_t records)
{
    struct normfs_store_header_v1 h = {.compression = 3, .encryption = 1, .num_entries_before = k->before, .num_entries = records};
    return (uint32_t)normfs_store_header_v1_encode(&h, k->head, sizeof k->head).written;
}

void nl_pack_stop(struct nl_store *s, bool again)
{
    struct nl_disk *d = s->disk;
    struct nl_packer *k = &d->pk;
    char tmp[sizeof d->path];
    if (k->phase == IDLE) return;
    if (k->in >= 0) close(k->in);
    if (k->out >= 0) close(k->out);
    tmp_path(d, tmp, sizeof tmp);
    unlink(tmp);
    d->packer_has_work = false;
    k->in = k->out = -1;
    k->phase = IDLE;
    k->again_at = d->cfg.mono_ms() + (again ? AGAIN_MS : 0);
    if (again && ++k->failures < 3) return;
    k->failures = 0;
    if (d->q[k->queue].pack_next == k->file) d->q[k->queue].pack_next++;         // it stays a WAL file
}

static bool open_tmp(struct nl_disk *d, struct nl_packer *k)
{
    char tmp[sizeof d->path];
    tmp_path(d, tmp, sizeof tmp);
    k->out = open(tmp, O_RDWR | O_CREAT | O_TRUNC, 0666);
    if (k->out < 0 && nl_make_dirs(tmp, strlen(d->cfg.root))) k->out = open(tmp, O_RDWR | O_CREAT | O_TRUNC, 0666);
    return k->out >= 0;
}

static bool begin(struct nl_store *s, uint64_t guess)
{
    struct nl_disk *d = s->disk;
    struct nl_packer *k = &d->pk;
    uint8_t *work = d->cfg.vault->work;
    ZSTD_compressionParameters p = params();
    ZSTD_CCtx *z = ZSTD_initStaticCCtx(work + OUT, (d->cfg.vault->work_cap - OUT) & ~(size_t)7);
    if (!z || ZSTD_isError(ZSTD_CCtx_setParameter(z, ZSTD_c_compressionLevel, 1)) || ZSTD_isError(ZSTD_CCtx_setParameter(z, ZSTD_c_windowLog, (int)p.windowLog)) ||
        ZSTD_isError(ZSTD_CCtx_setParameter(z, ZSTD_c_hashLog, (int)p.hashLog)) || ZSTD_isError(ZSTD_CCtx_setParameter(z, ZSTD_c_chainLog, (int)p.chainLog)) ||
        ZSTD_isError(ZSTD_CCtx_setPledgedSrcSize(z, k->in_size))) return false;
    k->zstd = z;
    k->guess = guess;
    k->head_len = head(k, guess);
    k->in_at = k->wait = k->data_len = k->left = 0;
    k->have = 0;
    k->records = 0;
    k->stopped = false;
    d->key_queue = -1;
    use_key(s, k->queue, k->file);
    nl_tag_start(&k->tag, &d->cipher);
    return true;
}

// Finds the next finished WAL file and starts. False: nothing to do now.
static bool pick(struct nl_store *s)
{
    struct nl_disk *d = s->disk;
    struct nl_packer *k = &d->pk;
    uint64_t now = d->cfg.mono_ms();
    if (now < k->again_at) return false;
    for (int n = 0; n < s->queue_count; n++) {
        int i = (k->turn + n) % s->queue_count;
        struct nl_disk_queue *q = &d->q[i];
        if (!q->on || !q->has_files || !q->archive) continue;
        if (q->pack_next < q->first_file) q->pack_next = q->first_file;
        if (q->pack_next >= (q->writing ? q->last_file : q->new_file)) continue;
        uint64_t f = q->pack_next, next = q->next;
        uint32_t size;
        struct nl_info o;
        int fd = open(nl_path(s, i, f, false), O_RDONLY);
        if (fd < 0) { q->pack_next++; return true; }     // in a store file already
        if (nl_wal_head(fd, &k->before, &size) != HEAD_OK) { close(fd); q->pack_next++; return true; }
        int old = open(nl_path(s, i, f, true), O_RDONLY);
        if (old >= 0) {                                  // the power went between the last two steps: the store file is whole
            bool same = nl_store_head(old, &o) == HEAD_OK && o.before == k->before && o.records > 0;
            close(old);
            if (same) { close(fd); nl_forget_cursors(d, i, f); nl_remove(s, i, f, false); q->pack_next++; return true; }
        }
        bool read = d->un.queue >= 0 && now - d->un.used_at < HOLD_MS;
        if (read && k->waits == 0) k->waits = now;
        k->forced = k->waits != 0 && now - k->waits >= PATIENCE_MS;
        if (read && !k->forced) { close(fd); return false; }
        k->turn = i + 1;
        k->queue = i;
        k->file = f;
        k->in = fd;
        k->out = -1;
        k->in_size = (uint32_t)lseek(fd, 0, SEEK_END);
        k->phase = SQUEEZE;
        d->un.queue = -1;
        d->packer_has_work = true;
        int follow = f < q->last_file ? open(nl_path(s, i, f + 1, false), O_RDONLY) : -1;       // where the next file begins tells how many records this one has
        if (follow >= 0) { uint64_t b; if (nl_wal_head(follow, &b, &size) == HEAD_OK) next = b; close(follow); }
        k->first = size;
        if (nl_wal_head(fd, &k->before, &k->first) != HEAD_OK || !open_tmp(d, k) || !begin(s, next > k->before ? next - k->before : 1)) nl_pack_stop(s, true);
        return true;
    }
    return false;
}

static bool put(struct nl_disk *d, struct nl_packer *k, bool all)        // compressed bytes: encrypt and write, whole sectors when possible
{
    uint8_t *w = d->cfg.vault->work;
    uint32_t at = 0;
    while (at < k->wait) {
        uint32_t to = AUTH + k->head_len + NONCE + k->data_len, shift = to % 512, n = d->cfg.io_cap - shift;
        if (n > k->wait - at) { if (!all) break; n = k->wait - at; }
        uint8_t *io = d->cfg.io + shift;
        d->io_queue = -1;
        memcpy(io, w + at, n);
        nl_cipher_do(&d->cipher, k->data_len, io, n);
        nl_tag_in(&k->tag, io, n);
        if (lseek(k->out, (off_t)to, SEEK_SET) < 0 || write(k->out, io, n) != (ssize_t)n) return false;
        k->data_len += n;
        at += n;
    }
    memmove(w, w + at, k->wait - at);
    k->wait -= at;
    return true;
}

static void hash_field(struct nl_shake *h, const void *p, uint64_t len, uint64_t told)
{
    uint8_t b[8];
    normfs_uintn_le64_write(b, told);
    nl_shake_in(h, b, 8);
    nl_shake_in(h, p, (size_t)len);
}

static bool squeeze(struct nl_store *s)
{
    struct nl_disk *d = s->disk;
    struct nl_packer *k = &d->pk;
    uint32_t got;
    d->io_queue = -1;
    use_key(s, k->queue, k->file);                       // a reader of a plain store file may have changed it
    if (!nl_read_at(k->in, k->in_at, d->cfg.io, d->cfg.io_cap, &got)) return false;
    uint32_t skip = k->in_at < k->first ? k->first - k->in_at : 0;
    if (skip < got) scan(k, d->cfg.io + skip, got - skip);
    k->in_at += got;
    bool end = k->in_at >= k->in_size;
    if (got == 0 && !end) return false;
    ZSTD_inBuffer i = {d->cfg.io, got, 0};
    for (size_t left = 1; left != 0 && (end || i.pos < i.size);) {
        ZSTD_outBuffer o = {d->cfg.vault->work, OUT, k->wait};
        left = ZSTD_compressStream2(k->zstd, &o, &i, end ? ZSTD_e_end : ZSTD_e_continue);
        if (ZSTD_isError(left) || (o.pos == OUT && left != 0)) return false;
        k->wait = (uint32_t)o.pos;
    }
    if (!put(d, k, end)) return false;
    if (!end) return true;
    if (k->records == 0) { nl_pack_stop(s, false); return true; }
    uint32_t len = head(k, k->records);
    if (len != k->head_len) {                            // the header has another length than thought: once more, now it is known
        if (k->records == k->guess) return false;
        close(k->out);
        return open_tmp(d, k) && begin(s, k->records);
    }
    uint8_t tag[TAG], b[16], raw[8];
    nl_tag_out(&k->tag, &d->cipher, k->data_len, tag);
    if (lseek(k->out, (off_t)(AUTH + len + NONCE + k->data_len), SEEK_SET) < 0 || write(k->out, tag, TAG) != TAG) return false;
    if (lseek(k->out, AUTH, SEEK_SET) < 0 || write(k->out, k->head, len) != (ssize_t)len || write(k->out, d->cipher.nonce, NONCE) != NONCE) return false;
    d->packer_has_work = false;
    k->waits = 0;
    close(k->in);
    k->in = -1;
    // What ML-DSA signs: SHAKE256(tr, no context, message). The two messages are the same up to the body.
    const struct nl_queue *q = &s->queues[k->queue];
    normfs_uintn_le64_write(b, 2);                       // ML-DSA-65
    nl_id_bytes(k->file, raw);
    for (uint8_t part = 0; part < 2; part++) {
        struct nl_shake *h = &k->hash;
        nl_shake_init(h);
        nl_shake_in(h, d->cfg.vault->tr, 64);
        nl_shake_in(h, "\0", 2);
        nl_shake_in(h, "normfs.store.authentication.v1", 31);
        nl_shake_in(h, b, 8);
        nl_shake_in(h, &part, 1);
        hash_field(h, q->name, q->name_len, q->name_len);
        hash_field(h, raw, nl_id_size(k->file), nl_id_size(k->file));
        hash_field(h, k->head, len, len);
        if (part == 0) nl_shake_out(h, k->mu[0], 64); else hash_field(h, NULL, 0, NONCE + k->data_len + TAG);
    }
    k->hashed = 0;
    k->phase = HASH;
    return true;
}

static bool hash(struct nl_disk *d, struct nl_packer *k)
{
    uint32_t len = NONCE + k->data_len + TAG, at = AUTH + k->head_len + k->hashed, shift = at % 512, n = d->cfg.io_cap - shift, got;
    if (n > len - k->hashed) n = len - k->hashed;
    d->io_queue = -1;
    if (!nl_read_at(k->out, at, d->cfg.io + shift, n, &got) || got < n) return false;
    nl_shake_in(&k->hash, d->cfg.io + shift, n);
    k->hashed += n;
    if (k->hashed < len) return true;
    nl_shake_out(&k->hash, k->mu[1], 64);
    k->signs = 0;
    k->phase = SIGN;
    return true;
}

static bool publish(struct nl_store *s)
{
    struct nl_disk *d = s->disk;
    struct nl_packer *k = &d->pk;
    struct nl_disk_queue *q = &d->q[k->queue];
    char tmp[sizeof d->path];
    uint8_t b[16];
    normfs_uintn_le64_write(b, 1);
    normfs_uintn_le64_write(b + 8, 2);
    if (lseek(k->out, 0, SEEK_SET) < 0 || write(k->out, b, 16) != 16) return false;
    for (int i = 0; i < 2; i++) if (write(k->out, k->sig[i], NL_SIG) != NL_SIG) return false;
    int bad = fsync(k->out);
    bad |= close(k->out);
    k->out = -1;
    if (bad) return false;
    tmp_path(d, tmp, sizeof tmp);
    char *to = (char *)nl_path(s, k->queue, k->file, true);
    unlink(to);                                          // only a damaged one can be there; FAT does not replace it by itself
    if (rename(tmp, to) != 0 && !(nl_make_dirs(to, strlen(d->cfg.root)) && rename(tmp, to) == 0)) return false;
    // Only now the WAL file may go. When the power fails in between, both are there and the next start tidies up.
    // Readers go on where they are: the unpacked bytes are the same ones.
    for (int i = 0; i < NL_CURSORS; i++) {
        struct nl_cursor *c = &d->cur[i];
        if (c->queue != k->queue || !c->found || c->file != k->file || c->store) continue;
        if (c->fd >= 0) close(c->fd);
        c->fd = -1;
        c->store = c->squeezed = c->encrypted = true;
        c->data_at = AUTH + k->head_len + NONCE;
        c->data_len = k->data_len;
    }
    nl_remove(s, k->queue, k->file, false);
    q->pack_next = k->file + 1;
    d->packed_from += k->in_size;
    d->packed_to += AUTH + k->head_len + NONCE + k->data_len + TAG;
    k->failures = 0;
    k->phase = IDLE;
    d->packed++;
    return true;
}

uint32_t nl_disk_pack(struct nl_store *s)
{
    struct nl_disk *d = s->disk;
    if (!d || !d->cfg.vault) return 0;
    if (d->cfg.lock) d->cfg.lock(d->cfg.lock_arg);
    struct nl_packer *k = &d->pk;
    uint64_t since = d->cfg.mono_ms();
    bool did = true, good = true;
    if (k->phase == IDLE) did = pick(s);
    else if (k->phase == SQUEEZE) good = squeeze(s);
    else if (k->phase == HASH) good = hash(d, k);
    else if (k->phase == SIGN) {
        int r = d->cfg.vault->sign(d->cfg.vault->arg, k->mu[k->signs], k->sig[k->signs]);
        good = r >= 0;
        did = r != 0;
        if (r > 0 && ++k->signs == 2) k->phase = PUBLISH;
    } else good = publish(s);
    if (!good) { d->errors++; nl_pack_stop(s, true); }
    uint64_t now = d->cfg.mono_ms();
    if (now - since > d->pack_ms) d->pack_ms = (uint32_t)(now - since);
    bool read = d->read_at && now - d->read_at < 200 && !(k->phase == SQUEEZE && k->forced);
    if (d->cfg.unlock) d->cfg.unlock(d->cfg.lock_arg);
    return !did ? 0 : read ? 40 : 5;
}
