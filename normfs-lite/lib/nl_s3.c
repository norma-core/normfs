#include "nl_s3.h"
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include "mbedtls/sha256.h"

#define IDLE_MS 2000
#ifndef SAVE_MS
#define SAVE_MS 60000                    // after a power cut the files of this long are asked for again
#endif
#define CHECK "/.normfs-upload-check"    // the name the real NormFS uses for it

static void hex(const uint8_t *b, size_t n, char *out) { for (size_t i = 0; i < n; i++) sprintf(out + 2 * i, "%02x", b[i]); }

static void hmac(const uint8_t *key, size_t kn, const char *m, uint8_t out[32])
{
    uint8_t pad[64], k[64] = {0};
    if (kn > 64) mbedtls_sha256(key, kn, k, 0); else memcpy(k, key, kn);
    mbedtls_sha256_context c;
    for (int pass = 0; pass < 2; pass++) {
        for (int i = 0; i < 64; i++) pad[i] = k[i] ^ (pass ? 0x5c : 0x36);
        mbedtls_sha256_init(&c);
        mbedtls_sha256_starts(&c, 0);
        mbedtls_sha256_update(&c, pad, 64);
        mbedtls_sha256_update(&c, pass ? out : (const uint8_t *)m, pass ? 32 : strlen(m));
        mbedtls_sha256_finish(&c, out);
        mbedtls_sha256_free(&c);
    }
    memset(k, 0, sizeof k);
    memset(pad, 0, sizeof pad);
}

static bool plain(char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || strchr("-_.~", c); }

struct text { char *p; size_t n, cap; bool full; };
static void add(struct text *t, const char *s, bool encode, bool slash)          // slash: "/" stays as it is
{
    for (; *s; s++) {
        bool as_is = !encode || plain(*s) || (slash && *s == '/');
        size_t n = as_is ? 1 : 3;
        if (t->n + n >= t->cap) { t->full = true; return; }
        if (as_is) t->p[t->n] = *s; else snprintf(t->p + t->n, 4, "%%%02X", (unsigned char)*s);
        t->n += n;
        t->p[t->n] = 0;
    }
}

static const char *host_of(const struct nl_s3_config *c) { const char *p = strstr(c->endpoint, "://"); return p ? p + 3 : ""; }

const char *nl_s3_wrong(const struct nl_s3_config *c)
{
    if (strncmp(c->endpoint, "https://", 8) != 0 && strncmp(c->endpoint, "http://", 7) != 0) return "the endpoint must begin with https:// or http://";
    const char *h = host_of(c);
    size_t n = strlen(h);
    if (n == 0) return "the endpoint has no host name";
    for (size_t i = 0; i < n; i++) if (!plain(h[i]) && h[i] != ':') return "the endpoint must be a host name only, without a folder";
    n = strlen(c->bucket);
    if (n < 3) return "the bucket's name is too short";
    for (size_t i = 0; i < n; i++) if (!plain(c->bucket[i])) return "the bucket's name has a wrong character";
    if (!c->region[0]) return "the region is missing";
    for (const char *p = c->region; *p; p++) if (!plain(*p)) return "the region has a wrong character";
    if (!c->access[0] || !c->secret[0]) return "the access key or the secret key is missing";
    for (const char *p = c->prefix; *p; p++) if (!plain(*p) && *p != '/') return "the prefix has a wrong character";
    if (c->prefix[0] == '/' || strstr(c->prefix, "//")) return "the prefix must not begin with / or have an empty part";
    return NULL;
}

bool nl_s3_url(const struct nl_s3_config *c, const char *method, const char *key, uint64_t unix_s, char *out, size_t cap)
{
    time_t t = (time_t)unix_s;
    struct tm tm;
    char when[20], day[12], scope[80], digest[65];
    gmtime_r(&t, &tm);
    strftime(when, sizeof when, "%Y%m%dT%H%M%SZ", &tm);
    strftime(day, sizeof day, "%Y%m%d", &tm);
    snprintf(scope, sizeof scope, "%s/%s/s3/aws4_request", day, c->region);

    struct text u = {.p = out, .cap = cap};
    add(&u, c->endpoint, false, false);
    size_t path = u.n;
    add(&u, "/", false, false);
    add(&u, c->bucket, true, false);
    add(&u, "/", false, false);
    add(&u, key, true, true);
    size_t query = u.n;
    add(&u, "?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=", false, false);
    add(&u, c->access, true, false);
    add(&u, "%2F", false, false);
    add(&u, scope, true, false);
    add(&u, "&X-Amz-Date=", false, false);
    add(&u, when, false, false);
    add(&u, "&X-Amz-Expires=3600&X-Amz-SignedHeaders=host", false, false);
    if (u.full) return false;

    uint8_t h[32], k[32];                                // the "canonical request", hashed piece by piece
    mbedtls_sha256_context s;
    mbedtls_sha256_init(&s);
    mbedtls_sha256_starts(&s, 0);
#define PUT(p, n) mbedtls_sha256_update(&s, (const uint8_t *)(p), n)
    PUT(method, strlen(method));
    PUT("\n", 1);
    PUT(out + path, query - path);
    PUT("\n", 1);
    PUT(out + query + 1, u.n - query - 1);
    PUT("\nhost:", 6);
    PUT(host_of(c), strlen(host_of(c)));
    PUT("\n\nhost\nUNSIGNED-PAYLOAD", 23);
#undef PUT
    mbedtls_sha256_finish(&s, h);
    mbedtls_sha256_free(&s);
    hex(h, 32, digest);

    char sign[200], first[140];
    snprintf(sign, sizeof sign, "AWS4-HMAC-SHA256\n%s\n%s\n%s", when, scope, digest);
    int n = snprintf(first, sizeof first, "AWS4%s", c->secret);
    hmac((uint8_t *)first, (size_t)n, day, k);
    memset(first, 0, sizeof first);
    hmac(k, 32, c->region, h);
    hmac(h, 32, "s3", k);
    hmac(k, 32, "aws4_request", h);
    hmac(h, 32, sign, k);
    hex(k, 32, digest);
    add(&u, "&X-Amz-Signature=", false, false);
    add(&u, digest, false, false);
    return !u.full;
}

// ---- how far each queue is, in <root>/.sent. Without the file everything is only asked for again

static void sent_path(struct nl_store *s, const char *end, char *out, size_t cap) { snprintf(out, cap, "%s/.sent%s", s->disk->cfg.root, end); }

static uint64_t remembered(struct nl_s3 *u, struct nl_store *s, const char *queue)
{
    char p[NL_NAME_MAX], l[NL_NAME_MAX + 32];
    uint64_t n = 0;
    sent_path(s, "", p, sizeof p);
    FILE *f = fopen(p, "r");
    if (!f) { sent_path(s, ".new", p, sizeof p); f = fopen(p, "r"); }        // the power went while it was replaced
    if (!f) return 1;
    bool mine = fgets(l, sizeof l, f) && strncmp(l, u->place, 16) == 0, whole = false;
    while (mine && fgets(l, sizeof l, f)) {
        l[strcspn(l, "\r\n")] = 0;
        if (!strcmp(l, "end")) { whole = true; break; }
        char *name = strchr(l, ' ');
        if (name && !strcmp(name + 1, queue)) n = strtoull(l, NULL, 16);
    }
    fclose(f);
    return whole && n > 0 ? n : 1;
}

static void save(struct nl_s3 *u, struct nl_store *s)
{
    char p[NL_NAME_MAX], to[NL_NAME_MAX];
    sent_path(s, ".new", p, sizeof p);
    sent_path(s, "", to, sizeof to);
    FILE *f = fopen(p, "w");
    if (!f) return;
    bool ok = fprintf(f, "%s\n", u->place) > 0;
    for (int i = 0; i < s->queue_count; i++) {
        uint64_t n = nl_disk_upload_at(s, i);
        if (n > 1) ok = fprintf(f, "%" PRIx64 " %s\n", n, s->queues[i].name) > 0 && ok;
    }
    ok = fprintf(f, "end\n") > 0 && fflush(f) == 0 && fsync(fileno(f)) == 0 && ok;
    ok = fclose(f) == 0 && ok;
    if (!ok) { unlink(p); return; }
    unlink(to);                                          // FAT does not rename over a file
    if (rename(p, to) == 0) u->unsaved = false;
}

// ----

void nl_s3_init(struct nl_s3 *u, const struct nl_s3_config *c, const struct nl_s3_port *p, struct nl_store *s)
{
    memset(u, 0, sizeof *u);
    u->cfg = *c;
    u->port = *p;
    size_t n = strlen(u->cfg.prefix);
    if (n > 0 && u->cfg.prefix[n - 1] != '/' && n + 1 < sizeof u->cfg.prefix) strcpy(u->cfg.prefix + n, "/");
    uint8_t h[32];
    int len = snprintf(u->url, sizeof u->url, "%s\n%s\n%s", u->cfg.endpoint, u->cfg.bucket, u->cfg.prefix);
    mbedtls_sha256((const uint8_t *)u->url, (size_t)len, h, 0);
    hex(h, 8, u->place);
    nl_disk_uploads(s, true);
}

static int request(struct nl_s3 *u, const char *method, uint32_t len, struct nl_s3_body body, uint64_t *size)
{
    *size = 0;
    if (!nl_s3_url(&u->cfg, method, u->key, u->port.wall_s(), u->url, sizeof u->url)) return 0;
    int r = u->port.request(u->port.arg, method, u->url, host_of(&u->cfg), len, body, size);
    memset(u->url, 0, sizeof u->url);
    return r;
}

static uint32_t failed(struct nl_s3 *u, const char *what, int status)
{
    const char *why = status == 0 ? "no connection to the storage" : status == 403 ? "the storage refuses the key, or the key has no right to do this" :
                      status == 404 ? "there is no such bucket" : status == 301 || status == 307 || status == 400 ? "wrong region or endpoint" :
                      status == 200 ? "the size in the bucket is wrong" : "the storage has a problem";
    snprintf(u->problem, sizeof u->problem, "%s: %s (%d)", what, why, status);
    u->errors++;
    u->look = true;
    u->wait_ms = u->wait_ms ? (u->wait_ms < 150000 ? u->wait_ms * 2 : 300000) : 5000;
    return u->wait_ms;
}

static bool nothing(void *a, uint32_t off, uint8_t *to, uint32_t n) { (void)a; (void)off; (void)to; return n == 0; }
static bool from_file(void *a, uint32_t off, uint8_t *to, uint32_t n) { return nl_disk_upload_read(a, off, to, n); }

// Says in words what is wrong with a new setting, also when there is no file to send yet.
static uint32_t check(struct nl_s3 *u, struct nl_store *s)
{
    uint64_t size;
    char id[65];
    hex(s->instance_id, 32, id);
    snprintf(u->key, sizeof u->key, "%s%s" CHECK, u->cfg.prefix, id);
    int r = request(u, "PUT", 0, (struct nl_s3_body){nothing, NULL}, &size);
    if (r != 200) return failed(u, "test file", r);
    r = request(u, "HEAD", 0, (struct nl_s3_body){nothing, NULL}, &size);
    if (r != 200) return failed(u, "looking at the test file", r);
    u->checked = true;
    u->problem[0] = 0;
    u->wait_ms = 0;
    return 0;
}

uint32_t nl_s3_step(struct nl_s3 *u, struct nl_store *s)
{
    if (!s->disk || !s->disk->cfg.vault) { snprintf(u->problem, sizeof u->problem, "no card: there is nothing to send"); return 10000; }
    if (u->port.wall_s() < 1700000000u) { snprintf(u->problem, sizeof u->problem, "waits for the time from the internet"); return 5000; }
    if (!u->checked) { uint32_t w = check(u, s); if (w) return w; }
    for (int i = 0; i < s->queue_count; i++) if (nl_disk_upload_at(s, i) == 0) nl_disk_upload_from(s, i, remembered(u, s, s->queues[i].name));
    uint64_t now = s->disk->cfg.mono_ms();
    struct nl_upload f;
    bool any = nl_disk_upload_next(s, &f, u->key, sizeof u->key, u->cfg.prefix);
    if (u->unsaved && (u->saved_ms == 0 || now - u->saved_ms > SAVE_MS)) { save(u, s); u->saved_ms = now; }
    if (!any) return IDLE_MS;
    uint64_t size;
    const struct nl_s3_body none = {nothing, NULL}, file = {from_file, s};
    if (f.old || u->look) {
        int r = request(u, "HEAD", 0, none, &size);
        if (r == 200 && size == f.size) { u->already++; goto done; }
        if (r != 200 && r != 404 && r != 403) { nl_disk_upload_done(s, false); return failed(u, "looking for a file", r); }     // 403: S3's answer for "not there" when the key may not list
    }
    int r = request(u, "PUT", f.size, file, &size);
    if (r == -1) { nl_disk_upload_done(s, false); return 1000; }         // deleted meanwhile, it was the oldest
    if (r != 200) { nl_disk_upload_done(s, false); return failed(u, "sending a file", r); }
    r = request(u, "HEAD", 0, none, &size);
    if (r != 200 || size != f.size) { nl_disk_upload_done(s, false); return failed(u, "checking a sent file", r); }
    u->files++;
    u->bytes += f.size;
done:
    nl_disk_upload_done(s, true);
    u->unsaved = true;
    u->look = false;
    u->problem[0] = 0;
    u->wait_ms = 0;
    return 0;
}
