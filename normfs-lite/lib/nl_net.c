#include "nl_net.h"
#include "nl_disk.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include "nl_ws.h"

#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif
#define HEAD_ROOM 10                     // the longest frame header
#define TCP_IDLE_MS 10000                // NormFS closes a TCP client that is silent this long; clients send empty frames
#define STUCK_MS 15000                   // a client that takes no data this long is gone

enum kind { FREE, TCP, HTTP, WS };

struct peer {
    enum kind kind;
    int fd;
    uint8_t *rx, *tx;
    size_t rx_len, tx_at, tx_end;
    size_t msg_len;                      // WebSocket: bytes of a message in pieces, at the start of rx
    bool pieces, piece_text;
    uint64_t heard_ms, moved_ms;
    bool close_after;                    // close when tx is out
    bool files;                          // from files_port
    bool patient;                        // a NormFS stream of the mesh
    bool bye;                            // the client closed the WebSocket
    bool refused;                        // more input may come: closing at once would cut the answer off
    uint64_t rest_ms;                    // so it is thrown away until then
    uint8_t ctl[128];                    // one waiting pong or close
    uint8_t ctl_len;
    FILE *file;
    uint32_t who;                        // waits for the answer of cfg.api
    struct nl_conn conn;
};

struct nl_net {
    struct nl_net_config cfg;
    struct nl_store *store;
    int listen_tcp, listen_web, listen_files;
    void *scratch;
    struct peer peers[NL_PEERS];
    uint64_t received, sent;
    uint32_t asked;
};

void nl_net_bytes(const struct nl_net *n, uint64_t *received, uint64_t *sent) { *received = n->received; *sent = n->sent; }

static size_t align(size_t n) { return (n + 15) & ~(size_t)15; }

size_t nl_net_size(const struct nl_net_config *cfg)
{
    return align(sizeof(struct nl_net)) + align(nl_scratch_size()) + NL_PEERS * (align(cfg->rx_cap) + align(cfg->tx_cap + HEAD_ROOM));
}

static int listen_on(uint16_t port, uint32_t address)
{
    if (!port) return -1;
    int fd = socket(AF_INET, SOCK_STREAM, 0), one = 1;
    if (fd < 0) return -2;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    struct sockaddr_in a = {.sin_family = AF_INET, .sin_port = htons(port), .sin_addr.s_addr = htonl(address)};
    if (bind(fd, (struct sockaddr *)&a, sizeof a) != 0 || listen(fd, 6) != 0) { close(fd); return -2; }
    fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
    return fd;
}

struct nl_net *nl_net_start(void *mem, const struct nl_net_config *cfg, struct nl_store *store)
{
    struct nl_net *n = mem;
    memset(n, 0, sizeof *n);
    n->cfg = *cfg;
    n->store = store;
    uint8_t *p = (uint8_t *)mem + align(sizeof *n);
    n->scratch = p;
    p += align(nl_scratch_size());
    for (int i = 0; i < NL_PEERS; i++) {
        n->peers[i].rx = p;
        p += align(cfg->rx_cap);
        n->peers[i].tx = p;
        p += align(cfg->tx_cap + HEAD_ROOM);
    }
    n->listen_tcp = listen_on(cfg->tcp_port, INADDR_ANY);
    n->listen_web = listen_on(cfg->web_port, INADDR_ANY);
    n->listen_files = listen_on(cfg->files_port, INADDR_LOOPBACK);
    if (n->listen_tcp >= -1 && n->listen_web >= -1 && n->listen_files >= -1) return n;
    if (n->listen_files >= 0) close(n->listen_files);
    if (n->listen_tcp >= 0) close(n->listen_tcp);
    if (n->listen_web >= 0) close(n->listen_web);
    return NULL;
}

int nl_net_peers(const struct nl_net *n)
{
    int k = 0;
    for (int i = 0; i < NL_PEERS; i++) k += n->peers[i].kind != FREE;
    return k;
}

enum { END = 3, BROKEN = 4, WRONG = 5, SILENT = 6, WS_CLOSED = 7 };             // normfs.connections.CloseReason

static void tell(struct nl_net *n, const struct peer *p, enum nl_link_what what, int reason)
{
    if (!n->cfg.link) return;
    struct nl_link l = {.what = what, .peer = (int)(p - n->peers), .service = p->kind == TCP ? 2 : p->kind == HTTP ? 3 : 4, .reason = reason};
    if (what == NL_LINK_OPEN) {
        struct sockaddr_in a = {0}, b = {0};
        socklen_t al = sizeof a, bl = sizeof b;
        getpeername(p->fd, (struct sockaddr *)&a, &al);
        getsockname(p->fd, (struct sockaddr *)&b, &bl);
        l.remote_ip = a.sin_addr.s_addr; l.remote_port = ntohs(a.sin_port);
        l.local_ip = b.sin_addr.s_addr; l.local_port = ntohs(b.sin_port);
    }
    n->cfg.link(&l);
}

static void drop(struct nl_net *n, struct peer *p, int reason)
{
    tell(n, p, NL_LINK_CLOSE, p->bye ? WS_CLOSED : reason);
    if (p->file) fclose(p->file);
    p->file = NULL;
    close(p->fd);
    p->kind = FREE;
}

// The answer is out
static void finish(struct nl_net *n, struct peer *p, uint64_t now)
{
    if (!p->refused || (p->rest_ms && now > p->rest_ms)) { drop(n, p, END); return; }
    if (!p->rest_ms) { shutdown(p->fd, SHUT_WR); p->rest_ms = now + 500; }
}

static void welcome(struct nl_net *n, int listener, enum kind kind, uint64_t now)
{
    struct sockaddr_in from = {0};
    socklen_t fl = sizeof from;
    int fd = accept(listener, (struct sockaddr *)&from, &fl), one = 1;
    if (fd < 0) return;
    struct peer *p = NULL;
    for (int i = 0; i < NL_PEERS && !p; i++) if (n->peers[i].kind == FREE) p = &n->peers[i];
    if (!p) { close(fd); return; }
    fcntl(fd, F_SETFL, fcntl(fd, F_GETFL, 0) | O_NONBLOCK);
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof one);          // finds a WebSocket client that vanished
    int idle = 20, every = 5, count = 3;
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof idle);
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &every, sizeof every);
    setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &count, sizeof count);
    uint8_t *rx = p->rx, *tx = p->tx;
    memset(p, 0, offsetof(struct peer, conn));
    *p = (struct peer){.kind = kind, .fd = fd, .rx = rx, .tx = tx, .heard_ms = now, .moved_ms = now, .files = listener == n->listen_files,
                       .patient = kind == TCP && n->cfg.local_is_mesh && ntohl(from.sin_addr.s_addr) >> 24 == 127};
    if (kind == TCP) nl_conn_init(&p->conn, n->store, n->cfg.clock);
    tell(n, p, NL_LINK_OPEN, 0);
}

// ---- HTTP

static const char *header(const char *req, const char *name, size_t *len)
{
    size_t n = strlen(name);
    for (const char *l = strstr(req, "\r\n"); l && l[2] != '\r'; l = strstr(l + 2, "\r\n")) {
        if (strncasecmp(l + 2, name, n) != 0 || l[2 + n] != ':') continue;
        const char *v = l + 3 + n;
        while (*v == ' ') v++;
        *len = strcspn(v, "\r");
        while (*len && v[*len - 1] == ' ') (*len)--;
        return v;
    }
    return NULL;
}

static bool has_word(const char *v, size_t len, const char *word)
{
    size_t n = strlen(word);
    for (size_t i = 0; v && i + n <= len; i++) if (strncasecmp(v + i, word, n) == 0) return true;
    return false;
}

static const char *mime(const char *path)
{
    static const char *const m[][2] = {{".html", "text/html"}, {".js", "text/javascript"}, {".mjs", "text/javascript"}, {".css", "text/css"},
        {".svg", "image/svg+xml"}, {".wasm", "application/wasm"}, {".json", "application/json"}, {".png", "image/png"}, {".ico", "image/x-icon"}};
    const char *dot = strrchr(path, '.');
    for (size_t i = 0; dot && i < sizeof m / sizeof *m; i++) if (strcmp(dot, m[i][0]) == 0) return m[i][1];
    return "application/octet-stream";
}

static FILE *open_file(const char *path)         // a folder can be opened too on Linux, but it is not a page
{
    struct stat st;
    return stat(path, &st) == 0 && S_ISREG(st.st_mode) ? fopen(path, "rb") : NULL;
}

static FILE *open_asset(const struct nl_net *n, const char *path, bool gzip, bool *zipped)
{
    char full[256];
    if (gzip && snprintf(full, sizeof full, "%s/%s.gz", n->cfg.web_root, path) < (int)sizeof full) {
        FILE *f = open_file(full);
        if (f) { *zipped = true; return f; }
    }
    *zipped = false;
    return snprintf(full, sizeof full, "%s/%s", n->cfg.web_root, path) < (int)sizeof full ? open_file(full) : NULL;
}

static void answer(struct peer *p, const char *status)
{
    p->tx_at = 0;
    p->tx_end = (size_t)sprintf((char *)p->tx, "HTTP/1.1 %s\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", status);
    p->close_after = true;
}

// ---- the address that a program answers

static void answer_json(struct nl_net *n, struct peer *p, int status, const char *error)       // error NULL: the JSON is in tx already, behind the room for the head
{
    enum { ROOM = 256 };
    char head[ROOM], *json = (char *)p->tx + ROOM;
    if (error) snprintf(json, n->cfg.tx_cap - ROOM, "{\"error\":\"%s\"}", error);
    const char *t = status == 200 ? "200 OK" : status == 403 ? "403 Forbidden" : status == 405 ? "405 Method Not Allowed" : status == 503 ? "503 Service Unavailable" : "400 Bad Request";
    int h = snprintf(head, sizeof head, "HTTP/1.1 %s\r\nContent-Type: application/json\r\nContent-Length: %u\r\nCache-Control: no-store\r\n"
                                        "X-Content-Type-Options: nosniff\r\nConnection: close\r\n\r\n", t, (unsigned)strlen(json));
    p->tx_at = (size_t)(ROOM - h);
    memcpy(p->tx + p->tx_at, head, (size_t)h);
    p->tx_end = ROOM + strlen(json);
    p->close_after = true;
    p->refused = status != 200;
    p->who = 0;
}

static void api_done(struct nl_net *n, struct peer *p)
{
    int status = 200;
    if (n->cfg.api->done(p->who, &status, (char *)p->tx + 256, n->cfg.tx_cap - 256)) answer_json(n, p, status, NULL);
}

static bool from_here(const struct peer *p)              // the mesh connects to this machine's own port
{
    struct sockaddr_in a = {0};
    socklen_t l = sizeof a;
    return getpeername(p->fd, (struct sockaddr *)&a, &l) != 0 || (ntohl(a.sin_addr.s_addr) >> 24) == 127;
}

static bool is_api(const struct nl_net *n, const struct peer *p)
{
    const char *path = memchr(p->rx, ' ', 8);
    size_t l = n->cfg.api ? strlen(n->cfg.api->path) : 0;
    return l && path && path[1] == '/' && strncmp(path + 2, n->cfg.api->path, l) == 0 && strchr(" ?", path[2 + l]) && !from_here(p);
}

// False: the body is not all here yet. *used: how much of the input the request was.
static bool api_request(struct nl_net *n, struct peer *p, size_t head, size_t *used)
{
    char *req = (char *)p->rx;
    const char keep = req[head - 1];
    size_t len, type_n, host_n, origin_n, body = 0;
    *used = head;
    if (strncmp(req, "GET ", 4) == 0) { n->cfg.api->get((char *)p->tx + 256, n->cfg.tx_cap - 256); answer_json(n, p, 200, NULL); return true; }
    if (strncmp(req, "POST ", 5) != 0) { answer_json(n, p, 405, "Method not allowed."); return true; }
    req[head - 1] = 0;                                   // the last byte of the empty line
    const char *v = header(req, "Content-Length", &len);
    for (size_t i = 0; v && i < len && body <= 4096; i++) body = v[i] >= '0' && v[i] <= '9' ? body * 10 + (size_t)(v[i] - '0') : 4097;
    const char *type = header(req, "Content-Type", &type_n), *host = header(req, "Host", &host_n), *origin = header(req, "Origin", &origin_n);
    bool own = type && type_n == 16 && !memcmp(type, "application/json", 16) && host && origin && origin_n == host_n + 7 && !memcmp(origin, "http://", 7) && !memcmp(origin + 7, host, host_n);
    req[head - 1] = keep;
    if (body > 0 && body <= 4096 && head + body <= n->cfg.rx_cap && p->rx_len < head + body) return false;       // also before a refusal: closing with unread input would cut the answer off
    if (!own) { answer_json(n, p, 403, "Station setup must come from this page."); return true; }
    if (!v || body == 0 || body > 4096 || head + body > n->cfg.rx_cap) { answer_json(n, p, 400, "Invalid setup request."); return true; }
    *used = head + body;
    if (++n->asked == 0) n->asked = 1;
    if (n->cfg.api->post(n->asked, req + head, body)) p->who = n->asked;
    else answer_json(n, p, 503, "The station is still busy with the last request.");
    return true;
}

// What a browser from the cloud may read, as in the real station. Gives the file's name, NULL: nothing
static const char *cloud_file(char *path, char *out, size_t cap)
{
    static const char *const page[] = {"", "history", "connections", "st3215-bus-calibration", "st3215-bind-motors", "index.html"};
    static const char *const plain[] = {"favicon.svg", "favicon.ico", "logo.svg", "logo_with_text.svg"};
    if (*path++ != '/') return NULL;
    for (size_t i = 0; i < sizeof page / sizeof *page; i++) if (!strcmp(path, page[i])) return "mesh/index.html";
    for (size_t i = 0; i < sizeof plain / sizeof *plain; i++) if (!strcmp(path, plain[i])) return path;
    size_t l = strlen(path);
    bool assets = !strncmp(path, "assets/", 7);
    if (!assets && strncmp(path, "devices/", 8) && strncmp(path, "libav/", 6)) return NULL;
    if (path[l - 1] == '/' || path[l - 1] == '.' || (l > 3 && !strcmp(path + l - 3, ".gz")) || strstr(path, "//") || strstr(path, "/.") || strpbrk(path, "\\%")) return NULL;
    return !assets ? path : snprintf(out, cap, "mesh/%s", path) < (int)cap ? out : NULL;
}

static void http_request(struct nl_net *n, struct peer *p, size_t head)
{
    char *req = (char *)p->rx;
    req[head - 1] = 0;                                   // the last byte of the empty line
    size_t len;
    const char *v = header(req, "Upgrade", &len);
    if (p->files && (v || (strncmp(req, "GET ", 4) != 0 && strncmp(req, "HEAD ", 5) != 0))) { answer(p, "404 Not Found"); return; }
    if (has_word(v, v ? len : 0, "websocket")) {
        v = header(req, "Sec-WebSocket-Key", &len);
        if (!v || len == 0 || len > 64) { answer(p, "400 Bad Request"); return; }
        char acc[29];
        nl_ws_accept(v, len, acc);
        p->tx_at = 0;
        p->tx_end = (size_t)sprintf((char *)p->tx, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                                                   "Sec-WebSocket-Accept: %s\r\n\r\n", acc);
        p->kind = WS;
        tell(n, p, NL_LINK_UPGRADE, 0);
        nl_conn_init(&p->conn, n->store, n->cfg.clock);
        return;
    }
    bool body = strncmp(req, "GET ", 4) == 0;
    if (!body && strncmp(req, "HEAD ", 5) != 0) { answer(p, "405 Method Not Allowed"); return; }
    char *path = req + (body ? 4 : 5);
    v = header(req, "Accept-Encoding", &len);
    bool gzip = has_word(v, v ? len : 0, "gzip"), zipped = false;
    path[strcspn(path, " ?#\r\n")] = 0;
    char mapped[200];
    if (p->files) {
        const char *f = cloud_file(path, mapped, sizeof mapped);
        if (!f) { answer(p, "404 Not Found"); return; }
        if (f != path + 1) { if (f != mapped) snprintf(mapped, sizeof mapped, "%s", f); path = mapped; }
    }
    while (*path == '/') path++;
    if (!n->cfg.web_root || strstr(path, "..") || strchr(path, '\\') || strchr(path, '%')) { answer(p, "404 Not Found"); return; }
    size_t pl = strlen(path);
    while (pl && path[pl - 1] == '/') path[--pl] = 0;
    // The viewer's own pages, as in the real station
    bool page = p->files ? false : pl == 0 || !strcmp(path, "history") || !strcmp(path, "connections") || !strcmp(path, "st3215-bus-calibration") || !strcmp(path, "st3215-bind-motors") ||
                (n->cfg.api && !from_here(p) && (!strcmp(path, "cloud") || !strcmp(path, "cloud-setup")));
    if (page) path = "index.html";
    FILE *f = open_asset(n, path, gzip, &zipped);
    long size = -1;
    if (f && fseek(f, 0, SEEK_END) == 0) size = ftell(f);
    if (size < 0 || fseek(f, 0, SEEK_SET) != 0) {
        if (f) fclose(f);
        size_t n_page = page && n->cfg.page ? strlen(n->cfg.page) : 0;
        if (n_page == 0 || n_page + 200 > n->cfg.tx_cap) { answer(p, "404 Not Found"); return; }
        p->tx_at = 0;
        p->tx_end = (size_t)sprintf((char *)p->tx, "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: %u\r\nCache-Control: no-store\r\n"
                                    "Connection: close\r\n\r\n%s", (unsigned)n_page, body ? n->cfg.page : "");
        p->close_after = true;
        return;
    }
    // Files under assets/ carry a hash in the name; the 3D models never change.
    const char *cache = !strncmp(path, "assets/", 7) || !strncmp(path, "mesh/assets/", 12) || !strcmp(mime(path), "application/octet-stream") ? "public, max-age=31536000, immutable"
                                                                                                      : "no-store, no-cache, must-revalidate";
    p->tx_at = 0;
    p->tx_end = (size_t)sprintf((char *)p->tx, "HTTP/1.1 200 OK\r\nContent-Type: %s\r\nContent-Length: %ld\r\n%sVary: Accept-Encoding\r\n"
                                "Cache-Control: %s\r\nConnection: close\r\n\r\n", mime(path), size, zipped ? "Content-Encoding: gzip\r\n" : "", cache);
    if (body) p->file = f; else fclose(f);
    p->close_after = true;
}

// ---- input

static void eat(struct peer *p, size_t from, size_t n)
{
    memmove(p->rx + from, p->rx + from + n, p->rx_len - from - n);
    p->rx_len -= n;
}

// Uses one unit of input. True: something was used, call again. False: more bytes are needed, or answers must go out first.
static bool step(struct nl_net *n, struct peer *p, uint64_t now)
{
    if (p->close_after) return false;
    if (p->kind == TCP) {
        if (p->rx_len < 8) return false;
        uint64_t len = 0;
        for (int i = 7; i >= 0; i--) len = len << 8 | p->rx[i];
        if (len > n->cfg.rx_cap - 8) { drop(n, p, WRONG); return false; }
        if (p->rx_len < 8 + len) return false;
        if (len > 0) {
            enum nl_input r = nl_conn_input(&p->conn, p->rx + 8, (size_t)len, n->scratch);
            if (r == NL_BUSY) return false;
            if (r == NL_BAD) { drop(n, p, WRONG); return false; }
        }
        p->heard_ms = now;
        eat(p, 0, 8 + (size_t)len);
        return true;
    }
    if (p->kind == HTTP) {
        if (p->tx_at < p->tx_end) return false;
        if (p->who) { api_done(n, p); return false; }
        bool body = false;                               // the head is complete, its body is not
        for (size_t i = 0; i + 4 <= p->rx_len; i++) {
            if (memcmp(p->rx + i, "\r\n\r\n", 4) != 0) continue;
            size_t head = i + 4, used = head;
            if (is_api(n, p)) {
                if (!api_request(n, p, head, &used)) { body = true; break; }
            } else http_request(n, p, head);
            eat(p, 0, used);
            return p->kind == WS;
        }
        if (!body && p->rx_len > 4096) answer(p, "431 Request Header Fields Too Large");
        else if (now - p->heard_ms > TCP_IDLE_MS) drop(n, p, SILENT);
        return false;
    }
    // WebSocket: a finished message in pieces waits at the start while the session is busy
    struct nl_ws_head h;
    uint8_t *q = p->rx + p->msg_len;
    int r = nl_ws_head_read(q, p->rx_len - p->msg_len, &h);
    if (r == 0) return false;
    if (r < 0 || h.len > n->cfg.rx_cap - p->msg_len - 14) { drop(n, p, WRONG); return false; }
    if (p->rx_len - p->msg_len < h.size + h.len) return false;
    size_t len = (size_t)h.len;
    uint8_t *body = q + h.size;
    if (h.opcode >= 8) {
        if (h.opcode != 10 && p->ctl_len) return false;  // the last pong has not gone yet
        for (size_t i = 0; i < len; i++) body[i] ^= h.mask[i & 3];
        if (h.opcode == 8 || h.opcode == 9) {
            size_t k = nl_ws_head_write(p->ctl, h.opcode == 8 ? 8 : 10, len);
            memcpy(p->ctl + k, body, len);
            p->ctl_len = (uint8_t)(k + len);
            p->bye |= h.opcode == 8;
        } else if (h.opcode != 10) { drop(n, p, WRONG); return false; }
        eat(p, p->msg_len, h.size + len);
        return true;
    }
    bool first = h.opcode != 0;
    if (h.opcode > 2 || first == p->pieces) { drop(n, p, WRONG); return false; }
    bool text = first ? h.opcode == 1 : p->piece_text;
    if (first && h.fin && !text) {                       // the usual case: one whole message, used where it lies
        for (size_t i = 0; i < len; i++) body[i] ^= h.mask[i & 3];
        if (nl_conn_input(&p->conn, body, len, n->scratch) == NL_BUSY) {
            for (size_t i = 0; i < len; i++) body[i] ^= h.mask[i & 3];
            return false;
        }
        eat(p, 0, h.size + len);
        return true;
    }
    for (size_t i = 0; i < len; i++) body[i] ^= h.mask[i & 3];
    if (h.fin && !text) {
        // Whether the session can take it is known only by trying, so join the pieces in place and undo when it cannot.
        uint8_t keep[14];
        memcpy(keep, q, h.size);
        memmove(q, body, len);
        if (nl_conn_input(&p->conn, p->rx, p->msg_len + len, n->scratch) == NL_BUSY) {
            memmove(body, q, len);
            memcpy(q, keep, h.size);
            for (size_t i = 0; i < len; i++) body[i] ^= h.mask[i & 3];
            return false;
        }
        eat(p, 0, 0);
        p->rx_len -= h.size;                             // the bytes after the frame moved with it: close the gap
        memmove(q + len, body + len, p->rx_len - p->msg_len - len);
        eat(p, 0, p->msg_len + len);
        p->msg_len = 0;
        p->pieces = false;
        return true;
    }
    eat(p, p->msg_len, h.size);
    p->msg_len += len;
    p->pieces = !h.fin;
    p->piece_text = text;
    if (h.fin) { eat(p, 0, p->msg_len); p->msg_len = 0; }        // text: NormFS ignores it
    return true;
}

// ---- output

static void fill(struct nl_net *n, struct peer *p)
{
    if (p->tx_at < p->tx_end) return;
    p->tx_at = p->tx_end = 0;
    if (p->file) {
        size_t part = n->cfg.tx_cap < 16384 ? n->cfg.tx_cap : 16384;        // from a slow card the others should not wait long
        p->tx_end = fread(p->tx, 1, part, p->file);
        if (p->tx_end == 0) { fclose(p->file); p->file = NULL; }
        return;
    }
    if (p->kind == HTTP || p->close_after) return;
    if (p->ctl_len) {
        memcpy(p->tx, p->ctl, p->ctl_len);
        p->tx_end = p->ctl_len;
        p->close_after = (p->ctl[0] & 15) == 8;
        p->ctl_len = 0;
        return;
    }
    size_t room = n->cfg.tx_cap + HEAD_ROOM;
    while (room - p->tx_end > HEAD_ROOM + 64) {
        uint8_t *at = p->tx + p->tx_end;
        size_t cap = room - p->tx_end - HEAD_ROOM, len = nl_conn_output(&p->conn, at + HEAD_ROOM, cap, n->scratch);
        if (len == 0) break;
        if (len > cap) {
            if (p->tx_end == 0) p->close_after = true;   // larger than tx_cap: a wrong configuration
            break;
        }
        uint8_t h[HEAD_ROOM];
        size_t hl = 8;
        if (p->kind == WS) hl = nl_ws_head_write(h, 2, len);
        else for (int i = 0; i < 8; i++) h[i] = (uint8_t)((uint64_t)len >> (8 * i));
        if (p->tx_end == 0) {                            // the first message stays where it is
            p->tx_at = HEAD_ROOM - hl;
            memcpy(at + p->tx_at, h, hl);
            p->tx_end = HEAD_ROOM + len;
        } else {
            memmove(at + hl, at + HEAD_ROOM, len);
            memcpy(at, h, hl);
            p->tx_end += hl + len;
        }
        if (len > 4096) break;                           // big records one by one, so replies do not wait behind them
    }
}

static bool wants_out(struct nl_net *n, struct peer *p)
{
    fill(n, p);
    return p->tx_at < p->tx_end;
}

static void push(struct nl_net *n, struct peer *p, uint64_t now)
{
    for (int k = 0; k < 4 && wants_out(n, p); k++) {
        ssize_t s = send(p->fd, p->tx + p->tx_at, p->tx_end - p->tx_at, MSG_NOSIGNAL);
        if (s < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) { drop(n, p, BROKEN); return; }
            break;
        }
        p->tx_at += (size_t)s;
        n->sent += (uint64_t)s;
        p->moved_ms = now;
    }
    if (p->close_after && p->tx_at >= p->tx_end && !p->file) finish(n, p, now);
}

static void pull(struct nl_net *n, struct peer *p, uint64_t now)
{
    if (p->rest_ms) p->rx_len = 0;
    ssize_t r = recv(p->fd, p->rx + p->rx_len, n->cfg.rx_cap - p->rx_len, 0);
    if (r == 0 || (r < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) { drop(n, p, r == 0 ? END : BROKEN); return; }
    if (r > 0) { p->rx_len += (size_t)r; n->received += (uint64_t)r; }
    (void)now;
}

void nl_net_poll(struct nl_net *n, int wait_ms)
{
    fd_set in, out;
    FD_ZERO(&in);
    FD_ZERO(&out);
    int top = -1;
    int lis[3] = {n->listen_tcp, n->listen_web, n->listen_files};
    for (int i = 0; i < 3; i++) if (lis[i] >= 0) { FD_SET(lis[i], &in); if (lis[i] > top) top = lis[i]; }
    uint64_t now = n->cfg.clock->mono_ns() / 1000000;
    for (int i = 0; i < NL_PEERS; i++) {
        struct peer *p = &n->peers[i];
        if (p->kind == FREE) continue;
        if (p->rest_ms || (p->rx_len < n->cfg.rx_cap && !p->close_after)) FD_SET(p->fd, &in);
        // A search on disk goes on in push() only: one slow step in a round, or the others wait too long for their next piece.
        bool searching = (p->kind == TCP || p->kind == WS) && p->conn.waiting && p->tx_at >= p->tx_end;
        if (!searching && wants_out(n, p)) FD_SET(p->fd, &out);
        else { p->moved_ms = now; if (p->close_after) { finish(n, p, now); if (p->kind == FREE) continue; } }
        if (p->fd > top) top = p->fd;
    }
    for (int i = 0; i < NL_PEERS; i++) if ((n->peers[i].kind == TCP || n->peers[i].kind == WS) && n->peers[i].conn.waiting) wait_ms = n->store->disk && n->store->disk->refused ? 2 : 0;    // a search on disk goes on, or tries again soon
    struct timeval tv = {.tv_sec = wait_ms / 1000, .tv_usec = wait_ms % 1000 * 1000};
    int r = select(top + 1, &in, &out, NULL, &tv);
    now = n->cfg.clock->mono_ns() / 1000000;
    if (r < 0) { FD_ZERO(&in); FD_ZERO(&out); }
    for (int i = 0; i < NL_PEERS; i++) {
        struct peer *p = &n->peers[i];
        if (p->kind == FREE) continue;
        if (FD_ISSET(p->fd, &in)) pull(n, p, now);
        for (int k = 0; k < 64 && p->kind != FREE && step(n, p, now); k++) {}
        if (p->kind == FREE) continue;
        push(n, p, now);
        if (p->kind == FREE) continue;
        if (p->patient) continue;
        if (p->kind == TCP && now - p->heard_ms > TCP_IDLE_MS) drop(n, p, SILENT);
        else if (now - p->moved_ms > STUCK_MS) drop(n, p, SILENT);
    }
    if (n->listen_tcp >= 0 && FD_ISSET(n->listen_tcp, &in)) welcome(n, n->listen_tcp, TCP, now);
    if (n->listen_web >= 0 && FD_ISSET(n->listen_web, &in)) welcome(n, n->listen_web, HTTP, now);
    if (n->listen_files >= 0 && FD_ISSET(n->listen_files, &in)) welcome(n, n->listen_files, HTTP, now);
}
