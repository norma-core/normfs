#pragma once
// The network side: NormFS over TCP, and HTTP with the viewer's files and NormFS over WebSocket.
// One task, one select() loop, plain sockets: the same code runs on Linux and on ESP-IDF.
#include "nl_session.h"

#define NL_PEERS 12

// One address that is answered by a program instead of a file, for this station's own page only: not over the mesh, which comes from 127.0.0.1.
// All three are called from the network task and must not wait. The answers are JSON.
struct nl_api {
    const char *path;                                                      // without the first slash
    size_t (*get)(char *out, size_t cap);
    bool (*post)(uint32_t who, const char *body, size_t len);              // up to 4 kB of JSON. False: busy with another one
    size_t (*done)(uint32_t who, int *status, char *out, size_t cap);      // 0: not yet. The one who asked may be gone, then nobody calls it
};

struct nl_net_config {
    uint16_t tcp_port, web_port;         // 0: off
    size_t rx_cap;                       // the largest request, per connection
    size_t tx_cap;                       // the largest record + 64, per connection
    const char *web_root;                // folder with the viewer; "name.gz" is preferred. NULL: none
    const char *page;                    // HTML to show when web_root has no index.html. May be NULL
    const struct nl_api *api;            // may be NULL
    const struct nl_clock *clock;
};

struct nl_net;
// Memory for the whole network side; the caller allocates it once.
size_t nl_net_size(const struct nl_net_config *cfg);
struct nl_net *nl_net_start(void *mem, const struct nl_net_config *cfg, struct nl_store *store);   // NULL: a port is taken
void nl_net_poll(struct nl_net *n, int wait_ms);                                                   // call it for ever
int nl_net_peers(const struct nl_net *n);
void nl_net_bytes(const struct nl_net *n, uint64_t *received, uint64_t *sent);
