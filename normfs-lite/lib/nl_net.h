#pragma once
// The network side: NormFS over TCP, and HTTP with the viewer's files and NormFS over WebSocket.
// One task, one select() loop, plain sockets: the same code runs on Linux and on ESP-IDF.
#include "nl_session.h"

#define NL_PEERS 12

struct nl_net_config {
    uint16_t tcp_port, web_port;         // 0: off
    size_t rx_cap;                       // the largest request, per connection
    size_t tx_cap;                       // the largest record + 64, per connection
    const char *web_root;                // folder with the viewer; "name.gz" is preferred. NULL: none
    const char *page;                    // HTML to show when web_root has no index.html. May be NULL
    const struct nl_clock *clock;
};

struct nl_net;
// Memory for the whole network side; the caller allocates it once.
size_t nl_net_size(const struct nl_net_config *cfg);
struct nl_net *nl_net_start(void *mem, const struct nl_net_config *cfg, struct nl_store *store);   // NULL: a port is taken
void nl_net_poll(struct nl_net *n, int wait_ms);                                                   // call it for ever
int nl_net_peers(const struct nl_net *n);
void nl_net_bytes(const struct nl_net *n, uint64_t *received, uint64_t *sent);
