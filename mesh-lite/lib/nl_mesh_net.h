#pragma once
// Puts nl_mesh on a UDP socket and passes every stream on to a TCP port of this same machine: NormFS (8888) and the viewer (8889) need no change.
#include "nl_mesh.h"

struct nl_mesh_net_config {
    struct nl_mesh_config mesh;          // root_seed, port, wall_s, save, load and ctx (for save and load); the rest is filled in here
    uint16_t normfs_port, web_port;      // for mesh ports 1 and 2; 0 refuses
    uint16_t viewer_port;                // for mesh port 3, where the cloud asks for access for a browser: see nl_viewer.h
    bool (*viewer_allowed)(const uint8_t id[48]);                          // only for this peer. NULL: nobody
    void (*connected)(int s);            // may be NULL. The socket to the local side is connected, nothing was sent yet: a place to limit its memory
    void (*opened)(const struct nl_mesh *m, uint16_t local_port, uint16_t mesh_port, const uint8_t id[48], uint64_t stream);       // may be NULL: the connection from 127.0.0.1:<local_port> is this stream
};
struct nl_mesh_net;
uint32_t nl_mesh_net_size(uint32_t peers, uint32_t streams);       // as in cfg->mesh
bool nl_mesh_net_start(struct nl_mesh_net *n, const struct nl_mesh_net_config *cfg, uint64_t now);
void nl_mesh_net_stop(struct nl_mesh_net *n, uint64_t now);        // closes everything and wipes the memory
void nl_mesh_net_poll(struct nl_mesh_net *n, uint64_t (*now_ms)(void), int wait_ms);        // call it for ever, from one task with 24 kB of stack
// Our address in the home network (0: unknown) and the relays'. From one other task, again whenever they may have changed.
void nl_mesh_net_addresses(struct nl_mesh_net *n, uint32_t local_ip, const uint32_t *relay_ip, uint32_t relays, uint16_t relay_port);       // IPs as in in_addr.s_addr
struct nl_mesh *nl_mesh_net_mesh(struct nl_mesh_net *n);
