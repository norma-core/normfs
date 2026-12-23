#pragma once
// Puts nl_mesh on a UDP socket and passes every stream on to a TCP port of this same machine: NormFS (8888) and the viewer (8889) need no change.
#include "nl_mesh.h"

struct nl_mesh_net_config {
    struct nl_mesh_config mesh;          // root_seed, port, wall_s, save, load and ctx (for save and load); the rest is filled in here
    uint16_t normfs_port, web_port;      // for mesh ports 1 and 2; 0 refuses
    void (*opened)(uint16_t local_port, uint16_t mesh_port, const uint8_t id[48], uint64_t stream);       // may be NULL: the connection from 127.0.0.1:<local_port> is this stream
};
struct nl_mesh_net;
uint32_t nl_mesh_net_size(void);
bool nl_mesh_net_start(struct nl_mesh_net *n, const struct nl_mesh_net_config *cfg, uint64_t now);
void nl_mesh_net_poll(struct nl_mesh_net *n, uint64_t (*now_ms)(void), int wait_ms);        // call it for ever, from one task with 24 kB of stack
// Our address in the home network (0: unknown) and the relays'. From one other task, again whenever they may have changed.
void nl_mesh_net_addresses(struct nl_mesh_net *n, uint32_t local_ip, const uint32_t *relay_ip, uint32_t relays, uint16_t relay_port);       // IPs as in in_addr.s_addr
struct nl_mesh *nl_mesh_net_mesh(struct nl_mesh_net *n);
