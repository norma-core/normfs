#pragma once
// Lets a browser in that comes through NormaCore Cloud, as Station does (software/station/bin/station/src/mesh/viewer.rs). The cloud asks on
// mesh port 3 and names the browser. That browser gets a mesh endpoint of its own with a random identity, reachable through the relay only, so
// it never learns the station's permanent address. The endpoint serves this one browser and ends when the cloud says so or falls silent.
// One browser at a time here (Station: 8); the next one waits up to 10 s for the place.
#include <stddef.h>
#include "nl_mesh_net.h"

struct nl_viewer_config {
    uint16_t port;                       // where nl_mesh_net_config.viewer_port leads; opened on 127.0.0.1 only
    uint16_t normfs_port, files_port;    // what the browser may use: mesh ports 1 and 2
    uint32_t streams;                    // how many connections it may have at a time
    uint64_t (*now_ms)(void);
    uint64_t (*wall_s)(void);
    void (*random)(uint8_t *d, size_t n);
    uint32_t (*registration)(void);      // another number whenever the station's link with the cloud changed: that ends every access
    uint32_t (*relays)(uint32_t ip[NL_MESH_RELAYS], uint16_t *port);       // how many there are
    void (*connected)(int s);                                              // both as in nl_mesh_net_config, may be NULL
    void (*opened)(const struct nl_mesh *m, uint16_t local_port, uint16_t mesh_port, const uint8_t id[48], uint64_t stream);
    void (*watch)(const struct nl_mesh *m);                                // may be NULL. Often while a browser has access, and once with NULL after it
    void (*said)(const char *what, uint32_t seconds);                      // may be NULL. For a log: why an access ended, and how long it was
};
uint32_t nl_viewer_size(uint32_t streams);                                 // memory for one access, at a multiple of 16
bool nl_viewer_serve(const struct nl_viewer_config *c, void *mem, const volatile bool *stop);       // from a task with 48 kB of stack; false: the port is taken
