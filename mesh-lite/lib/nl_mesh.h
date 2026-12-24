#pragma once
// A mesh endpoint: lets paired peers in (invite), keeps the encrypted sessions, carries byte streams that peers open. It makes no network
// calls and keeps no clock: the caller hands in datagrams and the time, and sends what `send` gives it. Everything runs in one task.
// Compatible with ncmesh 0.3.1 (MeshService + MeshStreamMux). UDP over IPv4, direct or through a UDP relay;
// peers open the streams, we never do.
#include <stdbool.h>
#include <stdint.h>
#include "mesh/mesh.h"

#ifndef NL_MESH_PEERS
#define NL_MESH_PEERS 4                  // 73 kB each
#endif
#ifndef NL_MESH_STREAMS
#define NL_MESH_STREAMS 6                // 80 kB each
#endif
#define NL_MESH_RX 16                    // segments of 984 bytes we take ahead, per stream; requests are small
#define NL_MESH_TX 64                    // the same for sending; 64 is the most the protocol allows
#define NL_MESH_INVITE_CAP 4300
#define NL_MESH_SLOT_CAP 3328            // the largest blob for `save`
#define NL_MESH_SLOTS (NL_MESH_PEERS + 1)

struct nl_mesh_addr { uint8_t ip[4]; uint16_t port; bool relayed; uint8_t circuit[16]; };      // relayed: ip and port are the relay's, circuit is the peer there

struct nl_mesh_config {
    uint8_t root_seed[32];               // the identity; the same bytes always give the same node id and invite
    uint16_t port;                       // our UDP port
    uint32_t peers, streams;             // places for them, up to NL_MESH_PEERS and NL_MESH_STREAMS
    bool relay_only;                     // talk through the relay only and tell nobody our addresses
    uint64_t wall_s;                     // the date in seconds, 0: unknown. Handshake numbers for new peers begin at 65536 times this, so they still grow after lost storage
    void *ctx;
    bool (*send)(void *ctx, const struct nl_mesh_addr *to, const uint8_t *d, uint32_t len);     // false: no room now, the rest waits
    bool (*save)(void *ctx, int slot, const void *d, uint32_t len);       // must be on flash or disk when it returns true
    bool (*load)(void *ctx, int slot, void *d, uint32_t len);
    bool (*allowed)(const uint8_t id[48]);                                // may be NULL: every paired peer. False: it can connect, but opens no stream
    bool (*open)(void *ctx, int stream, uint16_t port);                   // a peer opens a stream to our port; false refuses it
    uint32_t (*recv)(void *ctx, int stream, const uint8_t *d, uint32_t len);     // how many bytes were taken; the rest comes again
    void (*finished)(void *ctx, int stream);                              // the peer will send no more
    void (*closed)(void *ctx, int stream);                                // over; the number can be used again
};

struct nl_mesh;
uint32_t nl_mesh_size(uint32_t peers, uint32_t streams);        // the memory begins at a multiple of 16
bool nl_mesh_start(struct nl_mesh *m, const struct nl_mesh_config *cfg, uint64_t now);       // now: milliseconds, never goes back
void nl_mesh_stop(struct nl_mesh *m, uint64_t now);                       // says goodbye and wipes everything, the keys too. `closed` is not called
void nl_mesh_receive(struct nl_mesh *m, const struct nl_mesh_addr *from, const uint8_t *d, uint32_t len, uint64_t now);
#define NL_MESH_RELAYS 4
// Where we are in the home network, and relays that know each other, for peers outside; the first to answer is used. Both may come later and change. The relay sees who talks to whom, never what.
void nl_mesh_addresses(struct nl_mesh *m, const uint8_t local_ip[4], const struct nl_mesh_addr *relay, uint32_t relays, uint64_t now);
bool nl_mesh_poll(struct nl_mesh *m, uint64_t now);                       // call often, at least every 15 ms; true: more to send, call again
uint32_t nl_mesh_space(const struct nl_mesh *m, int stream);              // bytes nl_mesh_write would take
uint32_t nl_mesh_write(struct nl_mesh *m, int stream, const uint8_t *d, uint32_t len);
void nl_mesh_finish(struct nl_mesh *m, int stream);                       // we send no more
void nl_mesh_abort(struct nl_mesh *m, int stream, uint64_t now);          // `closed` is not called
const uint8_t *nl_mesh_id(const struct nl_mesh *m);                       // 48 bytes
uint32_t nl_mesh_invite(const struct nl_mesh *m, char *out, uint32_t cap);     // SECRET: who has it, gets in. Add "?direct=ip:port"
int nl_mesh_connected(const struct nl_mesh *m);
struct nl_mesh_view { uint32_t peer, session; bool connected, relayed; int code; uint8_t id[48], ip[4]; uint16_t port; };      // code: the peer's own word for its goodbye, -1: none. relayed: the address is the relay's
bool nl_mesh_look(const struct nl_mesh *m, int k, struct nl_mesh_view *v);        // k from 0 to NL_MESH_PEERS - 1, false: nobody. peer and session are never used twice. From the mesh's task
uint64_t nl_mesh_stream(const struct nl_mesh *m, int stream, uint8_t id[48]);     // the peer's number for it, and the peer
int nl_mesh_relayed(const struct nl_mesh *m);                             // how many of them go through the relay
void nl_mesh_keys(const struct nl_mesh *m, const uint8_t **sign, const uint8_t **contact);        // our public keys, 1952 and 1184 bytes; they never change
bool nl_mesh_sign(const struct nl_mesh *m, const uint8_t *d, uint32_t len, uint8_t *sig);         // 3309 bytes, with our own key. From any task, with 24 kB of stack
bool nl_mesh_on_relay(const struct nl_mesh *m, uint64_t now);             // the relay knows us, peers can find us there
