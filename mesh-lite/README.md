# mesh-lite

An [ncmesh](https://github.com/norma-core/ncmesh) 0.3.1 endpoint in plain C for the ESP32-S3: a NormFS or Station on a small board can be
reached over the encrypted mesh, at home directly and from outside through a relay. The real `ncmesh` connects to it unchanged.

| Part | What |
|---|---|
| `third_party/ncmesh-0.3.1` | ncmesh's C core: handshake, sessions, pairing, relay messages. Unchanged |
| `third_party/mlkem-native-2.1.0`, `mldsa-native-2.1.0` | ML-KEM-768 and ML-DSA-65 |
| `lib/backend_mbedtls` | the core's crypto with these two and mbedTLS (the original uses AWS-LC) |
| `lib/nl_mesh` | the endpoint: peers, pairing by invite, calls and new calls, byte streams, relay, the move from relay to direct. No sockets, no clock |
| `lib/nl_cover` | ncmesh's outer layer on UDP |
| `lib/nl_mesh_net` | the UDP socket, and one local TCP connection per stream: port 1 goes to NormFS, port 2 to the web page |
| `lib/nl_viewer` | mesh port 3: lets a browser in that comes through NormaCore Cloud, with a temporary endpoint of its own |
| `pc/`, `test/` | the endpoint and a small relay as PC programs, tests |

## Use

An ESP-IDF component, like normfs-lite next door (`path: mesh-lite`). `firmware/main/mesh.c` of the station is a complete example: identity in
NVS, peers in a flash partition, both saved by a task with its stack in internal memory. **Give the mesh task 48 kB of stack** (PSRAM will do);
pairing through a relay uses 34 kB. The endpoint takes 870 kB of PSRAM for 4 peers and 6 streams (at most `NL_MESH_PEERS` and `NL_MESH_STREAMS`; the config can ask for fewer: 73 kB per peer, 80 kB per stream).

`save` must have the data on flash when it returns true: the counters in it keep old handshakes from working again. With a peer
connected there is one write every 2 minutes, so spread them.

**The invite is a secret. Who has it gets in, and may read and write everything NormFS has.** There is no way yet to remove a peer or to
change the invite, other than a new identity. The relay sees node ids, internet addresses and who talks to whom, but no content.

## Measured on a XIAO ESP32-S3 Sense, 240 MHz, Wi-Fi

| | |
|---|---|
| Signature (one per call, and every 2 minutes when we are the calling side) | 0.14 s in the middle, 0.9 s at most |
| First connection, at home / through the public relay | 0.4-1.3 s / 1.4-4.8 s |
| Web page's script, at home / through the relay (67 ms away) | 570 kB/s / 190 kB/s |
| Connected again after a reset of the board, at home / through the relay | 0.7-3.4 s / 7 s |

## Where it differs from ncmesh

- Peers open streams, the endpoint does not. Up to 6 streams at once; more wait up to 15 s for a place.
- IPv4 and UDP only. No relay over TCP, so a network that blocks UDP keeps the board out. No QUIC hello of its own.
- One relay out of the given ones, the first to answer.
- With 4 saved peers, a new one takes the place of the one that was away the longest; that one can pair again with its invite.

## Tests

`test/run_all.sh` builds everything with the sanitizers, compares the crypto with AWS-LC and runs ncmesh's own tests.
`test/all_mesh.sh` tests against the real ncmesh (`test/client`, Rust): streams with lost, doubled and swapped packets, restarts of both
sides, full house, wrong invites, junk, lost storage, relay, move to the direct way, and normfs-lite's own tests through the mesh.

They run in Linux or WSL and need: the reference server of normfs-lite, mbedTLS sources (`MB`, from ESP-IDF), ncmesh's sources (`NCMESH`),
and the client: `cp -r test/client ~/mesh-client && cd ~/mesh-client && cargo build --release`.
`test/viewer.py` plays the cloud and its browser (`test/client/src/bin/cloud-viewer.rs`), also against a station as slow as a small board.
`board_*.sh` and `board_back.py` do the same with a real board and take a file with its invite.
