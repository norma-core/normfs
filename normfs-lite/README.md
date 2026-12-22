# normfs-lite

A small NormFS server in plain C for the ESP32-S3 (32-bit, its own code allocates nothing after start-up). It speaks the
NormFS 0.7.10 protocol and writes NormFS's own log files, so existing clients work with it unchanged and the real NormFS can
open its folder. The same code runs on Linux for the tests.

**State: parts 1 and 2 of 5.** Done: queues, protocol, WAL files. Not yet: store files (zstd, AES), signatures, full clean-up
and recovery, S3. The mesh is a component of its own: [mesh-lite](../mesh-lite).

| Folder | What |
|---|---|
| `lib/nl_store` | queues: one NormFS page ring each, cut from one buffer |
| `lib/nl_disk` | the queues' WAL files: writing, start after a restart, reading old records in small steps |
| `lib/nl_session` | the protocol: requests in, responses out; no sockets, never blocks on a client |
| `lib/nl_net`, `lib/nl_ws` | TCP (8-byte length frames), HTTP files and WebSocket, one `select()` loop |
| `lib/nl_math` | id arithmetic, proved with Frama-C/WP |
| `third_party/normfs-0.7.10` | the NormFS C sources it is built on, from the crates.io 0.7.10 packages |
| `pc/`, `test/`, `verify/` | PC server, tests, proof |

## Use

As an ESP-IDF component, in `main/idf_component.yml`:

```yaml
dependencies:
  normfs-lite:
    git: https://github.com/VBMart/normfs.git
    path: normfs-lite
    version: normfs-lite-esp32s3
```

Start with `nl_store_init`, `nl_disk_init` (leave it out for memory only) and `nl_net_start`; then one task calls `nl_net_poll`
for ever and another one `nl_disk_step`. `pc/lite_server.c` is a complete example.

## Files

`<root>/<queue>/wal/001.wal`, the V1 format. A new file begins at every start and when the last one is full; when a queue has more
files than its rule allows, the oldest goes. At a start the newest file is read through to find the last whole record.
What was written since the last sync (`sync_ms`) can be lost when the power goes. When the card fails, the queue goes on in memory.

## Where it differs from NormFS

- Old files stay WAL files; NormFS turns them into store files. A queue that already has a `store` folder is kept in memory only.
- When the disk is behind, the writer helps it and waits. With no disk, the oldest page goes, and a follower that is too slow
  goes on with the oldest record still in memory.
- On FAT, queue names that differ only in upper and lower case would share a folder. Do not use such names there.
- At most 64 queues, 1024 records in one write, 160 bytes in a full queue name; the record limit follows the queue's page size.
- Records always go out uncompressed, also when the client accepts zstd. The mesh is reported as disabled until `mesh_id` in the store is set.
- Over WebSocket a request that holds the same part twice is ignored.

## Tests

`test/compare.py` sends the same requests to a real NormFS 0.7.10 and to this server and compares the answers byte by byte (ping
times, the mesh id, and memory/disk in `data_source` excepted). `test/disk.py` lets each of the two open folders of the other one,
kills the server while it writes, and damages files. They need the reference server, once, in Linux or WSL:

```sh
mkdir -p ~/normfs-lite-ref && cd ~/normfs-lite-ref
curl -L https://static.crates.io/crates/normfs/normfs-0.7.10.crate | tar xz
cd normfs-0.7.10 && cargo build --release --features server-bin
```

Then `bash test/run_all.sh` (half a minute, gcc with address and undefined-behaviour sanitizers). `test/board.py <ip>` checks a
running board. The proof: `docker run --rm -v "$PWD:/w:ro" <image with frama-c 32.1, alt-ergo and z3> bash /w/verify/run.sh`
