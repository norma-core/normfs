# normfs-lite

A small NormFS server in plain C for the ESP32-S3 (32-bit, no allocation after start-up). It speaks the NormFS 0.4.12
protocol, so existing clients work with it unchanged. The same code runs on Linux for the tests.

**State: part 1 of 5.** Queues live in memory only: records are lost at a restart and the oldest go when memory is full.
Not done yet: WAL files, store files (zstd, AES), signatures, clean-up and recovery, S3.

| Folder | What |
|---|---|
| `lib/nl_store` | queues: one NormFS page ring each, cut from one buffer |
| `lib/nl_session` | the protocol: requests in, responses out; no sockets, never blocks |
| `lib/nl_net`, `lib/nl_ws` | TCP (8-byte length frames), HTTP files and WebSocket, one `select()` loop |
| `lib/nl_math` | id arithmetic, proved with Frama-C/WP |
| `third_party/normfs-0.4.12` | the NormFS C sources it is built on, from the crates.io 0.4.12 packages |
| `pc/`, `test/`, `verify/` | PC server, tests, proof |

It does not use the crates next to it: they are newer than 0.4.12, and this repository is 64-bit only.

## Where it differs from NormFS

- Memory only, so a read of a record that has left memory answers `RR_NOT_FOUND`, and `data_source` is always memory.
- A follower that is too slow goes on with the oldest record still in memory. NormFS stops sending to it.
- At most 64 queues, 1024 records in one write, 160 bytes in a full queue name; the record limit follows the queue's page size.
- Records always go out uncompressed, also when the client accepts zstd.
- Over WebSocket a request that holds the same part twice is ignored.

## Tests

The comparison test sends the same requests to a real NormFS 0.4.12 and to this server and compares the answers byte by byte
(ping times and memory/disk in `data_source` excepted). It needs the reference server, once, in Linux or WSL:

```sh
mkdir -p ~/normfs-lite-ref && cd ~/normfs-lite-ref
curl -L https://static.crates.io/crates/normfs/normfs-0.4.12.crate | tar xz
cd normfs-0.4.12 && cargo build --release --features server-bin
```

Then `bash test/run_all.sh` (about half a minute, gcc with address and undefined-behaviour sanitizers). The proof:
`docker run --rm -v "$PWD:/w:ro" <image with frama-c 32.1, alt-ergo and z3> bash /w/verify/run.sh`
