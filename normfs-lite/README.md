# normfs-lite

A small NormFS server in plain C for the ESP32-S3 (32-bit, its own code allocates nothing after start-up). It speaks the
NormFS 0.7.10 protocol and writes NormFS's own log and store files, so existing clients work with it unchanged and the real NormFS can
open its folder. The same code runs on Linux for the tests.

**State:** queues, protocol, WAL files, store files (zstd, AES-256-GCM, ML-DSA-65 signatures), clean-up and recovery are done. `nl_s3` copies store files to an S3 bucket; it does not read them back. The mesh is a component of its own: [mesh-lite](../mesh-lite).

| Folder | What |
|---|---|
| `lib/nl_store` | queues: one NormFS page ring each, cut from one buffer |
| `lib/nl_disk` | the queues' WAL files: writing, start after a restart, reading old records in small steps |
| `lib/nl_pack` | store files: packs finished WAL files in small steps, and reads them |
| `lib/nl_crypto` | keys from the seed, instance id, AES-GCM, SHAKE256 |
| `lib/nl_session` | the protocol: requests in, responses out; no sockets, never blocks on a client |
| `lib/nl_net`, `lib/nl_ws` | TCP (8-byte length frames), HTTP files and WebSocket, one `select()` loop |
| `lib/nl_math` | id arithmetic, proved with Frama-C/WP |
| `third_party/normfs-0.7.10` | the NormFS C sources it is built on, from the crates.io 0.7.10 packages |
| `third_party/zstd-1.6.0` | zstd without its assembler and dictionary builder |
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
for ever and another one `nl_disk_step` and `nl_disk_pack`. `pc/lite_server.c` is a complete example.

## Files

`<root>/<queue>/wal/001.wal`, the V1 format. A new file begins at every start and when the last one is full. At a start the newest file is read through to find the last whole record.
What was written since the last sync (`sync_ms`, plus `gather_ms` in which small records wait for more) can be lost when the power goes.

**Clean-up.** The rule of a queue has a limit in bytes for its log and store files together, as in NormFS; above it the oldest file goes, but
three files always stay. NormFS trusts that the disk is large enough. Here `keep_free` in the config is a second limit: with less free
space, or when a write finds the disk full, the queue with the most bytes loses its oldest file, whatever its rule says.

**Recovery.** Half-made store files in `<root>/tmp` are deleted at a start. After five errors in a row a queue goes on in memory only,
and tries the disk again every 30 s.

## Store files

With a `struct nl_vault` in `nl_disk_config`, finished WAL files of queues whose rule says `archive` are packed into
`<root>/<queue>/store/001.store`, as NormFS does it: compressed, encrypted, signed, written to `<root>/tmp`, synced, renamed; only then
the WAL file goes. The caller brings:

- the 32 secret bytes that everything comes from. The real NormFS has them in `<root>/.crypto_seed`; with the same bytes in the same
  place both read each other's files. **Whoever has the seed can read everything**, so on a card that holds both, the encryption does
  not help against a thief.
- `nl_vault_work()` bytes of memory (269 kB), shared by the packer and the reader. When a reader needs it, the packer drops the file it is
  at and begins again later.
- a function that signs, for example in a task of low importance: `firmware/main/card.c` of the station and `pc/lite_server.c` show it.

On an ESP32-S3 at 240 MHz a file of 0.7 MB takes about 1.5 s when nothing else runs. 2 MB of the station's state records become 0.17 MB.

## Where it differs from NormFS

- zstd level 1 with a window of 32 kB, NormFS uses level 10. To read files with a larger window, give the vault more memory;
  without it they are left out. Store files of version 0 (before NormFS 0.7), xz files, and files over 4 GB are left out too.
- Signatures are made but not checked when reading (NormFS does not check them either unless told to). A changed record is noticed
  by its checksum.
- A queue that has store files but no vault is kept in memory only.
- When the disk is behind, the writer helps it and waits. With no disk, the oldest page goes, and a follower that is too slow
  goes on with the oldest record still in memory.
- NormFS locks its folder against a second process and writes a note to its log when ids have a gap; neither is done here.
- On FAT, queue names that differ only in upper and lower case would share a folder. Do not use such names there.
- At most 64 queues, 1024 records in one write, 160 bytes in a full queue name; the record limit follows the queue's page size.
- Records always go out uncompressed, also when the client accepts zstd. The mesh is reported as disabled until `mesh_id` in the store is set.
- Over WebSocket a request that holds the same part twice is ignored.

## Tests

`test/compare.py` sends the same requests to a real NormFS 0.7.10 and to this server and compares the answers byte by byte (ping
times, the mesh id, and memory/disk in `data_source` excepted). `test/disk.py` (WAL files) and `test/store.py`
(store files) let each of the two open folders of the other one, kill the server while it writes, and damage files; `test/checker` is a small
Rust program that opens our store files with the code of the real NormFS and checks both signatures. They need the reference server, once, in Linux or WSL:

```sh
mkdir -p ~/normfs-lite-ref && cd ~/normfs-lite-ref
curl -L https://static.crates.io/crates/normfs/normfs-0.7.10.crate | tar xz
cd normfs-0.7.10 && cargo build --release --features server-bin
```

Then `bash test/run_all.sh` (a minute; mbedTLS is built from the ESP-IDF folder, see `pc/mbedtls.sh`, ML-DSA comes from `../mesh-lite`; gcc with address and undefined-behaviour sanitizers). `test/board.py <ip>` checks a
running board. The proof: `docker run --rm -v "$PWD:/w:ro" <image with frama-c 32.1, alt-ergo and z3> bash /w/verify/run.sh`
