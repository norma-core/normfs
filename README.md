# NormFS 🚀

[![Crates.io](https://img.shields.io/crates/v/normfs.svg)](https://crates.io/crates/normfs)

**High-performance persistent queue storage for robotics and embedded systems**

Storage engine with automatic data lifecycle management across memory, disk,
and cloud. Built for high-frequency sensor data ingestion. Available as a Rust
or C/C++ embedded library and a standalone TCP server, with a Go client.

Runs on **Linux (x86_64 and ARM64)**, **macOS (Intel and Apple Silicon)**,
**FreeBSD (x86_64)**, and **Windows (x86_64, MSVC or MinGW)**.

## 📊 Latency

![TCP fanout latency](images/fanout-latency.png)

Time until *all* N subscribers have a 1 KB message over TCP — the number that
matters for multi-sensor coordination, where one late subscriber is a late
system. Straight on log-log axes means a power law: past roughly 64 subscribers
the fan-out itself is the cost, not the store.

📈 **[Full TCP benchmarks →](normfs_go/bench/README.md)**

## 📈 Throughput and Readers

![Device throughput and reader cost](images/device-and-readers.png)

Two machines. On a rover-alpha board writing to a class-10 SD card with zstd and
AES-GCM, records of 8 KiB and up put 17–22 MB/s on the card — the card itself
does 18–20 MB/s under `dd`, so the engine runs the medium at its limit. Replay
three camera streams faster than real time and the board's CPU gives out long
before the card does.

On an M4 Pro, an individual tail read stays flat from 1 to 4000 concurrent
readers, because a read is a page lookup and the page is borrowed rather than
copied. Propagation is flat to 1000 readers and then the fan-out starts to cost.

## ✨ Features

- 🗄️ **Tiered Storage**: Memory → WAL → Compressed Store → Cloud archival
- ⚡ **Efficient Replay**: Bounded decoded-file slots, cached queue file bounds, and batched file opening
- 🤖 **Multi-System Isolation**: Unique instance IDs for safe fleet-wide cloud syncing
- 🔒 **Stored Data Protection**: AES-256-GCM encryption + ML-DSA-65 signatures for new store files (legacy Ed25519 files remain readable)
- 📡 **Wire Compression**: Negotiated zstd for read responses, with raw fallback when compression cannot keep up
- 📖 **Flexible Reads**: Absolute/relative positioning, tail reads, subscriptions, step queries
- ⏱️ **Time Sync**: Nanosecond-precision timestamps for distributed coordination
- 🔄 **Crash Recovery**: Write-ahead logging with automatic replay
- 🔍 **Diagnostics**: Read and write wait distributions, compression elapsed time, and storage pool load
- ✅ **Verified C Layer**: Frama-C WP contracts for codecs, V1 WAL scanning, page ownership, filesystem protocols, and TCP framing and connection state

## 🏗️ Architecture

```
Memory → WAL (Disk) → Store (Disk) → Cloud (S3-compatible)
  ↓         ↓             ↓              ↓
Fast    Durable    Compressed      Archival
```

Every stage after memory is optional, per queue (`QueueConfig.persist`):
with WAL and store (the default) the WAL writer batches records according to
`write_interval`; with store alone a sealed memory page becomes one store file
directly, and an explicit flush or close also seals the open page. Records
that have not reached durable storage can be lost on a crash. With all three
persistence stages disabled, the queue is memory-only and periodically
persists its last id rather than its records. `cloud` sends that queue's store
files to the bucket: offloaded from the local store when there is one, landed
there directly from the sealed page when there is not. Enabling WAL requires
the store stage to archive its files.

The WAL, the local store and the bucket are one interface, `Backend`
(`normfs-wal/src/backend.rs`), so these stages are a queue's file layers in
order: a sealed file lands in the first, one offloader moves it to the next,
and reads ask each layer for a file's range and bytes the same way. Appending
is part of it too; the bucket answers `Unsupported`, since an object cannot
be appended to.

NormFS records its own work in the queue `normfs/system`, one
`normfs.system.Event` (`normfs/proto/normfs_system.proto`) per record: each
store file once it is on the local disk (`ET_FILE_ON_DISK`) and once it is in
the bucket (`ET_FILE_IN_CLOUD`), with its id range, sizes and content
signature; failed uploads; files the disk monitor deleted or could not delete;
appenders waiting for memory; queues opened and closed; entries a read sent
raw because compression could not keep up. The proto's header
says which of these a queue gets for each `Persist`. Clients can read it
and cannot write it. It keeps its files locally, offloaded like any store
queue when cloud is configured, and in memory when queues keep nothing on disk
by default.
`NormFsSettings::system_queue` turns it off.

### Connection history

Every hosted NormFS server records accepted connections in
`normfs/connections`. Read it like any other queue. Each entry is a
[`normfs.connections.Event`](normfs/proto/normfs_connections.proto).
In Rust, `normfs::proto::connections::Event::decode(entry.data)` borrows
the encoded fields. The 16-byte connection ID joins an open, path and
measurement changes, an optional HTTP upgrade and a disconnect. A
reconnect gets a new ID. Hosts can use `track_socket` and `track_mesh_stream`
to include their own HTTP and WebSocket traffic.

A Mesh session can stay open with no streams. Each service stream has its
own connection ID, stream ID and virtual port. Mesh records include the two
authenticated Mesh IDs. TCP clients have socket addresses only. The last
inbound path on a disconnect includes the direct address or nearest relay
and any reported relay IDs in traversal order. Reports may be absent and
relays can misreport them. A peer close code is an application-defined
byte, including zero. A missing reason means the server did not observe
one. The server never copies request bodies or close text into the log.

For relayed connections, `path.client_transport` records the link into the
first relay. `path.transport` records the last link into the server. A browser
can reach the first relay over WebRTC while the server receives UDP from the
last relay. Rust readers can use `event.client_transport()`. The value is
unknown for direct connections and when the first link is ambiguous.

Every event, including `CK_STARTED`, carries the same three fields as
Station records. Compare `app_start_id` across queues on this Station.
Use `monotonic_stamp_ns` to compare times during that run and `local_stamp_ns`
for wall time. `duration_ns` measures connection age on the monotonic clock.
The process start ID has one-second resolution. Within this queue, compare
`startup_offset` to distinguish even two starts in the same second.

For a counter, read only the newest entry with `OT_SHIFT_FROM_TAIL`,
offset zero, limit one and step one. Each event's `active_count` includes
all open sockets, Mesh sessions and streams after that event. An HTTP
upgrade keeps the same connection ID and count.

For the full list, copy that event's `startup_offset` into `Offset.id.raw`.
Read with `OT_ABSOLUTE`, limit zero and step one to replay the current run
and keep receiving changes. Each startup entry points to itself. Clear
the list and recent disconnects on `CK_STARTED`. Remove an ID on
`CK_DISCONNECTED` and insert or replace it for `CK_CONNECTED`, `CK_UPGRADED`,
`CK_PATH_CHANGED` or `CK_STATUS`. Each connection event carries the latest
path. Measurement changes are rate-limited. Earlier runs remain readable
in the same queue.

The built-in Mesh endpoint consumes peer events and checks the session
table once per second. For a shared mux, call `MeshService::start_observed`.
Give the ordinary events to `MeshStreamMux::new` and the separate peer
receiver to `server.with_peer_events(peers)`. Raw traffic cannot fill this
second queue. Without it, the server can miss a short idle session
or a peer close code between samples. A silent peer stays connected until
its session expires.

Clients have read-only access to this queue. Anyone with queue read access can
see the full IDs and addresses. History uses the local WAL and store,
including with cloud-only application queues, and follows the configured
offload and retention rules. A memory-only default keeps the history in
memory.

### Compression

Store compression is configured per queue in the embedded API: `Zstd` is the
default, and `None` avoids recompressing payloads such as JPEG. Read responses
use zstd only when the client accepts it and the queue enables it; a client
must still accept raw entries. Pongs and write acknowledgements take priority
over read data at TCP frame boundaries.

## 🎯 Use Cases

🤖 **Robotics**: High-frequency sensor logging (IMU, lidar, GPS), multi-sensor sync, black box recording, simulation replay, fleet data aggregation

💾 **Embedded Systems**: Time-series data, event sourcing, audit logs, edge computing with cloud sync

🌐 **IoT & Edge**: Local-first storage with automatic cloud archival, multi-device coordination

## 🌍 Language Support

### 🦀 Rust (Embedded Library and Async Runtime)

**Embedded Library**: Runs in-process with your Rust application, using Tokio
for asynchronous work and the verified C layer for selected core operations.
No separate database or server process is required.

**Standalone Server**: TCP server for multi-language client access. The Rust
library also provides a WebSocket server behind the `websocket` Cargo feature.

📖 **Rust Documentation** - Coming soon

### 🐹 Go (Client Library)

Native Go client for connecting to NormFS servers.

📖 **[Go Documentation →](normfs_go/README.md)**

### C · C++ (Embedded Library)

`normfs-capi` builds a static library, `libnormfs_capi.a` (`normfs_capi.lib` on MSVC), with [`normfs.h`](normfs-capi/include/normfs.h): open a data directory, append, read, follow and flush queues from C or C++, in-process.

```bash
cargo build --release --locked -p normfs-capi
```

Calls block until complete, and a handle can be shared between threads. An
instance holds an operating-system lock on its data directory to prevent a
second embedded instance or server from opening the same directory. See the
header for callback lifetimes, shutdown ordering, and durability guarantees.

### 🐍 Python · 🟨 TypeScript

Coming soon. Protocol specification available for implementing additional clients.

## 🚀 Quick Start

Build prerequisites: Rust 1.99 or later and a C compiler. On Windows, use
Visual Studio C++ Build Tools for MSVC, or a MinGW-w64 toolchain for GNU builds.

```bash
# Clone the repository
git clone --branch dev https://github.com/norma-core/normfs.git
cd normfs
```

### Run as Server

```bash
# Build server
cargo build --release --locked -p normfs --features server-bin --bin normfs-server

# Run server
./target/release/normfs-server --data-dir /tmp/normfs-data --addr 0.0.0.0:8888
```

On Windows, run the resulting executable from PowerShell:

```powershell
.\target\release\normfs-server.exe --data-dir C:\normfs-data --addr 0.0.0.0:8888
```

Server settings use CLI flags; there is no config file. Sizes accept plain bytes
or case-insensitive units: `KiB`, `MiB`, `GiB`, `TiB`, `PiB`, `EiB` use powers of
1024; `KB`, `MB`, `GB`, `TB`, `PB`, `EB` use powers of 1000. Fractions such as
`1.5GiB` are accepted when they resolve to whole bytes.

| Flag | Default | Meaning |
|------|---------|---------|
| `--addr`, `-a` | `0.0.0.0:8888` | TCP listen address |
| `--data-dir`, `-d` | `./normfs_data` | Instance data directory |
| `--max-memory-usage` | `256MiB` | Shared active page budget |
| `--mem-page-size` | `256KiB` | Active page size; each record plus framing must fit |
| `--max-passive-memory-usage` | `8MiB` | Separate passive page budget |
| `--mem-passive-page-size` | `32KiB` | Passive page size |
| `--max-queue-disk-size` | `32GiB` | Per-queue WAL + store retention threshold |
| `--unlimited-disk` | off | Disable disk retention limits and size-triggered deletion |
| `--persist` | `wal-store` | `wal-store` or `store` (seal memory pages directly into store files) |
| `--cold-read-files` | Available CPU count, clamped to 2–8 | Shared limit on decoded store/cloud files across readers |
| `--store-workers` | Available CPU count / 4, rounded down, minimum 4 | Concurrent store sealing slots for compression and encryption; use a positive integer |
| `--s3-bucket` | unset | Enable S3 offloading to this bucket |
| `--s3-region` | `AWS_REGION` | Required when S3 is enabled |
| `--s3-endpoint` | unset | S3 endpoint URL; currently required when S3 is enabled |
| `--s3-access-key` | `AWS_ACCESS_KEY_ID` | Required when S3 is enabled |
| `--s3-secret-key` | `AWS_SECRET_ACCESS_KEY` | Required when S3 is enabled |
| `--s3-session-token` | `AWS_SESSION_TOKEN` | Accepted by the CLI but currently unused by the S3 client |
| `--help`, `-h` | — | Print help |
| `--version`, `-V` | — | Print the server version |

The server puts queues in the active pool. Each pool budget must hold at least
two of its pages. These budgets do not cap process RSS: buffers and metadata
add overhead, and queues can receive extra pages when the shared pool is full.
Disk cleanup is periodic, so usage can exceed the threshold between checks;
without S3 it deletes the oldest eligible files, and with S3 it waits for upload.
`--unlimited-disk` conflicts with an explicit `--max-queue-disk-size`; `0` is
not an unlimited value. Unlimited retention can fill the filesystem.

For a 512 MiB active budget, 1 MiB pages, and unlimited disk retention:

```bash
./target/release/normfs-server --data-dir /var/lib/normfs \
  --max-memory-usage 512MiB --mem-page-size 1MiB --unlimited-disk
```

Use `--persist store --mem-page-size 4MiB` to bypass the WAL and write sealed
pages directly to the store. Increasing `--store-workers` allows more sealing
work in parallel, with additional CPU and buffer use; `--cold-read-files`
controls decoded-file concurrency for readers. Neither setting is a total
process memory limit. The CPU-based defaults apply only when these flags are
omitted; explicit values are not clamped to those default ranges.
`--cold-read-files 0` is treated as one slot; `--store-workers 0` currently
causes a startup panic, so use at least one worker.

For S3 offloading, set `--s3-bucket` and `--s3-endpoint`. Supply the region and
credentials through `AWS_REGION`, `AWS_ACCESS_KEY_ID`, and
`AWS_SECRET_ACCESS_KEY`, or the matching
`--s3-region`, `--s3-access-key`, and `--s3-secret-key` flags. In 0.4.12, the help
text calls the endpoint optional, but startup requires a valid URL and does
not derive an AWS endpoint from the region. Session tokens are not forwarded
to request signing, so temporary credentials requiring a session token are
not supported by this server yet.

Ctrl+C initiates a close and flush; Unix service managers can also use SIGTERM.

### Optional ncmesh transport

The standard server starts with TCP only. To serve NormFS over encrypted
ncmesh streams on loopback, run the same binary with Mesh enabled.

```bash
mkdir -p -m 700 ./private
./target/release/normfs-server --data-dir ./normfs_data \
  --mesh-only --mesh-listen 127.0.0.1:47621 \
  --mesh-invite-file ./private/invite
```

**By default, every authenticated Mesh peer can read all queues and write application queues.**
Omit `--mesh-allow-peer` or pass `--mesh-allow-peer '*'` for this behavior.
To restrict access, repeat `--mesh-allow-peer NODE_ID` for each permitted
client (hex or base64url). Previously paired peers outside the list lose
queue access. Mixing `'*'` and IDs is an error.

Use ncmesh 0.3.x on the server, clients and relays. Upgrade peers before
switching the relays. Older clients can fail to discover a peer because
0.3.0 relays omit its IP address and port from discovery replies.

The built-in Mesh endpoint uses configured relays as seeds to discover
verified public volunteer relays. A volunteer can see the connecting IP
and traffic timing. Without a seed there is no public relay discovery.
Applications that supply a shared Mesh endpoint control discovery themselves.

The [Go Mesh client](normfs_go/README.md#connect-over-mesh) uses
`NewMeshClient` with a caller-owned endpoint and an optional direct address.

**First pairing needs the permanent private `ncmesh://` invite.** The server
prints only its public ID and UDP address. Use `--mesh-invite-file` to save
the link in a private directory. On Unix the server creates it with mode
`0600`. It can reuse a matching file on restart and refuses to replace a
different file. Send the link privately to each new peer. Anyone with a copy
can pair whenever Mesh is enabled for this identity. The allowlist still
controls queue access.

After pairing, reconnect using `ncmesh://<server-id>` and the client's saved
state. Supply the direct address or relays separately. Open virtual port
`ncmesh::stream::PORT_NORMFS` (1). Frames use the same eight-byte little-endian
length and protobuf payload as TCP. The server derives its identity from
`.crypto_seed` in the data directory and keeps peer state in `.mesh/`.

`fs.get_mesh_peer_id()` returns the public `NodeId` before binding.
Ordinary setup includes the 48-byte `mesh_peer_id` and `mesh_status`.
Advertise the ID only for `MS_ENABLED` with a valid ID. The ID stays
the same when disabled. The 32-byte NormFS instance ID is separate.

- Without `--mesh-listen`, the server starts only TCP. With it, TCP also
  listens on `--addr` (default `0.0.0.0:8888`) unless you pass `--mesh-only`.
  The mesh access list does not protect the regular TCP listener.
- Use `--mesh-listen 0.0.0.0:0` to let the OS choose the UDP port. Direct
  traffic and UDP relay traffic share this socket. If both peers restart on
  new ports, supply a fresh reachable address to either peer or configure a
  shared relay for discovery. A NAT may assign a different external port.
- No relay is configured by default. Repeat `--mesh-relay HOST:PORT` for UDP
  or `--mesh-tcp-relay HOST:PORT` for TCP fallback. ncmesh keeps every DNS
  answer in memory and resolves names again every 60 seconds. UDP uses
  addresses matching the bound socket family. TCP can use both IPv4 and IPv6.
  A successful refresh replaces the previous set for that name. Failed or
  empty lookups retain the last usable answers and retry automatically.
  A first lookup failure leaves direct connections and other relays available.
  Configure a common relay on the client for discovery when direct UDP is
  unavailable. A relay may disclose an endpoint to peers who know its ID.
- To host a single-hop UDP relay, add
  `--mesh-self-relay 127.0.0.1:47620`. The server registers with this relay.
  **Anyone who can reach the relay socket can use it for forwarding.**
  Choose its bind address accordingly. The relay limits forwarding to 20 Mbps
  and 5,000 packets/s per circuit, 100 Mbps and 25,000 packets/s in total.

#### Embedded Rust server

Pass the existing `Arc<NormFS>` to `bind`. The same relay settings and access
rules apply to the CLI and the library. No relay is needed for direct UDP.

```rust,ignore
use normfs::server::mesh::{MeshAccess, MeshConfig, NodeId};

let mut config = MeshConfig::new("0.0.0.0:47621".parse()?);
config.access = MeshAccess::Only(vec![NodeId::from_b64url_or_hex(client_id)?]);
let endpoint = config.bind(fs.clone()).await?;
let bound_addr = endpoint.mux().handle().local_addr();
let task = tokio::spawn(endpoint.run());
```

Set `config.relays` and `config.tcp_relays` to lists of host and port strings.
Set `config.self_relay` to `Some(socket_addr)` to host a relay. The default
`MeshAccess::All` permits every authenticated peer. An empty
`MeshAccess::Only(vec![])` denies everyone.

`endpoint.invite().to_uri()` returns the permanent private link without
network hints. A host may pass the invitation to
`handle_tracked_websocket_with_invite` for a Viewer allowed to share it.
Only a separate setup request with `mesh_share = MSH_INVITE` on that
connection receives `mesh_invite`. Keep the reply out of logs and history.

Use `endpoint.mux()` to register other services before starting the server.
For a host with its own shutdown signal, `endpoint.run_until(stop)` takes a
future returning `std::io::Result<()>`. If the host already owns an ncmesh
multiplexer, `MeshServer::new(&mux, fs, access).await?` attaches only the
NormFS listener. The host then manages the endpoint lifetime. Setup on that
stream reports the multiplexer’s local ID, which can use a different seed.

### Runtime settings in the embedded Rust API

An embedded application can update its open `NormFS` instance:

```rust,ignore
use normfs::LocalPersistence;

fs.set_max_disk_usage_per_queue(Some(32 * 1024 * 1024 * 1024)).await?;
fs.set_local_persistence(LocalPersistence::Store).await?;
```

Pass `None` to disable retention. A finite limit must hold at least three
maximum-sized WAL files. A lower limit can trigger eviction of older eligible
files, subject to the queue's offload policy. Read the current limit with
`max_disk_usage_per_queue().await`.

Use `LocalPersistence::WalStore` or `LocalPersistence::Store` to switch the
default for local-store queues. Explicit queue rules and cloud offload policy
continue to apply. Open writers drain before the switch, so appends may wait
for storage. Read the current default with `default_persistence()`.

These updates apply to the running instance. Supply startup values with
`NormFsSettings` when opening a new instance.

### Token-authenticated cloud storage

Embedded applications can select exactly one `CloudSettings` backend: `S3` with
S3 signing credentials, or `Bearer` with a service URL and API token. The Bearer
service maps the token to its bucket; the client never supplies a bucket name.
It must provide S3-shaped PUT, HEAD, GET/Range and ListObjectsV2 responses.

```rust,ignore
use normfs::{BearerSettings, NormFsSettings};

let mut settings = NormFsSettings::all_active();
settings.cloud_settings = Some(BearerSettings {
    endpoint: "https://cloud.normacore.dev/s/storage/v1".into(),
    token: configured_token,
    prefix: String::new(),
}.into());
```

NormFS adds a trailing slash to the base URL when needed. The URL must be free of
credentials, query parameters, and fragments. Use HTTPS across untrusted networks.
Explicit private or local deployments can use HTTP. Requests use the
`Authorization: Bearer …` header and redirects fail. A forbidden HEAD returns an
authorization error. Upload concurrency, streamed bodies, stall detection, and
remote size verification are shared with the S3 backend. Objects use a single
PUT, so configure page and store sizes within the service's upload limit.
Live offload validates a destination before activating it.

Rust callers upgrading the former `CloudSettings { … }` struct should use
`S3Settings { … }.into()` at `NormFsSettings.cloud_settings`. `CloudClient` and
`CloudStore` describe both modes; `S3Client` and `S3Store` remain aliases.
`bucket()` and `credentials()` now return `Option`, because Bearer mode has neither.
Credential settings redact their Debug output and wipe owned secret strings on drop.

### Read, Write, and Pool Diagnostics

The server logs to stderr and uses `RUST_LOG` (default: `info`). For wait and
pool reports alongside warnings:

```bash
RUST_LOG=warn,normfs-read-wait=info ./target/release/normfs-server --data-dir /var/lib/normfs
```

In a Supervisor `[program:...]` section, use
`environment=RUST_LOG="warn,normfs-read-wait=info"` and capture stderr.
For the C/C++ library, set `NORMFS_LOG=warn,normfs-read-wait=info` before opening
the instance.

Reports run every 10 seconds over a sliding 60-second window while there is
activity to report. They include waits for the next read entry, queue write
waits, pool occupancy, and compression elapsed time. Read waits measure
whether the reader can supply its next entry, rather than network delivery
latency. Compression `elapsed=… s/s` sums wall time across calls, including
scheduling delays; it can exceed 1 and does not measure CPU utilization.

### Client Libraries

See language-specific documentation:

- 🐹 **Go**: [normfs_go/README.md](normfs_go/README.md)
- 🦀 **Rust**: Available (documentation coming soon)
- **C/C++**: [normfs-capi/include/normfs.h](normfs-capi/include/normfs.h)

### Cross-Compilation

For Linux x86_64 and ARM64, install Zig on `PATH` and
[cargo-zigbuild](https://github.com/rust-cross/cargo-zigbuild), then add the
Rust targets:

```bash
cargo install cargo-zigbuild --locked
rustup target add x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu

cargo zigbuild --release --locked -p normfs --features server-bin --bin normfs-server --target x86_64-unknown-linux-gnu
cargo zigbuild --release --locked -p normfs --features server-bin --bin normfs-server --target aarch64-unknown-linux-gnu

# Binaries will be at: target/<target-triple>/release/normfs-server
```

For Windows, build natively with either toolchain:

```powershell
rustup target add x86_64-pc-windows-msvc x86_64-pc-windows-gnu
cargo build --release --locked -p normfs --features server-bin --bin normfs-server --target x86_64-pc-windows-msvc
cargo build --release --locked -p normfs --features server-bin --bin normfs-server --target x86_64-pc-windows-gnu
```

These require the corresponding C compiler and linker. Windows binaries end
in `.exe`. On macOS and FreeBSD, use the native server build command above.

## 💻 Platform Support

| Platform | Architecture / toolchain | Support and CI coverage |
|----------|--------------------------|-------------------------|
| Linux | x86_64 / AMD64, GNU | Supported; workspace tests, C tests, and cross-built WAL tests in CI |
| Linux | ARM64 / AArch64, GNU | Supported; native workspace tests and WAL cross-build in CI |
| Windows | x86_64 MSVC | Supported; workspace tests in CI |
| Windows | x86_64 GNU / MinGW-w64 | Supported; workspace tests in CI |
| macOS | Intel x86_64, Apple Silicon ARM64 | Supported; workspace tests on `macos-latest` |
| FreeBSD | x86_64 | Supported; no current CI job |

The supported CPU families are x86_64 (also called AMD64 or Intel 64) and
ARM64 (also called AArch64), in the OS combinations listed above. There is no
32-bit support, and Windows ARM64 is not currently supported.
Windows support includes filesystem I/O, WAL recovery, crypto seed storage,
timestamps, TCP serving, and disk retention monitoring.

The WAL checksums with the CPU's CRC32 instruction, so x86_64 needs SSE4.2
(Nehalem, Bulldozer and later) and aarch64 needs the CRC extension. A CPU
without it is not supported and faults rather than falling back.

Queue names use `/` on every platform: `a//b` and `a/b/` normalize to `a/b`.
Names that escape the data directory, use backslashes, or collide with
reserved storage paths are rejected. On Unix, queue filesystem operations and
disk cleanup walk below the data directory without following symlinks.
Windows currently resolves paths as given; the Unix no-symlink guarantee does
not extend to Windows reparse points. See the
[filesystem assumptions](verify/fs.md) for the precise boundary.

## 📦 Components

- **normfs**: Core Rust library and server
- **normfs-types**: Shared types and queue-name validation
- **normfs-time**: Monotonic and wall-clock timestamps across platforms
- **normfs-fs**: Filesystem worker pool, publish/append protocols, and guarded Unix path operations
- **normfs-wal**: Write-ahead log, page pools, and verified V1 codecs and recovery scanning
- **normfs-store**: Compressed/encrypted persistent storage
- **normfs-cloud**: S3-compatible cloud integration
- **normfs-crypto**: Encryption and signing
- **normfs-capi**: Static library and C header for embedding NormFS in C and C++
- **normfs_go**: Go client library
- **uintn**: Variable-width integers and verified varint codecs; individual formats and APIs impose their own bounds

## ✅ Verification

Selected core operations are implemented in C with ACSL contracts checked by
Frama-C WP. Coverage includes WAL and store headers, V1 WAL entries and scans,
page ownership and retention, store pack layouts, queue-name validation, seed
file handling, filesystem durability protocols, disk eviction, file-boundary
read decisions, and TCP framing, request/response codecs, and connection state.

The Rust async pipelines, filesystem and socket shims, crypto and compression
libraries, and platform behavior remain outside those proofs or are assumed
at their boundaries. CI runs runtime tests as well as the applicable proof
targets. The [verification roadmap](verify/roadmap.md) describes current
coverage and the work toward end-to-end guarantees.

```bash
cargo test --workspace --locked
make -f verify/Makefile test
make -f verify/Makefile verify
```

The last command requires the verification toolchain; the pinned Linux image
can be used with `make -f verify/Makefile docker-verify`.

## 📊 Status

**v0.7.14** — Active development, API may change before 1.0. The `dev` branch
contains the current development version.

Version 0.7.14 uses ncmesh 0.4.1 in the Rust server and Go client.
Both send 936-byte stream segments so each fits in a single frame
between relays. On slow links, both wait longer between retransmissions.
Queue and storage formats stay the same.

Version 0.7.13 uses ncmesh 0.4.0 in the Rust server and Go client.
When a Mesh host defers authorization, the peer stays out of the
connection log until the session opens. The host can resume the
handshake as soon as it approves the peer. Queue access still follows
the server’s peer policy.

Version 0.7.12 uses ncmesh 0.3.3 in the Rust server and Go client.
A second connection using the same peer identity from a different path
can no longer displace a responsive session during the duplicate guard
interval.

Version 0.7.11 raises the Rust server’s minimum ncmesh version to 0.3.2
and updates the Go client to the same revision. If a silent peer starts
responding again, the server and client cancel the pending reconnect and
keep the live session.

Version 0.7.10 uses ncmesh 0.3.0 in the Rust server and Go client.
Peers exchange direct connection hints inside the encrypted session.
Existing queue data, Mesh IDs and invites remain valid.

Version 0.7.9 upgrades the Rust server and Go client to ncmesh 0.2.0.
Upgrade Mesh peers and relays together. The 0.1 and 0.2 series use
incompatible UDP and TCP framing. The NormFS queue protocol is unchanged.

Version 0.7.8 uses ncmesh 0.1.6 and records WebRTC, UDP and TCP client
links in the connection log, including the final path on disconnect.

Version 0.7.7 uses ncmesh 0.1.3 in the Rust server and Go client.
By default, Mesh waits ten seconds for a silent peer before closing the
session and resetting its streams. This gives a peer time to switch
networks. A restarted peer can reconnect with the same identity. Routine
key rotation keeps active streams open.

Version 0.7.6 fixes a race when reopening a queue while its write-ahead
log is being archived. Earlier versions could reuse file and entry IDs
and overwrite records. Upgrading prevents that reuse. It cannot restore
overwritten records.

Version 0.7.5 puts Station's timestamp fields at 1–3 in every connection
event and names the replay pointer `startup_offset`. The connection record
layout changed. Use matching readers and start replay at the latest
`CK_STARTED` written by 0.7.5.

New Mesh peers need a permanent private invite.
Paired peers can reconnect with the shorter public Mesh ID. A host that
enables sharing on a Viewer WebSocket can return the invite in response
to `MSH_INVITE`. Routine setup keeps the public ID and listener status.

Version 0.7.4 records TCP, WebSocket and Mesh [connection history](#connection-history)
in one queue. Setup reports listener availability in `mesh_status`.
Mesh connections use ncmesh 0.0.6 to report the last observed relay path,
round-trip time and probe loss.

Version 0.7.3 uses ncmesh 0.0.5 to keep late relay discovery replies from
interrupting path comparisons. The Go client sends each request and its
length in one write over both Mesh and TCP.

Version 0.7.2 uses ncmesh 0.0.4 to score paths by latency and probe loss.
The [Go client](normfs_go/README.md#connect-over-mesh) can open a Mesh
stream, verify the server ID and reconnect over the same endpoint.

Version 0.7.1 refreshes named Mesh endpoints through ncmesh 0.0.3. The
server also accepts base64url peer IDs beginning with a hyphen.

Version 0.7.0 adds optional ncmesh transport and the server's mesh peer ID
in setup replies. Rust code constructing `Response::Setup` must supply the
new `mesh_peer_id` field.

Version 0.5.0 adds Bearer-authenticated cloud storage, live offload destination
changes, and typed ML-DSA-65 signing. New store files use post-quantum
authentication. Existing Ed25519 store files remain readable.

Recent 0.4.x changes include:

- Windows x86_64 support with MSVC and MinGW, plus the C/C++ embedded API and exclusive data-directory ownership.
- Verified C TCP framing, request decoding, response encoding, and connection state; incremental receive-buffer growth and recovery from temporary accept resource exhaustion.
- Negotiated read compression, priority for pongs and write acknowledgements, bounded cold reads, and ARMv8 AES acceleration through the updated crypto library.
- Fixes for backlog-to-follow transitions, concurrent WAL publication, and assigning record ids only after write capacity is available.
- Queue path validation, guarded Unix filesystem access, and disk-monitor path confinement.
- Direct-to-store CLI persistence, CPU-scaled store workers, and read/write/compression/pool diagnostics.

In 0.4.12, compression work stays in each read's final report
([#114](https://github.com/norma-core/normfs/pull/114)), queue file bounds are
cached ([#115](https://github.com/norma-core/normfs/pull/115)), cross-built tests
are discovered from Cargo's output
([#116](https://github.com/norma-core/normfs/pull/116)), and opening queue files
takes fewer filesystem pool trips
([#117](https://github.com/norma-core/normfs/pull/117)). These changes introduce
no new on-disk format: writers use V1, and
legacy V0 readers remain available.

## 📄 License

[MIT](LICENSE)
