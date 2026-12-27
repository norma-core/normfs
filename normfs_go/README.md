# NormFS Go Client 🐹

Go client library for connecting to NormFS servers.

## Installation

```bash
go get github.com/norma-core/normfs/normfs_go
```

## Quick Start

```go
package main

import (
    "fmt"
    "log"
    "log/slog"
    "os"

    normfs "github.com/norma-core/normfs/normfs_go"
)

func main() {
    logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

    // Connect to NormFS server
    client, err := normfs.NewClient("localhost:8888", logger)
    if err != nil {
        log.Fatal(err)
    }

    // Write data
    queuePath := "sensors/imu"
    data := []byte("sensor reading")

    id, err := client.Enqueue(queuePath, data)
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Written entry with ID: %s\n", id.String())

    // Read data
    qr := client.ReadFromOffset(queuePath, id, 1, 1, 10)
    for entry := range qr.Data {
        fmt.Printf("Entry %s: %s\n", entry.ID.ID.String(), string(entry.Data))
    }

    if qr.Err != nil {
        log.Fatal(qr.Err)
    }
}
```

## Connect over Mesh

Use Go 1.26 or later. A Mesh client takes a caller-owned
[`ncmesh.Endpoint`](https://github.com/norma-core/ncmesh/tree/main/src/shared/meshgo).
The same endpoint can serve other ports, change relays and open additional
clients. Each client owns one bidirectional stream on virtual port 1.

Set `EnableCommunityRelays: true` on the endpoint to discover verified public
relays through the configured seeds. A volunteer relay can see the connecting
IP and traffic timing. The caller controls this setting for shared endpoints.

Start the [Mesh-only server](../README.md#optional-ncmesh-transport) on
`127.0.0.1:47621`. Keep its permanent invite file private. The example
uses that file on first connection. Reuse the same client state directory
to reconnect using the short address returned by `MeshPeerID().Address()`.

```go
package main

import (
    "context"
    "log"
    "log/slog"
    "os"
    "strings"
    "time"

    ncmesh "github.com/norma-core/ncmesh/src/shared/meshgo"
    normfs "github.com/norma-core/normfs/normfs_go"
)

func main() {
    peer, err := ncmesh.Open(ncmesh.Config{
        StateDir:              "./client-mesh",
        Listen:                "127.0.0.1:0",
        EnableCommunityRelays: true,
    })
    if err != nil {
        log.Fatal(err)
    }
    defer peer.Close()
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    invite, err := os.ReadFile("./private/invite")
    if err != nil {
        log.Fatal(err)
    }
    client, err := normfs.NewMeshClient(ctx, peer, strings.TrimSpace(string(invite)), slog.Default(), "127.0.0.1:47621")
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()
    log.Print(client.MeshPeerID().Address())
    if _, err := client.Enqueue("sensors/imu", []byte("reading")); err != nil {
        log.Print(err)
    }
}
```

For remote connections choose a reachable UDP listener or configure
`Relays` or `TCPRelays` on the endpoint and the server. With a shared
relay, omit the direct address. New peers still need the private invite.
Set `RelayOnly` to suppress direct connections. A restricted server needs
the client endpoint's `peer.ID().String()` in its allowlist.

The setup reply must identify the authenticated Mesh peer. If the stream
drops, the client dials the same Mesh ID again. In-flight requests fail
and unconfirmed writes are never replayed automatically. `Close` stops
reconnection and releases only this stream.

To run the live direct and relay-only tests from the repository root, use

```sh
cargo build --locked -p normfs --features server-bin --bin normfs-server
NORMFS_SERVER="$PWD/target/debug/normfs-server" CGO_ENABLED=0 go test -count=1 ./normfs_go/...
```

## Features

- 🔌 **Simple API**: Easy-to-use client for all NormFS operations
- 📖 **Flexible Reads**: Absolute, tail-based, and subscription modes
- ⚡ **High Performance**: Zero-copy operations where possible
- 🤖 **Multi-Client**: Support for parallel connections with connection pooling

## API Overview

### Creating a Client

```go
// Basic connection with connection pooling (4 read connections, 1 write connection)
logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
client, err := normfs.NewClient("localhost:8888", logger)
```

### Writing Data

```go
// Single write
id, err := client.Enqueue("queue/path", []byte("data"))

// Batch write
ids, err := client.EnqueuePack("queue/path", [][]byte{
    []byte("data1"),
    []byte("data2"),
    []byte("data3"),
})
```

## Examples

### Sensor Data Logger

```go
package main

import (
    "encoding/json"
    "log"
    "log/slog"
    "os"
    "time"

    normfs "github.com/norma-core/normfs/normfs_go"
)

type SensorReading struct {
    Timestamp time.Time
    Value     float64
    SensorID  string
}

func main() {
    logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
    client, _ := normfs.NewClient("localhost:8888", logger)

    // Write sensor data
    reading := SensorReading{
        Timestamp: time.Now(),
        Value:     42.5,
        SensorID:  "imu-001",
    }

    data, _ := json.Marshal(reading)
    id, _ := client.Enqueue("sensors/imu", data)

    println("Logged sensor reading:", id.String())
}
```

### Real-Time Subscriber

```go
package main

import (
    "fmt"
    "log/slog"
    "os"

    normfs "github.com/norma-core/normfs/normfs_go"
)

func main() {
    logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
    client, _ := normfs.NewClient("localhost:8888", logger)

    // Subscribe to real-time updates
    entryChan := make(chan normfs.StreamEntry, 100)
    errChan := client.Follow("events/system", entryChan)

    fmt.Println("Listening for events...")

    go func() {
        for entry := range entryChan {
            fmt.Printf("[%s] %s\n", entry.ID.ID.String(), string(entry.Data))
        }
    }()

    if err := <-errChan; err != nil {
        panic(err)
    }
}
```

## Protocol

TCP and Mesh carry the same [NormFS protocol](../normfs/proto/normfs.proto).
Setup returns `GetMeshPeerId()` even when the listener is disabled.
Advertise a 48-byte ID only when `GetMeshStatus()` returns
`normfs.MeshStatus_MS_ENABLED`.

Read `normfs/connections` for [connection records](../normfs/proto/normfs_connections.proto) in each
entry's data. Import `github.com/norma-core/normfs/normfs_go/pb/connections`
and call `event.Unmarshal(entry.Data)` on a fresh `connections.EventReader`
per entry. Fields borrow the entry buffer. Use `event.GetConnectionId()`
to match an open with its close and `event.GetPath().GetPeerId()` for the
authenticated Mesh endpoint. Anyone with queue read access can see these
IDs and addresses.

For a relayed path, `event.GetPath().GetClientTransport()` identifies
the link into the first relay. `CCT_WEBRTC` means a WebRTC data channel.
`GetTransport()` still describes the link at the server. Older records
without a client transport can only establish TCP from bit zero of
`GetTcpMask()`. A clear bit alone leaves the client link unknown.

Use `event.GetAppStartId()` to match the server process across queues.
`event.GetMonotonicStampNs()` orders observations within a run and
`event.GetLocalStampNs()` gives Unix nanoseconds. Compare `GetStartupOffset()`
within the connection log when processes can restart in the same second.

For just the count, call
`client.ReadFromTail("normfs/connections", uintn.FromU64(0), 1, 1, 1)`
and use `event.GetActiveCount()`. To [follow the live list](../README.md#connection-history),
decode the same event's `GetStartupOffset()` with `uintn.FromLEBytes`, then
call `client.ReadFromOffset("normfs/connections", start, 0, 1, 8)`.
Clear live and recently closed connections on each `CK_STARTED`.

## Building

```bash
# Run tests
go test ./...

# Generate protobuf code (if needed)
go run gen.go
```

## Requirements

- Go 1.26+
- NormFS server running (see [main README](../README.md))

## License

[MIT](../LICENSE)
