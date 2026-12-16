package normfs_go

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"regexp"
	"testing"
	"time"

	ncmesh "github.com/norma-core/ncmesh/src/shared/meshgo"
	"github.com/norma-core/normfs/normfs_go/pb/connections"
	"github.com/norma-core/normfs/normfs_go/uintn"
)

func TestSetupPeer(t *testing.T) {
	peer := ncmesh.Addr{ID: ncmesh.ID{7}, Port: ncmesh.PortNormFS}
	if err := verifySetupPeer(peer, peer.ID[:]); err != nil {
		t.Fatal(err)
	}
	for _, id := range [][]byte{nil, peer.ID[:47], make([]byte, 48)} {
		if verifySetupPeer(peer, id) == nil {
			t.Fatal("unverified Mesh setup")
		}
	}
	if err := verifySetupPeer(&net.TCPAddr{}, nil); err != nil {
		t.Fatal("older TCP server", err)
	}
}

func runMeshServer(t *testing.T, ctx context.Context, allowed ncmesh.ID, relay bool) (ncmesh.ID, string) {
	t.Helper()
	bin := os.Getenv("NORMFS_SERVER")
	if bin == "" {
		t.Skip("set NORMFS_SERVER to the built normfs-server")
	}
	cmd := exec.CommandContext(ctx, bin, "--data-dir", t.TempDir(), "--mesh-only", "--mesh-listen", "127.0.0.1:0", "--mesh-allow-peer", allowed.String())
	if relay {
		cmd.Args = append(cmd.Args, "--mesh-self-relay", "127.0.0.1:0")
	}
	cmd.Env = append(os.Environ(), "RUST_LOG=info")
	logs, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	pattern := regexp.MustCompile("NormFS mesh node ([[:xdigit:]]{96}) listening on (127[.]0[.]0[.]1:[0-9]+)")
	scan := bufio.NewScanner(logs)
	relayLine := regexp.MustCompile("Open mesh UDP relay listening on (127[.]0[.]0[.]1:[0-9]+)")
	var relayAddr string
	var last string
	for scan.Scan() {
		last = scan.Text()
		if m := relayLine.FindStringSubmatch(last); m != nil {
			relayAddr = m[1]
		}
		if m := pattern.FindStringSubmatch(last); m != nil {
			id, err := hex.DecodeString(m[1])
			if err != nil {
				t.Fatal(err)
			}
			go io.Copy(io.Discard, logs)
			if relay {
				if relayAddr == "" {
					t.Fatal("missing relay listener")
				}
				return ncmesh.ID(id), relayAddr
			}
			return ncmesh.ID(id), m[2]
		}
	}
	t.Fatalf("no NormFS mesh listener: %s (%v)", last, scan.Err())
	return ncmesh.ID{}, ""
}

// There is no TCP listener. A reconnect that falls back to TCP cannot pass.
func TestMeshServer(t *testing.T) {
	t.Run("direct", func(t *testing.T) { exerciseMesh(t, false) })
	t.Run("relay", func(t *testing.T) { exerciseMesh(t, true) })
}

// This client is the only allowed peer. Read the server's view over the
// stream being inspected, including the relay's report when present.
func checkLiveStream(t *testing.T, c MeshClient, peer ncmesh.ID, relay bool) {
	t.Helper()
	local := c.MeshPeerID()
	read := c.ReadFromOffset("normfs/connections/live", uintn.FromU64(0), 0, 1, 4)
	found := false
	for entry := range read.Data {
		var event connections.EventReader
		if err := event.Unmarshal(entry.Data); err != nil {
			t.Fatal(err)
		}
		if event.GetKind() != connections.Kind_CK_LIVE || len(event.GetConnectionId()) != 16 {
			t.Fatal("invalid live record")
		}
		path := event.GetPath()
		if path == nil || !bytes.Equal(path.GetPeerId(), peer[:]) || !bytes.Equal(path.GetLocalId(), local[:]) {
			t.Fatal("unexpected authenticated endpoints")
		}
		if relay {
			if path.GetTransport() != connections.Transport_CT_RELAY_UDP || len(path.GetVia()) != 8 || path.GetTcpMask() != 0 {
				t.Fatalf("expected the embedded UDP relay, got %v, %d hop bytes, TCP mask %d", path.GetTransport(), len(path.GetVia()), path.GetTcpMask())
			}
		} else if path.GetTransport() != connections.Transport_CT_DIRECT_UDP || len(path.GetVia()) != 0 {
			t.Fatal("expected direct UDP without relay hops")
		}
		if event.GetService() != connections.Service_CS_NORMFS {
			continue
		}
		if found || event.GetVirtualPort() != uint32(ncmesh.PortNormFS) {
			t.Fatal("expected a single NormFS stream")
		}
		found = true
	}
	if read.Err != nil || !found {
		t.Fatalf("missing live stream: %v", read.Err)
	}
}

func exerciseMesh(t *testing.T, relay bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ep, err := ncmesh.Open(ncmesh.Config{RelayOnly: relay, Listen: "127.0.0.1:0", StateDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	id, udp := runMeshServer(t, ctx, ep.ID(), relay)
	hints := []string{udp}
	expected := ncmesh.Direct
	if relay {
		if err := ep.AddRelay(udp, false); err != nil {
			t.Fatal(err)
		}
		hints = nil
		expected = ncmesh.Relayed
	}
	setup, stop := context.WithTimeout(ctx, 10*time.Second)
	c, err := NewMeshClient(setup, ep, id.Address(), slog.New(slog.DiscardHandler), hints...)
	stop()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.MeshPeerID() != id {
		t.Fatal("unexpected Mesh peer")
	}
	checkLiveStream(t, c, ep.ID(), relay)
	const name = "mesh/loopback"
	messages := [][]byte{[]byte("first"), bytes.Repeat([]byte{0x41, 0x42}, 16384)}
	ids, err := c.EnqueuePack(name, messages)
	if err != nil || len(ids) != len(messages) {
		t.Fatal("enqueue", err)
	}

	inner := c.(*meshClient).client
	inner.mu.Lock()
	previous := inner.done
	inner.mu.Unlock()
	if err = ep.ClosePeer(id, 1); err != nil {
		t.Fatal(err)
	}
	select {
	case <-previous:
	case <-ctx.Done():
		t.Fatal("lost stream still active")
	}
	for {
		ready := inner.ready()
		status, _ := ep.PeerStatus(id)
		if ready && status.Connected && status.Transport == expected {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("Mesh reconnect timed out")
		case <-time.After(20 * time.Millisecond):
		}
	}
	read := c.ReadFromOffset(name, ids[0], uint64(len(messages)), 1, 1)
	i := 0
	for entry := range read.Data {
		if i >= len(messages) || !bytes.Equal(entry.Data, messages[i]) || !entry.ID.ID.Equal(ids[i]) {
			t.Fatalf("wrong queue entry %d", i)
		}
		i++
	}
	if read.Err != nil || i != len(messages) {
		t.Fatalf("read %d entries: %v", i, read.Err)
	}
	if err = c.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Enqueue(name, []byte("closed")); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("write after close: %v", err)
	}
	if s, _ := ep.PeerStatus(id); !s.Connected {
		t.Fatal("client closed the shared session")
	}
	other, err := NewMeshClient(ctx, ep, id.Address(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err = other.Enqueue(name, []byte("reused")); err != nil {
		t.Fatal(err)
	}
}
