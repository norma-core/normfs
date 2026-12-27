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
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	ncmesh "github.com/norma-core/ncmesh/src/shared/meshgo"
	"github.com/norma-core/normfs/normfs_go/pb/connections"
	pb "github.com/norma-core/normfs/normfs_go/pb/normfs"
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

func meshState(t *testing.T, seed byte) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".crypto_seed"), bytes.Repeat([]byte{seed}, 32), 0600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func runMeshServer(t *testing.T, ctx context.Context, dir string, allowed ncmesh.ID, relay bool) (ncmesh.ID, string, string) {
	t.Helper()
	bin := os.Getenv("NORMFS_SERVER")
	if bin == "" {
		t.Skip("set NORMFS_SERVER to the built normfs-server")
	}
	file := filepath.Join(t.TempDir(), "invite")
	cmd := exec.CommandContext(ctx, bin, "--data-dir", dir, "--mesh-invite-file", file, "--mesh-only", "--mesh-listen", "127.0.0.1:0", "--mesh-allow-peer", allowed.String())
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
	var last, direct string
	var peer ncmesh.ID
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
			peer, direct = ncmesh.ID(id), m[2]
		}
		if strings.Contains(last, "Private Mesh invite file ready") {
			go io.Copy(io.Discard, logs)
			invite, err := os.ReadFile(file)
			if err != nil || !bytes.HasPrefix(invite, []byte("ncmesh://")) || peer == (ncmesh.ID{}) {
				t.Fatal("missing private Mesh invite or public identity")
			}
			uri := strings.TrimSpace(string(invite))
			if relay {
				if relayAddr == "" {
					t.Fatal("missing relay listener")
				}
				return peer, relayAddr, uri
			}
			return peer, direct, uri
		}
	}
	t.Fatalf("no NormFS mesh listener: %s (%v)", last, scan.Err())
	return ncmesh.ID{}, "", ""
}

// There is no TCP listener. A reconnect that falls back to TCP cannot pass.
func TestMeshServer(t *testing.T) {
	// The lower ID initiates the handshake, even when it belongs to
	// the listener. Swap the same seeds to exercise both roles on every run.
	for _, path := range []struct {
		name  string
		relay bool
	}{{"direct", false}, {"relay", true}} {
		t.Run(path.name, func(t *testing.T) {
			t.Run("A-to-B", func(t *testing.T) { exerciseMesh(t, path.relay, 1, 2) })
			t.Run("B-to-A", func(t *testing.T) { exerciseMesh(t, path.relay, 2, 1) })
		})
	}
}

func replayConnections(t *testing.T, c MeshClient, peer ncmesh.ID) map[string]*connections.EventReader {
	t.Helper()
	local := c.MeshPeerID()
	const queue = "normfs/connections"
	last := c.ReadFromTail(queue, uintn.FromU64(0), 1, 1, 1)
	tail, ok := <-last.Data
	if _, extra := <-last.Data; extra || !ok || last.Err != nil {
		t.Fatalf("expected one tail event: %v", last.Err)
	}
	var latest connections.EventReader
	if err := latest.Unmarshal(tail.Data); err != nil {
		t.Fatal(err)
	}
	start, err := uintn.FromLEBytes(latest.GetStartupOffset())
	if err != nil {
		t.Fatal(err)
	}
	read := c.ReadFromOffset(queue, start, 32, 1, 4)
	seenTail := false
	started := false
	current := make(map[string]*connections.EventReader)
	for entry := range read.Data {
		var event connections.EventReader
		if err := event.Unmarshal(entry.Data); err != nil {
			t.Fatal(err)
		}
		var stamp pb.StampReader
		if err := stamp.Unmarshal(entry.Data); err != nil {
			t.Fatal(err)
		}
		if stamp.GetAppStartId() == 0 || stamp.GetMonotonicStampNs() == 0 || stamp.GetLocalStampNs() == 0 ||
			stamp.GetAppStartId() != event.GetAppStartId() ||
			stamp.GetMonotonicStampNs() != event.GetMonotonicStampNs() ||
			stamp.GetLocalStampNs() != event.GetLocalStampNs() {
			t.Fatal("connection event has no matching Station stamp")
		}
		if event.GetAppStartId() != latest.GetAppStartId() || !bytes.Equal(event.GetStartupOffset(), latest.GetStartupOffset()) {
			t.Fatal("event refers to a different startup")
		}
		if event.GetKind() == connections.Kind_CK_STARTED {
			if !entry.ID.ID.Equal(start) {
				t.Fatal("startup did not point to itself")
			}
			if started || len(event.GetConnectionId()) != 0 || event.GetActiveCount() != 0 {
				t.Fatal("invalid server startup")
			}
			started = true
			continue
		}
		if !started || len(event.GetConnectionId()) != 16 {
			t.Fatal("expected a startup followed by a connection record")
		}
		path := event.GetPath()
		if path == nil || !bytes.Equal(path.GetPeerId(), peer[:]) || !bytes.Equal(path.GetLocalId(), local[:]) {
			t.Fatal("unexpected authenticated endpoints")
		}
		id := string(event.GetConnectionId())
		if event.GetKind() == connections.Kind_CK_DISCONNECTED {
			delete(current, id)
		} else {
			current[id] = &event
		}
		if entry.ID.ID.Equal(tail.ID.ID) {
			seenTail = true
			if int(latest.GetActiveCount()) != len(current) {
				t.Fatal("tail count disagrees with replay at the same queue offset")
			}
		}
		if int(event.GetActiveCount()) != len(current) {
			t.Fatalf("replayed %d connections, server reported %d", len(current), event.GetActiveCount())
		}
	}
	if read.Err != nil {
		t.Fatal(read.Err)
	}
	if !seenTail {
		t.Fatal("replay did not reach tail")
	}
	return current
}

// The session can open before READY_ACK supplies the relay report. Match
// the most recent event per ID, including any follow-up path change.
func checkConnectionLog(t *testing.T, c MeshClient, peer ncmesh.ID, relay bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var streams, sessions, pending int
		for _, event := range replayConnections(t, c, peer) {
			switch event.GetService() {
			case connections.Service_CS_NORMFS:
				if event.GetVirtualPort() != uint32(ncmesh.PortNormFS) {
					t.Fatal("wrong NormFS port")
				}
				streams++
			case connections.Service_CS_MESH_SESSION:
				sessions++
			}
			path := event.GetPath()
			if relay {
				if path.GetTransport() != connections.Transport_CT_RELAY_UDP || path.GetTcpMask() != 0 {
					t.Fatalf("expected the embedded UDP relay, got %v", path.GetTransport())
				}
				if len(path.GetVia()) == 0 {
					pending++
				} else if len(path.GetVia()) != 8 {
					t.Fatalf("expected one relay, got %d hop bytes", len(path.GetVia()))
				} else if path.GetClientTransport() != connections.ClientTransport_CCT_UDP {
					t.Fatalf("expected UDP into the first relay, got %v", path.GetClientTransport())
				}
			} else if path.GetTransport() != connections.Transport_CT_DIRECT_UDP || len(path.GetVia()) != 0 ||
				path.GetClientTransport() != connections.ClientTransport_CCT_UNKNOWN {
				t.Fatal("expected direct UDP without relay hops")
			}
		}
		if streams == 1 && sessions == 1 && pending == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("replayed %d sessions and %d streams, %d missing reports", sessions, streams, pending)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func exerciseMesh(t *testing.T, relay bool, caller, server byte) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ep, err := ncmesh.Open(ncmesh.Config{
		RelayOnly:             relay,
		Listen:                "127.0.0.1:0",
		StateDir:              meshState(t, caller),
		EnableCommunityRelays: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	id, udp, invite := runMeshServer(t, ctx, meshState(t, server), ep.ID(), relay)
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
	if c, err := NewMeshClient(setup, ep, id.Address(), slog.New(slog.DiscardHandler), hints...); err == nil {
		c.Close()
		t.Fatal("new peer paired with only a public ID")
	}
	c, err := NewMeshClient(setup, ep, invite, slog.New(slog.DiscardHandler), hints...)
	stop()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.MeshPeerID() != id {
		t.Fatal("unexpected Mesh peer")
	}
	checkConnectionLog(t, c, ep.ID(), relay)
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
