package normfs_go

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	pb "github.com/norma-core/normfs/normfs_go/pb/normfs"
)

type frameConn struct {
	net.Conn
	writes int
	frame  []byte
	short  bool
}

func (c *frameConn) SetWriteDeadline(time.Time) error { return nil }

func (c *frameConn) Write(data []byte) (int, error) {
	c.writes++
	c.frame = bytes.Clone(data)
	if c.short {
		return len(data) - 1, nil
	}
	return len(data), nil
}

func TestRequestFrame(t *testing.T) {
	c := client{logger: slog.Default()}
	for _, req := range []*pb.ClientRequest{
		{},
		{Setup: &pb.SetupRequest{Version: 1}},
		{Ping: &pb.PingRequest{Sequence: 42}},
		{Write: &pb.WriteRequest{WriteId: 1, QueueId: "frames", Packets: [][]byte{bytes.Repeat([]byte{7}, 65536)}}},
		{Read: &pb.ReadRequest{QueueId: "frames"}},
	} {
		conn := &frameConn{}
		if err := c.sendMessageInternal(req, conn); err != nil {
			t.Fatal(err)
		}
		payload := req.Marshal()
		if conn.writes != 1 || len(conn.frame) != 8+len(payload) ||
			binary.LittleEndian.Uint64(conn.frame) != uint64(len(payload)) ||
			!bytes.Equal(conn.frame[8:], payload) {
			t.Fatalf("invalid request frame of %d bytes in %d writes", len(conn.frame), conn.writes)
		}
	}
	if err := c.sendMessageInternal(&pb.ClientRequest{}, &frameConn{short: true}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write returned %v", err)
	}
}

func TestTCPReconnect(t *testing.T) {
	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	deadline := time.Now().Add(10 * time.Second)
	ln.SetDeadline(deadline)
	read := func(conn net.Conn) *pb.ClientRequestReader {
		t.Helper()
		var n uint64
		if err := binary.Read(conn, binary.LittleEndian, &n); err != nil || n > 4096 {
			t.Fatalf("request size %d: %v", n, err)
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(conn, buf); err != nil {
			t.Fatal(err)
		}
		msg := pb.NewClientRequestReader()
		if err := msg.Unmarshal(buf); err != nil {
			t.Fatal(err)
		}
		return msg
	}
	accept := func() net.Conn {
		t.Helper()
		conn, err := ln.Accept()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		conn.SetDeadline(deadline)
		if read(conn).GetSetup() == nil {
			t.Fatal("missing setup")
		}
		// Earlier TCP servers omit MeshPeerId.
		msg := (&pb.ServerResponse{Setup: &pb.SetupResponse{Version: 1}}).Marshal()
		if _, err = conn.Write(append(binary.LittleEndian.AppendUint64(nil, uint64(len(msg))), msg...)); err != nil {
			t.Fatal(err)
		}
		return conn
	}
	opened := make(chan *client, 1)
	go func() {
		c, err := NewSingleConnClient(ln.Addr().String(), slog.New(slog.DiscardHandler))
		if err != nil {
			opened <- nil
			return
		}
		opened <- c.(*client)
	}()
	first := accept()
	c := <-opened
	if c == nil {
		t.Fatal("TCP setup failed")
	}
	defer c.Close()
	lost := make(chan error, 1)
	go func() { _, err := c.Enqueue("unconfirmed", []byte("one")); lost <- err }()
	if req := read(first).GetWrite(); req == nil || req.GetQueueId() != "unconfirmed" {
		t.Fatal("missing initial request")
	}
	first.Close()
	select {
	case err := <-lost:
		if !errors.Is(err, ErrConnectionClosed) {
			t.Fatalf("lost response: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("write stuck after disconnect")
	}
	second := accept()
	for !c.ready() {
		if time.Now().After(deadline) {
			t.Fatal("reconnect timed out")
		}
		time.Sleep(time.Millisecond)
	}
	go func() { _, err := c.Enqueue("new", []byte("two")); lost <- err }()
	if req := read(second).GetWrite(); req == nil || req.GetQueueId() != "new" {
		t.Fatal("unexpected replay after reconnect")
	}
	c.Close()
	if err := <-lost; !errors.Is(err, ErrConnectionClosed) {
		t.Fatalf("write during close: %v", err)
	}
}
