/*
	          .'\   /`.
	         .'.-.`-'.-.`.
	    ..._:   .-. .-.   :_...
	  .'    '-.(o ) (o ).-'    `.
	 :  _    _ _`~(_)~`_ _    _  :
	:  /:   ' .-=_   _=-. `   ;\  :
	:   :|-.._  '     `  _..-|:   :
	 :   `:| |`:-:-.-:-:'| |:'   :
	  `.   `.| | | | | | |.'   .'
	    `.   `-:_| | |_:-'   .'
	      `-._   ````    _.-'
	          ``-------''

Created by ab, 30.05.2025
*/

package normfs_go

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	gremlin "github.com/norma-core/norma-core/shared/gremlin_go"
	pb "github.com/norma-core/normfs/normfs_go/pb/normfs"
	"github.com/norma-core/normfs/normfs_go/uintn"
)

const (
	pingInterval         = 1 * time.Second
	reconnectDelay       = 5 * time.Second
	clientVersion        = 1
	writeTimeout         = 30 * time.Second
	readTimeout          = 30 * time.Second
	maxMessageSize       = 5 * 1024 * 1024 * 1024
	setupResponseTimeout = 10 * time.Second
	messageChanBuffer    = 1024
)

type client struct {
	ctx    context.Context
	cancel context.CancelFunc
	dial   func(context.Context) (net.Conn, error)
	done   chan struct{}

	mu                      sync.Mutex
	conn                    net.Conn
	connected               bool
	setupDone               bool
	wg                      sync.WaitGroup
	logger                  *slog.Logger
	lastMsgSentTimeUnixNano atomic.Int64
	pingSequence            uint64

	c2s chan *pb.ClientRequest
	s2c chan *pb.ServerResponseReader

	nextWriteID     atomic.Uint64
	pendingWrites   map[uint64]chan *pb.ServerResponseReader
	pendingWritesMu sync.Mutex

	nextReadID     atomic.Uint64
	nextRawFileId  atomic.Uint64
	pendingReads   map[uint64]chan *pb.ServerResponseReader
	pendingReadsMu sync.Mutex
}

type Client interface {
	Enqueue(queueID string, data []byte) (uintn.UintN, error)
	EnqueuePack(queueID string, data [][]byte) ([]uintn.UintN, error)
	ReadFromOffset(queueID string, offset uintn.UintN, limit uint64, step uint64, bufSize uint) *QueueRead
	ReadFromTail(queueID string, offset uintn.UintN, limit uint64, step uint64, bufSize uint) *QueueRead
	Follow(queueID string, target chan<- StreamEntry) <-chan error
}

func newClient(conn net.Conn, addr string, logger *slog.Logger) (Client, error) {
	dial := func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}
	c, err := startClient(context.Background(), conn, addr, logger, dial)
	if err != nil {
		return nil, err
	}
	return c, nil
}

func startClient(ctx context.Context, conn net.Conn, addr string, logger *slog.Logger, dial func(context.Context) (net.Conn, error)) (*client, error) {
	if logger == nil {
		logger = slog.Default()
	}
	life, cancel := context.WithCancel(context.Background())
	c := &client{
		ctx: life, cancel: cancel, dial: dial,
		logger:        logger.With("component", "streamsfs-client-internal", "server_addr", addr),
		pendingWrites: make(map[uint64]chan *pb.ServerResponseReader),
		pendingReads:  make(map[uint64]chan *pb.ServerResponseReader),
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	err := c.attach(conn)
	stop()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err != nil {
		c.Close()
		return nil, fmt.Errorf("initial client setup failed: %w", err)
	}
	c.wg.Add(1)
	go c.manageConnection()
	return c, nil
}

// Each connection gets fresh queues. A write whose result was lost must
// never be submitted again after reconnecting.
func (c *client) attach(conn net.Conn) error {
	c.mu.Lock()
	if err := c.ctx.Err(); err != nil {
		c.mu.Unlock()
		conn.Close()
		return err
	}
	c.conn = conn
	c.connected = true
	c.setupDone = false
	c.done = make(chan struct{})
	c.c2s = make(chan *pb.ClientRequest, messageChanBuffer)
	c.s2c = make(chan *pb.ServerResponseReader, messageChanBuffer)
	c.mu.Unlock()
	return c.performInitialSetup()
}

func (c *client) Close() error {
	c.cancel()
	c.closeConnectionInternal()
	c.wg.Wait()
	return nil
}

func (c *client) manageConnection() {
	defer c.wg.Done()
	for c.ctx.Err() == nil {
		var loops sync.WaitGroup
		loops.Add(4)
		go c.readLoop(&loops, c.done)
		go c.writeLoop(&loops, c.done)
		go c.keepAliveLoop(&loops, c.done)
		go c.processResponses(&loops, c.done)
		loops.Wait()
		for c.ctx.Err() == nil {
			ctx, cancel := context.WithTimeout(c.ctx, 5*time.Second)
			conn, err := c.dial(ctx)
			cancel()
			if err == nil {
				err = c.attach(conn)
				if err == nil {
					break
				}
				c.closeConnectionInternal()
			}
			c.logger.Warn("NormFS reconnect failed", "error", err)
			select {
			case <-c.ctx.Done():
				return
			case <-time.After(reconnectDelay):
			}
		}
	}
}

func (c *client) ready() bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected && c.setupDone
}

func (c *client) submit(req *pb.ClientRequest) (<-chan struct{}, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.connected || !c.setupDone {
		return nil, ErrNotConnected
	}
	select {
	case c.c2s <- req:
		return c.done, nil
	default:
		return nil, ErrBufferFull
	}
}

func (c *client) performInitialSetup() error {
	c.mu.Lock()
	targetConn := c.conn
	if targetConn == nil || !c.connected {
		c.mu.Unlock()
		err := errors.New("performInitialSetup: no active connection or not connected state")
		c.logger.Error("Pre-condition failed for performInitialSetup", "error", err)
		c.handleReadWriteError(err.Error(), err)
		return err
	}
	c.mu.Unlock()

	setupReq := &pb.ClientRequest{
		Setup: &pb.SetupRequest{Version: clientVersion},
	}

	if err := c.sendMessageInternal(setupReq, targetConn); err != nil {
		return fmt.Errorf("failed to send setup request: %w", err)
	}

	response, err := c.readMessageWithTimeout(targetConn, setupResponseTimeout)
	if err != nil {
		return fmt.Errorf("failed to read setup response: %w", err)
	}

	setupResp := response.GetSetup()
	if setupResp == nil {
		err = errors.New("received non-setup response during setup phase")
		c.logger.Error("Protocol error", "error", err)
		c.handleReadWriteError("performInitialSetup: invalid response", err)
		return err
	}

	if setupResp.GetVersion() != clientVersion {
		err = errors.New("mismatched versions in SetupResponse")
		c.logger.Error("Version mismatch", "error", err, "server_version", setupResp.GetVersion(), "client_version", clientVersion)
		c.handleReadWriteError("performInitialSetup: version mismatch", err)
		return err
	}

	if err := verifySetupPeer(targetConn.RemoteAddr(), setupResp.GetMeshPeerId()); err != nil {
		return err
	}
	c.mu.Lock()
	if c.conn == nil || c.ctx.Err() != nil {
		c.mu.Unlock()
		return ErrConnectionClosed
	}
	c.setupDone = true
	c.mu.Unlock()
	c.logger.Info("SetupResponse received and validated", "version", setupResp.GetVersion())
	return nil
}

func (c *client) readLoop(wg *sync.WaitGroup, stopConnectionLoops <-chan struct{}) {
	defer wg.Done()
	c.mu.Lock()
	currentConn := c.conn
	c.mu.Unlock()
	if currentConn == nil {
		c.handleReadWriteError("readLoop: nil connection", errors.New("nil connection at start of readLoop"))
		return
	}

	for {
		select {
		case <-stopConnectionLoops:
			return
		default:
		}
		msg, err := c.readMessageWithTimeout(currentConn, readTimeout)
		if err != nil {
			return
		}
		select {
		case c.s2c <- msg:
		case <-stopConnectionLoops:
			return
		}
	}
}

func (c *client) writeLoop(wg *sync.WaitGroup, stopConnectionLoops <-chan struct{}) {
	defer wg.Done()
	c.mu.Lock()
	currentConn := c.conn
	c.mu.Unlock()
	if currentConn == nil {
		c.handleReadWriteError("writeLoop: nil connection", errors.New("nil connection at start of writeLoop"))
		return
	}

	for {
		select {
		case <-stopConnectionLoops:
			return
		case msg, ok := <-c.c2s:
			if !ok {
				c.closeConnectionInternal()
				return
			}
			if err := c.sendMessageInternal(msg, currentConn); err != nil {
				return
			}
		}
	}
}

func (c *client) keepAliveLoop(wg *sync.WaitGroup, stopConnectionLoops <-chan struct{}) {
	defer wg.Done()
	ticker := time.NewTicker(pingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stopConnectionLoops:
			return
		case <-ticker.C:
			lastSentNano := c.lastMsgSentTimeUnixNano.Load()
			lastSentTime := time.Unix(0, lastSentNano)
			c.mu.Lock()
			shouldPing := c.connected && c.setupDone && time.Since(lastSentTime) >= pingInterval
			connForPing := c.conn
			c.mu.Unlock()
			if shouldPing {
				if connForPing == nil {
					c.closeConnectionInternal()
					return
				}
				c.sendPing(stopConnectionLoops)
			}
		}
	}
}

func (c *client) sendPing(stopConnectionLoops <-chan struct{}) {
	select {
	case <-stopConnectionLoops:
		return
	default:
	}
	c.mu.Lock()
	c.pingSequence++
	seq := c.pingSequence
	c.mu.Unlock()
	pingReq := &pb.ClientRequest{Ping: &pb.PingRequest{Sequence: seq}}
	select {
	case c.c2s <- pingReq:
	case <-stopConnectionLoops:
	default:
		c.logger.Warn("sendPing: c2s channel full, ping dropped.")
	}
}

func (c *client) sendMessageInternal(req *pb.ClientRequest, conn net.Conn) error {
	if conn == nil {
		err := errors.New("sendMessageInternal: connection is nil")
		c.handleReadWriteError(err.Error(), err)
		return err
	}
	// One stream write avoids a separate Mesh segment for the length prefix.
	size := req.XXX_PbContentSize()
	frame := gremlin.NewWriter(8 + size)
	frame.AppendFixed64WithoutTag(uint64(size))
	req.MarshalTo(frame)

	if err := conn.SetWriteDeadline(time.Now().Add(writeTimeout)); err != nil {
		c.handleReadWriteError("sendMessageInternal: setting write deadline", err)
		return err
	}
	data := frame.Bytes()
	n, err := conn.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err != nil {
		c.handleReadWriteError("sendMessageInternal: writing request", err)
		return err
	}
	if err := conn.SetWriteDeadline(time.Time{}); err != nil {
		c.logger.Warn("sendMessageInternal: failed to reset write deadline", "error", err)
	}
	c.lastMsgSentTimeUnixNano.Store(time.Now().UnixNano())
	return nil
}

func (c *client) readMessageWithTimeout(conn net.Conn, timeout time.Duration) (*pb.ServerResponseReader, error) {
	if conn == nil {
		err := errors.New("readMessageWithTimeout: connection is nil")
		c.handleReadWriteError(err.Error(), err)
		return nil, err
	}
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		c.handleReadWriteError("readMessageWithTimeout: setting read deadline for size", err)
		return nil, err
	}
	sizeBytes := make([]byte, 8)
	_, err := io.ReadFull(conn, sizeBytes)
	if err != nil {
		c.handleReadWriteError("readMessageWithTimeout: reading size", err)
		return nil, err
	}
	size := binary.LittleEndian.Uint64(sizeBytes)
	if size > maxMessageSize {
		err = errors.New("message size exceeds maximum")
		c.handleReadWriteError(err.Error(), err)
		return nil, err
	}
	if err := conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		c.handleReadWriteError("readMessageWithTimeout: setting read deadline for payload", err)
		return nil, err
	}
	var payload []byte
	if size > 0 {
		payload = make([]byte, int(size))
		_, err = io.ReadFull(conn, payload)
		if err != nil {
			c.handleReadWriteError("readMessageWithTimeout: reading payload", err)
			return nil, err
		}
	}
	if err := conn.SetReadDeadline(time.Time{}); err != nil {
		c.logger.Warn("readMessageWithTimeout: failed to reset read deadline", "error", err)
	}
	respReader := pb.NewServerResponseReader()
	if size > 0 {
		if errUnmarshal := respReader.Unmarshal(payload); errUnmarshal != nil {
			c.handleReadWriteError("readMessageWithTimeout: unmarshaling payload", errUnmarshal)
			return nil, errUnmarshal
		}
	}
	return respReader, nil
}

func (c *client) closeConnectionInternal() {
	c.mu.Lock()
	conn := c.conn
	if conn != nil {
		c.conn = nil
		c.connected = false
		c.setupDone = false
		close(c.done)
	}
	c.mu.Unlock()
	if conn != nil {
		conn.Close()
	}
}

func (c *client) handleReadWriteError(contextMsg string, err error) {
	c.logger.Debug("NormFS connection ended", "context", contextMsg, "error", err)
	c.closeConnectionInternal()
}

// processResponses dispatches incoming server responses to pending write and read channels.
func (c *client) processResponses(wg *sync.WaitGroup, stopConnectionLoops <-chan struct{}) {
	defer wg.Done()
	defer c.logger.Debug("Process responses loop stopped")
	c.logger.Debug("Process responses loop started")

	for {
		select {
		case <-stopConnectionLoops:
			c.logger.Debug("Process responses loop shutting down due to stopConnectionLoops signal.")
			return
		case serverRespReader, ok := <-c.s2c:
			if !ok {
				c.logger.Info("s2c channel closed, processResponses exiting.")
				c.closeConnectionInternal()
				return
			}
			if serverRespReader == nil {
				c.logger.Error("Received nil ServerResponseReader from s2c channel.")
				continue
			}

			// Try to dispatch to pendingWrites
			if writeResp := serverRespReader.GetWrite(); writeResp != nil {
				writeID := writeResp.GetWriteId()
				c.pendingWritesMu.Lock()
				ch, ok := c.pendingWrites[writeID]
				c.pendingWritesMu.Unlock()
				if ok {
					select {
					case ch <- serverRespReader:
						c.logger.Debug("Dispatched write response to pendingWrites.", "writeID", writeID)
					default:
						c.logger.Warn("Failed to dispatch write response, channel full or closed.", "writeID", writeID)
					}
				} else {
					c.logger.Warn("Received write response for unknown writeID.", "writeID", writeID)
				}
			}

			// Try to dispatch to pendingReads
			if readResp := serverRespReader.GetRead(); readResp != nil {
				readID := readResp.GetReadId()
				c.pendingReadsMu.Lock()
				ch, ok := c.pendingReads[readID]
				c.pendingReadsMu.Unlock()

				if ok {
					select {
					case ch <- serverRespReader:
					case <-stopConnectionLoops:
						return
					}
				} else {
					// This could happen if a read stream was cancelled or timed out,
					// and the entry was removed from pendingReads, but messages still arrive from the server.
					c.logger.Warn("Received read response for unknown or closed readID.", "readID", readID, "type", readResp.GetResult().String())
				}
			}

		}
	}
}
