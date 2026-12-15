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
	"errors"
	"fmt"

	pb "github.com/norma-core/normfs/normfs_go/pb/normfs"
	"github.com/norma-core/normfs/normfs_go/uintn"

	"github.com/google/uuid"
)

var (
	ErrNotConnected     = errors.New("client not connected or setup not complete")
	ErrBufferFull       = errors.New("client request buffer is full")
	ErrRequestTimeout   = errors.New("request timed out waiting for server response")
	ErrConnectionClosed = errors.New("connection closed while waiting for response")
	ErrInvalidResponse  = errors.New("invalid or unexpected response from server")
	ErrServerSide       = errors.New("server returned an error")
	ErrQueueNotFound    = errors.New("queue not found on server")

	ErrReadStreamClosed = errors.New("read stream closed by server or connection error")
	ErrEntryNotFound    = errors.New("entry not found")
)

func (c *client) Enqueue(queueID string, data []byte) (uintn.UintN, error) {
	ids, err := c.EnqueuePack(queueID, [][]byte{data})
	if err != nil {
		return nil, err
	}
	return ids[0], nil
}

func (c *client) EnqueuePack(queueID string, data [][]byte) ([]uintn.UintN, error) {
	if len(data) == 0 {
		if !c.ready() {
			return nil, ErrNotConnected
		}
		return nil, nil
	}
	writeID := c.nextWriteID.Add(1)

	respChan := make(chan *pb.ServerResponseReader, 1)
	c.pendingWritesMu.Lock()
	c.pendingWrites[writeID] = respChan
	c.pendingWritesMu.Unlock()

	defer func() {
		c.pendingWritesMu.Lock()
		delete(c.pendingWrites, writeID)
		c.pendingWritesMu.Unlock()
	}()

	request := &pb.ClientRequest{
		Write: &pb.WriteRequest{
			WriteId: writeID,
			QueueId: queueID,
			Packets: data,
		},
	}

	done, err := c.submit(request)
	if err != nil {
		return nil, err
	}
	var serverRespReader *pb.ServerResponseReader
	select {
	case serverRespReader = <-respChan:
	case <-done:
		return nil, ErrConnectionClosed
	}
	writeResponse := serverRespReader.GetWrite()
	switch writeResponse.GetResult() {
	case pb.WriteResponse_WR_DONE:
		ids := writeResponse.GetIds()
		if len(ids) != len(data) {
			return nil, ErrInvalidResponse
		}
		assignedIDs := make([]uintn.UintN, len(ids))
		for i, raw := range ids {
			id, err := uintn.FromLEBytes(raw.GetRaw())
			if err != nil {
				return nil, fmt.Errorf("%w: invalid entry ID: %v", ErrInvalidResponse, err)
			}
			assignedIDs[i] = id
		}
		return assignedIDs, nil
	case pb.WriteResponse_WR_SERVER_ERROR:
		c.logger.Warn("EnqueuePack failed, server returned an error status", "writeID", writeID)
		return nil, ErrServerSide
	default:
		c.logger.Error("EnqueuePack failed, unhandled server response result", "writeID", writeID, "result", writeResponse.GetResult().String())
		return nil, errors.New("unexpected response from server: " + writeResponse.GetResult().String())
	}
}

func (c *client) ReadFromOffset(queueID string, offset uintn.UintN, limit uint64, step uint64, bufSize uint) *QueueRead {
	if offset == nil {
		qr := &QueueRead{
			Data: make(chan StreamEntry),
			Err:  ErrInvalidResponse,
		}
		close(qr.Data)
		return qr
	}

	return c.read(queueID,
		func(readID uint64) *pb.ClientRequest {
			return &pb.ClientRequest{
				Read: &pb.ReadRequest{
					ReadId:  readID,
					QueueId: queueID,
					Offset:  &pb.Offset{Id: &pb.Id{Raw: offset.ToLEBytes()}, Type: pb.OffsetType_OT_ABSOLUTE},
					Limit:   limit,
					Step:    step,

					AcceptEncodings: acceptEncodings,
				},
			}
		},
		bufSize,
	)
}

func (c *client) ReadFromTail(queueID string, offset uintn.UintN, limit uint64, step uint64, bufSize uint) *QueueRead {
	if offset == nil {
		qr := &QueueRead{
			Data: make(chan StreamEntry),
			Err:  ErrInvalidResponse,
		}
		close(qr.Data)
		return qr
	}

	return c.read(queueID,
		func(readID uint64) *pb.ClientRequest {
			return &pb.ClientRequest{
				Read: &pb.ReadRequest{
					ReadId:  readID,
					QueueId: queueID,
					Offset:  &pb.Offset{Id: &pb.Id{Raw: offset.ToLEBytes()}, Type: pb.OffsetType_OT_SHIFT_FROM_TAIL},
					Limit:   limit,
					Step:    step,

					AcceptEncodings: acceptEncodings,
				},
			}
		},
		bufSize,
	)
}

func (c *client) read(queueID string, createReq func(readId uint64) *pb.ClientRequest, bufSize uint) *QueueRead {
	streamUUID := uuid.New()
	qr := &QueueRead{Id: streamUUID, Data: make(chan StreamEntry, max(1, bufSize))}
	readID := c.nextReadID.Add(1)
	c.logger.Debug("Initiating Read operation", "readID", readID, "streamUUID", streamUUID.String(), "queueID", queueID, "bufSize", bufSize)

	serverResponseChan := make(chan *pb.ServerResponseReader, messageChanBuffer)

	c.pendingReadsMu.Lock()
	c.pendingReads[readID] = serverResponseChan
	c.pendingReadsMu.Unlock()

	request := createReq(readID)

	done, err := c.submit(request)
	if err != nil {
		c.pendingReadsMu.Lock()
		delete(c.pendingReads, readID)
		c.pendingReadsMu.Unlock()

		qr.Err = err
		close(qr.Data)
		return qr
	}

	go func() {
		var finalError error // Stores the first error encountered in this stream
		var readedCount int

		defer func() {
			c.pendingReadsMu.Lock()
			delete(c.pendingReads, readID)
			c.pendingReadsMu.Unlock()

			qr.Err = finalError
			close(qr.Data)
			c.logger.Debug(fmt.Sprintf("Read stream goroutine finished and cleaned up, total reads: %d", readedCount), "readID", readID, "streamUUID", streamUUID.String(), "error", finalError)
		}()

		setFinalError := func(err error) {
			if finalError == nil { // Capture only the first error
				finalError = err
			}
			c.logger.Warn("Read stream error occurred", "readID", readID, "streamUUID", streamUUID.String(), "error", err)
		}

		// Phase 1: Wait for RR_START or an immediate error
		nextResponse := func() (*pb.ServerResponseReader, bool) {
			select {
			case r := <-serverResponseChan:
				return r, true
			case <-done:
				return nil, false
			}
		}
		initialResponseReader, ok := nextResponse()
		if !ok || initialResponseReader == nil {
			setFinalError(ErrReadStreamClosed)
			return
		}

		initialReadResp := initialResponseReader.GetRead()
		if initialReadResp == nil {
			setFinalError(ErrInvalidResponse)
			return
		}

		switch initialReadResp.GetResult() {
		case pb.ReadResponse_RR_START:
			c.logger.Debug("Read stream started (RR_START received)", "readID", readID, "streamUUID", streamUUID.String())
		case pb.ReadResponse_RR_QUEUE_NOT_FOUND:
			setFinalError(ErrQueueNotFound)
			return
		case pb.ReadResponse_RR_NOT_FOUND:
			setFinalError(ErrEntryNotFound)
			return
		case pb.ReadResponse_RR_SERVER_ERROR:
			setFinalError(ErrServerSide)
			return
		default:
			err := errors.New("unexpected initial server response: " + initialReadResp.GetResult().String())
			setFinalError(err)
			return
		}

		// Phase 2: Stream entries
		for {
			responseReader, streamOk := nextResponse()
			if !streamOk || responseReader == nil {
				setFinalError(ErrReadStreamClosed)
				return
			}

			readResp := responseReader.GetRead()
			if readResp == nil {
				setFinalError(ErrInvalidResponse)
				return
			}

			var EOL bool // End Of Life for this stream

			switch readResp.GetResult() {
			case pb.ReadResponse_RR_ENTRY:
				readedCount++
				idBytes := readResp.GetId().GetRaw()
				idx, err := uintn.FromLEBytes(idBytes)
				if err != nil {
					// This is a critical internal error, should ideally panic or be logged severely
					c.logger.Error(fmt.Sprintf("Failed to convert ID bytes to UintN: %v", err))
					setFinalError(errors.New("internal error: failed to parse entry ID"))
					EOL = true // Treat as fatal stream error
					break
				}
				data, err := decodeEntry(readResp)
				if err != nil {
					c.logger.Error("Failed to decode entry", "readID", readID, "error", err)
					setFinalError(err)
					EOL = true
					break
				}
				entry := StreamEntry{
					ID:         StreamEntryId{ID: idx},
					Data:       data,
					DataSource: readResp.GetDataSource(),
				}
				select {
				case qr.Data <- entry:
				case <-done:
					setFinalError(ErrReadStreamClosed)
					return
				}

			case pb.ReadResponse_RR_END:
				c.logger.Debug("Read stream finished (RR_END received)", "readID", readID, "streamUUID", streamUUID.String())
				EOL = true
			case pb.ReadResponse_RR_QUEUE_NOT_FOUND:
				setFinalError(ErrQueueNotFound)
				EOL = true
			case pb.ReadResponse_RR_NOT_FOUND:
				setFinalError(ErrEntryNotFound)
				EOL = true
			case pb.ReadResponse_RR_SERVER_ERROR:
				setFinalError(ErrServerSide)
				EOL = true
			default:
				err := errors.New("unexpected response result during stream: " + readResp.GetResult().String())
				setFinalError(err)
				EOL = true
			}

			if EOL {
				return // Exit goroutine, defers will clean up (including setting qr.Err)
			}
		}
	}()

	return qr
}

// Follow reads entries from a queue starting from the tail (offset 0 from tail),
// continuously following new entries. Runs in a goroutine.
// Returns an error channel that receives the final error (or nil).
func (c *client) Follow(queueID string, target chan<- StreamEntry) <-chan error {
	errChan := make(chan error, 1)

	go func() {
		defer close(errChan)

		res := c.ReadFromTail(queueID, uintn.FromU8(0), 0, 1, 1)

		for entry := range res.Data {
			select {
			case target <- entry:
			case <-c.ctx.Done():
				errChan <- ErrConnectionClosed
				return
			}
		}

		if res.Err != nil {
			errChan <- errors.New("failed to follow queue " + queueID + ": " + res.Err.Error())
			return
		}

		errChan <- nil
	}()

	return errChan
}
