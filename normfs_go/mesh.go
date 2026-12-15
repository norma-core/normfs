package normfs_go

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"

	ncmesh "github.com/norma-core/ncmesh/src/shared/meshgo"
)

// MeshClient owns one NormFS stream. Close leaves the caller's endpoint
// and other services on the same encrypted session running.
type MeshClient interface {
	Client
	io.Closer
	MeshPeerID() ncmesh.ID
}

type meshClient struct {
	*client
	peer ncmesh.ID
}

func (c *meshClient) MeshPeerID() ncmesh.ID { return c.peer }

// NewMeshClient opens a bidirectional stream on virtual port 1. ctx bounds
// the initial dial and setup. Reconnects stay on Mesh until Close.
func NewMeshClient(ctx context.Context, endpoint *ncmesh.Endpoint, address string, logger *slog.Logger, direct ...string) (MeshClient, error) {
	if endpoint == nil {
		return nil, errors.New("missing Mesh endpoint")
	}
	conn, err := endpoint.Dial(ctx, address, ncmesh.PortNormFS, direct...)
	if err != nil {
		return nil, fmt.Errorf("dial NormFS over Mesh: %w", err)
	}
	// Invites may carry a single-use secret. Retain the authenticated ID
	// for reconnects and logs instead of the original URI.
	peer := conn.RemoteAddr().(ncmesh.Addr).ID
	hints := slices.Clone(direct)
	dial := func(ctx context.Context) (net.Conn, error) {
		return endpoint.Dial(ctx, peer.Address(), ncmesh.PortNormFS, hints...)
	}
	c, err := startClient(ctx, conn, peer.Address(), logger, dial)
	if err != nil {
		return nil, err
	}
	return &meshClient{client: c, peer: peer}, nil
}

func verifySetupPeer(addr net.Addr, id []byte) error {
	if peer, ok := addr.(ncmesh.Addr); ok && !bytes.Equal(peer.ID[:], id) {
		return errors.New("NormFS setup identity differs from authenticated Mesh peer")
	}
	return nil
}
