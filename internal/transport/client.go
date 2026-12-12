package transport

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nolannguyen1212/mineraft/internal/raft"
	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

type Client struct {
	timeout time.Duration
	conns   []*grpc.ClientConn
	peers   map[raft.NodeID]raftv1.RaftServiceClient
}

func NewClient(
	addrs map[raft.NodeID]string,
	timeout time.Duration,
) (*Client, error) {
	c := &Client{
		timeout: timeout,
		peers:   make(map[raft.NodeID]raftv1.RaftServiceClient, len(addrs)),
	}

	for nodeID, addr := range addrs {
		conn, err := grpc.NewClient(
			addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			_ = c.Close()
			return nil, fmt.Errorf("dial peer %s: %w", nodeID, err)
		}

		c.conns = append(c.conns, conn)
		c.peers[nodeID] = raftv1.NewRaftServiceClient(conn)
	}

	return c, nil
}

func (c *Client) RequestVote(
	ctx context.Context,
	nodeID raft.NodeID,
	req *raftv1.RequestVoteRequest,
) (*raftv1.RequestVoteResponse, error) {
	peer, ok := c.peers[nodeID]
	if !ok {
		return nil, fmt.Errorf("%w: unknown peer %s", raft.ErrUnreachable, nodeID)
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := peer.RequestVote(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", raft.ErrUnreachable, err)
	}

	return resp, nil
}

func (c *Client) AppendEntries(
	ctx context.Context,
	nodeID raft.NodeID,
	req *raftv1.AppendEntriesRequest,
) (*raftv1.AppendEntriesResponse, error) {
	peer, ok := c.peers[nodeID]
	if !ok {
		return nil, fmt.Errorf("%w: unknown peer %s", raft.ErrUnreachable, nodeID)
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	resp, err := peer.AppendEntries(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", raft.ErrUnreachable, err)
	}

	return resp, nil
}

func (c *Client) Close() error {
	errs := make([]error, 0, len(c.conns))
	for _, conn := range c.conns {
		errs = append(errs, conn.Close())
	}

	return errors.Join(errs...)
}
