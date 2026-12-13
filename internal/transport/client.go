package transport

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/nolannguyen1212/mineraft/internal/observe"
	"github.com/nolannguyen1212/mineraft/internal/raft"
	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

type Client struct {
	self     raft.NodeID
	timeout  time.Duration
	recorder *observe.Recorder
	conns    []*grpc.ClientConn
	peers    map[raft.NodeID]raftv1.RaftServiceClient
}

func NewClient(
	self raft.NodeID,
	addrs map[raft.NodeID]string,
	timeout time.Duration,
	recorder *observe.Recorder,
) (*Client, error) {
	c := &Client{
		self:     self,
		timeout:  timeout,
		recorder: recorder,
		peers:    make(map[raft.NodeID]raftv1.RaftServiceClient, len(addrs)),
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

	c.record(observe.KindVote, c.self, nodeID, req.GetTerm())

	resp, err := peer.RequestVote(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", raft.ErrUnreachable, err)
	}

	kind := observe.KindVoteDenied
	if resp.GetVoteGranted() {
		kind = observe.KindVoteGranted
	}

	c.record(kind, nodeID, c.self, resp.GetTerm())

	return resp, nil
}

func (c *Client) Heartbeat(
	ctx context.Context,
	nodeID raft.NodeID,
	req *raftv1.HeartbeatRequest,
) (*raftv1.HeartbeatResponse, error) {
	peer, ok := c.peers[nodeID]
	if !ok {
		return nil, fmt.Errorf("%w: unknown peer %s", raft.ErrUnreachable, nodeID)
	}

	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	c.record(observe.KindHeartbeat, c.self, nodeID, req.GetTerm())

	resp, err := peer.Heartbeat(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", raft.ErrUnreachable, err)
	}

	c.record(observe.KindHeartbeatReply, nodeID, c.self, resp.GetTerm())

	return resp, nil
}

func (c *Client) record(kind string, from, to raft.NodeID, term int64) {
	c.recorder.Add(observe.Message{
		Kind: kind,
		From: from,
		To:   to,
		Term: term,
	})
}

func (c *Client) Close() error {
	errs := make([]error, 0, len(c.conns))
	for _, conn := range c.conns {
		errs = append(errs, conn.Close())
	}

	return errors.Join(errs...)
}
