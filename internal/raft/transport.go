package raft

import (
	"context"
	"errors"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

var ErrUnreachable = errors.New("peer is unreachable")

type Transport interface {
	RequestVote(
		ctx context.Context,
		nodeID NodeID,
		req *raftv1.RequestVoteRequest,
	) (*raftv1.RequestVoteResponse, error)
	AppendEntries(
		ctx context.Context,
		nodeID NodeID,
		req *raftv1.AppendEntriesRequest,
	) (*raftv1.AppendEntriesResponse, error)
}
