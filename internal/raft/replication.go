package raft

import (
	"errors"

	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
)

var ErrNotLeader = errors.New("node is not the leader")

func (n *Node) AppendEntriesFor(peer NodeID) *raftv1.AppendEntriesRequest {
	next := n.nextIndex[peer]
	prev := n.log.entries[next-1]

	return &raftv1.AppendEntriesRequest{
		Term:         n.term,
		LeaderId:     n.id,
		PrevLogIndex: prev.index,
		PrevLogTerm:  prev.term,
		Entries:      toProtoEntries(n.log.EntriesFrom(next)),
		LeaderCommit: n.commitIndex,
	}
}

func (n *Node) HandleAppendEntries(req *raftv1.AppendEntriesRequest) *raftv1.AppendEntriesResponse {
	n.observeTerm(req.GetTerm())

	if req.GetTerm() != n.term {
		return n.appendEntriesResponse(false)
	}

	n.becomeFollower()

	if !n.hasEntry(req.GetPrevLogIndex(), req.GetPrevLogTerm()) {
		return n.appendEntriesResponse(false)
	}

	for _, entry := range req.GetEntries() {
		if err := n.storeEntry(entry); err != nil {
			return n.appendEntriesResponse(false)
		}
	}

	lastNewIndex := req.GetPrevLogIndex() + int64(len(req.GetEntries()))
	n.commitIndex = max(n.commitIndex, min(req.GetLeaderCommit(), lastNewIndex))

	return n.appendEntriesResponse(true)
}

func (n *Node) HandleAppendEntriesResponse(
	peer NodeID,
	req *raftv1.AppendEntriesRequest,
	resp *raftv1.AppendEntriesResponse,
) {
	n.observeTerm(resp.GetTerm())

	if n.state != Leader {
		return
	}

	if resp.GetTerm() != n.term {
		return
	}

	if !resp.GetSuccess() {
		n.nextIndex[peer] = max(1, req.GetPrevLogIndex())
		return
	}

	matched := req.GetPrevLogIndex() + int64(len(req.GetEntries()))
	n.matchIndex[peer] = max(n.matchIndex[peer], matched)
	n.nextIndex[peer] = n.matchIndex[peer] + 1
	n.advanceCommitIndex()
}

func (n *Node) Propose(command []byte) (int64, error) {
	if n.state != Leader {
		return 0, ErrNotLeader
	}

	entry := n.log.AppendCommand(n.term, command)
	n.advanceCommitIndex()

	return entry.index, nil
}

func (n *Node) advanceCommitIndex() {
	for index := n.log.Last().index; index > n.commitIndex; index-- {
		entry, _ := n.log.Get(index)
		if entry.term != n.term {
			return
		}

		if n.replicatedCount(index) >= n.quorum() {
			n.commitIndex = index
			return
		}
	}
}

func (n *Node) replicatedCount(index int64) int64 {
	count := int64(1)

	for _, peer := range n.peers {
		if n.matchIndex[peer] >= index {
			count++
		}
	}

	return count
}

func (n *Node) hasEntry(index, term int64) bool {
	entry, ok := n.log.Get(index)

	return ok && entry.term == term
}

func (n *Node) storeEntry(entry *raftv1.LogEntry) error {
	existing, ok := n.log.Get(entry.GetIndex())
	if ok && existing.term == entry.GetTerm() {
		return nil
	}

	if ok {
		n.log.TruncateFrom(entry.GetIndex())
	}

	return n.log.Append(LogEntry{
		index:   entry.GetIndex(),
		term:    entry.GetTerm(),
		command: entry.GetCommand(),
	})
}

func (n *Node) appendEntriesResponse(success bool) *raftv1.AppendEntriesResponse {
	return &raftv1.AppendEntriesResponse{
		Term:    n.term,
		Success: success,
	}
}

func toProtoEntries(entries []LogEntry) []*raftv1.LogEntry {
	result := make([]*raftv1.LogEntry, 0, len(entries))

	for _, entry := range entries {
		result = append(result, &raftv1.LogEntry{
			Index:   entry.index,
			Term:    entry.term,
			Command: entry.command,
		})
	}

	return result
}
