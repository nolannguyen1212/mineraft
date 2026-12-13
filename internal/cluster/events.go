package cluster

import (
	"sync"

	"github.com/nolannguyen1212/mineraft/internal/raft"
)

const (
	KindHeartbeat      = "heartbeat"
	KindHeartbeatReply = "heartbeat-reply"
	KindVote           = "vote"
	KindVoteGranted    = "vote-granted"
	KindVoteDenied     = "vote-denied"

	maxMessages = 256
)

type Message struct {
	Seq  uint64      `json:"seq"`
	Kind string      `json:"kind"`
	From raft.NodeID `json:"from"`
	To   raft.NodeID `json:"to"`
	Term int64       `json:"term"`
	Lost bool        `json:"lost"`
}

type events struct {
	mu    sync.Mutex
	last  uint64
	items []Message
}

func (e *events) add(message Message) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.last++
	message.Seq = e.last

	e.items = append(e.items, message)
	if len(e.items) > maxMessages {
		e.items = e.items[len(e.items)-maxMessages:]
	}
}

func (e *events) since(after uint64) ([]Message, uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()

	messages := make([]Message, 0, len(e.items))

	for _, message := range e.items {
		if message.Seq > after {
			messages = append(messages, message)
		}
	}

	return messages, e.last
}
