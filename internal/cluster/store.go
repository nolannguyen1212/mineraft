package cluster

import (
	"sync"

	"github.com/nolannguyen1212/mineraft/internal/raft"
)

type memStore struct {
	mu    sync.Mutex
	state raft.PersistentState
}

func (s *memStore) Load() (raft.PersistentState, error) {
	return s.snapshot(), nil
}

func (s *memStore) Save(state raft.PersistentState) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.state = state

	return nil
}

func (s *memStore) snapshot() raft.PersistentState {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.state
}
