package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/nolannguyen1212/mineraft/internal/raft"
)

type fileState struct {
	Term     int64  `json:"term"`
	VotedFor string `json:"voted_for"`
}

type FileStore struct {
	path string
}

func NewFileStore(path string) *FileStore {
	return &FileStore{path: path}
}

func (f *FileStore) Load() (raft.PersistentState, error) {
	data, err := os.ReadFile(f.path)
	if errors.Is(err, fs.ErrNotExist) {
		return raft.PersistentState{}, nil
	}
	if err != nil {
		return raft.PersistentState{}, err
	}

	var stored fileState
	if err := json.Unmarshal(data, &stored); err != nil {
		return raft.PersistentState{}, fmt.Errorf("decode %s: %w", f.path, err)
	}

	return raft.PersistentState{
		Term:     stored.Term,
		VotedFor: stored.VotedFor,
	}, nil
}

func (f *FileStore) Save(state raft.PersistentState) error {
	data, err := json.Marshal(fileState{
		Term:     state.Term,
		VotedFor: state.VotedFor,
	})
	if err != nil {
		return err
	}

	dir := filepath.Dir(f.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}

	tmp, err := os.CreateTemp(dir, "state-*.tmp")
	if err != nil {
		return err
	}
	defer func() {
		_ = os.Remove(tmp.Name())
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}

	if err := os.Rename(tmp.Name(), f.path); err != nil {
		return err
	}

	return syncDir(dir)
}

func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}

	if err := handle.Sync(); err != nil {
		_ = handle.Close()
		return err
	}

	return handle.Close()
}
