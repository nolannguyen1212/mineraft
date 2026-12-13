package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/nolannguyen1212/mineraft/internal/raft"
)

func TestLoadMissingFileReturnsZeroState(t *testing.T) {
	store := NewFileStore(filepath.Join(t.TempDir(), "raft1.json"))

	state, err := store.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	if state != (raft.PersistentState{}) {
		t.Fatalf("state = %+v, want zero", state)
	}
}

func TestSaveThenLoad(t *testing.T) {
	store := NewFileStore(filepath.Join(t.TempDir(), "raft1.json"))
	want := raft.PersistentState{
		Term:     4,
		VotedFor: "raft2",
	}

	if err := store.Save(want); err != nil {
		t.Fatalf("save: %v", err)
	}

	got, err := NewFileStore(store.path).Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}

	if got != want {
		t.Fatalf("state = %+v, want %+v", got, want)
	}
}

func TestSaveOverwritesAndLeavesNoTempFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested")
	store := NewFileStore(filepath.Join(dir, "raft1.json"))

	for term := int64(1); term <= 3; term++ {
		err := store.Save(raft.PersistentState{
			Term:     term,
			VotedFor: "raft2",
		})
		if err != nil {
			t.Fatalf("save term %d: %v", term, err)
		}
	}

	got, err := store.Load()
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if got.Term != 3 {
		t.Fatalf("term = %d, want 3", got.Term)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("files in dir = %d, want 1", len(entries))
	}
}

func TestLoadCorruptFileFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft1.json")
	if err := os.WriteFile(path, []byte("not json"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	if _, err := NewFileStore(path).Load(); err == nil {
		t.Fatal("load succeeded, want an error")
	}
}

func TestSyncDir(t *testing.T) {
	if err := syncDir(t.TempDir()); err != nil {
		t.Fatalf("sync existing dir: %v", err)
	}

	if err := syncDir(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("sync of a missing dir succeeded, want an error")
	}
}
