package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/raft"
)

const (
	waitLimit = 5 * time.Second
	tick      = 5 * time.Millisecond
)

type watcher struct {
	t       *testing.T
	cluster *Cluster
	leaders map[int64]string
}

func newWatcher(t *testing.T, size int) *watcher {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	return &watcher{
		t: t,
		cluster: New(ctx, size, raft.Config{
			ElectionTimeout:   100 * time.Millisecond,
			HeartbeatInterval: 10 * time.Millisecond,
		}),
		leaders: make(map[int64]string),
	}
}

func (w *watcher) nodes() []NodeInfo {
	w.t.Helper()

	nodes := w.cluster.Nodes()

	for _, node := range nodes {
		if node.State != "leader" {
			continue
		}

		if previous, ok := w.leaders[node.Term]; ok && previous != node.ID {
			w.t.Fatalf("two leaders in term %d: %s and %s", node.Term, previous, node.ID)
		}

		w.leaders[node.Term] = node.ID
	}

	return nodes
}

func (w *watcher) waitFor(description string, condition func(nodes []NodeInfo) bool) []NodeInfo {
	w.t.Helper()

	deadline := time.Now().Add(waitLimit)

	for time.Now().Before(deadline) {
		nodes := w.nodes()
		if condition(nodes) {
			return nodes
		}

		time.Sleep(tick)
	}

	w.t.Fatalf("timed out waiting for %s", description)

	return nil
}

func singleLeader(nodes []NodeInfo) (NodeInfo, bool) {
	var leader NodeInfo

	leaders := 0

	for _, node := range nodes {
		if node.Running && node.State == "leader" {
			leader = node
			leaders++
		}
	}

	if leaders != 1 {
		return NodeInfo{}, false
	}

	for _, node := range nodes {
		if node.Running && node.ID != leader.ID && (node.State != "follower" || node.Term != leader.Term) {
			return NodeInfo{}, false
		}
	}

	return leader, true
}

func (w *watcher) waitForSingleLeader() NodeInfo {
	w.t.Helper()

	var leader NodeInfo

	w.waitFor("exactly one leader that every running node follows", func(nodes []NodeInfo) bool {
		found, ok := singleLeader(nodes)
		leader = found

		return ok
	})

	return leader
}

func TestNewClusterElectsOneLeader(t *testing.T) {
	w := newWatcher(t, 3)

	w.waitForSingleLeader()

	if got := len(w.cluster.Nodes()); got != 3 {
		t.Fatalf("nodes = %d, want 3", got)
	}
}

func TestStoppedLeaderIsReplacedAndComesBackWithItsTerm(t *testing.T) {
	w := newWatcher(t, 3)

	old := w.waitForSingleLeader()

	if err := w.cluster.Stop(old.ID); err != nil {
		t.Fatalf("stop: %v", err)
	}

	w.waitFor("the stopped node to be shown as stopped", func(nodes []NodeInfo) bool {
		for _, node := range nodes {
			if node.ID == old.ID {
				return !node.Running && node.State == "stopped" && node.Term == old.Term
			}
		}

		return false
	})

	replacement := w.waitForSingleLeader()
	if replacement.ID == old.ID {
		t.Fatalf("stopped node %s is still reported as the leader", old.ID)
	}
	if replacement.Term <= old.Term {
		t.Fatalf("new leader term = %d, want above %d", replacement.Term, old.Term)
	}

	if err := w.cluster.Start(old.ID); err != nil {
		t.Fatalf("start: %v", err)
	}

	for _, node := range w.cluster.Nodes() {
		if node.ID == old.ID && node.Term < old.Term {
			t.Fatalf("restarted node term = %d, want at least %d", node.Term, old.Term)
		}
	}

	w.waitForSingleLeader()
}

func TestAddedNodeJoinsTheCluster(t *testing.T) {
	w := newWatcher(t, 3)

	w.waitForSingleLeader()

	added := w.cluster.Add()
	if added.ID != "n4" {
		t.Fatalf("added id = %q, want %q", added.ID, "n4")
	}

	w.waitFor("four nodes with one leader", func(nodes []NodeInfo) bool {
		_, ok := singleLeader(nodes)

		return ok && len(nodes) == 4
	})
}

func TestUnknownNodeIsRejected(t *testing.T) {
	w := newWatcher(t, 3)

	if err := w.cluster.Stop("missing"); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("stop err = %v, want %v", err, ErrUnknownNode)
	}
	if err := w.cluster.Start("missing"); !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("start err = %v, want %v", err, ErrUnknownNode)
	}
}
