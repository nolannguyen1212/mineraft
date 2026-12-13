package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nolannguyen1212/mineraft/internal/raft"
	raftv1 "github.com/nolannguyen1212/mineraft/proto/raft/v1"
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
		}, 2*time.Millisecond),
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

func (w *watcher) waitForMessage(description string, match func(Message) bool) {
	w.t.Helper()

	w.waitFor(description, func([]NodeInfo) bool {
		messages, _ := w.cluster.Messages(0)

		for _, message := range messages {
			if match(message) {
				return true
			}
		}

		return false
	})
}

func TestHeartbeatsAreRecordedFromLeaderToFollowers(t *testing.T) {
	w := newWatcher(t, 3)

	leader := w.waitForSingleLeader()

	w.waitForMessage("a heartbeat sent by the leader", func(message Message) bool {
		return message.Kind == KindHeartbeat && message.From == leader.ID && message.To != leader.ID && !message.Lost
	})

	messages, last := w.cluster.Messages(0)

	for i := 1; i < len(messages); i++ {
		if messages[i].Seq <= messages[i-1].Seq {
			t.Fatalf("sequence %d follows %d, want increasing", messages[i].Seq, messages[i-1].Seq)
		}
	}

	if later, _ := w.cluster.Messages(last); len(later) > 0 && later[0].Seq <= last {
		t.Fatalf("message %d returned after %d", later[0].Seq, last)
	}
}

func TestElectionVotesAreRecorded(t *testing.T) {
	w := newWatcher(t, 3)

	w.waitForSingleLeader()

	w.waitForMessage("a vote request", func(message Message) bool {
		return message.Kind == KindVote
	})
	w.waitForMessage("a granted vote", func(message Message) bool {
		return message.Kind == KindVoteGranted
	})
}

func TestMessagesToAStoppedNodeAreMarkedLost(t *testing.T) {
	w := newWatcher(t, 3)

	leader := w.waitForSingleLeader()

	stopped := "n1"
	if leader.ID == stopped {
		stopped = "n2"
	}

	if err := w.cluster.Stop(stopped); err != nil {
		t.Fatalf("stop: %v", err)
	}

	w.waitForMessage("a heartbeat lost on the way to the stopped node", func(message Message) bool {
		return message.Kind == KindHeartbeat && message.To == stopped && message.Lost
	})
}

func TestRecordedMessagesAreLimited(t *testing.T) {
	var recorded events

	for range maxMessages + 50 {
		recorded.add(Message{Kind: KindHeartbeat})
	}

	messages, last := recorded.since(0)

	if len(messages) != maxMessages {
		t.Fatalf("messages = %d, want %d", len(messages), maxMessages)
	}
	if last != maxMessages+50 {
		t.Fatalf("last = %d, want %d", last, maxMessages+50)
	}
}

func TestHeartbeatRepliesAreRecordedFromFollowersToLeader(t *testing.T) {
	w := newWatcher(t, 3)

	leader := w.waitForSingleLeader()

	w.waitForMessage("a heartbeat reply sent back to the leader", func(message Message) bool {
		return message.Kind == KindHeartbeatReply && message.To == leader.ID && message.From != leader.ID
	})
}

func TestRunningNodesReportTheirElectionTimer(t *testing.T) {
	w := newWatcher(t, 3)

	w.waitFor("every node to report its election timer", func(nodes []NodeInfo) bool {
		for _, node := range nodes {
			if node.TimeoutMs <= 0 {
				return false
			}
		}

		return true
	})

	leader := w.waitForSingleLeader()
	if err := w.cluster.Stop(leader.ID); err != nil {
		t.Fatalf("stop: %v", err)
	}

	for _, node := range w.cluster.Nodes() {
		if node.ID == leader.ID && (node.ElapsedMs != 0 || node.TimeoutMs != 0) {
			t.Fatalf("stopped node timer = %d of %d, want 0 of 0", node.ElapsedMs, node.TimeoutMs)
		}
	}
}

func TestARequestWaitsForBothTrips(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	latency := 40 * time.Millisecond

	c := New(ctx, 2, raft.Config{
		ElectionTimeout:   time.Hour,
		HeartbeatInterval: time.Hour,
	}, latency)

	sender := &transport{
		ctx:     ctx,
		from:    "n1",
		cluster: c,
	}

	start := time.Now()

	_, err := sender.Heartbeat(ctx, "n2", &raftv1.HeartbeatRequest{LeaderId: "n1"})
	if err != nil {
		t.Fatalf("heartbeat: %v", err)
	}

	if elapsed := time.Since(start); elapsed < 2*latency {
		t.Fatalf("heartbeat took %v, want at least %v for the trip there and back", elapsed, 2*latency)
	}
}
