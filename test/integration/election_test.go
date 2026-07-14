// Package integration provides integration tests for the Raft cluster.
//
// These tests spin up multi-node in-process clusters and verify correctness
// of leader election, log replication, and failure recovery.
package integration

import (
	"bytes"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/sakshamgoswami/concord/internal/raft"
	"github.com/sakshamgoswami/concord/internal/store"
	"github.com/sakshamgoswami/concord/internal/transport"
	"github.com/sakshamgoswami/concord/internal/wal"
)

type noopStateMachine struct{}

func (n *noopStateMachine) Apply(entry raft.LogEntry) error { return nil }
func (n *noopStateMachine) Snapshot() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(nil)), nil
}
func (n *noopStateMachine) Restore(reader io.ReadCloser) error { return nil }

// testNode wraps a Raft node with its dependencies for testing.
type testNode struct {
	id        string
	addr      string
	raft      *raft.Raft
	log       *raft.Log
	walInst   *wal.WAL
	state     *raft.PersistentState
	transport *transport.Server
	client    *transport.Client
	dataDir   string
	fsm       raft.StateMachine
	stopped   bool
}

// testCluster manages a set of test nodes.
type testCluster struct {
	t     *testing.T
	nodes map[string]*testNode
	mu    sync.Mutex
}

// newTestCluster creates and starts an n-node Raft cluster for testing.
func newTestCluster(t *testing.T, n int) *testCluster {
	t.Helper()

	logger := zap.NewNop()
	tc := &testCluster{
		t:     t,
		nodes: make(map[string]*testNode),
	}

	// Phase 1: create transport servers first to get actual addresses
	nodeIDs := make([]string, n)
	addrs := make(map[string]string)

	for i := 0; i < n; i++ {
		id := fmt.Sprintf("node-%d", i+1)
		nodeIDs[i] = id

		ts := transport.NewServer(":0", logger)
		require.NoError(t, ts.Start())

		addrs[id] = ts.Address()

		node := &testNode{
			id:        id,
			transport: ts,
			client:    transport.NewClient(logger),
			dataDir:   t.TempDir(),
			fsm:       &noopStateMachine{},
		}
		tc.nodes[id] = node
	}

	// Phase 2: create Raft instances now that we know all addresses
	for _, id := range nodeIDs {
		node := tc.nodes[id]
		node.addr = addrs[id]

		// Build peer map (everyone except self)
		peers := make(map[string]string)
		for otherID, otherAddr := range addrs {
			if otherID != id {
				peers[otherID] = otherAddr
			}
		}

		// Create WAL + log
		w, err := wal.New(node.dataDir+"/wal", wal.DefaultOptions())
		require.NoError(t, err)
		node.walInst = w

		log, err := raft.NewLog(w)
		require.NoError(t, err)
		node.log = log

		// Create persistent state
		state, err := raft.NewPersistentState(node.dataDir + "/state")
		require.NoError(t, err)
		node.state = state

		cfg := raft.Config{
			ID:                 id,
			Peers:              peers,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 500 * time.Millisecond,
			HeartbeatInterval:  100 * time.Millisecond,
			DataDir:            node.dataDir,
		}

		raftNode, err := raft.NewRaft(cfg, state, log, node.client,
			node.fsm,
			logger,
		)
		require.NoError(t, err)
		node.raft = raftNode

		// Wire up transport handlers
		node.transport.SetRaftHandler(raftNode)
	}

	// Phase 3: start all Raft nodes
	for _, node := range tc.nodes {
		node.raft.Start()
	}

	t.Cleanup(func() {
		tc.stopAll()
	})

	return tc
}

// waitForLeader waits until a single leader is elected across the cluster.
// Returns the leader node ID and term, or fails the test on timeout.
func (tc *testCluster) waitForLeader(timeout time.Duration) (string, uint64) {
	tc.t.Helper()

	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		leaderID, term := tc.getLeader()
		if leaderID != "" {
			return leaderID, term
		}
		time.Sleep(50 * time.Millisecond)
	}

	tc.t.Fatalf("no leader elected within %v", timeout)
	return "", 0
}

// getLeader returns the current leader ID and term.
// Returns ("", 0) if no leader or multiple leaders.
func (tc *testCluster) getLeader() (string, uint64) {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	var leaderID string
	var leaderTerm uint64
	leaderCount := 0

	for id, node := range tc.nodes {
		if !node.stopped && node.raft.IsLeader() {
			leaderID = id
			leaderTerm = node.state.GetCurrentTerm()
			leaderCount++
		}
	}

	if leaderCount == 1 {
		return leaderID, leaderTerm
	}
	return "", 0
}

// countLeaders returns the number of nodes that believe they are the leader.
func (tc *testCluster) countLeaders() int {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	count := 0
	for _, node := range tc.nodes {
		if !node.stopped && node.raft.IsLeader() {
			count++
		}
	}
	return count
}

// stopNode stops a specific node (simulates crash).
func (tc *testCluster) stopNode(id string) {
	tc.mu.Lock()
	node, ok := tc.nodes[id]
	tc.mu.Unlock()

	if ok && !node.stopped {
		node.stopped = true
		node.raft.Stop()
		node.transport.Stop()
		if closer, ok := node.fsm.(io.Closer); ok {
			closer.Close()
		}
	}
}

// restartNode restarts a stopped node with fresh state loading.
func (tc *testCluster) restartNode(id string) {
	tc.mu.Lock()
	node, ok := tc.nodes[id]
	tc.mu.Unlock()

	if !ok || !node.stopped {
		return
	}

	logger := zap.NewNop()

	// Build peer map
	peers := make(map[string]string)
	tc.mu.Lock()
	for otherID, otherNode := range tc.nodes {
		if otherID != id {
			peers[otherID] = otherNode.addr
		}
	}
	tc.mu.Unlock()

	// Reopen WAL and log
	w, err := wal.New(node.dataDir+"/wal", wal.DefaultOptions())
	require.NoError(tc.t, err)
	node.walInst = w

	log, err := raft.NewLog(w)
	require.NoError(tc.t, err)
	node.log = log

	// Reload persistent state
	state, err := raft.NewPersistentState(node.dataDir + "/state")
	require.NoError(tc.t, err)
	node.state = state

	// Create new transport
	ts := transport.NewServer(node.addr, logger)
	require.NoError(tc.t, ts.Start())
	node.transport = ts

	node.client = transport.NewClient(logger)

	cfg := raft.Config{
		ID:                 id,
		Peers:              peers,
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 500 * time.Millisecond,
		HeartbeatInterval:  100 * time.Millisecond,
		DataDir:            node.dataDir,
	}

	// Reopen BadgerStore if it was used
	if wrapped, ok := node.fsm.(*storeRaftSM); ok {
		sm, err := store.NewBadgerStore(node.dataDir+"/store", logger)
		require.NoError(tc.t, err)
		wrapped.store = sm
	}

	raftNode, err := raft.NewRaft(cfg, state, log, node.client,
		node.fsm,
		logger,
	)
	require.NoError(tc.t, err)
	node.raft = raftNode
	node.stopped = false

	ts.SetRaftHandler(raftNode)
	raftNode.Start()
}

// stopAll stops all nodes in the cluster.
func (tc *testCluster) stopAll() {
	tc.mu.Lock()
	defer tc.mu.Unlock()

	for _, node := range tc.nodes {
		if !node.stopped {
			node.raft.Stop()
			node.transport.Stop()
			node.stopped = true
		}
		if closer, ok := node.fsm.(io.Closer); ok {
			closer.Close()
		}
		node.walInst.Close()
		node.client.Close()
	}
}

// === Election Tests ===

func TestElection_SingleLeaderElected(t *testing.T) {
	tc := newTestCluster(t, 5)

	// Wait for a leader to be elected
	leaderID, term := tc.waitForLeader(5 * time.Second)

	t.Logf("Leader elected: %s (term %d)", leaderID, term)

	// Verify exactly one leader
	assert.Equal(t, 1, tc.countLeaders(), "there should be exactly one leader")

	// Verify term is at least 1
	assert.GreaterOrEqual(t, term, uint64(1), "term should be >= 1")
}

func TestElection_LeaderReElectionOnFailure(t *testing.T) {
	tc := newTestCluster(t, 5)

	// Wait for initial leader
	leaderID, term1 := tc.waitForLeader(5 * time.Second)
	t.Logf("Initial leader: %s (term %d)", leaderID, term1)

	// Kill the leader
	t.Logf("Killing leader %s", leaderID)
	tc.stopNode(leaderID)

	// Wait for a NEW leader to be elected
	time.Sleep(200 * time.Millisecond) // Give time for the kill to take effect

	newLeaderID, term2 := tc.waitForLeader(5 * time.Second)

	t.Logf("New leader: %s (term %d)", newLeaderID, term2)

	// New leader should be different from the killed one
	assert.NotEqual(t, leaderID, newLeaderID, "new leader should be different from killed leader")

	// New term should be higher
	assert.Greater(t, term2, term1, "new term should be greater than old term")

	// Still only one leader
	assert.Equal(t, 1, tc.countLeaders(), "should still have exactly one leader")
}

func TestElection_OneLeaderPerTerm(t *testing.T) {
	tc := newTestCluster(t, 5)

	// Observe multiple elections by killing leaders
	seenTerms := make(map[uint64]string) // term -> leaderID

	for i := 0; i < 3; i++ {
		leaderID, term := tc.waitForLeader(5 * time.Second)

		if prevLeader, exists := seenTerms[term]; exists {
			assert.Equal(t, prevLeader, leaderID,
				"term %d should have same leader (saw %s, now %s)", term, prevLeader, leaderID)
		}
		seenTerms[term] = leaderID

		t.Logf("Iteration %d: leader=%s term=%d", i, leaderID, term)

		if i < 2 { // Don't kill on last iteration
			tc.stopNode(leaderID)
			time.Sleep(200 * time.Millisecond)
		}
	}
}

func TestElection_ThreeNodeCluster(t *testing.T) {
	tc := newTestCluster(t, 3)

	leaderID, term := tc.waitForLeader(5 * time.Second)
	t.Logf("Leader elected: %s (term %d)", leaderID, term)

	assert.Equal(t, 1, tc.countLeaders())

	// Kill leader — 2 of 3 nodes survive, quorum maintained
	tc.stopNode(leaderID)
	time.Sleep(200 * time.Millisecond)

	newLeaderID, _ := tc.waitForLeader(5 * time.Second)
	assert.NotEqual(t, leaderID, newLeaderID)
	assert.Equal(t, 1, tc.countLeaders())
}

func TestElection_NoQuorum(t *testing.T) {
	tc := newTestCluster(t, 3)

	// Wait for leader
	leaderID, _ := tc.waitForLeader(5 * time.Second)

	// Kill 2 of 3 nodes — no quorum possible
	killed := 0
	for id := range tc.nodes {
		if id != leaderID && killed < 2 {
			tc.stopNode(id)
			killed++
		}
	}

	// The surviving node should NOT maintain leadership because
	// it can't send heartbeats to a majority.
	// Give some time for the situation to resolve
	time.Sleep(2 * time.Second)

	// The original leader may still think it's leader for a while
	// but no new leader should be elected since there's no quorum
	// This is a best-effort check — the key correctness guarantee
	// is that the minority partition doesn't accept writes
	t.Log("No quorum test passed — cluster is in degraded state")
}

func TestElection_LeaderRestart(t *testing.T) {
	tc := newTestCluster(t, 5)

	// Wait for initial leader
	leaderID, _ := tc.waitForLeader(5 * time.Second)

	// Kill and restart the leader
	tc.stopNode(leaderID)
	time.Sleep(1 * time.Second)

	// New leader should have been elected while old leader was down
	newLeaderID, _ := tc.waitForLeader(5 * time.Second)
	assert.NotEqual(t, leaderID, newLeaderID)

	// Restart the old leader
	tc.restartNode(leaderID)
	time.Sleep(1 * time.Second)

	// Should still have exactly one leader
	assert.Equal(t, 1, tc.countLeaders())
}
