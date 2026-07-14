package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/sakshamgoswami/concord/internal/raft"
	"github.com/sakshamgoswami/concord/internal/transport"
	"github.com/sakshamgoswami/concord/internal/wal"
)

func proposeConfigChangeWithRetry(tc *testCluster, req raft.ConfigChangeRequest) error {
	var err error
	for i := 0; i < 50; i++ {
		leader, _ := tc.getLeader()
		if leader != "" {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err = tc.nodes[leader].raft.ProposeConfigChange(ctx, req)
			cancel()
			if err == nil {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		return fmt.Errorf("failed config change: %w", err)
	}
	return fmt.Errorf("failed to find leader for config change")
}

// createStandaloneNode creates a new Raft node that is NOT yet part of any cluster.
// It has no peers and its own transport. Used for AddServer tests.
func createStandaloneNode(t *testing.T, id string) *testNode {
	t.Helper()
	logger := zap.NewNop()

	ts := transport.NewServer(":0", logger)
	require.NoError(t, ts.Start())

	dataDir := t.TempDir()

	w, err := wal.New(dataDir+"/wal", wal.DefaultOptions())
	require.NoError(t, err)

	log, err := raft.NewLog(w)
	require.NoError(t, err)

	state, err := raft.NewPersistentState(dataDir + "/state")
	require.NoError(t, err)

	cfg := raft.Config{
		ID:                 id,
		Peers:              make(map[string]string), // No peers yet
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 500 * time.Millisecond,
		HeartbeatInterval:  100 * time.Millisecond,
		DataDir:            dataDir,
	}

	client := transport.NewClient(logger)

	raftNode, err := raft.NewRaft(cfg, state, log, client,
		&noopStateMachine{},
		logger,
	)
	require.NoError(t, err)

	ts.SetRaftHandler(raftNode)

	return &testNode{
		id:        id,
		addr:      ts.Address(),
		raft:      raftNode,
		log:       log,
		walInst:   w,
		state:     state,
		transport: ts,
		client:    client,
		dataDir:   dataDir,
	}
}

func TestMembership_AddServer(t *testing.T) {
	// Start with a 3-node cluster
	tc := newTestCluster(t, 3)
	_, _ = tc.waitForLeader(5 * time.Second)
	time.Sleep(500 * time.Millisecond) // Stabilize

	// Propose a baseline command
	err := proposeWithRetry(tc, []byte("before-add"))
	require.NoError(t, err)
	time.Sleep(200 * time.Millisecond)

	// Create a standalone node (node-4)
	newNode := createStandaloneNode(t, "node-4")
	t.Cleanup(func() {
		if !newNode.stopped {
			newNode.raft.Stop()
			newNode.transport.Stop()
		}
		newNode.walInst.Close()
		newNode.client.Close()
	})

	// The new node needs to know about the leader to receive AppendEntries
	// In production, the leader's replicator would connect to it.
	// Here we just start it — it will receive RPCs from the leader's replicator.
	newNode.raft.Start()

	// Register the new node in the test cluster for bookkeeping
	tc.mu.Lock()
	tc.nodes["node-4"] = newNode
	tc.mu.Unlock()

	// Propose the config change: add node-4
	err = proposeConfigChangeWithRetry(tc, raft.ConfigChangeRequest{
		Type:    raft.ConfigChangeAddServer,
		NodeID:  "node-4",
		Address: newNode.addr,
	})
	require.NoError(t, err)

	// Wait for the new node to catch up via replication
	time.Sleep(1 * time.Second)

	// Propose a command AFTER the add — node-4 should participate in the new quorum
	err = proposeWithRetry(tc, []byte("after-add"))
	require.NoError(t, err)
	time.Sleep(500 * time.Millisecond)

	// Verify node-4 has the full log
	// Entry 1: "before-add"
	entry, found := newNode.log.GetEntry(1)
	require.True(t, found, "node-4 should have entry 1")
	assert.Equal(t, []byte("before-add"), entry.Data)

	// Entry 2 should be the config change entry
	entry2, found := newNode.log.GetEntry(2)
	require.True(t, found, "node-4 should have the config change entry")
	assert.Equal(t, raft.EntryConfigChange, entry2.Type)
}

func TestMembership_RemoveServer(t *testing.T) {
	// Start with a 5-node cluster
	tc := newTestCluster(t, 5)
	leaderID, _ := tc.waitForLeader(5 * time.Second)
	time.Sleep(500 * time.Millisecond)

	// Find a follower to remove (not the leader)
	var removeID string
	for id := range tc.nodes {
		if id != leaderID {
			removeID = id
			break
		}
	}
	require.NotEmpty(t, removeID)

	// Propose the removal
	err := proposeConfigChangeWithRetry(tc, raft.ConfigChangeRequest{
		Type:   raft.ConfigChangeRemoveServer,
		NodeID: removeID,
	})
	require.NoError(t, err)

	time.Sleep(500 * time.Millisecond)

	// The cluster should now operate as a 4-node cluster (quorum = 3)
	// Propose a new command to verify
	err = proposeWithRetry(tc, []byte("after-remove"))
	require.NoError(t, err)
	time.Sleep(200 * time.Millisecond)

	// Verify the leader no longer has the removed node in its peer map
	// (We can't easily check config directly, but we can verify the cluster
	// still works by killing one more node — a 4-node cluster needs 3 for quorum)
	var killID string
	for id := range tc.nodes {
		if id != leaderID && id != removeID {
			killID = id
			break
		}
	}
	tc.stopNode(killID)

	// Should still have a leader (3 of 4 effective nodes alive)
	newLeader, _ := tc.waitForLeader(5 * time.Second)
	assert.NotEmpty(t, newLeader)

	// Propose should still work
	err = proposeWithRetry(tc, []byte("after-kill"))
	require.NoError(t, err)
}

func TestMembership_RemoveLeader(t *testing.T) {
	tc := newTestCluster(t, 3)
	leaderID, _ := tc.waitForLeader(5 * time.Second)
	time.Sleep(500 * time.Millisecond)

	// Propose the leader's own removal
	err := proposeConfigChangeWithRetry(tc, raft.ConfigChangeRequest{
		Type:   raft.ConfigChangeRemoveServer,
		NodeID: leaderID,
	})
	require.NoError(t, err)

	// Wait for the config change to propagate and old leader to step down
	time.Sleep(1 * time.Second)

	// Stop the old leader entirely (it's been removed from the cluster anyway)
	tc.stopNode(leaderID)

	// Remaining 2 nodes should elect a new leader (2-node cluster, quorum=2)
	newLeader, _ := tc.waitForLeader(10 * time.Second)
	assert.NotEqual(t, leaderID, newLeader)

	// Verify the new leader can still accept writes
	err = proposeWithRetry(tc, []byte("after-leader-removal"))
	require.NoError(t, err)
}

func TestMembership_SequentialChanges(t *testing.T) {
	tc := newTestCluster(t, 3)
	_, _ = tc.waitForLeader(5 * time.Second)
	time.Sleep(500 * time.Millisecond)

	// Create two new standalone nodes
	node4 := createStandaloneNode(t, "node-4")
	node4.raft.Start()
	t.Cleanup(func() {
		if !node4.stopped {
			node4.raft.Stop()
			node4.transport.Stop()
		}
		node4.walInst.Close()
		node4.client.Close()
	})
	tc.mu.Lock()
	tc.nodes["node-4"] = node4
	tc.mu.Unlock()

	node5 := createStandaloneNode(t, "node-5")
	node5.raft.Start()
	t.Cleanup(func() {
		if !node5.stopped {
			node5.raft.Stop()
			node5.transport.Stop()
		}
		node5.walInst.Close()
		node5.client.Close()
	})
	tc.mu.Lock()
	tc.nodes["node-5"] = node5
	tc.mu.Unlock()

	// First config change: add node-4
	err := proposeConfigChangeWithRetry(tc, raft.ConfigChangeRequest{
		Type:    raft.ConfigChangeAddServer,
		NodeID:  "node-4",
		Address: node4.addr,
	})
	require.NoError(t, err, "first config change should succeed")
	t.Log("Added node-4 successfully")

	// Second config change: add node-5 (proves pendingConfigChange cleared)
	err = proposeConfigChangeWithRetry(tc, raft.ConfigChangeRequest{
		Type:    raft.ConfigChangeAddServer,
		NodeID:  "node-5",
		Address: node5.addr,
	})
	require.NoError(t, err, "second config change should succeed after first committed")
	t.Log("Added node-5 successfully")

	time.Sleep(500 * time.Millisecond)

	// Verify the cluster now has 5 nodes and can still commit writes
	err = proposeWithRetry(tc, []byte("five-node-write"))
	require.NoError(t, err)
}

