package integration

import (
	"fmt"
	"io"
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

type storeRaftSM struct {
	store *store.BadgerStore
}

func (s *storeRaftSM) Apply(entry raft.LogEntry) error {
	if entry.Type != raft.EntryNormal {
		return nil
	}
	cmd, err := store.DecodeCommand(entry.Data)
	if err != nil {
		return err
	}
	return s.store.Apply(cmd)
}

func (s *storeRaftSM) Snapshot() (io.ReadCloser, error) {
	return s.store.Snapshot()
}

func (s *storeRaftSM) Restore(reader io.ReadCloser) error {
	return s.store.Restore(reader)
}

func (s *storeRaftSM) Close() error {
	return s.store.Close()
}

func newTestClusterWithStore(t *testing.T, n int, threshold uint64) *testCluster {
	t.Helper()

	cfgZap := zap.NewDevelopmentConfig()
	cfgZap.Level = zap.NewAtomicLevelAt(zap.DebugLevel)
	logger, _ := cfgZap.Build()
	tc := &testCluster{
		t:     t,
		nodes: make(map[string]*testNode),
	}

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
		}
		tc.nodes[id] = node
	}

	for _, id := range nodeIDs {
		node := tc.nodes[id]
		node.addr = addrs[id]

		peers := make(map[string]string)
		for otherID, otherAddr := range addrs {
			if otherID != id {
				peers[otherID] = otherAddr
			}
		}

		w, err := wal.New(node.dataDir+"/wal", wal.DefaultOptions())
		require.NoError(t, err)
		node.walInst = w

		log, err := raft.NewLog(w)
		require.NoError(t, err)
		node.log = log

		state, err := raft.NewPersistentState(node.dataDir + "/state")
		require.NoError(t, err)
		node.state = state

		sm, err := store.NewBadgerStore(node.dataDir+"/store", logger)
		require.NoError(t, err)

		raftSM := &storeRaftSM{store: sm}
		node.fsm = raftSM

		cfg := raft.Config{
			ID:                 id,
			Peers:              peers,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 500 * time.Millisecond,
			HeartbeatInterval:  100 * time.Millisecond,
			DataDir:            node.dataDir,
			SnapshotThreshold:  threshold,
		}

		raftNode, err := raft.NewRaft(cfg, state, log, node.client,
			raftSM,
			logger,
		)
		require.NoError(t, err)
		node.raft = raftNode

		node.transport.SetRaftHandler(raftNode)
	}

	for _, node := range tc.nodes {
		node.raft.Start()
	}

	t.Cleanup(func() {
		tc.stopAll()
	})

	return tc
}

func proposePut(tc *testCluster, key, value []byte) error {
	cmd := &store.Command{
		Type:  store.CommandPut,
		Key:   key,
		Value: value,
	}
	data := store.EncodeCommand(cmd)
	return proposeWithRetry(tc, data)
}

func TestSnapshot_Basic(t *testing.T) {
	// Threshold = 5
	tc := newTestClusterWithStore(t, 3, 5)
	leaderID, _ := tc.waitForLeader(5 * time.Second)
	time.Sleep(500 * time.Millisecond)

	// Fire 15 proposals (should trigger snapshot multiple times)
	for i := 0; i < 15; i++ {
		err := proposePut(tc, []byte(fmt.Sprintf("k-%d", i)), []byte(fmt.Sprintf("v-%d", i)))
		require.NoError(t, err)
	}

	// Give a bit of time for background snapshotting to complete
	time.Sleep(1 * time.Second)

	// Verify that the log was truncated
	// Memory log size should be small, certainly less than 15
	leaderNode := tc.nodes[leaderID]
	assert.Less(t, leaderNode.log.Len(), 15, "log should have been compacted")
	assert.Greater(t, leaderNode.log.SnapshotIndex(), uint64(0), "snapshot index should be set")

	// Verify the values still exist in the state machine (BadgerDB)
	for i := 0; i < 15; i++ {
		val, found, err := leaderNode.fsm.(*storeRaftSM).store.Get([]byte(fmt.Sprintf("k-%d", i)))
		require.NoError(t, err)
		assert.True(t, found)
		assert.Equal(t, []byte(fmt.Sprintf("v-%d", i)), val)
	}
}

func TestSnapshot_InstallSnapshot(t *testing.T) {
	// Threshold = 5
	tc := newTestClusterWithStore(t, 3, 5)
	leaderID, _ := tc.waitForLeader(5 * time.Second)
	time.Sleep(500 * time.Millisecond)

	// Find a follower node
	var followerID string
	for id := range tc.nodes {
		if id != leaderID {
			followerID = id
			break
		}
	}
	require.NotEmpty(t, followerID)

	// Disconnect the follower
	t.Logf("Stopping follower %s", followerID)
	tc.stopNode(followerID)

	// Fire 15 proposals to the leader (causes leader log compaction)
	for i := 0; i < 15; i++ {
		err := proposePut(tc, []byte(fmt.Sprintf("k-%d", i)), []byte(fmt.Sprintf("v-%d", i)))
		require.NoError(t, err)
	}

	time.Sleep(1 * time.Second) // wait for snapshot to write to disk

	// Verify leader took a snapshot
	leaderNode := tc.nodes[leaderID]
	require.Greater(t, leaderNode.log.SnapshotIndex(), uint64(0))

	// Reconnect the follower
	t.Logf("Restarting follower %s", followerID)
	tc.restartNode(followerID)

	// Wait up to 5 seconds for the leader to install the snapshot to the follower
	followerNode := tc.nodes[followerID]
	success := false
	for i := 0; i < 50; i++ {
		// Verify FSM contains the data from the snapshot
		val, found, err := followerNode.fsm.(*storeRaftSM).store.Get([]byte("k-14"))
		if err == nil && found && string(val) == "v-14" {
			success = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	require.True(t, success, "follower did not catch up using InstallSnapshot")

	// Also verify that the follower's snapshot index is updated
	assert.Greater(t, followerNode.log.SnapshotIndex(), uint64(0))
}

func TestSnapshot_CrashRecovery(t *testing.T) {
	// Threshold = 5
	tc := newTestClusterWithStore(t, 3, 5)
	leaderID, _ := tc.waitForLeader(5 * time.Second)
	time.Sleep(500 * time.Millisecond)

	// Fire 15 proposals to the leader (causes log compaction)
	for i := 0; i < 15; i++ {
		err := proposePut(tc, []byte(fmt.Sprintf("k-%d", i)), []byte(fmt.Sprintf("v-%d", i)))
		require.NoError(t, err)
	}

	time.Sleep(1 * time.Second) // wait for snapshot to write to disk

	// Verify leader took a snapshot
	leaderNode := tc.nodes[leaderID]
	require.Greater(t, leaderNode.log.SnapshotIndex(), uint64(0))
	
	// Stop the leader node
	t.Logf("Stopping leader %s", leaderID)
	tc.stopNode(leaderID)

	// Restart the leader node
	t.Logf("Restarting leader %s", leaderID)
	tc.restartNode(leaderID)

	// Wait for a new leader to be elected
	_, _ = tc.waitForLeader(5 * time.Second)

	// Propose a new write to the new leader to commit all prior term's entries
	err := proposePut(tc, []byte("stabilize-key"), []byte("stabilize-val"))
	require.NoError(t, err)

	// Poll until the restarted node recovers state and applies remaining WAL entries
	restartedNode := tc.nodes[leaderID]
	success := false
	for i := 0; i < 50; i++ {
		val, found, err := restartedNode.fsm.(*storeRaftSM).store.Get([]byte("k-14"))
		if err == nil && found && string(val) == "v-14" {
			success = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	require.True(t, success, "restarted node did not recover remaining WAL entries")

	// Verify log compaction metadata was recovered
	assert.Greater(t, restartedNode.log.SnapshotIndex(), uint64(0))
}
