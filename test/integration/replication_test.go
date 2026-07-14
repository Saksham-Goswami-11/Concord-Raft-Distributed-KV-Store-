package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// proposeWithRetry attempts to propose a command, retrying on ErrNotLeader
// by finding the new leader. This handles normal Raft leadership changes.
func proposeWithRetry(tc *testCluster, data []byte) error {
	for i := 0; i < 50; i++ { // Retry for up to 5 seconds
		leader, _ := tc.getLeader()
		if leader != "" {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err := tc.nodes[leader].raft.Propose(ctx, data)
			cancel()
			if err == nil {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("failed to propose %s after retries", string(data))
}

func TestReplication_Basic(t *testing.T) {
	tc := newTestCluster(t, 3)

	leaderID, term := tc.waitForLeader(5 * time.Second)
	t.Logf("Leader elected: %s (term %d)", leaderID, term)

	// Propose a command
	data := []byte("command-1")
	err := proposeWithRetry(tc, data)
	require.NoError(t, err)

	// Wait for replication to followers
	time.Sleep(200 * time.Millisecond)

	// Verify all nodes have the entry in their log and applied it
	for id, node := range tc.nodes {
		// Log index 1 should be our command (since log starts empty, index 0 is invalid/snapshot, first append is index 1)
		// Wait, if leader won election, it might have appended a no-op?
		// We didn't implement no-op on election yet, so first command is index 1.
		entry, found := node.log.GetEntry(1)
		require.True(t, found, "node %s missing entry 1", id)
		assert.Equal(t, data, entry.Data)
		assert.Equal(t, term, entry.Term)
	}
}

func TestReplication_LeaderFailure(t *testing.T) {
	tc := newTestCluster(t, 5)

	leader1, term1 := tc.waitForLeader(5 * time.Second)
	time.Sleep(500 * time.Millisecond) // Stabilize cluster
	
	// Propose 3 commands
	for i := 1; i <= 3; i++ {
		data := []byte(fmt.Sprintf("cmd-%d", i))
		err := proposeWithRetry(tc, data)
		require.NoError(t, err)
	}

	// Wait for replication
	time.Sleep(200 * time.Millisecond)

	// Kill leader 1
	t.Logf("Killing leader %s", leader1)
	tc.stopNode(leader1)

	// Wait for new leader
	leader2, term2 := tc.waitForLeader(5 * time.Second)
	assert.NotEqual(t, leader1, leader2)
	assert.Greater(t, term2, term1)
	time.Sleep(500 * time.Millisecond) // Stabilize new leader

	// Propose new commands to the cluster
	for i := 4; i <= 5; i++ {
		data := []byte(fmt.Sprintf("cmd-%d", i))
		err := proposeWithRetry(tc, data)
		require.NoError(t, err)
	}

	time.Sleep(200 * time.Millisecond)

	// Verify surviving nodes have all 5 commands
	for id, node := range tc.nodes {
		if node.stopped {
			continue
		}
		
		for i := 1; i <= 5; i++ {
			entry, found := node.log.GetEntry(uint64(i))
			require.True(t, found, "node %s missing entry %d", id, i)
			expectedData := []byte(fmt.Sprintf("cmd-%d", i))
			assert.Equal(t, expectedData, entry.Data)
		}
	}
}

func TestReplication_NetworkPartition(t *testing.T) {
	tc := newTestCluster(t, 5)

	leader, _ := tc.waitForLeader(5 * time.Second)
	time.Sleep(500 * time.Millisecond) // Stabilize cluster

	// Propose a command to establish baseline
	err := proposeWithRetry(tc, []byte("baseline"))
	require.NoError(t, err)
	time.Sleep(200 * time.Millisecond)

	// Re-resolve the actual current leader
	leader, _ = tc.getLeader()
	require.NotEmpty(t, leader)

	// Partition the cluster: Leader + 1 follower (minority) vs 3 followers (majority)
	// We simulate this by stopping the 3 followers
	var majority []string
	for id := range tc.nodes {
		if id != leader && len(majority) < 3 {
			majority = append(majority, id)
			tc.stopNode(id)
		}
	}

	// Try to propose to minority leader - should block/timeout because no quorum
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	
	err = tc.nodes[leader].raft.Propose(ctx, []byte("minority-write"))
	assert.ErrorIs(t, err, context.DeadlineExceeded)

	// The entry was appended to the minority leader's log, but NOT committed
	entry, found := tc.nodes[leader].log.GetEntry(2)
	require.True(t, found)
	assert.Equal(t, []byte("minority-write"), entry.Data)

	// Now stop the minority leader and minority follower, restart the majority
	tc.stopNode(leader)
	var minorityFollower string
	for id := range tc.nodes {
		if id != leader {
			foundInMajority := false
			for _, mId := range majority {
				if mId == id {
					foundInMajority = true
					break
				}
			}
			if !foundInMajority {
				minorityFollower = id
				break
			}
		}
	}
	if minorityFollower != "" {
		tc.stopNode(minorityFollower)
	}

	for _, id := range majority {
		tc.restartNode(id)
	}

	// Majority should elect a new leader
	newLeader, _ := tc.waitForLeader(5 * time.Second)
	assert.NotEqual(t, leader, newLeader)

	// Propose a command to the new leader (this will conflict with the old minority write)
	err = proposeWithRetry(tc, []byte("majority-write"))
	require.NoError(t, err)
	time.Sleep(200 * time.Millisecond)

	// Now heal the partition: restart the old leader
	tc.restartNode(leader)

	// Verify old leader's log was truncated and replaced with majority write
	// Use polling instead of a fixed sleep to avoid flakiness.
	success := false
	for i := 0; i < 50; i++ { // wait up to 5 seconds
		entry, found = tc.nodes[leader].log.GetEntry(2)
		if found && string(entry.Data) == "majority-write" {
			success = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	
	require.True(t, success, "old leader did not truncate log, found=%v data=%s", found, string(entry.Data))
}

func TestReplication_ConcurrentProposals(t *testing.T) {
	tc := newTestCluster(t, 3)

	tc.waitForLeader(5 * time.Second)

	// Fire 50 concurrent proposals
	errCh := make(chan error, 50)
	for i := 0; i < 50; i++ {
		go func(n int) {
			data := []byte(fmt.Sprintf("concurrent-%d", n))
			errCh <- proposeWithRetry(tc, data)
		}(i)
	}

	// Wait for all
	for i := 0; i < 50; i++ {
		require.NoError(t, <-errCh)
	}

	// Verify all logs have 50 entries
	time.Sleep(200 * time.Millisecond)
	for _, node := range tc.nodes {
		assert.Equal(t, uint64(50), node.log.LastIndex())
	}
}
