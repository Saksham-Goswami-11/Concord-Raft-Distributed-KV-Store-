package raft

import (
	"io"
	"sort"
	"time"

	"go.uber.org/zap"

	raftpb "github.com/sakshamgoswami/concord/proto/raftpb"
)

// triggerReplicator sends a non-blocking signal to a peer's replication goroutine.
// Caller must hold r.mu.
func (r *Raft) triggerReplicator(peerID string) {
	if ch, ok := r.replCh[peerID]; ok {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// runReplicator is a per-peer goroutine that runs only while this node is the leader.
// It handles sending AppendEntries to ensure the follower's log matches the leader's.
func (r *Raft) runReplicator(peerID string, peerAddr string, term uint64, stopCh <-chan struct{}) {
	r.logger.Debug("starting replicator", zap.String("peer", peerID), zap.Uint64("term", term))
	defer r.logger.Debug("stopping replicator", zap.String("peer", peerID))

	// Get the trigger channel
	r.mu.Lock()
	triggerCh := r.replCh[peerID]
	r.mu.Unlock()

	// Periodic heartbeat ticker (in case no new proposals come in)
	ticker := time.NewTicker(r.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.replicateToPeer(peerID, peerAddr, term)
		case <-triggerCh:
			r.replicateToPeer(peerID, peerAddr, term)
		}
	}
}

// replicateToPeer constructs and sends an AppendEntries RPC to the given peer.
// It handles success (advancing nextIndex/matchIndex) and failures (backtracking).
func (r *Raft) replicateToPeer(peerID, peerAddr string, term uint64) {
	r.mu.Lock()
	if r.role != Leader || r.state.GetCurrentTerm() != term {
		r.mu.Unlock()
		return
	}

	nextIdx := r.nextIndex[peerID]
	lastIdx := r.log.LastIndex()
	snapshotIdx := r.log.SnapshotIndex()

	if nextIdx <= snapshotIdx {
		// Follower is too far behind; send InstallSnapshot.
		meta, reader, err := ReadLatestSnapshot(r.config.DataDir)
		if err != nil {
			r.logger.Error("failed to read latest snapshot for replication", zap.Error(err))
			r.mu.Unlock()
			return
		}
		if meta == nil {
			r.logger.Error("latest snapshot metadata not found but snapshot index is non-zero", zap.Uint64("index", snapshotIdx))
			r.mu.Unlock()
			return
		}

		data, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			r.logger.Error("failed to read snapshot data", zap.Error(err))
			r.mu.Unlock()
			return
		}

		req := &raftpb.InstallSnapshotRequest{
			Term:              term,
			LeaderId:          r.config.ID,
			LastIncludedIndex: meta.LastIncludedIndex,
			LastIncludedTerm:  meta.LastIncludedTerm,
			Offset:            0,
			Data:              data,
			Done:              true,
		}
		r.mu.Unlock()

		resp, err := r.transport.SendInstallSnapshot(peerAddr, req)
		if err != nil {
			r.logger.Debug("SendInstallSnapshot failed", zap.String("peer", peerID), zap.Error(err))
			return
		}

		r.mu.Lock()
		defer r.mu.Unlock()

		if r.role != Leader || r.state.GetCurrentTerm() != term {
			return
		}

		if resp.Term > term {
			r.logger.Info("discovered higher term in InstallSnapshot response, stepping down",
				zap.Uint64("ourTerm", term),
				zap.Uint64("theirTerm", resp.Term),
			)
			r.state.SetTerm(resp.Term)
			r.role = Follower
			r.leaderID = ""
			r.signalResetTimerLocked()
			return
		}

		r.matchIndex[peerID] = meta.LastIncludedIndex
		r.nextIndex[peerID] = meta.LastIncludedIndex + 1
		r.updateCommitIndexLocked()
		return
	}

	// If we don't have new entries to send, this is just a heartbeat.
	// We'll still send it to maintain leader authority.
	
	prevLogIndex := nextIdx - 1
	prevLogTerm := r.log.GetTerm(prevLogIndex)

	// Fetch entries to send (up to a batch limit, e.g., 1000)
	var entries []LogEntry
	if nextIdx <= lastIdx {
		hi := lastIdx + 1
		if hi-nextIdx > 1000 {
			hi = nextIdx + 1000
		}
		entries = r.log.Entries(nextIdx, hi)
	}

	pbEntries := make([]*raftpb.LogEntry, len(entries))
	for i, e := range entries {
		pbEntries[i] = &raftpb.LogEntry{
			Index: e.Index,
			Term:  e.Term,
			Type:  raftpb.EntryType(e.Type),
			Data:  e.Data,
		}
	}

	req := &raftpb.AppendEntriesRequest{
		Term:         term,
		LeaderId:     r.config.ID,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      pbEntries,
		LeaderCommit: r.commitIndex,
	}
	r.mu.Unlock()

	// Send RPC (blocks up to timeout)
	resp, err := r.transport.SendAppendEntries(peerAddr, req)
	if err != nil {
		r.logger.Debug("AppendEntries failed",
			zap.String("peer", peerID),
			zap.Error(err),
		)
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	// Check if we are still leader and in the same term
	if r.role != Leader || r.state.GetCurrentTerm() != term {
		return
	}

	// Step down if follower has a higher term
	if resp.Term > term {
		r.logger.Info("discovered higher term in AppendEntries response, stepping down",
			zap.Uint64("ourTerm", term),
			zap.Uint64("theirTerm", resp.Term),
		)
		r.state.SetTerm(resp.Term)
		r.role = Follower
		r.leaderID = ""
		r.signalResetTimerLocked()
		return
	}

	if resp.Success {
		// Update nextIndex and matchIndex
		if len(entries) > 0 {
			lastSent := entries[len(entries)-1].Index
			r.matchIndex[peerID] = lastSent
			r.nextIndex[peerID] = lastSent + 1
			r.updateCommitIndexLocked()
		}
	} else {
		// Conflict — decrement nextIndex and retry
		if resp.ConflictTerm > 0 {
			// Fast backtracking based on ConflictTerm/ConflictIndex (Phase 2 optimization)
			// Find the last index of the conflict term in our log
			foundIndex := uint64(0)
			for idx := req.PrevLogIndex; idx > r.log.SnapshotIndex(); idx-- {
				if r.log.GetTerm(idx) == resp.ConflictTerm {
					foundIndex = idx
					break
				}
			}
			
			if foundIndex > 0 {
				r.nextIndex[peerID] = foundIndex + 1
			} else {
				r.nextIndex[peerID] = resp.ConflictIndex
			}
		} else if resp.ConflictIndex > 0 {
			// Fallback: use just the ConflictIndex
			r.nextIndex[peerID] = resp.ConflictIndex
		} else {
			// Dumb backtracking if follower didn't provide hints
			if r.nextIndex[peerID] > 1 {
				r.nextIndex[peerID]--
			}
		}

		// Trigger immediate retry
		r.triggerReplicator(peerID)
	}
}

// updateCommitIndexLocked calculates the highest index replicated on a majority
// and advances the commitIndex if safe to do so.
// Caller must hold r.mu.
func (r *Raft) updateCommitIndexLocked() {
	// Gather match indices for all peers + ourselves
	matches := make([]uint64, 0, len(r.config.Peers)+1)
	matches = append(matches, r.log.LastIndex()) // our own log
	for _, matchIdx := range r.matchIndex {
		matches = append(matches, matchIdx)
	}

	// Sort descending to find the median
	sort.Slice(matches, func(i, j int) bool {
		return matches[i] > matches[j]
	})

	// The index replicated to a majority is at the quorum-1 index
	// e.g. for 5 nodes (quorum 3), sorted indices: [10, 10, 8, 5, 2] -> index 2 (val 8)
	majorityMatchIndex := matches[r.config.QuorumSize()-1]

	// §5.4.2: We can only commit entries from our current term
	if majorityMatchIndex > r.commitIndex && r.log.GetTerm(majorityMatchIndex) == r.state.GetCurrentTerm() {
		r.logger.Debug("advancing commit index",
			zap.Uint64("old", r.commitIndex),
			zap.Uint64("new", majorityMatchIndex),
		)
		r.commitIndex = majorityMatchIndex
		r.applyCommittedLocked()
	}
}

// startReplicatorLocked starts a replicator goroutine for a newly added peer.
// Caller must hold r.mu. Only called on the leader.
func (r *Raft) startReplicatorLocked(peerID, peerAddr string) {
	term := r.state.GetCurrentTerm()
	lastIdx := r.log.LastIndex()

	// Initialize replication state
	r.nextIndex[peerID] = lastIdx + 1
	r.matchIndex[peerID] = 0
	r.replCh[peerID] = make(chan struct{}, 1)

	// We need a stop channel for this specific replicator.
	// Store it so stopReplicatorLocked can close it.
	stopCh := make(chan struct{})
	if r.replStopCh == nil {
		r.replStopCh = make(map[string]chan struct{})
	}
	r.replStopCh[peerID] = stopCh

	go r.runReplicator(peerID, peerAddr, term, stopCh)

	// Trigger immediately so the new peer catches up
	r.triggerReplicator(peerID)

	r.logger.Info("started replicator for new peer",
		zap.String("peer", peerID),
		zap.String("addr", peerAddr),
	)
}

// stopReplicatorLocked stops the replicator goroutine for a removed peer.
// Caller must hold r.mu. Only called on the leader.
func (r *Raft) stopReplicatorLocked(peerID string) {
	if stopCh, ok := r.replStopCh[peerID]; ok {
		close(stopCh)
		delete(r.replStopCh, peerID)
	}
	delete(r.replCh, peerID)

	r.logger.Info("stopped replicator for removed peer",
		zap.String("peer", peerID),
	)
}
