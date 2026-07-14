package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.uber.org/zap"
)

// ConfigChangeType distinguishes add vs remove operations.
type ConfigChangeType uint8

const (
	ConfigChangeAddServer    ConfigChangeType = 1
	ConfigChangeRemoveServer ConfigChangeType = 2
)

// ConfigChangeRequest describes a cluster membership change.
type ConfigChangeRequest struct {
	Type    ConfigChangeType `json:"type"`
	NodeID  string           `json:"node_id"`
	Address string           `json:"address,omitempty"` // Only needed for AddServer
}

// ProposeConfigChange proposes a single-server membership change.
// It serializes the request, appends it as an EntryConfigChange log entry,
// and waits for the entry to be committed.
//
// Safety: Only one config change can be in-flight at a time. If a config
// change entry is already uncommitted, this returns ErrConfigChangeInProgress.
func (r *Raft) ProposeConfigChange(ctx context.Context, req ConfigChangeRequest) error {
	r.mu.Lock()
	if r.role != Leader {
		r.mu.Unlock()
		return ErrNotLeader
	}

	if r.pendingConfigChange {
		r.mu.Unlock()
		return ErrConfigChangeInProgress
	}

	// Validate the request
	if req.NodeID == "" {
		r.mu.Unlock()
		return fmt.Errorf("raft: config change: node ID must not be empty")
	}
	if req.Type == ConfigChangeAddServer && req.Address == "" {
		r.mu.Unlock()
		return fmt.Errorf("raft: config change: address required for AddServer")
	}

	// Validate the change makes sense
	_, peerExists := r.config.Peers[req.NodeID]
	isSelf := req.NodeID == r.config.ID

	switch req.Type {
	case ConfigChangeAddServer:
		if peerExists || isSelf {
			r.mu.Unlock()
			return fmt.Errorf("raft: node %s already in cluster", req.NodeID)
		}
	case ConfigChangeRemoveServer:
		if !peerExists && !isSelf {
			r.mu.Unlock()
			return fmt.Errorf("raft: node %s not in cluster", req.NodeID)
		}
	default:
		r.mu.Unlock()
		return fmt.Errorf("raft: unknown config change type: %d", req.Type)
	}

	// Serialize the request
	data, err := json.Marshal(req)
	if err != nil {
		r.mu.Unlock()
		return fmt.Errorf("raft: marshaling config change: %w", err)
	}

	// Mark config change as pending
	r.pendingConfigChange = true

	entry := LogEntry{
		Index: r.log.LastIndex() + 1,
		Term:  r.state.GetCurrentTerm(),
		Type:  EntryConfigChange,
		Data:  data,
	}

	if err := r.log.Append(entry); err != nil {
		r.pendingConfigChange = false
		r.mu.Unlock()
		return fmt.Errorf("raft: appending config change: %w", err)
	}

	resultCh := make(chan error, 1)
	r.inflightProposals[entry.Index] = resultCh

	// Notify replicators
	for peerID := range r.config.Peers {
		r.triggerReplicator(peerID)
	}

	// Single-node cluster: commit immediately
	if len(r.config.Peers) == 0 {
		r.updateCommitIndexLocked()
	}

	r.logger.Info("proposed config change",
		zap.String("type", configChangeTypeName(req.Type)),
		zap.String("nodeID", req.NodeID),
		zap.Uint64("index", entry.Index),
	)

	r.mu.Unlock()

	// Wait for commit
	select {
	case err := <-resultCh:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-r.stopCh:
		return ErrStopped
	}
}

// applyConfigChangeLocked applies a committed config change entry.
// Caller must hold r.mu.
func (r *Raft) applyConfigChangeLocked(entry LogEntry) {
	var req ConfigChangeRequest
	if err := json.Unmarshal(entry.Data, &req); err != nil {
		r.logger.Error("failed to unmarshal config change",
			zap.Uint64("index", entry.Index),
			zap.Error(err),
		)
		r.pendingConfigChange = false
		return
	}

	r.logger.Info("applying config change",
		zap.String("type", configChangeTypeName(req.Type)),
		zap.String("nodeID", req.NodeID),
		zap.Uint64("index", entry.Index),
	)

	switch req.Type {
	case ConfigChangeAddServer:
		r.config.AddPeer(req.NodeID, req.Address)

		// If we're the leader, start a replicator for the new peer
		if r.role == Leader {
			r.startReplicatorLocked(req.NodeID, req.Address)
		}

	case ConfigChangeRemoveServer:
		if req.NodeID == r.config.ID {
			// We are being removed. Defer step-down to allow replicators
			// to send at least one more heartbeat with the updated leaderCommit,
			// so followers learn the config change is committed and apply it.
			r.logger.Info("this node has been removed from the cluster, will step down shortly")
			r.pendingConfigChange = false

			if r.role == Leader {
				go func() {
					// Wait for a heartbeat cycle so followers get the commit update
					time.Sleep(2 * r.config.HeartbeatInterval)

					r.mu.Lock()
					defer r.mu.Unlock()

					if r.role == Leader {
						r.logger.Info("stepping down after self-removal")
						r.role = Follower
						r.leaderID = ""
						r.signalResetTimerLocked()
					}
				}()
			}
			return
		}

		// Stop the replicator for the removed peer if we're leader
		if r.role == Leader {
			r.stopReplicatorLocked(req.NodeID)
		}

		r.config.RemovePeer(req.NodeID)
		delete(r.nextIndex, req.NodeID)
		delete(r.matchIndex, req.NodeID)
	}

	r.pendingConfigChange = false
}

// configChangeTypeName returns a human-readable name for the config change type.
func configChangeTypeName(t ConfigChangeType) string {
	switch t {
	case ConfigChangeAddServer:
		return "AddServer"
	case ConfigChangeRemoveServer:
		return "RemoveServer"
	default:
		return "Unknown"
	}
}
