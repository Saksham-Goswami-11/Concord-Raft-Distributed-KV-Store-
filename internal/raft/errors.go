package raft

import "errors"

var (
	// ErrNotLeader is returned when a proposal is sent to a non-leader node.
	ErrNotLeader = errors.New("raft: not the leader")

	// ErrStopped is returned when the Raft node has been stopped.
	ErrStopped = errors.New("raft: node stopped")

	// ErrConfigChangeInProgress is returned when a config change is proposed
	// while another one is still uncommitted.
	ErrConfigChangeInProgress = errors.New("raft: config change already in progress")

	// ErrNodeRemoved is returned when this node has been removed from the cluster.
	ErrNodeRemoved = errors.New("raft: node removed from cluster")
)
