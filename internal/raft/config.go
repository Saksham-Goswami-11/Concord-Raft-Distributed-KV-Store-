// Package raft implements the Raft consensus algorithm.
//
// This package provides a complete Raft implementation including leader election,
// log replication, membership changes, and snapshotting. It follows the Raft paper
// (Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm") closely.
package raft

import "time"

// Role represents the current role of a Raft node.
type Role uint8

const (
	Follower  Role = 0
	Candidate Role = 1
	Leader    Role = 2
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Config holds the configuration for a Raft node.
type Config struct {
	// ID is the unique identifier for this node.
	ID string

	// Peers maps peer node IDs to their gRPC addresses.
	// Does NOT include this node itself.
	Peers map[string]string

	// ElectionTimeoutMin is the minimum election timeout.
	// A random timeout between Min and Max is chosen to avoid split votes.
	ElectionTimeoutMin time.Duration

	// ElectionTimeoutMax is the maximum election timeout.
	ElectionTimeoutMax time.Duration

	// HeartbeatInterval is how often the leader sends heartbeats.
	// Must be significantly less than the election timeout.
	HeartbeatInterval time.Duration

	// DataDir is the directory for persistent state (currentTerm, votedFor).
	DataDir string

	// SnapshotThreshold is the number of log entries after which a snapshot
	// is triggered. Used in Phase 4.
	SnapshotThreshold uint64
}

// DefaultConfig returns a Config with sensible defaults.
// The caller must set ID, Peers, and DataDir.
func DefaultConfig() Config {
	return Config{
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 500 * time.Millisecond,
		HeartbeatInterval:  100 * time.Millisecond,
		SnapshotThreshold:  10000,
	}
}

// Validate checks that the configuration is valid.
func (c *Config) Validate() error {
	if c.ID == "" {
		return ErrInvalidConfig("node ID must not be empty")
	}
	if c.DataDir == "" {
		return ErrInvalidConfig("data directory must not be empty")
	}
	if c.ElectionTimeoutMin <= 0 || c.ElectionTimeoutMax <= 0 {
		return ErrInvalidConfig("election timeouts must be positive")
	}
	if c.ElectionTimeoutMin > c.ElectionTimeoutMax {
		return ErrInvalidConfig("min election timeout must be <= max")
	}
	if c.HeartbeatInterval <= 0 {
		return ErrInvalidConfig("heartbeat interval must be positive")
	}
	if c.HeartbeatInterval >= c.ElectionTimeoutMin {
		return ErrInvalidConfig("heartbeat interval must be less than min election timeout")
	}
	return nil
}

// QuorumSize returns the number of nodes needed for a majority,
// including this node.
func (c *Config) QuorumSize() int {
	clusterSize := len(c.Peers) + 1 // peers + self
	return clusterSize/2 + 1
}

// ErrInvalidConfig is returned when the Raft configuration is invalid.
type ErrInvalidConfig string

func (e ErrInvalidConfig) Error() string {
	return "raft: invalid config: " + string(e)
}

// AddPeer adds a new peer to the configuration.
// This should only be called when applying a committed config change entry.
func (c *Config) AddPeer(id, addr string) {
	if c.Peers == nil {
		c.Peers = make(map[string]string)
	}
	c.Peers[id] = addr
}

// RemovePeer removes a peer from the configuration.
// This should only be called when applying a committed config change entry.
func (c *Config) RemovePeer(id string) {
	delete(c.Peers, id)
}
