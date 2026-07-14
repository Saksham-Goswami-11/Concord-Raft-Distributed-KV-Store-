package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// PersistentState holds the Raft state that MUST be persisted to stable storage
// before responding to any RPC. This is non-negotiable for correctness —
// failing to persist before responding is where most toy implementations break.
//
// Per §5.2 of the Raft paper:
//   - currentTerm: latest term server has seen (monotonically increasing)
//   - votedFor: candidateId that received vote in current term (or empty)
type PersistentState struct {
	mu       sync.Mutex
	dir      string
	filePath string

	CurrentTerm uint64 `json:"current_term"`
	VotedFor    string `json:"voted_for"` // Empty string means not voted
}

// NewPersistentState creates or loads persistent state from the given directory.
func NewPersistentState(dir string) (*PersistentState, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("creating state directory: %w", err)
	}

	ps := &PersistentState{
		dir:      dir,
		filePath: filepath.Join(dir, "raft-state.json"),
	}

	// Try to load existing state
	if err := ps.load(); err != nil {
		if !os.IsNotExist(err) {
			return nil, fmt.Errorf("loading persistent state: %w", err)
		}
		// No existing state — start fresh (term 0, no vote)
	}

	return ps, nil
}

// GetCurrentTerm returns the current term.
func (ps *PersistentState) GetCurrentTerm() uint64 {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.CurrentTerm
}

// GetVotedFor returns who this node voted for in the current term.
func (ps *PersistentState) GetVotedFor() string {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return ps.VotedFor
}

// SetTermAndVote atomically updates the term and vote, and persists to disk.
// This MUST complete (including fsync) before responding to any RPC.
//
// The atomic write is done via write-to-temp + rename pattern to prevent
// corruption if we crash mid-write.
func (ps *PersistentState) SetTermAndVote(term uint64, votedFor string) error {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	ps.CurrentTerm = term
	ps.VotedFor = votedFor

	return ps.save()
}

// SetTerm updates just the term (clears votedFor) and persists.
// Called when discovering a higher term from any RPC.
func (ps *PersistentState) SetTerm(term uint64) error {
	return ps.SetTermAndVote(term, "")
}

// save writes the state atomically to disk using write-to-temp + rename.
func (ps *PersistentState) save() error {
	data, err := json.Marshal(ps)
	if err != nil {
		return fmt.Errorf("marshaling state: %w", err)
	}

	// Write to temp file
	tmpPath := ps.filePath + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("creating temp state file: %w", err)
	}

	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("writing state: %w", err)
	}

	// Fsync to ensure data is on disk
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("syncing state: %w", err)
	}

	if err := f.Close(); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("closing state file: %w", err)
	}

	// Atomic rename
	if err := os.Rename(tmpPath, ps.filePath); err != nil {
		return fmt.Errorf("renaming state file: %w", err)
	}

	return nil
}

// load reads the state from disk.
func (ps *PersistentState) load() error {
	data, err := os.ReadFile(ps.filePath)
	if err != nil {
		return err
	}

	return json.Unmarshal(data, ps)
}
