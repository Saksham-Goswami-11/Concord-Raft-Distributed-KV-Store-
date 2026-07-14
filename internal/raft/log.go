package raft

import (
	"fmt"
	"sync"

	"github.com/sakshamgoswami/concord/internal/wal"
)

// LogEntry represents a single entry in the Raft log.
type LogEntry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// EntryType distinguishes different kinds of log entries.
type EntryType uint8

const (
	EntryNormal       EntryType = 0 // Normal state machine command
	EntryConfigChange EntryType = 1 // Cluster membership change
	EntryNoop         EntryType = 2 // No-op entry (used by leader on election)
)

// Log provides a Raft-specific abstraction over the WAL.
// It maintains an in-memory cache of entries for fast access while
// the WAL provides durability.
type Log struct {
	mu      sync.RWMutex
	wal     *wal.WAL
	entries []LogEntry // In-memory cache, 0-indexed (entries[0].Index may not be 1 after compaction)

	// snapshotIndex/Term track the last entry included in the most recent snapshot.
	// All entries up to and including this index have been compacted.
	snapshotIndex uint64
	snapshotTerm  uint64
}

// NewLog creates a new Raft log backed by the given WAL.
// It reads all existing entries from the WAL into memory.
func NewLog(w *wal.WAL) (*Log, error) {
	l := &Log{
		wal: w,
	}

	// Load existing entries from WAL
	walEntries, err := w.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("reading WAL entries: %w", err)
	}

	for _, we := range walEntries {
		l.entries = append(l.entries, LogEntry{
			Index: we.Index,
			Term:  we.Term,
			Type:  EntryType(we.Type),
			Data:  we.Data,
		})
	}

	return l, nil
}

// LastIndex returns the index of the last log entry.
// Returns snapshotIndex if the log is empty (all entries compacted).
func (l *Log) LastIndex() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if len(l.entries) == 0 {
		return l.snapshotIndex
	}
	return l.entries[len(l.entries)-1].Index
}

// LastTerm returns the term of the last log entry.
// Returns snapshotTerm if the log is empty.
func (l *Log) LastTerm() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if len(l.entries) == 0 {
		return l.snapshotTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// GetEntry returns the log entry at the given index.
// Returns (entry, true) if found, (zero, false) if not.
func (l *Log) GetEntry(index uint64) (LogEntry, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	idx := l.toSliceIndex(index)
	if idx < 0 || idx >= len(l.entries) {
		return LogEntry{}, false
	}
	return l.entries[idx], true
}

// GetTerm returns the term of the entry at the given index.
// Returns 0 if the index doesn't exist.
func (l *Log) GetTerm(index uint64) uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if index == 0 {
		return 0
	}
	if index == l.snapshotIndex {
		return l.snapshotTerm
	}

	idx := l.toSliceIndex(index)
	if idx < 0 || idx >= len(l.entries) {
		return 0
	}
	return l.entries[idx].Term
}

// Entries returns log entries in the range [lo, hi) (exclusive upper bound).
// Used by the leader to send entries to followers via AppendEntries.
func (l *Log) Entries(lo, hi uint64) []LogEntry {
	l.mu.RLock()
	defer l.mu.RUnlock()

	loIdx := l.toSliceIndex(lo)
	hiIdx := l.toSliceIndex(hi)

	if loIdx < 0 {
		loIdx = 0
	}
	if hiIdx > len(l.entries) {
		hiIdx = len(l.entries)
	}
	if loIdx >= hiIdx {
		return nil
	}

	// Return a copy to avoid data races
	result := make([]LogEntry, hiIdx-loIdx)
	copy(result, l.entries[loIdx:hiIdx])
	return result
}

// Append adds entries to the log and persists them to the WAL.
// Entries must have contiguous, monotonically increasing indices.
func (l *Log) Append(entries ...LogEntry) error {
	if len(entries) == 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	// Convert to WAL entries and persist
	walEntries := make([]wal.Entry, len(entries))
	for i, e := range entries {
		walEntries[i] = wal.Entry{
			Index: e.Index,
			Term:  e.Term,
			Type:  wal.EntryType(e.Type),
			Data:  e.Data,
		}
	}

	if err := l.wal.Append(walEntries...); err != nil {
		return fmt.Errorf("appending to WAL: %w", err)
	}

	// Update in-memory cache
	l.entries = append(l.entries, entries...)
	return nil
}

// DeleteFrom removes all entries with index >= the given index.
// Used for Raft log conflict resolution: when a follower's log diverges
// from the leader's, the conflicting suffix is truncated.
func (l *Log) DeleteFrom(index uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	idx := l.toSliceIndex(index)
	if idx < 0 || idx >= len(l.entries) {
		return nil // Nothing to delete
	}

	// Truncate in-memory cache
	l.entries = l.entries[:idx]

	// Truncate WAL (remove entries after index-1)
	if err := l.wal.TruncateAfter(index - 1); err != nil {
		return fmt.Errorf("truncating WAL: %w", err)
	}

	return nil
}

// CompactUpTo removes all entries with index <= the given index.
// Used after a snapshot is taken. Saves the snapshot metadata so that
// GetTerm(snapshotIndex) still works.
func (l *Log) CompactUpTo(index uint64, term uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.snapshotIndex = index
	l.snapshotTerm = term

	idx := l.toSliceIndex(index + 1) // Keep entries after the snapshot
	if idx <= 0 {
		return nil // Nothing to compact
	}
	if idx > len(l.entries) {
		l.entries = nil
	} else {
		l.entries = l.entries[idx:]
	}

	// Truncate WAL
	if err := l.wal.TruncateBefore(index + 1); err != nil {
		return fmt.Errorf("truncating WAL before %d: %w", index+1, err)
	}

	return nil
}

// Len returns the number of entries currently in the log (in memory).
func (l *Log) Len() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.entries)
}

// SnapshotIndex returns the index of the last compacted entry.
func (l *Log) SnapshotIndex() uint64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.snapshotIndex
}

// toSliceIndex converts a Raft log index to a slice index.
// The first entry in the slice might not be index 1 (after compaction).
func (l *Log) toSliceIndex(raftIndex uint64) int {
	if len(l.entries) == 0 {
		return -1
	}
	firstIndex := l.entries[0].Index
	if raftIndex < firstIndex {
		return -1
	}
	return int(raftIndex - firstIndex)
}
