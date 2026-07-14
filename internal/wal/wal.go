// Package wal provides a write-ahead log for durable storage of Raft log entries.
//
// Usage:
//
//	w, err := wal.New("/path/to/wal-dir", wal.DefaultOptions())
//	// Append entries
//	err = w.Append(entry1, entry2)
//	// Read all entries (crash recovery)
//	entries, err = w.ReadAll()
//	// Truncate after a given index (log conflict resolution)
//	err = w.TruncateAfter(index)
//	// Truncate before a given index (log compaction)
//	err = w.TruncateBefore(index)
//	// Close
//	err = w.Close()
package wal

import (
	"encoding/binary"
	"fmt"
	"os"
	"sync"
)

// Entry represents a Raft log entry stored in the WAL.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// EntryType distinguishes normal commands from configuration changes.
type EntryType uint8

const (
	EntryTypeCommand      EntryType = 0
	EntryTypeConfigChange EntryType = 1
)

// Options configures the WAL.
type Options struct {
	MaxSegmentSize int64 // Maximum segment file size in bytes
}

// DefaultOptions returns sensible default WAL options.
func DefaultOptions() Options {
	return Options{
		MaxSegmentSize: DefaultMaxSegmentSize,
	}
}

// WAL is a write-ahead log that stores Raft entries durably on disk.
type WAL struct {
	mu      sync.RWMutex
	dir     string
	opts    Options
	segment *Segment  // Current active segment
	closed  bool
}

// New creates or opens a WAL in the given directory.
func New(dir string, opts Options) (*WAL, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("creating WAL directory: %w", err)
	}

	w := &WAL{
		dir:  dir,
		opts: opts,
	}

	// Find existing segments
	indices, err := listSegments(dir)
	if err != nil {
		return nil, err
	}

	if len(indices) == 0 {
		// Fresh WAL — create first segment
		seg, err := newSegment(dir, 0, opts.MaxSegmentSize)
		if err != nil {
			return nil, err
		}
		w.segment = seg
	} else {
		// Open the last (active) segment for appending
		lastIdx := indices[len(indices)-1]
		seg, err := newSegment(dir, lastIdx, opts.MaxSegmentSize)
		if err != nil {
			return nil, err
		}
		w.segment = seg
	}

	return w, nil
}

// Append writes one or more entries to the WAL and fsyncs to disk.
// This is the critical durability path — no entry is considered durable
// until Append returns without error.
func (w *WAL) Append(entries ...Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return ErrClosed
	}

	for _, entry := range entries {
		payload := encodeEntry(&entry)
		rec := &Record{
			Type:    RecordTypeFull,
			Payload: payload,
		}

		full, err := w.segment.Write(rec)
		if err != nil {
			return fmt.Errorf("writing entry %d to WAL: %w", entry.Index, err)
		}

		if full {
			// Sync current segment before rolling over
			if err := w.segment.Sync(); err != nil {
				return fmt.Errorf("syncing segment before rollover: %w", err)
			}
			if err := w.rollSegment(); err != nil {
				return fmt.Errorf("rolling segment: %w", err)
			}
		}
	}

	// Fsync to ensure durability
	return w.segment.Sync()
}

// ReadAll reads all entries from all segments in order.
// Used during crash recovery to replay the log.
func (w *WAL) ReadAll() ([]Entry, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	indices, err := listSegments(w.dir)
	if err != nil {
		return nil, err
	}

	var entries []Entry

	for _, idx := range indices {
		seg, err := newSegment(w.dir, idx, w.opts.MaxSegmentSize)
		if err != nil {
			return nil, fmt.Errorf("opening segment %d for read: %w", idx, err)
		}

		records, err := seg.ReadAll()
		// Close the segment if it's not our active one
		if idx != w.segment.index {
			seg.Close()
		}
		if err != nil {
			return entries, fmt.Errorf("reading segment %d: %w", idx, err)
		}

		for _, rec := range records {
			entry, err := decodeEntry(rec.Payload)
			if err != nil {
				return entries, fmt.Errorf("decoding entry from segment %d: %w", idx, err)
			}
			entries = append(entries, *entry)
		}
	}

	return entries, nil
}

// TruncateAfter removes all entries with index > the given index.
// Used for Raft log conflict resolution when a follower has divergent entries.
//
// Implementation: reads all entries, filters, rewrites the WAL.
// This is not performance-critical (happens rarely during conflict resolution).
func (w *WAL) TruncateAfter(index uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return ErrClosed
	}

	entries, err := w.readAllLocked()
	if err != nil {
		return fmt.Errorf("reading entries for truncation: %w", err)
	}

	// Filter entries
	var kept []Entry
	for _, e := range entries {
		if e.Index <= index {
			kept = append(kept, e)
		}
	}

	// Rewrite WAL with only kept entries
	return w.rewriteLocked(kept)
}

// TruncateBefore removes all entries with index < the given index.
// Used for log compaction after a snapshot is taken.
func (w *WAL) TruncateBefore(index uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return ErrClosed
	}

	entries, err := w.readAllLocked()
	if err != nil {
		return fmt.Errorf("reading entries for truncation: %w", err)
	}

	// Filter entries
	var kept []Entry
	for _, e := range entries {
		if e.Index >= index {
			kept = append(kept, e)
		}
	}

	return w.rewriteLocked(kept)
}

// Close flushes and closes the WAL.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	w.closed = true

	if err := w.segment.Sync(); err != nil {
		return fmt.Errorf("final sync: %w", err)
	}
	return w.segment.Close()
}

// rollSegment creates a new segment file and switches the active segment.
func (w *WAL) rollSegment() error {
	newIdx := w.segment.index + 1
	seg, err := newSegment(w.dir, newIdx, w.opts.MaxSegmentSize)
	if err != nil {
		return err
	}
	w.segment = seg
	return nil
}

// readAllLocked reads all entries without acquiring the lock (caller must hold lock).
func (w *WAL) readAllLocked() ([]Entry, error) {
	indices, err := listSegments(w.dir)
	if err != nil {
		return nil, err
	}

	var entries []Entry
	for _, idx := range indices {
		seg, err := newSegment(w.dir, idx, w.opts.MaxSegmentSize)
		if err != nil {
			return nil, err
		}

		records, err := seg.ReadAll()
		seg.Close()
		if err != nil {
			return entries, err
		}

		for _, rec := range records {
			entry, err := decodeEntry(rec.Payload)
			if err != nil {
				return entries, err
			}
			entries = append(entries, *entry)
		}
	}
	return entries, nil
}

// rewriteLocked closes the current segment, removes all segment files,
// and rewrites the WAL with the given entries.
func (w *WAL) rewriteLocked(entries []Entry) error {
	// Close current segment
	w.segment.Close()

	// Remove all segment files
	indices, err := listSegments(w.dir)
	if err != nil {
		return err
	}
	for _, idx := range indices {
		name := fmt.Sprintf(segmentFilePattern, idx)
		path := w.dir + "/" + name
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("removing segment %s: %w", path, err)
		}
	}

	// Create fresh segment
	seg, err := newSegment(w.dir, 0, w.opts.MaxSegmentSize)
	if err != nil {
		return err
	}
	w.segment = seg

	// Write kept entries
	for _, entry := range entries {
		payload := encodeEntry(&entry)
		rec := &Record{
			Type:    RecordTypeFull,
			Payload: payload,
		}
		full, err := w.segment.Write(rec)
		if err != nil {
			return err
		}
		if full {
			if err := w.segment.Sync(); err != nil {
				return err
			}
			if err := w.rollSegment(); err != nil {
				return err
			}
		}
	}

	return w.segment.Sync()
}

// Entry encoding: [index (8B)] [term (8B)] [type (1B)] [data (rest)]
func encodeEntry(e *Entry) []byte {
	buf := make([]byte, 8+8+1+len(e.Data))
	binary.LittleEndian.PutUint64(buf[0:8], e.Index)
	binary.LittleEndian.PutUint64(buf[8:16], e.Term)
	buf[16] = byte(e.Type)
	copy(buf[17:], e.Data)
	return buf
}

func decodeEntry(data []byte) (*Entry, error) {
	if len(data) < 17 {
		return nil, fmt.Errorf("entry data too short: %d bytes", len(data))
	}
	return &Entry{
		Index: binary.LittleEndian.Uint64(data[0:8]),
		Term:  binary.LittleEndian.Uint64(data[8:16]),
		Type:  EntryType(data[16]),
		Data:  data[17:],
	}, nil
}
