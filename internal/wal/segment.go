package wal

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const (
	// DefaultMaxSegmentSize is the default maximum segment file size (64MB).
	DefaultMaxSegmentSize = 64 * 1024 * 1024

	// segmentFilePattern is the naming pattern for segment files.
	segmentFilePattern = "segment-%010d.wal"
)

// Segment represents a single WAL segment file.
type Segment struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	index    uint64 // Segment sequence number
	size     int64  // Current file size
	maxSize  int64  // Maximum segment size before rollover
	closed   bool
}

// newSegment creates or opens a segment file.
func newSegment(dir string, index uint64, maxSize int64) (*Segment, error) {
	name := fmt.Sprintf(segmentFilePattern, index)
	path := filepath.Join(dir, name)

	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("opening segment file %s: %w", path, err)
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("stat segment file %s: %w", path, err)
	}

	return &Segment{
		file:    file,
		path:    path,
		index:   index,
		size:    info.Size(),
		maxSize: maxSize,
	}, nil
}

// Write appends a record to the segment.
// Returns true if the segment is now full and should be rolled over.
func (s *Segment) Write(r *Record) (full bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return false, ErrClosed
	}

	encoded := encodeRecord(r)

	n, err := s.file.Write(encoded)
	if err != nil {
		return false, fmt.Errorf("writing record to segment: %w", err)
	}

	s.size += int64(n)
	full = s.size >= s.maxSize
	return full, nil
}

// Sync flushes the segment file to disk.
func (s *Segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrClosed
	}
	return s.file.Sync()
}

// ReadAll reads all records from the segment from the beginning.
// Returns records and any error. On corrupt/incomplete records at the end
// of the segment (crash recovery), returns the valid records read so far.
func (s *Segment) ReadAll() ([]*Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Seek to beginning
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seeking to start: %w", err)
	}

	// Read entire file content
	data, err := io.ReadAll(s.file)
	if err != nil {
		return nil, fmt.Errorf("reading segment: %w", err)
	}

	reader := bytes.NewReader(data)
	var records []*Record

	for {
		rec, err := decodeRecord(reader)
		if err != nil {
			if err == io.EOF {
				break
			}
			if err == ErrIncompleteRecord || err == ErrCorruptRecord {
				// Truncated/corrupt record at end of file — this is expected
				// during crash recovery. Return what we have.
				break
			}
			return records, fmt.Errorf("decoding record: %w", err)
		}
		records = append(records, rec)
	}

	return records, nil
}

// Close closes the segment file.
func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true
	return s.file.Close()
}

// Remove closes and deletes the segment file.
func (s *Segment) Remove() error {
	if err := s.Close(); err != nil {
		return err
	}
	return os.Remove(s.path)
}

// listSegments returns sorted segment indices found in the directory.
func listSegments(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("reading WAL directory: %w", err)
	}

	var indices []uint64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		var idx uint64
		if _, err := fmt.Sscanf(entry.Name(), segmentFilePattern, &idx); err == nil {
			indices = append(indices, idx)
		}
	}

	sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
	return indices, nil
}
