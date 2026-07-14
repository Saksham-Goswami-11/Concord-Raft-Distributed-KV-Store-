package raft

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"go.uber.org/zap"
)

// SnapshotMetadata holds metadata about a snapshot.
type SnapshotMetadata struct {
	LastIncludedIndex uint64            `json:"last_included_index"`
	LastIncludedTerm  uint64            `json:"last_included_term"`
	Peers             map[string]string `json:"peers"`
}

// ReadLatestSnapshot finds and reads the latest snapshot from dataDir.
// Returns (metadata, dataReader, nil). If no snapshot exists, returns (nil, nil, nil).
func ReadLatestSnapshot(dataDir string) (*SnapshotMetadata, io.ReadCloser, error) {
	dir := filepath.Join(dataDir, "snapshots")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, nil, err
	}

	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}

	var latestFile string
	var maxIdx uint64

	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".meta") {
			continue
		}

		parts := strings.Split(strings.TrimSuffix(f.Name(), ".meta"), "_")
		if len(parts) != 2 {
			continue
		}
		idx, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil {
			continue
		}

		if idx > maxIdx {
			maxIdx = idx
			latestFile = f.Name()
		}
	}

	if latestFile == "" {
		return nil, nil, nil
	}

	// Read metadata
	metaBytes, err := os.ReadFile(filepath.Join(dir, latestFile))
	if err != nil {
		return nil, nil, fmt.Errorf("reading snapshot meta: %w", err)
	}

	var meta SnapshotMetadata
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return nil, nil, fmt.Errorf("unmarshaling snapshot meta: %w", err)
	}

	// Open data file
	dataPath := filepath.Join(dir, strings.Replace(latestFile, ".meta", ".data", 1))
	dataFile, err := os.Open(dataPath)
	if err != nil {
		return nil, nil, fmt.Errorf("opening snapshot data: %w", err)
	}

	return &meta, dataFile, nil
}

// WriteSnapshot writes snapshot metadata and data atomically to disk.
func WriteSnapshot(dataDir string, meta *SnapshotMetadata, data io.Reader) error {
	dir := filepath.Join(dataDir, "snapshots")
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	metaTempPath := filepath.Join(dir, "temp.meta")
	dataTempPath := filepath.Join(dir, "temp.data")

	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return err
	}

	if err := os.WriteFile(metaTempPath, metaBytes, 0644); err != nil {
		return err
	}

	dataFile, err := os.OpenFile(dataTempPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		os.Remove(metaTempPath)
		return err
	}

	if _, err := io.Copy(dataFile, data); err != nil {
		dataFile.Close()
		os.Remove(metaTempPath)
		os.Remove(dataTempPath)
		return err
	}
	dataFile.Close()

	finalMetaPath := filepath.Join(dir, fmt.Sprintf("%016d_%016d.meta", meta.LastIncludedIndex, meta.LastIncludedTerm))
	finalDataPath := filepath.Join(dir, fmt.Sprintf("%016d_%016d.data", meta.LastIncludedIndex, meta.LastIncludedTerm))

	if err := os.Rename(metaTempPath, finalMetaPath); err != nil {
		os.Remove(metaTempPath)
		os.Remove(dataTempPath)
		return err
	}

	if err := os.Rename(dataTempPath, finalDataPath); err != nil {
		os.Remove(finalMetaPath)
		os.Remove(dataTempPath)
		return err
	}

	// Clean up older snapshots
	files, _ := os.ReadDir(dir)
	for _, f := range files {
		name := f.Name()
		if name == filepath.Base(finalMetaPath) || name == filepath.Base(finalDataPath) {
			continue
		}
		if strings.HasSuffix(name, ".meta") || strings.HasSuffix(name, ".data") {
			parts := strings.Split(strings.TrimSuffix(name, ".meta"), "_")
			if len(parts) == 0 {
				parts = strings.Split(strings.TrimSuffix(name, ".data"), "_")
			}
			if len(parts) == 2 {
				idx, _ := strconv.ParseUint(parts[0], 10, 64)
				if idx < meta.LastIncludedIndex {
					os.Remove(filepath.Join(dir, name))
				}
			}
		}
	}

	return nil
}

// takeSnapshotLocked captures the state machine state and launches an async goroutine
// to write the snapshot to disk and compact the log.
// Caller must hold r.mu.
func (r *Raft) takeSnapshotLocked() {
	if r.snapshotting {
		return
	}

	lastApplied := r.lastApplied
	lastEntry, found := r.log.GetEntry(lastApplied)
	if !found && lastApplied > 0 {
		return
	}

	var lastTerm uint64
	if lastApplied == 0 {
		lastTerm = 0
	} else {
		lastTerm = lastEntry.Term
	}

	if lastApplied <= r.log.SnapshotIndex() {
		return
	}

	r.snapshotting = true
	r.logger.Info("starting log compaction snapshot", zap.Uint64("index", lastApplied), zap.Uint64("term", lastTerm))

	reader, err := r.fsm.Snapshot()
	if err != nil {
		r.logger.Error("failed to take state machine snapshot", zap.Error(err))
		r.snapshotting = false
		return
	}

	peers := r.getPeersCopyLocked()

	go func(index, term uint64, rdr io.ReadCloser, peersCopy map[string]string) {
		defer rdr.Close()
		defer func() {
			r.mu.Lock()
			r.snapshotting = false
			r.mu.Unlock()
		}()

		meta := &SnapshotMetadata{
			LastIncludedIndex: index,
			LastIncludedTerm:  term,
			Peers:             peersCopy,
		}

		if err := WriteSnapshot(r.config.DataDir, meta, rdr); err != nil {
			r.logger.Error("failed to write snapshot to disk", zap.Error(err))
			return
		}

		r.mu.Lock()
		defer r.mu.Unlock()
		if err := r.log.CompactUpTo(index, term); err != nil {
			r.logger.Error("failed to compact log", zap.Error(err))
			return
		}

		r.logger.Info("snapshot complete and log compacted", zap.Uint64("index", index))
	}(lastApplied, lastTerm, reader, peers)
}

// getPeersCopyLocked returns a copy of current peers.
// Caller must hold r.mu.
func (r *Raft) getPeersCopyLocked() map[string]string {
	peers := make(map[string]string)
	for k, v := range r.config.Peers {
		peers[k] = v
	}
	return peers
}

