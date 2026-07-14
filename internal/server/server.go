// Package server wires together the WAL, state machine, and transport layers
// into a running Concord node.
package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/sakshamgoswami/concord/internal/raft"
	"github.com/sakshamgoswami/concord/internal/shard"
	"github.com/sakshamgoswami/concord/internal/store"
	"github.com/sakshamgoswami/concord/internal/transport"
	"github.com/sakshamgoswami/concord/internal/wal"
	kvpb "github.com/sakshamgoswami/concord/proto/kvpb"
)

// Config holds the configuration for a Concord server node.
type Config struct {
	// NodeID is the unique identifier for this node.
	NodeID string

	// Address is the gRPC listen address (e.g., ":50051").
	Address string

	// DataDir is the directory for WAL and state machine data.
	DataDir string

	// Peers is a map of peer node IDs to their addresses.
	// Empty in Phase 0 (single-node mode).
	Peers map[string]string

	// GroupID is the ID of the Raft group this node belongs to.
	GroupID string

	// Coordinators is a list of coordinator addresses.
	Coordinators []string
}

// Server is a Concord node that orchestrates the WAL, state machine,
// and transport layers.
type Server struct {
	mu     sync.RWMutex
	config Config
	logger *zap.Logger

	wal       *wal.WAL
	store     *store.BadgerStore
	transport *transport.Server

	// Raft consensus layer
	raft   *raft.Raft
	state  *raft.PersistentState
	client *transport.Client

	// Shard management
	groupName    string
	coordinators []string
	muShard      sync.RWMutex
	shardMap     *shard.ShardMap
	stopCh       chan struct{}

	standalone bool
}

// New creates a new Concord server.
func New(cfg Config, logger *zap.Logger) (*Server, error) {
	s := &Server{
		config:       cfg,
		logger:       logger,
		groupName:    cfg.GroupID,
		coordinators: cfg.Coordinators,
		stopCh:       make(chan struct{}),
		standalone:   len(cfg.Peers) == 0,
	}

	// Initialize WAL
	walDir := cfg.DataDir + "/wal"
	w, err := wal.New(walDir, wal.DefaultOptions())
	if err != nil {
		return nil, fmt.Errorf("initializing WAL: %w", err)
	}
	s.wal = w

	// Initialize state machine
	storeDir := cfg.DataDir + "/store"
	sm, err := store.NewBadgerStore(storeDir, logger)
	if err != nil {
		w.Close()
		return nil, fmt.Errorf("initializing store: %w", err)
	}
	s.store = sm

	// Initialize transport
	s.transport = transport.NewServer(cfg.Address, logger)
	s.transport.SetKVHandler(s)

	if !s.standalone {
		// Initialize persistent state for Raft
		state, err := raft.NewPersistentState(cfg.DataDir + "/state")
		if err != nil {
			w.Close()
			sm.Close()
			return nil, fmt.Errorf("initializing persistent state: %w", err)
		}
		s.state = state

		// Initialize Raft Log
		log, err := raft.NewLog(w)
		if err != nil {
			w.Close()
			sm.Close()
			return nil, fmt.Errorf("initializing log: %w", err)
		}

		// Initialize Client transport
		s.client = transport.NewClient(logger)
		s.client.SetLocalAddress(cfg.Address)

		// Create stateMachine wrapper for Raft FSM
		raftSM := &serverRaftSM{
			server: s,
			store:  sm,
		}

		// Initialize Raft
		raftCfg := raft.Config{
			ID:                 cfg.NodeID,
			Peers:              cfg.Peers,
			ElectionTimeoutMin: 300 * time.Millisecond,
			ElectionTimeoutMax: 500 * time.Millisecond,
			HeartbeatInterval:  100 * time.Millisecond,
			DataDir:            cfg.DataDir,
			SnapshotThreshold:  100, // Default threshold for log compaction
		}
		r, err := raft.NewRaft(raftCfg, state, log, s.client, raftSM, logger)
		if err != nil {
			w.Close()
			sm.Close()
			return nil, fmt.Errorf("initializing Raft: %w", err)
		}
		s.raft = r
		s.transport.SetRaftHandler(r)
	} else {
		// Recover standalone state by replaying WAL
		if err := s.recover(); err != nil {
			w.Close()
			sm.Close()
			return nil, fmt.Errorf("recovering from WAL: %w", err)
		}
	}

	return s, nil
}

// Start begins serving requests.
func (s *Server) Start() error {
	s.logger.Info("starting Concord server",
		zap.String("nodeID", s.config.NodeID),
		zap.String("address", s.config.Address),
		zap.String("groupID", s.groupName),
		zap.Bool("standalone", s.standalone),
	)

	if !s.standalone {
		s.raft.Start()
		// Refresh shard map initially and start background refresher loop
		s.refreshShardMap()
		go s.runShardMapRefresher()
	}

	return s.transport.Start()
}

// Stop gracefully shuts down the server.
func (s *Server) Stop() error {
	s.logger.Info("stopping Concord server")
	close(s.stopCh)

	s.transport.Stop()

	if !s.standalone {
		s.raft.Stop()
	}

	if err := s.wal.Close(); err != nil {
		s.logger.Error("error closing WAL", zap.Error(err))
	}

	if err := s.store.Close(); err != nil {
		s.logger.Error("error closing store", zap.Error(err))
	}

	return nil
}

// Address returns the server's actual listening address.
func (s *Server) Address() string {
	return s.transport.Address()
}

// recover replays the WAL to restore state machine state after a crash/restart.
func (s *Server) recover() error {
	entries, err := s.wal.ReadAll()
	if err != nil {
		return fmt.Errorf("reading WAL: %w", err)
	}

	if len(entries) == 0 {
		s.logger.Info("no WAL entries to recover")
		return nil
	}

	s.logger.Info("recovering from WAL",
		zap.Int("entries", len(entries)),
	)

	for _, entry := range entries {
		if entry.Type != wal.EntryTypeCommand {
			continue
		}

		cmd, err := store.DecodeCommand(entry.Data)
		if err != nil {
			return fmt.Errorf("decoding command: %w", err)
		}

		if err := s.store.Apply(cmd); err != nil {
			return fmt.Errorf("applying command: %w", err)
		}
	}

	return nil
}

// runShardMapRefresher periodically pulls ShardMap config from the coordinators.
func (s *Server) runShardMapRefresher() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.refreshShardMap()
		}
	}
}

// refreshShardMap fetches the latest ShardMap.
func (s *Server) refreshShardMap() {
	if s.groupName == "coordinator" {
		val, found, err := s.store.Get([]byte("__shard_map__"))
		if err == nil && found {
			sMap, err := shard.DeserializeShardMap(val)
			if err == nil {
				s.muShard.Lock()
				s.shardMap = sMap
				s.muShard.Unlock()
			}
		}
		return
	}

	for _, coordAddr := range s.coordinators {
		conn, err := grpc.Dial(coordAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		client := kvpb.NewKVServiceClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		resp, err := client.Get(ctx, &kvpb.GetRequest{Key: []byte("__shard_map__")})
		cancel()
		_ = conn.Close()

		if err == nil && resp.Found {
			sMap, err := shard.DeserializeShardMap(resp.Value)
			if err == nil {
				s.muShard.Lock()
				s.shardMap = sMap
				s.muShard.Unlock()
				break
			}
		}
	}
}

// updateShardMap handles caching of the active ShardMap.
func (s *Server) updateShardMap(data []byte) {
	sMap, err := shard.DeserializeShardMap(data)
	if err == nil {
		s.muShard.Lock()
		s.shardMap = sMap
		s.muShard.Unlock()
	}
}

// --- KVHandler Interface Implementation ---

var lastIndex uint64 // For standalone fallback mode

// HandlePut writes a key-value pair.
func (s *Server) HandlePut(ctx context.Context, key, value []byte) error {
	// Exclude coordinator and internal keys from sharding ownership check
	if s.groupName != "coordinator" && !bytes.HasPrefix(key, []byte("__")) {
		shardID := shard.ShardID(key)
		s.muShard.RLock()
		sMap := s.shardMap
		s.muShard.RUnlock()

		if sMap != nil {
			ownerGroup := sMap.Shards[shardID]
			if ownerGroup != s.groupName {
				return errors.New("wrong shard")
			}
		}
	}

	cmd := &store.Command{
		Type:  store.CommandPut,
		Key:   key,
		Value: value,
	}

	if s.standalone {
		s.mu.Lock()
		defer s.mu.Unlock()
		lastIndex++
		entry := wal.Entry{
			Index: lastIndex,
			Type:  wal.EntryTypeCommand,
			Data:  store.EncodeCommand(cmd),
		}
		if err := s.wal.Append(entry); err != nil {
			return err
		}
		return s.store.Apply(cmd)
	}

	return s.raft.Propose(ctx, store.EncodeCommand(cmd))
}

// HandleGet reads a key value from the Badger store.
func (s *Server) HandleGet(ctx context.Context, key []byte) ([]byte, bool, error) {
	if s.groupName != "coordinator" && !bytes.HasPrefix(key, []byte("__")) {
		shardID := shard.ShardID(key)
		s.muShard.RLock()
		sMap := s.shardMap
		s.muShard.RUnlock()

		if sMap != nil {
			ownerGroup := sMap.Shards[shardID]
			if ownerGroup != s.groupName {
				return nil, false, errors.New("wrong shard")
			}
		}
	}

	// Dynamic shard export endpoint logic
	if bytes.HasPrefix(key, []byte("__export_shard_")) {
		if !s.IsLeader() {
			return nil, false, errors.New("not leader")
		}
		var shardID uint32
		_, err := fmt.Sscanf(string(key), "__export_shard_%d__", &shardID)
		if err == nil {
			data, err := s.store.ExportShard(shardID)
			if err != nil {
				return nil, false, err
			}
			return data, true, nil
		}
	}

	return s.store.Get(key)
}

// HandleDelete deletes a key from the store.
func (s *Server) HandleDelete(ctx context.Context, key []byte) error {
	if s.groupName != "coordinator" && !bytes.HasPrefix(key, []byte("__")) {
		shardID := shard.ShardID(key)
		s.muShard.RLock()
		sMap := s.shardMap
		s.muShard.RUnlock()

		if sMap != nil {
			ownerGroup := sMap.Shards[shardID]
			if ownerGroup != s.groupName {
				return errors.New("wrong shard")
			}
		}
	}

	cmd := &store.Command{
		Type: store.CommandDelete,
		Key:  key,
	}

	if s.standalone {
		s.mu.Lock()
		defer s.mu.Unlock()
		lastIndex++
		entry := wal.Entry{
			Index: lastIndex,
			Type:  wal.EntryTypeCommand,
			Data:  store.EncodeCommand(cmd),
		}
		if err := s.wal.Append(entry); err != nil {
			return err
		}
		return s.store.Apply(cmd)
	}

	return s.raft.Propose(ctx, store.EncodeCommand(cmd))
}

// LeaderHint returns the current leader address.
func (s *Server) LeaderHint() string {
	if s.standalone {
		return s.config.Address
	}
	leaderID := s.raft.LeaderID()
	if leaderID == s.config.NodeID {
		return s.config.Address
	}
	addr, ok := s.config.Peers[leaderID]
	if ok {
		return addr
	}
	return ""
}

// IsLeader returns true if the current node is the leader.
func (s *Server) IsLeader() bool {
	if s.standalone {
		return true
	}
	return s.raft.IsLeader()
}

// --- Raft StateMachine wrapper for Server ---

type serverRaftSM struct {
	server *Server
	store  store.StateMachine
}

func (s *serverRaftSM) Apply(entry raft.LogEntry) error {
	if entry.Type == raft.EntryConfigChange {
		return nil
	}

	cmd, err := store.DecodeCommand(entry.Data)
	if err != nil {
		return err
	}

	// Intercept shard import command
	if bytes.HasPrefix(cmd.Key, []byte("__import_shard_")) {
		return s.store.(*store.BadgerStore).ImportShard(cmd.Value)
	}

	// Intercept shard delete command
	if bytes.HasPrefix(cmd.Key, []byte("__delete_shard_")) {
		var shardID uint32
		_, err := fmt.Sscanf(string(cmd.Key), "__delete_shard_%d__", &shardID)
		if err == nil {
			return s.server.store.DeleteShard(shardID)
		}
	}

	// Intercept shard map updates
	if bytes.Equal(cmd.Key, []byte("__shard_map__")) {
		s.server.updateShardMap(cmd.Value)
	}

	return s.store.Apply(cmd)
}

func (s *serverRaftSM) Snapshot() (io.ReadCloser, error) {
	return s.store.Snapshot()
}

func (s *serverRaftSM) Restore(reader io.ReadCloser) error {
	return s.store.Restore(reader)
}
