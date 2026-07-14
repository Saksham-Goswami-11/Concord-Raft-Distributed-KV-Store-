// Package transport provides the gRPC transport layer for inter-node Raft
// communication and client-facing KV operations.
package transport

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	kvpb "github.com/sakshamgoswami/concord/proto/kvpb"
	raftpb "github.com/sakshamgoswami/concord/proto/raftpb"
)

// KVHandler defines the interface that the server layer must implement
// to handle client KV requests.
type KVHandler interface {
	HandlePut(ctx context.Context, key, value []byte) error
	HandleGet(ctx context.Context, key []byte) ([]byte, bool, error)
	HandleDelete(ctx context.Context, key []byte) error
	// LeaderHint returns the address of the current leader, or empty string.
	LeaderHint() string
	// IsLeader returns true if this node is the current leader.
	IsLeader() bool
}

// RaftHandler defines the interface for handling incoming Raft RPCs.
type RaftHandler interface {
	HandleRequestVote(ctx context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error)
	HandleAppendEntries(ctx context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error)
	HandleInstallSnapshot(ctx context.Context, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error)
}

// Server is the gRPC server that handles both client KV requests and
// inter-node Raft RPCs.
type Server struct {
	kvpb.UnimplementedKVServiceServer
	raftpb.UnimplementedRaftServiceServer

	mu         sync.RWMutex
	grpcServer *grpc.Server
	listener   net.Listener
	logger     *zap.Logger
	address    string

	kvHandler   KVHandler
	raftHandler RaftHandler
}

// NewServer creates a new gRPC transport server.
func NewServer(address string, logger *zap.Logger) *Server {
	s := &Server{
		address: address,
		logger:  logger,
	}
	return s
}

// SetKVHandler sets the handler for client KV operations.
func (s *Server) SetKVHandler(h KVHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kvHandler = h
}

// SetRaftHandler sets the handler for Raft RPCs.
func (s *Server) SetRaftHandler(h RaftHandler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.raftHandler = h
}

// Start begins listening and serving gRPC requests.
func (s *Server) Start() error {
	lis, err := net.Listen("tcp", s.address)
	if err != nil {
		return fmt.Errorf("listening on %s: %w", s.address, err)
	}
	s.listener = lis

	s.grpcServer = grpc.NewServer()
	kvpb.RegisterKVServiceServer(s.grpcServer, s)
	raftpb.RegisterRaftServiceServer(s.grpcServer, s)
	reflection.Register(s.grpcServer)

	s.logger.Info("gRPC server starting", zap.String("address", s.address))

	go func() {
		if err := s.grpcServer.Serve(lis); err != nil {
			s.logger.Error("gRPC server error", zap.Error(err))
		}
	}()

	return nil
}

// Stop gracefully stops the gRPC server.
func (s *Server) Stop() {
	if s.grpcServer != nil {
		s.grpcServer.GracefulStop()
	}
}

// Address returns the actual listening address (useful when port is 0).
func (s *Server) Address() string {
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.address
}

// --- KV Service Implementation ---

// Put handles a client Put request.
func (s *Server) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	s.mu.RLock()
	handler := s.kvHandler
	s.mu.RUnlock()

	if handler == nil {
		return &kvpb.PutResponse{
			Success: false,
			Error:   "server not ready",
		}, nil
	}

	if !handler.IsLeader() {
		return &kvpb.PutResponse{
			Success:    false,
			Error:      "not leader",
			LeaderHint: handler.LeaderHint(),
		}, nil
	}

	if err := handler.HandlePut(ctx, req.Key, req.Value); err != nil {
		return &kvpb.PutResponse{
			Success: false,
			Error:   err.Error(),
		}, nil
	}

	return &kvpb.PutResponse{Success: true}, nil
}

// Get handles a client Get request.
func (s *Server) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	s.mu.RLock()
	handler := s.kvHandler
	s.mu.RUnlock()

	if handler == nil {
		return &kvpb.GetResponse{
			Error: "server not ready",
		}, nil
	}

	// In Phase 0, reads go directly to the store.
	// In Phase 2+, reads go through ReadIndex for linearizability.
	val, found, err := handler.HandleGet(ctx, req.Key)
	if err != nil {
		return &kvpb.GetResponse{
			Error:      err.Error(),
			LeaderHint: handler.LeaderHint(),
		}, nil
	}

	return &kvpb.GetResponse{
		Value: val,
		Found: found,
	}, nil
}

// Delete handles a client Delete request.
func (s *Server) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	s.mu.RLock()
	handler := s.kvHandler
	s.mu.RUnlock()

	if handler == nil {
		return &kvpb.DeleteResponse{
			Success: false,
			Error:   "server not ready",
		}, nil
	}

	if !handler.IsLeader() {
		return &kvpb.DeleteResponse{
			Success:    false,
			Error:      "not leader",
			LeaderHint: handler.LeaderHint(),
		}, nil
	}

	if err := handler.HandleDelete(ctx, req.Key); err != nil {
		return &kvpb.DeleteResponse{
			Success: false,
			Error:   err.Error(),
		}, nil
	}

	return &kvpb.DeleteResponse{Success: true}, nil
}

// --- Raft Service Implementation ---

// RequestVote handles a RequestVote RPC from a candidate.
func (s *Server) RequestVote(ctx context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	s.mu.RLock()
	handler := s.raftHandler
	s.mu.RUnlock()

	if handler == nil {
		return &raftpb.RequestVoteResponse{}, fmt.Errorf("raft handler not ready")
	}
	return handler.HandleRequestVote(ctx, req)
}

// AppendEntries handles an AppendEntries RPC from the leader.
func (s *Server) AppendEntries(ctx context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	s.mu.RLock()
	handler := s.raftHandler
	s.mu.RUnlock()

	if handler == nil {
		return &raftpb.AppendEntriesResponse{}, fmt.Errorf("raft handler not ready")
	}
	return handler.HandleAppendEntries(ctx, req)
}

// InstallSnapshot handles streaming snapshot chunks from the leader.
func (s *Server) InstallSnapshot(stream raftpb.RaftService_InstallSnapshotServer) error {
	s.mu.RLock()
	handler := s.raftHandler
	s.mu.RUnlock()

	if handler == nil {
		return fmt.Errorf("raft handler not ready")
	}

	var lastReq *raftpb.InstallSnapshotRequest
	var fullData []byte
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		lastReq = req
		fullData = append(fullData, req.Data...)
		if req.Done {
			break
		}
	}

	if lastReq != nil {
		// Replace chunk data with full accumulated data
		lastReq.Data = fullData
		resp, err := handler.HandleInstallSnapshot(stream.Context(), lastReq)
		if err != nil {
			return err
		}
		return stream.SendAndClose(resp)
	}

	return stream.SendAndClose(&raftpb.InstallSnapshotResponse{})
}
