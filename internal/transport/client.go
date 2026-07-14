package transport

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	raftpb "github.com/sakshamgoswami/concord/proto/raftpb"
)

const (
	// defaultDialTimeout is the timeout for establishing gRPC connections.
	defaultDialTimeout = 5 * time.Second

	// defaultRPCTimeout is the timeout for individual RPC calls.
	defaultRPCTimeout = 2 * time.Second
)

var (
	muFilter        sync.RWMutex
	partitionFilter = make(map[string]map[string]bool)
)

// SetPartitionFilter configures whether communication between src and dst is blocked.
func SetPartitionFilter(src, dst string, blocked bool) {
	muFilter.Lock()
	defer muFilter.Unlock()
	if partitionFilter[src] == nil {
		partitionFilter[src] = make(map[string]bool)
	}
	partitionFilter[src][dst] = blocked
}

// IsBlocked returns true if communication from src to dst is currently blocked.
func IsBlocked(src, dst string) bool {
	muFilter.RLock()
	defer muFilter.RUnlock()
	if partitionFilter[src] == nil {
		return false
	}
	return partitionFilter[src][dst]
}

// ClearPartitionFilters clears all active partitions.
func ClearPartitionFilters() {
	muFilter.Lock()
	defer muFilter.Unlock()
	partitionFilter = make(map[string]map[string]bool)
}

// Client manages gRPC connections to peer Raft nodes.
type Client struct {
	mu        sync.RWMutex
	conns     map[string]*grpc.ClientConn // peerID -> connection
	logger    *zap.Logger
	localAddr string
}

// NewClient creates a new transport client for inter-node communication.
func NewClient(logger *zap.Logger) *Client {
	return &Client{
		conns:  make(map[string]*grpc.ClientConn),
		logger: logger,
	}
}

// SetLocalAddress sets the local server's listening address.
func (c *Client) SetLocalAddress(addr string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.localAddr = addr
}

// isBlocked returns true if sending to the target address is blocked.
func (c *Client) isBlocked(targetAddr string) bool {
	c.mu.RLock()
	local := c.localAddr
	c.mu.RUnlock()
	if local == "" {
		return false
	}
	return IsBlocked(local, targetAddr)
}

// getConn returns an existing connection or creates a new one.
func (c *Client) getConn(address string) (*grpc.ClientConn, error) {
	if c.isBlocked(address) {
		return nil, fmt.Errorf("network partition active: %s is partitioned from %s", c.localAddr, address)
	}

	c.mu.RLock()
	conn, ok := c.conns[address]
	c.mu.RUnlock()
	if ok {
		return conn, nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	// Double-check after acquiring write lock
	if conn, ok := c.conns[address]; ok {
		return conn, nil
	}

	conn, err := grpc.DialContext(context.Background(), address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("dialing %s: %w", address, err)
	}

	c.conns[address] = conn
	c.logger.Debug("connected to peer", zap.String("address", address))
	return conn, nil
}

// SendRequestVote sends a RequestVote RPC to a peer.
func (c *Client) SendRequestVote(address string, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	if c.isBlocked(address) {
		return nil, fmt.Errorf("network partition active: %s is partitioned from %s", c.localAddr, address)
	}

	conn, err := c.getConn(address)
	if err != nil {
		return nil, err
	}

	client := raftpb.NewRaftServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), defaultRPCTimeout)
	defer cancel()

	resp, err := client.RequestVote(ctx, req)
	if err != nil {
		c.evictConn(address, conn)
	}
	return resp, err
}

// SendAppendEntries sends an AppendEntries RPC to a peer.
func (c *Client) SendAppendEntries(address string, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	if c.isBlocked(address) {
		return nil, fmt.Errorf("network partition active: %s is partitioned from %s", c.localAddr, address)
	}

	conn, err := c.getConn(address)
	if err != nil {
		return nil, err
	}

	client := raftpb.NewRaftServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), defaultRPCTimeout)
	defer cancel()

	resp, err := client.AppendEntries(ctx, req)
	if err != nil {
		c.evictConn(address, conn)
	}
	return resp, err
}

// evictConn removes a broken connection from the cache.
func (c *Client) evictConn(address string, conn *grpc.ClientConn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.conns[address]; ok && existing == conn {
		delete(c.conns, address)
		_ = conn.Close()
	}
}

// SendInstallSnapshot sends a snapshot to a peer via streaming in 64KB chunks.
func (c *Client) SendInstallSnapshot(address string, req *raftpb.InstallSnapshotRequest) (*raftpb.InstallSnapshotResponse, error) {
	if c.isBlocked(address) {
		return nil, fmt.Errorf("network partition active: %s is partitioned from %s", c.localAddr, address)
	}

	conn, err := c.getConn(address)
	if err != nil {
		return nil, err
	}

	client := raftpb.NewRaftServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second) // Snapshots can be large
	defer cancel()

	stream, err := client.InstallSnapshot(ctx)
	if err != nil {
		return nil, fmt.Errorf("opening install snapshot stream: %w", err)
	}

	const chunkSize = 64 * 1024
	data := req.Data
	var offset uint64

	for {
		chunkEnd := int(offset) + chunkSize
		done := false
		if chunkEnd >= len(data) {
			chunkEnd = len(data)
			done = true
		}

		chunkReq := &raftpb.InstallSnapshotRequest{
			Term:              req.Term,
			LeaderId:          req.LeaderId,
			LastIncludedIndex: req.LastIncludedIndex,
			LastIncludedTerm:  req.LastIncludedTerm,
			Offset:            offset,
			Data:              data[offset:chunkEnd],
			Done:              done,
		}

		if err := stream.Send(chunkReq); err != nil {
			return nil, fmt.Errorf("sending snapshot chunk at offset %d: %w", offset, err)
		}

		if done {
			break
		}
		offset = uint64(chunkEnd)
	}

	return stream.CloseAndRecv()
}

// Close closes all connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var firstErr error
	for addr, conn := range c.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("closing connection to %s: %w", addr, err)
		}
	}
	c.conns = make(map[string]*grpc.ClientConn)
	return firstErr
}
