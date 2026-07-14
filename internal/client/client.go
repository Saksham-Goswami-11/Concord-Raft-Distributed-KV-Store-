package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/sakshamgoswami/concord/internal/shard"
	kvpb "github.com/sakshamgoswami/concord/proto/kvpb"
)

var (
	ErrNoLeader    = errors.New("client: no leader found for group")
	ErrWrongShard  = errors.New("client: wrong shard group assignment")
	ErrGroupClosed = errors.New("client: group nodes unreachable")
)

// Client is a routing-aware client library for Concord.
type Client struct {
	mu           sync.RWMutex
	coordinators []string                 // Coordinator address list
	shardMap     *shard.ShardMap          // Cached shard routing table
	groupLeaders map[string]string        // GroupID -> Cached Leader Address
	conns        map[string]*grpc.ClientConn // Cache of active connections (Address -> Conn)
}

// New creates a new Concord sharded client.
func New(coordinators []string) (*Client, error) {
	c := &Client{
		coordinators: coordinators,
		groupLeaders: make(map[string]string),
		conns:        make(map[string]*grpc.ClientConn),
	}

	if err := c.refreshShardMap(); err != nil {
		return nil, fmt.Errorf("initial shard map fetch failed: %w", err)
	}

	return c, nil
}

// Close closes all open gRPC connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, conn := range c.conns {
		_ = conn.Close()
	}
	c.conns = make(map[string]*grpc.ClientConn)
	return nil
}

// Get gets a value for the key.
func (c *Client) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	for attempt := 0; attempt < 5; attempt++ {
		groupName, leaderAddr, peers, err := c.route(key)
		if err != nil {
			return nil, false, err
		}

		resp, err := c.sendGet(ctx, leaderAddr, peers, groupName, key)
		if err != nil {
			// Refresh shard map if we hit a wrong shard or node connection issue
			if errors.Is(err, ErrWrongShard) {
				_ = c.refreshShardMap()
				continue
			}
			time.Sleep(100 * time.Millisecond)
			continue
		}

		return resp.Value, resp.Found, nil
	}
	return nil, false, errors.New("client: failed after 5 retries")
}

// Put writes a key-value pair.
func (c *Client) Put(ctx context.Context, key, value []byte) error {
	for attempt := 0; attempt < 5; attempt++ {
		groupName, leaderAddr, peers, err := c.route(key)
		if err != nil {
			return err
		}

		err = c.sendPut(ctx, leaderAddr, peers, groupName, key, value)
		if err != nil {
			if errors.Is(err, ErrWrongShard) {
				_ = c.refreshShardMap()
				continue
			}
			time.Sleep(100 * time.Millisecond)
			continue
		}

		return nil
	}
	return errors.New("client: failed after 5 retries")
}

// Delete deletes a key.
func (c *Client) Delete(ctx context.Context, key []byte) error {
	for attempt := 0; attempt < 5; attempt++ {
		groupName, leaderAddr, peers, err := c.route(key)
		if err != nil {
			return err
		}

		err = c.sendDelete(ctx, leaderAddr, peers, groupName, key)
		if err != nil {
			if errors.Is(err, ErrWrongShard) {
				_ = c.refreshShardMap()
				continue
			}
			time.Sleep(100 * time.Millisecond)
			continue
		}

		return nil
	}
	return errors.New("client: failed after 5 retries")
}

// route resolves a key to its responsible GroupID, current Leader Address, and list of peers.
func (c *Client) route(key []byte) (string, string, []string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.shardMap == nil {
		return "", "", nil, errors.New("client: shard map not initialized")
	}

	shardID := shard.ShardID(key)
	groupName := c.shardMap.Shards[shardID]
	if groupName == "" {
		return "", "", nil, fmt.Errorf("client: shard %d has no group assigned", shardID)
	}

	peers, ok := c.shardMap.Groups[groupName]
	if !ok || len(peers) == 0 {
		return "", "", nil, fmt.Errorf("client: group %s has no nodes", groupName)
	}

	leader := c.groupLeaders[groupName]
	if leader == "" {
		leader = peers[0] // Fallback to first peer if no cached leader
	}

	return groupName, leader, peers, nil
}

// getConn returns a cached gRPC connection or establishes a new one.
// Must be called with lock held or handled externally.
func (c *Client) getConn(addr string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if conn, ok := c.conns[addr]; ok {
		return conn, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return nil, err
	}

	c.conns[addr] = conn
	return conn, nil
}

// refreshShardMap pulls the latest routing table from the coordinator group.
func (c *Client) refreshShardMap() error {
	var lastErr error

	for _, coordAddr := range c.coordinators {
		conn, err := c.getConn(coordAddr)
		if err != nil {
			lastErr = err
			continue
		}

		client := kvpb.NewKVServiceClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		resp, err := client.Get(ctx, &kvpb.GetRequest{Key: []byte("__shard_map__")})
		cancel()

		if err != nil {
			lastErr = err
			continue
		}

		if !resp.Found {
			lastErr = errors.New("client: __shard_map__ key not found on coordinator")
			continue
		}

		sMap, err := shard.DeserializeShardMap(resp.Value)
		if err != nil {
			lastErr = err
			continue
		}

		c.mu.Lock()
		c.shardMap = sMap
		c.mu.Unlock()
		return nil
	}

	if lastErr != nil {
		return lastErr
	}
	return errors.New("client: coordinator group unreachable")
}

func (c *Client) sendGet(ctx context.Context, leaderAddr string, peers []string, groupName string, key []byte) (*kvpb.GetResponse, error) {
	// 1. Try leader first
	conn, err := c.getConn(leaderAddr)
	if err == nil {
		resp, err := kvpb.NewKVServiceClient(conn).Get(ctx, &kvpb.GetRequest{Key: key})
		if err == nil {
			if resp.Error == "wrong shard" {
				return nil, ErrWrongShard
			}
			if resp.Error == "not leader" {
				c.mu.Lock()
				c.groupLeaders[groupName] = resp.LeaderHint
				c.mu.Unlock()
				return nil, errors.New("not leader")
			}
			return resp, nil
		}
	}

	// 2. Fallback: query other peers in the group to find the leader
	for _, peer := range peers {
		if peer == leaderAddr {
			continue
		}
		conn, err := c.getConn(peer)
		if err != nil {
			continue
		}
		resp, err := kvpb.NewKVServiceClient(conn).Get(ctx, &kvpb.GetRequest{Key: key})
		if err == nil {
			if resp.Error == "wrong shard" {
				return nil, ErrWrongShard
			}
			if resp.Error == "not leader" && resp.LeaderHint != "" {
				c.mu.Lock()
				c.groupLeaders[groupName] = resp.LeaderHint
				c.mu.Unlock()
			}
			return nil, errors.New("contacted follower; retry with leader hint")
		}
	}

	return nil, ErrGroupClosed
}

func (c *Client) sendPut(ctx context.Context, leaderAddr string, peers []string, groupName string, key, value []byte) error {
	conn, err := c.getConn(leaderAddr)
	if err == nil {
		resp, err := kvpb.NewKVServiceClient(conn).Put(ctx, &kvpb.PutRequest{Key: key, Value: value})
		if err == nil {
			if resp.Error == "wrong shard" {
				return ErrWrongShard
			}
			if resp.Error == "not leader" {
				c.mu.Lock()
				c.groupLeaders[groupName] = resp.LeaderHint
				c.mu.Unlock()
				return errors.New("not leader")
			}
			return nil
		}
	}

	for _, peer := range peers {
		if peer == leaderAddr {
			continue
		}
		conn, err := c.getConn(peer)
		if err != nil {
			continue
		}
		resp, err := kvpb.NewKVServiceClient(conn).Put(ctx, &kvpb.PutRequest{Key: key, Value: value})
		if err == nil {
			if resp.Error == "wrong shard" {
				return ErrWrongShard
			}
			if resp.Error == "not leader" && resp.LeaderHint != "" {
				c.mu.Lock()
				c.groupLeaders[groupName] = resp.LeaderHint
				c.mu.Unlock()
			}
			return errors.New("contacted follower")
		}
	}

	return ErrGroupClosed
}

func (c *Client) sendDelete(ctx context.Context, leaderAddr string, peers []string, groupName string, key []byte) error {
	conn, err := c.getConn(leaderAddr)
	if err == nil {
		resp, err := kvpb.NewKVServiceClient(conn).Delete(ctx, &kvpb.DeleteRequest{Key: key})
		if err == nil {
			if resp.Error == "wrong shard" {
				return ErrWrongShard
			}
			if resp.Error == "not leader" {
				c.mu.Lock()
				c.groupLeaders[groupName] = resp.LeaderHint
				c.mu.Unlock()
				return errors.New("not leader")
			}
			return nil
		}
	}

	for _, peer := range peers {
		if peer == leaderAddr {
			continue
		}
		conn, err := c.getConn(peer)
		if err != nil {
			continue
		}
		resp, err := kvpb.NewKVServiceClient(conn).Delete(ctx, &kvpb.DeleteRequest{Key: key})
		if err == nil {
			if resp.Error == "wrong shard" {
				return ErrWrongShard
			}
			if resp.Error == "not leader" && resp.LeaderHint != "" {
				c.mu.Lock()
				c.groupLeaders[groupName] = resp.LeaderHint
				c.mu.Unlock()
			}
			return errors.New("contacted follower")
		}
	}

	return ErrGroupClosed
}
