package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	kvpb "github.com/sakshamgoswami/concord/proto/kvpb"
)

func testServer(t *testing.T) (*Server, string) {
	t.Helper()
	dir := t.TempDir()
	logger := zap.NewNop()

	cfg := Config{
		NodeID:  "test-node",
		Address: ":0", // Random available port
		DataDir: dir,
		Peers:   nil,
	}

	srv, err := New(cfg, logger)
	require.NoError(t, err)

	err = srv.Start()
	require.NoError(t, err)

	// Wait a moment for the server to bind
	time.Sleep(50 * time.Millisecond)

	addr := srv.Address()
	t.Cleanup(func() { srv.Stop() })

	return srv, addr
}

func kvClient(t *testing.T, addr string) kvpb.KVServiceClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	return kvpb.NewKVServiceClient(conn)
}

func TestServer_PutAndGet(t *testing.T) {
	_, addr := testServer(t)
	client := kvClient(t, addr)
	ctx := context.Background()

	// Put
	putResp, err := client.Put(ctx, &kvpb.PutRequest{
		Key:   []byte("hello"),
		Value: []byte("world"),
	})
	require.NoError(t, err)
	assert.True(t, putResp.Success)

	// Get
	getResp, err := client.Get(ctx, &kvpb.GetRequest{
		Key: []byte("hello"),
	})
	require.NoError(t, err)
	assert.True(t, getResp.Found)
	assert.Equal(t, []byte("world"), getResp.Value)
}

func TestServer_GetMissing(t *testing.T) {
	_, addr := testServer(t)
	client := kvClient(t, addr)

	resp, err := client.Get(context.Background(), &kvpb.GetRequest{
		Key: []byte("nonexistent"),
	})
	require.NoError(t, err)
	assert.False(t, resp.Found)
}

func TestServer_Delete(t *testing.T) {
	_, addr := testServer(t)
	client := kvClient(t, addr)
	ctx := context.Background()

	// Put
	_, err := client.Put(ctx, &kvpb.PutRequest{Key: []byte("key"), Value: []byte("val")})
	require.NoError(t, err)

	// Delete
	delResp, err := client.Delete(ctx, &kvpb.DeleteRequest{Key: []byte("key")})
	require.NoError(t, err)
	assert.True(t, delResp.Success)

	// Verify deleted
	getResp, err := client.Get(ctx, &kvpb.GetRequest{Key: []byte("key")})
	require.NoError(t, err)
	assert.False(t, getResp.Found)
}

func TestServer_CrashRecovery(t *testing.T) {
	dir := t.TempDir()
	logger := zap.NewNop()
	ctx := context.Background()

	// First session: write data
	cfg := Config{
		NodeID:  "test-node",
		Address: ":0",
		DataDir: dir,
		Peers:   nil,
	}

	srv1, err := New(cfg, logger)
	require.NoError(t, err)
	require.NoError(t, srv1.Start())
	time.Sleep(50 * time.Millisecond)

	client1 := kvClient(t, srv1.Address())

	// Write 50 keys
	for i := 0; i < 50; i++ {
		key := []byte(fmt.Sprintf("key-%03d", i))
		val := []byte(fmt.Sprintf("value-%03d", i))
		resp, err := client1.Put(ctx, &kvpb.PutRequest{Key: key, Value: val})
		require.NoError(t, err)
		assert.True(t, resp.Success, "put should succeed for key %s", key)
	}

	// "Crash" — stop the server (simulates kill -9)
	require.NoError(t, srv1.Stop())

	// Second session: restart and verify all data is recovered
	srv2, err := New(cfg, logger)
	require.NoError(t, err)
	require.NoError(t, srv2.Start())
	time.Sleep(50 * time.Millisecond)

	client2 := kvClient(t, srv2.Address())

	// Verify all 50 keys survived
	for i := 0; i < 50; i++ {
		key := []byte(fmt.Sprintf("key-%03d", i))
		expectedVal := []byte(fmt.Sprintf("value-%03d", i))
		resp, err := client2.Get(ctx, &kvpb.GetRequest{Key: key})
		require.NoError(t, err)
		assert.True(t, resp.Found, "key %s should exist after recovery", key)
		assert.Equal(t, expectedVal, resp.Value, "value mismatch for key %s after recovery", key)
	}

	require.NoError(t, srv2.Stop())
}

func TestServer_MultipleOperations(t *testing.T) {
	_, addr := testServer(t)
	client := kvClient(t, addr)
	ctx := context.Background()

	// Put → Overwrite → Get (should return new value)
	client.Put(ctx, &kvpb.PutRequest{Key: []byte("k"), Value: []byte("v1")})
	client.Put(ctx, &kvpb.PutRequest{Key: []byte("k"), Value: []byte("v2")})

	resp, err := client.Get(ctx, &kvpb.GetRequest{Key: []byte("k")})
	require.NoError(t, err)
	assert.Equal(t, []byte("v2"), resp.Value)

	// Delete → Get (should not be found)
	client.Delete(ctx, &kvpb.DeleteRequest{Key: []byte("k")})
	resp, err = client.Get(ctx, &kvpb.GetRequest{Key: []byte("k")})
	require.NoError(t, err)
	assert.False(t, resp.Found)
}
