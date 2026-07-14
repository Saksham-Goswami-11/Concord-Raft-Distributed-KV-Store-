package integration

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/sakshamgoswami/concord/internal/client"
	"github.com/sakshamgoswami/concord/internal/server"
	"github.com/sakshamgoswami/concord/internal/shard"
	kvpb "github.com/sakshamgoswami/concord/proto/kvpb"
)

func getFreePort(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

func waitForLeader(t *testing.T, srvs []*server.Server) *server.Server {
	t.Helper()
	for i := 0; i < 50; i++ {
		for _, s := range srvs {
			if s.IsLeader() {
				return s
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("timeout waiting for leader in group")
	return nil
}

func TestSharding_E2E(t *testing.T) {
	cfgZap := zap.NewDevelopmentConfig()
	cfgZap.Level = zap.NewAtomicLevelAt(zap.DebugLevel)
	logger, _ := cfgZap.Build()

	// 1. Allocate dynamic ports for 9 nodes
	coordPorts := []string{getFreePort(t), getFreePort(t), getFreePort(t)}
	g1Ports := []string{getFreePort(t), getFreePort(t), getFreePort(t)}
	g2Ports := []string{getFreePort(t), getFreePort(t), getFreePort(t)}

	cPeers := map[string]string{
		"c1": coordPorts[0],
		"c2": coordPorts[1],
		"c3": coordPorts[2],
	}
	g1Peers := map[string]string{
		"g1n1": g1Ports[0],
		"g1n2": g1Ports[1],
		"g1n3": g1Ports[2],
	}
	g2Peers := map[string]string{
		"g2n1": g2Ports[0],
		"g2n2": g2Ports[1],
		"g2n3": g2Ports[2],
	}

	// 2. Start Coordinator group (3 nodes)
	var coords []*server.Server
	for id, addr := range cPeers {
		cfg := server.Config{
			NodeID:  id,
			Address: addr,
			DataDir: t.TempDir(),
			Peers:   copyPeersWithout(cPeers, id),
			GroupID: "coordinator",
		}
		srv, err := server.New(cfg, logger)
		require.NoError(t, err)
		require.NoError(t, srv.Start())
		coords = append(coords, srv)
	}
	t.Cleanup(func() {
		for _, s := range coords {
			_ = s.Stop()
		}
	})

	// 3. Start Group 1 (3 nodes)
	var group1 []*server.Server
	for id, addr := range g1Peers {
		cfg := server.Config{
			NodeID:       id,
			Address:      addr,
			DataDir:      t.TempDir(),
			Peers:        copyPeersWithout(g1Peers, id),
			GroupID:      "group-1",
			Coordinators: coordPorts,
		}
		srv, err := server.New(cfg, logger)
		require.NoError(t, err)
		require.NoError(t, srv.Start())
		group1 = append(group1, srv)
	}
	t.Cleanup(func() {
		for _, s := range group1 {
			_ = s.Stop()
		}
	})

	// 4. Start Group 2 (3 nodes)
	var group2 []*server.Server
	for id, addr := range g2Peers {
		cfg := server.Config{
			NodeID:       id,
			Address:      addr,
			DataDir:      t.TempDir(),
			Peers:        copyPeersWithout(g2Peers, id),
			GroupID:      "group-2",
			Coordinators: coordPorts,
		}
		srv, err := server.New(cfg, logger)
		require.NoError(t, err)
		require.NoError(t, srv.Start())
		group2 = append(group2, srv)
	}
	t.Cleanup(func() {
		for _, s := range group2 {
			_ = s.Stop()
		}
	})

	// 5. Wait for all groups to elect leaders
	t.Log("Waiting for coordinators leader...")
	cLeader := waitForLeader(t, coords)
	t.Log("Waiting for group-1 leader...")
	g1Leader := waitForLeader(t, group1)
	t.Log("Waiting for group-2 leader...")
	g2Leader := waitForLeader(t, group2)

	// 6. Bootstrap ShardMap on the coordinator
	sMap := shard.NewShardMap()
	sMap.Epoch = 1
	sMap.Groups["group-1"] = g1Ports
	sMap.Groups["group-2"] = g2Ports

	// Shards 0-511 owned by group-1, 512-1023 owned by group-2
	for i := 0; i < 512; i++ {
		sMap.Shards[i] = "group-1"
	}
	for i := 512; i < 1024; i++ {
		sMap.Shards[i] = "group-2"
	}

	mapBytes, err := sMap.Serialize()
	require.NoError(t, err)

	// Connect to coordinator leader and initialize ShardMap
	conn, err := grpc.Dial(cLeader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	cClient := kvpb.NewKVServiceClient(conn)
	
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	resp, err := cClient.Put(ctx, &kvpb.PutRequest{Key: []byte("__shard_map__"), Value: mapBytes})
	cancel()
	require.NoError(t, err)
	require.True(t, resp.Success)

	// 7. Find two keys hashing to group-1 and group-2 respectively
	var key1, key2 []byte
	for i := 0; i < 1000; i++ {
		k := []byte(fmt.Sprintf("key-%d", i))
		shardID := shard.ShardID(k)
		if shardID < 512 && key1 == nil {
			key1 = k
		} else if shardID >= 512 && key2 == nil {
			key2 = k
		}
		if key1 != nil && key2 != nil {
			break
		}
	}
	require.NotNil(t, key1)
	require.NotNil(t, key2)

	// Wait for storage nodes to load and sync the shard map
	require.Eventually(t, func() bool {
		connTemp, err := grpc.Dial(g1Leader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return false
		}
		defer connTemp.Close()
		cTemp := kvpb.NewKVServiceClient(connTemp)
		ctxT, cancelT := context.WithTimeout(context.Background(), time.Second)
		defer cancelT()
		respT, err := cTemp.Get(ctxT, &kvpb.GetRequest{Key: key2})
		return err == nil && respT.Error == "wrong shard"
	}, 5*time.Second, 100*time.Millisecond, "storage nodes failed to sync ShardMap")

	// 8. Start Client
	cl, err := client.New(coordPorts)
	require.NoError(t, err)
	defer cl.Close()

	// 9. Write key1 and key2 via client
	t.Logf("Writing key1 (%s, shard %d) and key2 (%s, shard %d)", string(key1), shard.ShardID(key1), string(key2), shard.ShardID(key2))
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	err = cl.Put(ctx, key1, []byte("val1"))
	cancel()
	require.NoError(t, err)

	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	err = cl.Put(ctx, key2, []byte("val2"))
	cancel()
	require.NoError(t, err)

	// 10. Read key1 and key2 via client
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	val1, found, err := cl.Get(ctx, key1)
	cancel()
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, []byte("val1"), val1)

	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	val2, found, err := cl.Get(ctx, key2)
	cancel()
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, []byte("val2"), val2)

	// 11. Connect directly to group-1 leader and verify isolation
	conn1, err := grpc.Dial(g1Leader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn1.Close()
	c1Client := kvpb.NewKVServiceClient(conn1)

	// Direct Get on owned key (key1)
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	respGet, err := c1Client.Get(ctx, &kvpb.GetRequest{Key: key1})
	cancel()
	require.NoError(t, err)
	assert.Empty(t, respGet.Error)
	assert.Equal(t, []byte("val1"), respGet.Value)

	// Direct Get on non-owned key (key2) -> should return wrong shard
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	respGet2, err := c1Client.Get(ctx, &kvpb.GetRequest{Key: key2})
	cancel()
	require.NoError(t, err)
	assert.Equal(t, "wrong shard", respGet2.Error)

	// 12. Migrate Shard containing key1 from group-1 to group-2
	shardID1 := shard.ShardID(key1)
	t.Logf("Migrating Shard %d containing key1 from group-1 to group-2...", shardID1)
	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	err = shard.MigrateShard(ctx, shardID1, g1Ports, g2Ports, coordPorts)
	cancel()
	require.NoError(t, err)

	// 13. Verify client can STILL get key1 (client routing auto-refreshed!)
	var val1Migrated []byte
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		var found bool
		var err error
		val1Migrated, found, err = cl.Get(ctx, key1)
		return err == nil && found && string(val1Migrated) == "val1"
	}, 5*time.Second, 100*time.Millisecond, "client failed to read migrated key1")

	// 14. Verify direct lookup on group-2 leader now succeeds for key1
	conn2, err := grpc.Dial(g2Leader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn2.Close()
	c2Client := kvpb.NewKVServiceClient(conn2)

	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	respGetMigrated, err := c2Client.Get(ctx, &kvpb.GetRequest{Key: key1})
	cancel()
	require.NoError(t, err)
	assert.Empty(t, respGetMigrated.Error)
	assert.Equal(t, []byte("val1"), respGetMigrated.Value)

	// Verify direct lookup on group-1 leader now returns wrong shard for key1
	ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
	respGetOld, err := c1Client.Get(ctx, &kvpb.GetRequest{Key: key1})
	cancel()
	require.NoError(t, err)
	assert.Equal(t, "wrong shard", respGetOld.Error)
}

func copyPeersWithout(peers map[string]string, self string) map[string]string {
	res := make(map[string]string)
	for k, v := range peers {
		if k != self {
			res[k] = v
		}
	}
	return res
}
