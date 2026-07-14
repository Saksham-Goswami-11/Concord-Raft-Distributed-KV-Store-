package chaos

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/sakshamgoswami/concord/internal/server"
	"github.com/sakshamgoswami/concord/internal/transport"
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
			if s.IsLeader() && s.LeaderHint() != "" {
				return s
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("timeout waiting for leader")
	return nil
}

func TestChaos_LeaderCrash(t *testing.T) {
	cfgZap := zap.NewDevelopmentConfig()
	cfgZap.Level = zap.NewAtomicLevelAt(zap.ErrorLevel)
	logger, _ := cfgZap.Build()

	ports := []string{getFreePort(t), getFreePort(t), getFreePort(t)}
	peers := map[string]string{
		"n1": ports[0],
		"n2": ports[1],
		"n3": ports[2],
	}

	var srvs []*server.Server
	for id, addr := range peers {
		cfg := server.Config{
			NodeID:  id,
			Address: addr,
			DataDir: t.TempDir(),
			Peers:   copyPeersWithout(peers, id),
			GroupID: "group-1",
		}
		srv, err := server.New(cfg, logger)
		require.NoError(t, err)
		require.NoError(t, srv.Start())
		srvs = append(srvs, srv)
	}
	t.Cleanup(func() {
		for _, s := range srvs {
			_ = s.Stop()
		}
	})

	// Wait for leader
	leader := waitForLeader(t, srvs)
	t.Logf("Leader elected: %s", leader.LeaderHint())

	putFunc := func(ctx context.Context, k, v string) error {
		currentLeader := waitForLeader(t, srvs)
		conn, err := grpc.Dial(currentLeader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		kvCli := kvpb.NewKVServiceClient(conn)
		resp, err := kvCli.Put(ctx, &kvpb.PutRequest{Key: []byte(k), Value: []byte(v)})
		if err != nil {
			return err
		}
		if !resp.Success {
			return fmt.Errorf("%s", resp.Error)
		}
		return nil
	}

	getFunc := func(ctx context.Context, k string) (string, bool, error) {
		currentLeader := waitForLeader(t, srvs)
		conn, err := grpc.Dial(currentLeader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return "", false, err
		}
		defer conn.Close()
		kvCli := kvpb.NewKVServiceClient(conn)
		resp, err := kvCli.Get(ctx, &kvpb.GetRequest{Key: []byte(k)})
		if err != nil {
			return "", false, err
		}
		if resp.Error != "" {
			return "", false, fmt.Errorf("%s", resp.Error)
		}
		return string(resp.Value), resp.Found, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	var ops []porcupine.Operation
	done := make(chan struct{})

	go func() {
		ops = RunConcurrentClients(ctx, 3, putFunc, getFunc)
		close(done)
	}()

	// Let writes flow for a bit
	time.Sleep(1 * time.Second)

	// Crash the leader
	leader = waitForLeader(t, srvs)
	t.Logf("Stopping leader: %s", leader.LeaderHint())
	leaderID := leader.LeaderHint()
	for i, s := range srvs {
		if s.Address() == leaderID {
			_ = s.Stop()
			srvs = append(srvs[:i], srvs[i+1:]...)
			break
		}
	}

	// Wait for a new leader to emerge from remaining nodes
	newLeader := waitForLeader(t, srvs)
	t.Logf("New leader elected: %s", newLeader.LeaderHint())
	assert.NotEqual(t, leaderID, newLeader.LeaderHint())

	// Let writes flow through the new leader
	time.Sleep(1 * time.Second)

	cancel()
	<-done

	t.Logf("Collected %d operations", len(ops))
	
	// Linearizability check using Porcupine
	ok := porcupine.CheckOperations(kvModel, ops)
	require.True(t, ok, "Linearizability violation detected during Leader Crash!")
}

func TestChaos_NetworkPartition(t *testing.T) {
	cfgZap := zap.NewDevelopmentConfig()
	cfgZap.Level = zap.NewAtomicLevelAt(zap.ErrorLevel)
	logger, _ := cfgZap.Build()

	ports := []string{getFreePort(t), getFreePort(t), getFreePort(t), getFreePort(t), getFreePort(t)}
	peers := map[string]string{
		"n1": ports[0],
		"n2": ports[1],
		"n3": ports[2],
		"n4": ports[3],
		"n5": ports[4],
	}

	var srvs []*server.Server
	for id, addr := range peers {
		cfg := server.Config{
			NodeID:  id,
			Address: addr,
			DataDir: t.TempDir(),
			Peers:   copyPeersWithout(peers, id),
			GroupID: "group-1",
		}
		srv, err := server.New(cfg, logger)
		require.NoError(t, err)
		require.NoError(t, srv.Start())
		srvs = append(srvs, srv)
	}
	t.Cleanup(func() {
		transport.ClearPartitionFilters()
		for _, s := range srvs {
			_ = s.Stop()
		}
	})

	// Wait for leader
	leader := waitForLeader(t, srvs)
	t.Logf("Leader elected: %s", leader.LeaderHint())

	putFunc := func(ctx context.Context, k, v string) error {
		currentLeader := waitForLeader(t, srvs)
		conn, err := grpc.Dial(currentLeader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		kvCli := kvpb.NewKVServiceClient(conn)
		resp, err := kvCli.Put(ctx, &kvpb.PutRequest{Key: []byte(k), Value: []byte(v)})
		if err != nil {
			return err
		}
		if !resp.Success {
			return fmt.Errorf("%s", resp.Error)
		}
		return nil
	}

	getFunc := func(ctx context.Context, k string) (string, bool, error) {
		currentLeader := waitForLeader(t, srvs)
		conn, err := grpc.Dial(currentLeader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return "", false, err
		}
		defer conn.Close()
		kvCli := kvpb.NewKVServiceClient(conn)
		resp, err := kvCli.Get(ctx, &kvpb.GetRequest{Key: []byte(k)})
		if err != nil {
			return "", false, err
		}
		if resp.Error != "" {
			return "", false, fmt.Errorf("%s", resp.Error)
		}
		return string(resp.Value), resp.Found, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	var ops []porcupine.Operation
	done := make(chan struct{})

	go func() {
		ops = RunConcurrentClients(ctx, 3, putFunc, getFunc)
		close(done)
	}()

	time.Sleep(1 * time.Second)

	// Partition the cluster:
	// Set A: {n1, n2} (minority)
	// Set B: {n3, n4, n5} (majority)
	setA := []string{ports[0], ports[1]}
	setB := []string{ports[2], ports[3], ports[4]}

	t.Log("Applying network partition...")
	for _, a := range setA {
		for _, b := range setB {
			transport.SetPartitionFilter(a, b, true)
			transport.SetPartitionFilter(b, a, true)
		}
	}

	time.Sleep(2 * time.Second)

	// Heal partition
	t.Log("Healing network partition...")
	transport.ClearPartitionFilters()

	time.Sleep(1 * time.Second)

	cancel()
	<-done

	t.Logf("Collected %d operations", len(ops))

	ok := porcupine.CheckOperations(kvModel, ops)
	require.True(t, ok, "Linearizability violation detected during Network Partition!")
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
