package benchmark

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/sakshamgoswami/concord/internal/client"
	"github.com/sakshamgoswami/concord/internal/server"
	"github.com/sakshamgoswami/concord/internal/shard"
	kvpb "github.com/sakshamgoswami/concord/proto/kvpb"
)

func getFreePort(b *testing.B) string {
	b.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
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

func waitForLeader(b *testing.B, srvs []*server.Server) *server.Server {
	b.Helper()
	for i := 0; i < 50; i++ {
		for _, s := range srvs {
			if s.IsLeader() {
				return s
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	b.Fatal("timeout waiting for leader")
	return nil
}

func BenchmarkPut_Standalone(b *testing.B) {
	logger := zap.NewNop()
	tmp := b.TempDir()

	cfg := server.Config{
		NodeID:  "standalone",
		Address: "127.0.0.1:0",
		DataDir: tmp,
	}

	srv, err := server.New(cfg, logger)
	if err != nil {
		b.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		b.Fatal(err)
	}
	defer srv.Stop()

	conn, err := grpc.Dial(srv.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	kvCli := kvpb.NewKVServiceClient(conn)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := kvCli.Put(ctx, &kvpb.PutRequest{
			Key:   []byte(fmt.Sprintf("key-%d", i)),
			Value: []byte("val"),
		})
		cancel()
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPut_RaftGroup(b *testing.B) {
	logger := zap.NewNop()
	ports := []string{getFreePort(b), getFreePort(b), getFreePort(b)}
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
			DataDir: b.TempDir(),
			Peers:   copyPeersWithout(peers, id),
			GroupID: "group-1",
		}
		srv, err := server.New(cfg, logger)
		if err != nil {
			b.Fatal(err)
		}
		if err := srv.Start(); err != nil {
			b.Fatal(err)
		}
		srvs = append(srvs, srv)
	}
	defer func() {
		for _, s := range srvs {
			_ = s.Stop()
		}
	}()

	leader := waitForLeader(b, srvs)

	conn, err := grpc.Dial(leader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	kvCli := kvpb.NewKVServiceClient(conn)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := kvCli.Put(ctx, &kvpb.PutRequest{
			Key:   []byte(fmt.Sprintf("key-%d", i)),
			Value: []byte("val"),
		})
		cancel()
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPut_Sharded(b *testing.B) {
	logger := zap.NewNop()

	coordPorts := []string{getFreePort(b), getFreePort(b), getFreePort(b)}
	cPeers := map[string]string{"c1": coordPorts[0], "c2": coordPorts[1], "c3": coordPorts[2]}

	var coords []*server.Server
	for id, addr := range cPeers {
		cfg := server.Config{
			NodeID:  id,
			Address: addr,
			DataDir: b.TempDir(),
			Peers:   copyPeersWithout(cPeers, id),
			GroupID: "coordinator",
		}
		srv, err := server.New(cfg, logger)
		if err != nil {
			b.Fatal(err)
		}
		if err := srv.Start(); err != nil {
			b.Fatal(err)
		}
		coords = append(coords, srv)
	}
	defer func() {
		for _, s := range coords {
			_ = s.Stop()
		}
	}()

	g1Ports := []string{getFreePort(b), getFreePort(b), getFreePort(b)}
	g1Peers := map[string]string{"g1n1": g1Ports[0], "g1n2": g1Ports[1], "g1n3": g1Ports[2]}
	var group1 []*server.Server
	for id, addr := range g1Peers {
		cfg := server.Config{
			NodeID:       id,
			Address:      addr,
			DataDir:      b.TempDir(),
			Peers:        copyPeersWithout(g1Peers, id),
			GroupID:      "group-1",
			Coordinators: coordPorts,
		}
		srv, err := server.New(cfg, logger)
		if err != nil {
			b.Fatal(err)
		}
		if err := srv.Start(); err != nil {
			b.Fatal(err)
		}
		group1 = append(group1, srv)
	}
	defer func() {
		for _, s := range group1 {
			_ = s.Stop()
		}
	}()

	g2Ports := []string{getFreePort(b), getFreePort(b), getFreePort(b)}
	g2Peers := map[string]string{"g2n1": g2Ports[0], "g2n2": g2Ports[1], "g2n3": g2Ports[2]}
	var group2 []*server.Server
	for id, addr := range g2Peers {
		cfg := server.Config{
			NodeID:       id,
			Address:      addr,
			DataDir:      b.TempDir(),
			Peers:        copyPeersWithout(g2Peers, id),
			GroupID:      "group-2",
			Coordinators: coordPorts,
		}
		srv, err := server.New(cfg, logger)
		if err != nil {
			b.Fatal(err)
		}
		if err := srv.Start(); err != nil {
			b.Fatal(err)
		}
		group2 = append(group2, srv)
	}
	defer func() {
		for _, s := range group2 {
			_ = s.Stop()
		}
	}()

	cLeader := waitForLeader(b, coords)
	_ = waitForLeader(b, group1)
	_ = waitForLeader(b, group2)

	sMap := shard.NewShardMap()
	sMap.Epoch = 1
	sMap.Groups["group-1"] = g1Ports
	sMap.Groups["group-2"] = g2Ports
	for i := 0; i < 512; i++ {
		sMap.Shards[i] = "group-1"
	}
	for i := 512; i < 1024; i++ {
		sMap.Shards[i] = "group-2"
	}
	mapBytes, err := sMap.Serialize()
	if err != nil {
		b.Fatal(err)
	}

	conn, err := grpc.Dial(cLeader.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	cClient := kvpb.NewKVServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = cClient.Put(ctx, &kvpb.PutRequest{Key: []byte("__shard_map__"), Value: mapBytes})
	cancel()
	if err != nil {
		b.Fatal(err)
	}

	time.Sleep(1 * time.Second)

	cl, err := client.New(coordPorts)
	if err != nil {
		b.Fatal(err)
	}
	defer cl.Close()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = cl.Put(ctx, []byte(fmt.Sprintf("key-%d", i)), []byte("val"))
		cancel()
		if err != nil {
			b.Fatal(err)
		}
	}
}
