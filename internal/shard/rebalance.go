package shard

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	kvpb "github.com/sakshamgoswami/concord/proto/kvpb"
)

// MigrateShard migrates a shard from the source group to the target group and updates the coordinator.
func MigrateShard(
	ctx context.Context,
	shardID uint32,
	sourceGroupPeers []string,
	targetGroupPeers []string,
	coordinatorPeers []string,
) error {
	// 1. Connect to source group leader to export shard data
	var exportData []byte
	var lastErr error
	for _, peer := range sourceGroupPeers {
		conn, err := grpc.DialContext(ctx, peer,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		if err != nil {
			lastErr = err
			continue
		}
		client := kvpb.NewKVServiceClient(conn)
		
		reqKey := fmt.Sprintf("__export_shard_%d__", shardID)
		resp, err := client.Get(ctx, &kvpb.GetRequest{Key: []byte(reqKey)})
		conn.Close()

		if err == nil {
			if resp.Error == "not leader" && resp.LeaderHint != "" {
				// Retry with leader hint
				conn2, err := grpc.DialContext(ctx, resp.LeaderHint,
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithBlock(),
				)
				if err == nil {
					client2 := kvpb.NewKVServiceClient(conn2)
					resp2, err := client2.Get(ctx, &kvpb.GetRequest{Key: []byte(reqKey)})
					conn2.Close()
					if err == nil && resp2.Found {
						exportData = resp2.Value
						break
					}
				}
			} else if resp.Found {
				exportData = resp.Value
				break
			}
		}
	}

	if len(exportData) == 0 {
		return fmt.Errorf("failed to export shard %d from source group: %v", shardID, lastErr)
	}

	// 2. Connect to target group leader to import shard data
	success := false
	importKey := fmt.Sprintf("__import_shard_%d__", shardID)
	for _, peer := range targetGroupPeers {
		conn, err := grpc.DialContext(ctx, peer,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		if err != nil {
			lastErr = err
			continue
		}
		client := kvpb.NewKVServiceClient(conn)
		resp, err := client.Put(ctx, &kvpb.PutRequest{Key: []byte(importKey), Value: exportData})
		conn.Close()

		if err == nil {
			if resp.Error == "not leader" && resp.LeaderHint != "" {
				conn2, err := grpc.DialContext(ctx, resp.LeaderHint,
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithBlock(),
				)
				if err == nil {
					client2 := kvpb.NewKVServiceClient(conn2)
					resp2, err := client2.Put(ctx, &kvpb.PutRequest{Key: []byte(importKey), Value: exportData})
					conn2.Close()
					if err == nil && resp2.Success {
						success = true
						break
					}
				}
			} else if resp.Success {
				success = true
				break
			}
		}
	}

	if !success {
		return fmt.Errorf("failed to import shard %d into target group: %v", shardID, lastErr)
	}

	// 3. Update ShardMap on the coordinator
	var updated bool
	for _, coord := range coordinatorPeers {
		conn, err := grpc.DialContext(ctx, coord,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		if err != nil {
			lastErr = err
			continue
		}
		client := kvpb.NewKVServiceClient(conn)

		// Get current ShardMap
		resp, err := client.Get(ctx, &kvpb.GetRequest{Key: []byte("__shard_map__")})
		if err != nil || !resp.Found {
			conn.Close()
			continue
		}

		sMap, err := DeserializeShardMap(resp.Value)
		if err != nil {
			conn.Close()
			continue
		}

		// Update ownership and increment epoch
		sMap.Epoch++
		
		// Find target GroupID
		var targetGroupID string
		for gid, peers := range sMap.Groups {
			match := false
			for _, p := range peers {
				for _, tp := range targetGroupPeers {
					if p == tp {
						match = true
						break
					}
				}
				if match {
					break
				}
			}
			if match {
				targetGroupID = gid
				break
			}
		}

		if targetGroupID == "" {
			conn.Close()
			return fmt.Errorf("target group not found in ShardMap")
		}

		sMap.Shards[shardID] = targetGroupID
		newData, err := sMap.Serialize()
		if err != nil {
			conn.Close()
			continue
		}

		// Update on coordinator leader
		putResp, err := client.Put(ctx, &kvpb.PutRequest{Key: []byte("__shard_map__"), Value: newData})
		conn.Close()

		if err == nil {
			if putResp.Error == "not leader" && putResp.LeaderHint != "" {
				conn2, err := grpc.DialContext(ctx, putResp.LeaderHint,
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithBlock(),
				)
				if err == nil {
					client2 := kvpb.NewKVServiceClient(conn2)
					putResp2, err := client2.Put(ctx, &kvpb.PutRequest{Key: []byte("__shard_map__"), Value: newData})
					conn2.Close()
					if err == nil && putResp2.Success {
						updated = true
						break
					}
				}
			} else if putResp.Success {
				updated = true
				break
			}
		}
	}

	if !updated {
		return fmt.Errorf("failed to update ShardMap on coordinator: %v", lastErr)
	}

	// 4. Delete old shard data from source group
	deleteKey := fmt.Sprintf("__delete_shard_%d__", shardID)
	for _, peer := range sourceGroupPeers {
		conn, err := grpc.DialContext(ctx, peer,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		if err != nil {
			continue
		}
		client := kvpb.NewKVServiceClient(conn)
		resp, err := client.Put(ctx, &kvpb.PutRequest{Key: []byte(deleteKey), Value: []byte("delete")})
		conn.Close()

		if err == nil {
			if resp.Error == "not leader" && resp.LeaderHint != "" {
				conn2, err := grpc.DialContext(ctx, resp.LeaderHint,
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithBlock(),
				)
				if err == nil {
					client2 := kvpb.NewKVServiceClient(conn2)
					_, _ = client2.Put(ctx, &kvpb.PutRequest{Key: []byte(deleteKey), Value: []byte("delete")})
					conn2.Close()
				}
			}
			break
		}
	}

	return nil
}
