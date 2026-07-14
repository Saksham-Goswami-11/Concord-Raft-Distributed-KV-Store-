package shard

import (
	"encoding/json"
	"hash/fnv"
)

const NumShards = 1024

// ShardID returns the shard index (0-1023) for the given key.
func ShardID(key []byte) uint32 {
	h := fnv.New32a()
	h.Write(key)
	return h.Sum32() % NumShards
}

// ShardMap represents the routing table for the sharded cluster.
type ShardMap struct {
	Epoch  uint64              `json:"epoch"`
	Groups map[string][]string `json:"groups"` // GroupID -> list of member node addresses
	Shards [NumShards]string   `json:"shards"` // ShardID -> GroupID
}

// NewShardMap creates an empty ShardMap.
func NewShardMap() *ShardMap {
	return &ShardMap{
		Groups: make(map[string][]string),
	}
}

// Serialize encodes the ShardMap into JSON bytes.
func (sm *ShardMap) Serialize() ([]byte, error) {
	return json.Marshal(sm)
}

// DeserializeShardMap decodes JSON bytes into a ShardMap.
func DeserializeShardMap(data []byte) (*ShardMap, error) {
	var sm ShardMap
	if err := json.Unmarshal(data, &sm); err != nil {
		return nil, err
	}
	return &sm, nil
}
