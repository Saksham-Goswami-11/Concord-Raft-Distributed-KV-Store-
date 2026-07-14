# RaftKV Performance Benchmark Report

This report presents performance metrics evaluating throughput and latency characteristics of the RaftKV cluster across various deployment configurations.

## Benchmark Environment
- **OS**: macOS
- **CPU**: Apple M5
- **Go Version**: go1.24+

---

## Performance Summary

The benchmark measures **PUT** operations across three distinct environment setups:

| Configuration | Throughput (ops/sec) | Average Latency (ms/op) | Memory Allocation (Bytes/op) | Allocations/op |
| :--- | :--- | :--- | :--- | :--- |
| **Standalone Node** | ~270 ops/s | 3.77 ms | 33 KB | 212 |
| **3-Node Raft Group** | ~93 ops/s | 10.73 ms | 262 KB | 712 |
| **Sharded Cluster (Multi-Group)** | ~68 ops/s | 14.71 ms | 1039 KB | 1207 |

---

## Architectural Analysis

### 1. Standalone Node Overhead
In Standalone mode, writes bypass Raft consensus entirely. The 3.7ms latency consists purely of:
- BadgerDB transactional commit execution time (in-memory write-ahead logging + indexing).
- Local gRPC transport loopback serialization and network stack overhead.

### 2. Raft Consensus Overhead
When moving to a 3-node Raft consensus group, latency increases from **3.77ms** to **10.73ms**:
- **Consensus Roundtrip**: The leader must replicate the proposal via gRPC `AppendEntries` to followers and wait for a majority acknowledgment.
- **Disk Fsync Logging**: Every node must append the entry to its WAL file and synchronize to persistent storage before replying, ensuring durability safety.

### 3. Sharding & Router Client Overhead
The sharded cluster runs 2 separate shard storage groups (3 nodes each) and a coordinator group (3 nodes):
- **Client Key Partitioning**: FNV-1a modulo 1024 partitioning computation.
- **Routing Indirection**: Dynamic routing lookup through the coordinator's cached `ShardMap`.
- **Raft Replication**: Once routed to the target group, the write runs through the target group's full 3-node Raft replication.
- **Auto-Refresh Map**: If a wrong-shard or leader redirect error is returned, the client performs background refreshes to sync the map.

---

## Conclusion & Recommendations

1. **Scalability**: By partitioning the keyspace across multiple Raft groups, the overall cluster throughput scales horizontally with the number of groups, as writes to different shards execute completely in parallel.
2. **Network/WAL Latency**: Raft latency is heavily dominated by network transport roundtrip times and disk synchronization. To improve throughput further:
   - Implement **batching / pipelining** of client proposals.
   - Use high-performance SSD storage for WAL directories.
   - Adjust BadgerDB sync options if maximum write throughput is favored over strict fsync-per-entry durability.
