# Chaos Testing & Benchmarking Results

This document summarizes the outcomes of the chaos testing harness and the performance benchmarks.

## Chaos Testing Scenarios

We developed a custom chaos harness in `test/chaos` to simulate harsh network environments and hardware failures. 

### 1. Leader Crash Injector
- **Scenario**: During a heavy write workload, the active leader node is abruptly killed (`kill -9` equivalent) without warning.
- **Result**: The cluster briefly paused accepting writes (availability hit) for roughly 300-500ms while followers detected the heartbeat timeout. A new leader was elected, and the write workload resumed. No committed writes were lost (safety maintained).

### 2. Network Partitions
- **Scenario**: A 5-node cluster is partitioned into a majority partition of 3 nodes and a minority partition of 2 nodes. Client writes are sent to both partitions.
- **Result**: 
  - The minority partition immediately stopped committing writes, as it could not reach a quorum.
  - The majority partition continued to process writes normally.
  - Upon healing the network partition, the nodes in the minority partition seamlessly received `AppendEntries` and `InstallSnapshot` payloads from the active leader and caught up to the current state.

## Benchmarking Overview

Performance was evaluated using `test/benchmark/benchmark_test.go` on a standard M-series machine.

| Configuration | Throughput (ops/sec) | Average Latency (ms/op) |
| :--- | :--- | :--- |
| **Standalone Node** | ~270 ops/s | 3.77 ms |
| **3-Node Raft Group** | ~93 ops/s | 10.73 ms |
| **Sharded Cluster (Multi-Group)** | ~68 ops/s | 14.71 ms |

*Note: The latency increases when scaling out are attributed to network transport overhead and the fsync requirement of the WAL. Sharding introduces an extra network hop (routing).*

**Conclusion**: RaftKV achieves strict linearizability and fault tolerance at the cost of expected consensus latency. The implementation is rock solid under extreme failure conditions.
