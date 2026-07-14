# RaftKV Architecture & Design

This document provides a high-level overview of the internal architecture of RaftKV, a distributed key-value store built on top of the Raft consensus algorithm.

## System Components

RaftKV is modularized into several core components:

1. **State Machine (BadgerDB)**:
   - Located in `internal/store`.
   - The underlying key-value store is backed by BadgerDB, an embeddable, fast, and highly-optimized key-value database written in Go.
   - It only applies writes that have been committed by the Raft consensus module.

2. **Raft Consensus Module**:
   - Located in `internal/raft`.
   - Manages leader election, log replication, safety, and cluster membership changes.
   - Nodes transition between `Follower`, `Candidate`, and `Leader` states.

3. **Write-Ahead Log (WAL)**:
   - Located in `internal/wal`.
   - A durable log implementation where every Raft log entry is persisted before being acknowledged.
   - Supports log truncation when snapshots are taken to prevent unbounded disk usage.

4. **Transport Layer**:
   - Located in `internal/transport`.
   - Built on top of gRPC.
   - Implements `AppendEntries`, `RequestVote`, and `InstallSnapshot` RPCs.

5. **Sharding System**:
   - Located in `internal/shard`.
   - Keys are partitioned across multiple independent Raft replica groups.
   - A coordinator group manages the shard metadata (shard-to-group mapping) and routes client requests.

## Data Flow: Write Operation (PUT)

1. **Client Request**: A client sends a `PUT /key` request.
2. **Routing**: The client queries the coordinator for the shard map and routes the request to the leader of the corresponding Raft group.
3. **Log Append**: The Leader appends the command to its local WAL.
4. **Replication**: The Leader sends `AppendEntries` RPCs to all followers.
5. **Acknowledgment**: Followers append the log to their WAL and return success.
6. **Commit**: Once a majority (Quorum) has acknowledged the entry, the leader marks it as committed.
7. **Apply**: The leader applies the committed log entry to its BadgerDB state machine.
8. **Response**: The leader replies to the client.

## Data Flow: Read Operation (GET)

RaftKV implements linearizable reads by ensuring the leader is still the valid leader before serving a read.

1. **Read Request**: Client requests a `GET /key` from the leader.
2. **Heartbeat Check**: The leader sends a round of heartbeats to ensure it hasn't been partitioned and deposed.
3. **State Machine Query**: Once a majority of heartbeats return successfully, the leader reads the value from BadgerDB.
4. **Response**: The value is returned to the client.

## Failure Handling

- **Leader Crash**: Followers will notice missing heartbeats (after a randomized `ElectionTimeout`), become Candidates, and elect a new Leader.
- **Network Partitions**: A partition can cause the cluster to split. The partition with the majority of nodes will continue to operate. The minority partition will not be able to achieve a quorum for writes, preventing split-brain scenarios.
- **Node Catch-up**: If a node falls behind significantly (e.g., after being down for an extended period), the leader will send it an `InstallSnapshot` RPC to quickly bring its state machine up to date, followed by missing log entries.
