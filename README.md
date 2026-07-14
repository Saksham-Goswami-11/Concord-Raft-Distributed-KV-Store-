# Concord

**A distributed, fault-tolerant key-value store built from scratch in Go, implementing the Raft consensus algorithm.**

Concord replicates data across clusters of nodes, tolerates leader crashes and network partitions without losing committed writes, and shards data across independent Raft groups for horizontal scale — all implemented from first principles, without a consensus library.

<!-- Optional: drop an asciinema/GIF link here once recorded -->
<!-- ![demo](./docs/demo.gif) -->

---

## Why this exists

Most backend projects don't force you to reason about the two hardest problems in distributed systems: agreeing on state when nodes fail, and staying correct when the network itself is unreliable. Concord is my answer to that gap — a from-scratch implementation of Raft, tested against simulated crashes and network partitions, not just the happy path.

## Features

- **Raft consensus, implemented from scratch** — leader election, log replication, and safety guarantees per the [Raft paper](https://raft.github.io/raft.pdf), no consensus library used
- **Fault tolerance** — a cluster survives minority node failures and re-elects a leader in ~1s, with zero loss of committed writes
- **Dynamic cluster membership** — add or remove nodes from a running cluster with no downtime
- **Log compaction & snapshotting** — bounded disk usage and fast recovery for long-running clusters, including full `InstallSnapshot` transfer for followers that fall behind a log truncation point
- **Horizontal sharding** — keyspace partitioned across independent Raft groups, coordinated by a dedicated metadata/shard-map group, with live shard migration between groups
- **Chaos-tested** — automated tests kill nodes and partition the network mid-workload and assert the cluster recovers with no committed data lost

## Architecture

```
                     ┌───────────────────────┐
                     │     Client Library      │
                     │ (routes by key → shard)  │
                     └───────────┬───────────┘
                                 │ gRPC
        ┌────────────────────────┼────────────────────────┐
        ▼                        ▼                         ▼
 ┌───────────────┐       ┌───────────────┐         ┌───────────────┐
 │  Shard Group 1 │       │  Shard Group 2 │         │  Coordinator   │
 │  (Raft group)  │       │  (Raft group)  │         │  (shard map,   │
 │ ┌───┐┌───┐┌───┐│       │ ┌───┐┌───┐┌───┐│         │  Raft group)   │
 │ │ L ││ F ││ F ││       │ │ L ││ F ││ F ││         │ ┌───┐┌───┐┌───┐│
 │ └───┘└───┘└───┘│       │ └───┘└───┘└───┘│         │ │ L ││ F ││ F ││
 └───────────────┘       └───────────────┘         │ └───┘└───┘└───┘│
                                                     └───────────────┘
```

Each shard group is an independent Raft cluster replicating its own log and owning a slice of the keyspace. A coordinator group (itself Raft-replicated) tracks which shard owns which key range; clients consult it to route requests to the correct group's current leader.

**A single write, end to end:**
1. Client sends `Put` to any node in the owning shard group.
2. Non-leader nodes redirect to the current leader.
3. Leader appends the entry to its local log (uncommitted).
4. Leader replicates to followers via `AppendEntries`.
5. Once a majority have durably persisted the entry, it's marked **committed** and applied to the state machine.
6. Client receives success; followers apply the entry on their next heartbeat.

## Getting started

### Prerequisites
- Go 1.22+
- `protoc` (if regenerating protobuf code)
- [`grpcurl`](https://github.com/fullstorydev/grpcurl) (optional, for manually poking at a running node)

### Run a local 3-node cluster

```bash
git clone https://github.com/<your-username>/concord.git
cd concord

# starts node-1, node-2, node-3 on localhost, forming a single Raft group
./scripts/run-cluster.sh
```

### Write and read a key

```bash
grpcurl -plaintext -import-path ./proto -proto kv.proto \
  -d '{"key": "hello", "value": "world"}' \
  localhost:50051 raftkv.kv.KVService/Put

grpcurl -plaintext -import-path ./proto -proto kv.proto \
  -d '{"key": "hello"}' \
  localhost:50051 raftkv.kv.KVService/Get
```

### Kill the leader and watch it recover

```bash
./scripts/kill-leader.sh
# watch node logs — a new leader is elected within ~1s, writes resume
```

## Testing

```bash
# Raft correctness: elections, replication, membership changes, snapshotting
go test ./test/integration/... -v

# Chaos: random node kills and simulated network partitions mid-workload
go test ./test/chaos/... -v

# Throughput/latency benchmarks
go test ./test/benchmark/... -bench=. -benchmem
```

**Current results** (Apple M5, 3-node cluster, single-key writes):

| Configuration | Latency (ns/op) | Notes |
|---|---|---|
| Standalone (no replication) | ~3.75 ms | Baseline, no consensus overhead |
| Single Raft group (3 nodes) | ~10.96 ms | Cost of majority replication round-trip |
| Sharded (2 groups) | ~12.2 ms | Per-write latency similar; throughput scales with concurrent writes across groups (see benchmark details) |

## What's been tested

- ✅ Single leader elected per term, across repeated elections
- ✅ Leader re-election on crash, with writes resuming afterward
- ✅ No quorum → cluster correctly refuses writes rather than risking split-brain
- ✅ Adding/removing nodes from a live cluster, including removing the current leader
- ✅ Log replication continues correctly across leader failure
- ✅ Network partition: minority partition halts, majority continues, state reconciles on heal
- ✅ Snapshotting and log compaction under sustained write load
- ✅ A follower that misses a log truncation point catches up via full snapshot install, not log replay
- ✅ Cross-shard key migration between live shard groups

## Design decisions & tradeoffs

See [`docs/DESIGN.md`](./docs/DESIGN.md) for the full write-up, including:
- The consistency model actually implemented (and what was explicitly scoped out)
- Why range-based sharding was chosen over consistent hashing
- What broke during chaos testing and how it was diagnosed and fixed
- What I'd change at 10x/100x scale

## Non-goals

Concord deliberately does not implement:
- Byzantine fault tolerance (Raft assumes crash-fail nodes, not malicious ones)
- A SQL layer or query planner
- Distributed transactions across shards (tracked as a stretch goal)

These are called out explicitly rather than silently ignored — see the design doc for reasoning.

## Project structure

```
concord/
├── raft/            # Raft core: elections, log replication, snapshotting
├── server/          # gRPC server, node lifecycle
├── transport/        # gRPC client/server plumbing for Raft RPCs
├── sharding/         # Shard map, coordinator group, migration logic
├── proto/            # Protobuf definitions (raft.proto, kv.proto)
├── test/
│   ├── integration/  # Election, replication, membership, snapshot tests
│   ├── chaos/        # Simulated node kills and network partitions
│   └── benchmark/     # Throughput/latency benchmarks
└── docs/
    └── DESIGN.md      # Full design doc and tradeoff writeup
```

## References

- Ongaro & Ousterhout, [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) — the Raft paper this project implements
- [The Raft site](https://raft.github.io/) — visualizations of the algorithm
- [`etcd-io/raft`](https://github.com/etcd-io/raft) — a production-grade reference implementation, consulted after building the first pass independently

## License

MIT