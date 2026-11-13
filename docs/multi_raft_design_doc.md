# Multi-Raft Architecture Design Doc (`raftkv`)

## 1. Overview / Summary

This document specifies the design and implementation plan for evolving `raftkv` from a single-Raft-group replicated cache into a **Multi-Raft** architecture consisting of **3 Raft groups**, each with **3 replicas** co-located across the same **3 nodes**.

In this topology, every node participates in all 3 Raft groups (one per shard), with leadership balanced so each node leads exactly one group during steady state:
- **Group `shard-0`**: Leader on `raftkv-0`, followers on `raftkv-1`, `raftkv-2`
- **Group `shard-1`**: Leader on `raftkv-1`, followers on `raftkv-2`, `raftkv-0`
- **Group `shard-2`**: Leader on `raftkv-2`, followers on `raftkv-0`, `raftkv-1`

**Why we are building this:**
1. **Eliminate Single-Node Bottleneck:** Distribute `ReadIndex`, proposal serialization, and `ACCESS` batch replication across all 3 nodes instead of funneling 100% of traffic through a single leader.
2. **Reduce Failover Blast Radius:** When a single node crashes, only the 1/3 of the keyspace led by that node experiences a Raft election stall (`5–9s`); the remaining 2/3 of the keyspace already have live leaders on the surviving nodes and continue serving reads/writes uninterrupted.
3. **Preserve Warm Eviction State:** Unlike `ShardedKV` (where a node crash permanently loses 1/3 of cached keys and eviction history), surviving followers in the affected Raft group retain both cached entries and replicated W-TinyLFU popularity counters.
4. **Establish the Foundation for Horizontal Scaling:** Decoupling logical shards (Raft groups) from physical nodes prepares `raftkv` and upstream `github.com/jathurchan/raft` for $N > 3$ clusters where capacity scales linearly with node count.

---

## 2. Background / Context

### Current State
`raftkv` (System A) currently runs a **single Raft group** across 3 Kubernetes pods (`raftkv-0`, `raftkv-1`, `raftkv-2`) backed by `github.com/jathurchan/raft` and a 1,000,000-row PostgreSQL 16 database:
- **Memory & Eviction:** Each node enforces a deterministic 64 MiB accounted cache limit (~102,700 items at 648 B/entry, plus a 4,096-slot circular tombstone ring). In **v2** (`-replicate-access=true`), the leader batches cache hits into 1 s `ACCESS` Raft log entries so all replicas maintain identical W-TinyLFU sketches and SLRU segments.
- **Read/Write Path:** Clients (`pkg/client/cache_client.go`) send all `Get`, `Set`, and `Delete` gRPC requests to the single cluster leader. Followers return `FailedPrecondition` with a `LeaderHint` metadata detail.
- **Comparison Baseline:** `shardedkv` (System B) partitions keys across 3 unreplicated shards using a 256-vnode consistent hash ring (`pkg/hashring/ring.go`).

### Problem Statement
Benchmark results (`README.md`, `docs/improvement_doc.md`) show two structural limitations of single-group `raftkv`:
1. **100% Election Stall on Leader Failure:** Killing the active leader stalls *all* `ReadIndex` and write operations across 100% of the keyspace for `5–9s`, generating ~775 extra PostgreSQL queries during the election window alone.
2. **Single-Leader Concentration:** All client traffic, `ReadIndex` heartbeats, `EvictBatch` proposals, and `ACCESS` log replication pass through one node, leaving the other two nodes' CPU and network egress underutilized for client serving.

Running 3 independent, unshared `raft.Raft` instances per node out-of-the-box with `github.com/jathurchan/raft` is also problematic: it duplicates gRPC peer connections, creates 3 independent WAL/fsync loops contending on the same disk, and spawns redundant tick/election goroutines.

### Related Projects & References
- `docs/design_doc.md` — Original single-group RaftKV design, 648 B memory accounting, and tombstone ring semantics.
- `docs/improvement_doc.md` — v2 replicated `ACCESS` batching design and failover analysis.
- `pkg/hashring/ring.go` — Existing 256-vnode SHA-256 consistent hash ring used by `shardedkv`.
- `github.com/jathurchan/raft` — Upstream Raft consensus library.

---

## 3. Scoping / Goals & Non-Goals

### Goals
- **3-Group / 3-Node Multi-Raft Topology:** Partition the keyspace into 3 logical shards (`shard-0`, `shard-1`, `shard-2`), each backed by a 3-replica Raft group spanning all 3 nodes.
- **Deterministic Key-to-Shard Mapping:** Use `pkg/hashring.Ring` (256 vnodes) to map every key to a `group_id` (`shard-0`, `shard-1`, `shard-2`).
- **Smart Client Routing:** Extend `RaftKVClient` to track per-group leaders, route requests directly to the target group's leader, and update routing tables via `LeaderHint` redirects and `/status` polling.
- **Per-Group Isolation & Fair Memory Budgeting:** Give each Raft group an isolated `cache.Store`, `eviction.Policy`, `raftnode.Applier`, `ReadIndexCoalescer`, `ProposalManager`, and `AccessReplicator`, partitioning the node's 64 MiB memory budget evenly (~21.3 MiB / ~34,233 items per group).
- **Preferred Leadership Balancing:** Assign staggered initial election priorities/timeouts or leadership transfer hints so each node leads 1 group in steady state.
- **Upstream Library Specification:** Define the exact API and architectural changes required in `github.com/jathurchan/raft` (transport multiplexing, unified WAL, shared ticker).

### Non-Goals
- **Dynamic Shard Splitting / Merging or Rebalancing:** The 3-group ring is static (matching `pkg/hashring/ring.go`).
- **Cross-Shard Transactions:** `Get`, `Set`, and `Delete` operate on a single key within a single Raft group; multi-key atomic operations are out of scope.
- **Increasing Total Unique Cluster Capacity Beyond 1x (in 3-Node RF=3):** Because all 3 groups replicate across the same 3 nodes (Replication Factor = 3), total unique cluster cache capacity remains 64 MiB (`3 × 21.3 MiB` per node). Capacity scaling ($>1\times$) requires $N > 3$ nodes and is deferred to future multi-node campaigns.
- **Server-Side Proxy Forwarding:** Clients route directly to the group leader rather than relying on followers to proxy requests internally.

---

## 4. Proposed Design / Architecture

### 4.1 High-Level System Architecture

```mermaid
flowchart TB
    Client["Smart RaftKVClient\n(Consistent Hash Ring: key -> group_id\nPer-Group Leader Cache)"]

    subgraph Node0["Node 0 (raftkv-0) — 64 MiB Total"]
        direction TB
        GRPC0["gRPC Server :9000\n(Routes by req.group_id)"]
        G0_0["shard-0 (LEADER)\nStore: 21.3 MiB"]
        G0_1["shard-1 (Follower)\nStore: 21.3 MiB"]
        G0_2["shard-2 (Follower)\nStore: 21.3 MiB"]
        MUX0["Multiplexed Raft Transport :9001\n+ Shared WAL + Shared Ticker"]
        GRPC0 --> G0_0 & G0_1 & G0_2
        G0_0 & G0_1 & G0_2 --> MUX0
    end

    subgraph Node1["Node 1 (raftkv-1) — 64 MiB Total"]
        direction TB
        GRPC1["gRPC Server :9000"]
        G1_0["shard-0 (Follower)\nStore: 21.3 MiB"]
        G1_1["shard-1 (LEADER)\nStore: 21.3 MiB"]
        G1_2["shard-2 (Follower)\nStore: 21.3 MiB"]
        MUX1["Multiplexed Raft Transport :9001\n+ Shared WAL + Shared Ticker"]
        GRPC1 --> G1_0 & G1_1 & G1_2
        G1_0 & G1_1 & G1_2 --> MUX1
    end

    subgraph Node2["Node 2 (raftkv-2) — 64 MiB Total"]
        direction TB
        GRPC2["gRPC Server :9000"]
        G2_0["shard-0 (Follower)\nStore: 21.3 MiB"]
        G2_1["shard-1 (Follower)\nStore: 21.3 MiB"]
        G2_2["shard-2 (LEADER)\nStore: 21.3 MiB"]
        MUX2["Multiplexed Raft Transport :9001\n+ Shared WAL + Shared Ticker"]
        GRPC2 --> G2_0 & G2_1 & G2_2
        G2_0 & G2_1 & G2_2 --> MUX2
    end

    Client -- "shard-0 ops" --> GRPC0
    Client -- "shard-1 ops" --> GRPC1
    Client -- "shard-2 ops" --> GRPC2
    MUX0 <--> MUX1 <--> MUX2 <--> MUX0
```

### 4.2 Data Flow & Component Interactions

#### Request Lifecycle (Happy Path & Redirect)
1. **Shard Resolution (Client):** `RaftKVClient` computes `groupID := ring.GetShard(key)` using the 256-vnode consistent hash ring initialized with `["shard-0", "shard-1", "shard-2"]`.
2. **Leader Lookup (Client):** Client looks up `leaderAddr := groupLeaders[groupID]` and sends `GetRequest` / `SetRequest` / `DeleteRequest` with `group_id = groupID`.
3. **Server Dispatch:** `GRPCServer` extracts `req.GroupId`, looks up the corresponding `GroupContext` (holding `node`, `coalesce`, `proposer`), and validates `checkLeader(groupID)`.
   - If `req.GroupId` is empty or unknown, return `codes.InvalidArgument`.
   - If the node is not the leader for `groupID`, return `codes.FailedPrecondition` with `LeaderHint{ group_id, leader_id, leader_address }`.
4. **Consensus & State Machine:**
   - **Reads:** `group.coalesce.Read(ctx, key)` performs `ReadIndex` for that group only and records a hit on `group.accessReplicator`.
   - **Writes:** `group.proposer.ProposeSet/Delete(...)` proposes to `group.node`.
   - **Eviction:** When `group.store` crosses 90% of its 21.3 MiB soft limit, `group.proposer` proposes an `EvictBatchCommand` within that group only.

```mermaid
sequenceDiagram
    participant C as RaftKVClient
    participant N1 as Node 1 (shard-0 Follower)
    participant N0 as Node 0 (shard-0 Leader)

    C->>C: groupID = ring.GetShard(key) -> "shard-0"
    C->>N1: Get(key, group_id="shard-0") (stale leader cache)
    N1-->>C: FailedPrecondition + LeaderHint(group_id="shard-0", leader="node-0:9000")
    C->>C: Update groupLeaders["shard-0"] = "node-0:9000"
    C->>N0: Get(key, group_id="shard-0")
    N0->>N0: ReadIndexCoalescer (shard-0)
    N0-->>C: GetResponse(found, value, version)
```

#### Failure & Failover Behavior
- Suppose **Node 0** (`raftkv-0`, leader of `shard-0`) is killed (`kubectl delete pod raftkv-0 --force --grace-period=0`):
  - **`shard-0`:** Enters Raft election between `raftkv-1` and `raftkv-2` (`5–9s` stall on 1/3 of keys). Once elected, the new leader already has the replicated cache entries and W-TinyLFU popularity state.
  - **`shard-1` (`raftkv-1` leader) & `shard-2` (`raftkv-2` leader):** Maintain a 2/3 quorum with **zero election stall** and **zero interruption** to reads/writes on 2/3 of the keyspace.

### 4.3 Data Storage, Schemas, and Wire Protocol

#### Protobuf Schema Changes ([proto/raftkv/v1/raftkv.proto](file:///Users/mathusanm6/Documents/raftkv/proto/raftkv/v1/raftkv.proto))
Add `group_id` to client requests and `LeaderHint`:
```protobuf
message GetRequest {
  string key = 1;
  string group_id = 2;
}

message SetRequest {
  string key = 1;
  string value = 2;
  int64 version = 3;
  string group_id = 4;
}

message DeleteRequest {
  string key = 1;
  int64 version = 2;
  string group_id = 3;
}

message LeaderHint {
  string leader_id = 1;
  string leader_address = 2;
  string group_id = 3;
}
```
*Note:* `RaftCommand` and `SnapshotData` do **not** need `group_id` because each Raft group maintains its own `raft.Raft` instance and `raftnode.Applier` state machine; routing to the right group happens at the Raft transport/WAL layer.

#### Per-Node Disk & Memory Layout
- **Memory Budget (per node):**
  - Total accounted limit: `64 MiB` (`67,108,864` bytes).
  - Per-group accounted limit: `64 MiB / 3` (`22,369,621` bytes), ~`34,233` items for W-TinyLFU (`eviction.NewWTinyLFU(34233)`).
  - Tombstone ring: Keep `4,096` slots per group (or `1,365` slots per group to preserve exact 557,056 B overhead—configurable via `cache.StoreConfig`).
- **Disk Layout (`--data-dir=/data`):**
  - **With Unified WAL (Upstream):** `/data/wal/` (shared segmented WAL tagged by `group_id`) + `/data/snapshots/<group_id>/`.
  - **Interim Fallback (Pre-Upstream):** `/data/<group_id>/` per group.

#### HTTP `/status` Schema ([pkg/server/http_server.go](file:///Users/mathusanm6/Documents/raftkv/pkg/server/http_server.go))
Extend `StatusResponse` to expose per-group status alongside node-wide aggregates so `RaftKVClient.leaderPollLoop()` can discover all 3 group leaders in one HTTP call:
```json
{
  "id": "raftkv-0",
  "total_accounted_bytes": 67108864,
  "entry_count": 102400,
  "groups": {
    "shard-0": { "role": "leader", "term": 4, "leader_id": "raftkv-0", "leader_address": "raftkv-0:9000", "commit_index": 1205, "last_applied": 1205 },
    "shard-1": { "role": "follower", "term": 3, "leader_id": "raftkv-1", "leader_address": "raftkv-1:9000", "commit_index": 980, "last_applied": 980 },
    "shard-2": { "role": "follower", "term": 5, "leader_id": "raftkv-2", "leader_address": "raftkv-2:9000", "commit_index": 1102, "last_applied": 1102 }
  }
}
```
`/readyz` returns `200 OK` once **all** configured groups have a known `LeaderID != ""`.

---

## 5. Upstream Changes Required in `github.com/jathurchan/raft`

Running 3 (or more) Raft groups per node cleanly without resource contention requires the following additions in `github.com/jathurchan/raft`:

### 5.1 Multi-Group Transport Multiplexing
- **Current Limitation:** `raft.NewGRPCNetworkManager` binds a single `raft.Raft` handler to a listening port (`:9001`) and maintains peer connections per manager.
- **Required Change:**
  1. Add `GroupID string` (or `uint64`) to internal Raft RPC protobufs (`AppendEntriesRequest`, `RequestVoteRequest`, `InstallSnapshotRequest`, `ReadIndexRequest`).
  2. Introduce a `MultiGroupNetworkManager` (or `RegisterGroup(groupID string, handler raft.Raft)` on `GRPCNetworkManager`) that shares a single gRPC server and a single `grpc.ClientConn` pool per peer node, demultiplexing incoming RPCs to the target group's `Raft` instance by `GroupID`.
  3. Provide a per-group `NetworkManager` adapter so each `raft.Raft` instance can continue calling `SendAppendEntries(...)` without knowing about multiplexing.

### 5.2 Unified WAL & Group-Fsync Storage Engine
- **Current Limitation:** `storage.NewFileStorageWithOptions` owns a dedicated directory, log file handles, and `SyncOnAppend` fsync calls. Running 3 independent `FileStorage` instances on the same PV causes concurrent `fsync` serialization and I/O thrashing.
- **Required Change:**
  1. Introduce a `SharedWAL` / `MultiGroupStorage` engine backed by a single append-only WAL file (or segmented WAL) where each record carries `(GroupID, Index, Term, Data)`.
  2. Implement **group commit / batched fsync**: coalesce `Append` calls arriving from different Raft groups within a short window (or current batch) into a single `write()` + `fsync()` syscall before acknowledging durability to the respective groups.
  3. Maintain per-group in-memory log index offsets and per-group snapshot directories (`/data/snapshots/<group_id>/`).

### 5.3 Shared Event Loop / Election Ticker
- **Current Limitation:** Each `raft.Raft` instance requires a caller-driven `node.Tick(ctx)` loop (every `raft.NominalTickInterval = 100ms`), plus internal election/heartbeat timers.
- **Required Change:**
  1. Introduce a `MultiRaftEngine` / `TickManager` that registers multiple `raft.Raft` instances and drives them from a **single 100 ms ticker goroutine** (optionally sharded across $K$ worker goroutines bounded by `runtime.GOMAXPROCS(0)`).
  2. Support **initial leader placement / staggered election ticks** (or `TransferLeadership` API) so `shard-0`, `shard-1`, and `shard-2` naturally elect `node-0`, `node-1`, and `node-2` as their respective initial leaders.

---

## 6. Implementation Plan (`raftkv` Changes)

### Component 1: Protocol & Group Registry
- **[MODIFY] [raftkv.proto](file:///Users/mathusanm6/Documents/raftkv/proto/raftkv/v1/raftkv.proto)**: Add `group_id` to `GetRequest`, `SetRequest`, `DeleteRequest`, and `LeaderHint`; regenerate `raftkv.pb.go` and `raftkv_grpc.pb.go`.

### Component 2: Server & Node Wiring
- **[NEW] `pkg/raftnode/group_manager.go`**: Define `GroupContext` (encapsulating `GroupID`, `raft.Raft`, `*cache.Store`, `*raftnode.Applier`, `*raftnode.ReadIndexCoalescer`, `*raftnode.ProposalManager`, `*raftnode.AccessReplicator`, `eviction.Policy`) and `GroupManager` to register, look up, and shut down all 3 groups cleanly.
- **[MODIFY] [grpc_server.go](file:///Users/mathusanm6/Documents/raftkv/pkg/server/grpc_server.go)**: Replace single `node`/`coalesce`/`proposer` fields with `*raftnode.GroupManager`. Route `Get`, `Set`, `Delete` by `req.GroupId` and populate `LeaderHint.GroupId` on non-leader redirects.
- **[MODIFY] [http_server.go](file:///Users/mathusanm6/Documents/raftkv/pkg/server/http_server.go)**: Update `/status`, `/readyz`, `/metrics`, and `/debug/reset-policy` to aggregate/iterate over all groups in `GroupManager`.
- **[MODIFY] [main.go](file:///Users/mathusanm6/Documents/raftkv/cmd/raftkv/main.go)**:
  - Add `--groups` flag (default `"shard-0,shard-1,shard-2"`).
  - Divide memory/item capacity by `len(groups)` (`102700 / 3` items per group).
  - Instantiate 3 `GroupContext`s wired to the upstream `MultiGroupNetworkManager`, `MultiGroupStorage`, and `MultiRaftEngine` (or interim per-group instances if testing before upstream lands).

### Component 3: Smart Client Routing
- **[MODIFY] [cache_client.go](file:///Users/mathusanm6/Documents/raftkv/pkg/client/cache_client.go)**:
  - Embed `*hashring.Ring` initialized with `["shard-0", "shard-1", "shard-2"]` (`DefaultVirtualNodes = 256`).
  - Replace single `leaderAddr string` with `groupLeaders map[string]string`.
  - Update `Get`, `Set`, `Delete` to resolve `groupID := c.ring.GetShard(key)`, set `GroupId: groupID` on the proto request, and route to `groupLeaders[groupID]`.
  - Update `LeaderHint` error handling to update `groupLeaders[hint.GroupId] = hint.LeaderAddress`.
  - Update `leaderPollLoop()` to parse the new `/status` `groups` map and refresh all 3 group leaders.

### Component 4: Deployment & Benchmarks
- **[MODIFY] `deploy/k8s/`**: Update `raftkv` StatefulSet/Pod args if needed for `--groups` and verify PV sizing for unified WAL.

---

## 7. Verification Plan

### Automated Tests
1. **Unit Tests (`pkg/client`, `pkg/server`, `pkg/hashring`):**
   - `go test -v ./pkg/...`
   - Verify `RaftKVClient` routes keys deterministically to `shard-0`, `shard-1`, `shard-2` via `hashring.Ring` and updates `groupLeaders[groupID]` independently on `LeaderHint` redirects.
   - Verify `GRPCServer` rejects unknown/empty `group_id` with `InvalidArgument` and returns group-specific `LeaderHint`.
2. **Multi-Raft Integration Test (`test/cluster_e2e_test.go`):**
   - `go test -v -race ./test/...`
   - Boot a 3-node, 3-group cluster; verify initial leadership distribution (`shard-0` -> node 0, `shard-1` -> node 1, `shard-2` -> node 2).
   - Kill node 0; verify `shard-1` and `shard-2` continue serving reads/writes with **zero errors** while `shard-0` elects a new leader and preserves cached keys + W-TinyLFU state.

### Manual & Benchmark Verification
1. Deploy 3-node Multi-Raft `raftkv` on `kind` (`deploy/k8s/kind`) and inspect `/status` on each pod to confirm 3 active Raft groups with balanced leaders.
2. Run the standard failure trial (`bench/run_trial.py --system a --policy wtinylfu --rate 500 --warmup-sec 1200 --baseline-sec 120 --observe-sec 300`) and compare:
   - Election-window extra PostgreSQL queries (`t = 0–12s`): expected to drop by ~2/3 (~775 -> ~260) since only 1/3 of keys experience an election stall.
   - Post-election excess QPS (`t = 30–300s`) and stale reads (`0 / 0`).
