# 01 — System Architecture (`distributed-commit-log` v1)

## 1. System Scope & Architectural Goal

`distributed-commit-log` v1 is a multi-broker distributed commit log and stream broker built on **Java 21** and **Spring Boot**. Its goal is to keep the hot data path fast, predictable, and deterministic over TCP while using Spring Boot for cluster control, administration, and operational observability.

This document defines:
- Cluster topology and broker roles
- Internal process planes and concurrency model
- Metadata ownership, leader epochs, and fencing
- Failure domains and recovery boundaries

Protocol wire shapes, producer/consumer flows, and consumer group coordination are specified in `02-protocol-and-data-flow.md`. On-disk `.log`/`.index` mechanics, Log End Offset (LEO), High Watermark (HW), and In-Sync Replica (ISR) rules are specified in `03-storage-and-replication.md`.

---

## 2. Cluster Topology & Node Roles

A v1 cluster runs `N` broker instances (typically `N = 3`, such as `broker-1`, `broker-2`, and
`broker-3`) sharing a single logical cluster ID. Each broker is a separate Spring Boot process. The
automated 3-broker verification topology is the in-process `InProcessCluster` harness described in
`docs/lld/integration-and-observability.md`; v1 does not ship a Docker Compose topology.

```mermaid
flowchart LR
    subgraph Cluster["distributed-commit-log Cluster (3 Brokers)"]
        B1["Broker 1<br/>Leader: P0<br/>Follower: P1"]
        B2["Broker 2<br/>Leader: P1<br/>Follower: P2"]
        B3["Broker 3<br/>Leader: P2<br/>Follower: P0"]
        CTRL["Active Controller<br/>(Metadata & Epochs)"]
    end

    P["Producers"] -->|TCP Produce / Metadata| B1
    P -->|TCP Produce / Metadata| B2
    C["Consumers & Groups"] -->|TCP Fetch / Group / Offset| B1
    C -->|TCP Fetch / Group / Offset| B3
    B2 -->|ReplicaFetch| B1
    B3 -->|ReplicaFetch| B2
    B1 -->|ReplicaFetch| B3
    CTRL -.->|Metadata & Leader Epoch| B1
    CTRL -.->|Metadata & Leader Epoch| B2
    CTRL -.->|Metadata & Leader Epoch| B3
```

### Symmetric Broker Process
- Every broker runs the same **Java 21 + Spring Boot** artifact configured with a unique `brokerId`, TCP listener address/port, HTTP control/actuator port, and local storage root directory.
- Roles are assigned **per topic-partition** rather than globally across the whole broker:
  - **Partition Leader:** Receives `Produce` writes for the partition, assigns monotonic partition offsets, appends to local log segments, serves consumer `Fetch` reads up to the High Watermark, and serves `ReplicaFetch` requests to followers.
  - **Partition Follower:** Pulls record batches from the partition's current leader via `ReplicaFetch`, appends records locally, and advances its local LEO to stay in sync.

### Cluster Metadata & Active Controller
- One live broker acts as the **Active Controller** for cluster metadata management.
- The controller owns topic definitions, partition-to-broker replica assignments, current partition leaders, monotonic `leaderEpoch` counters, and ISR state transitions.
- Brokers cache the latest cluster metadata snapshot locally and serve `Metadata` responses to producers and consumers so clients can route directly to partition leaders.
- **v1 implementation boundary:** the locked v1 specs do not define a controller-to-broker
  metadata wire protocol. A standalone broker serves its local `ClusterMetadata` snapshot; the
  in-process harness plays the controller role and broadcasts assignments, failover decisions, and
  ISR metadata to its nodes directly. Clients still discover leaders through the normal binary
  `Metadata` API.

---

## 3. Internal Process Planes & Concurrency Model

Each broker divides work across two planes sharing explicit in-memory state and file-backed partition logs.

```mermaid
flowchart TB
    subgraph Broker["Broker Node (Java 21 + Spring Boot)"]
        subgraph DataPlane["TCP Data Plane"]
            TCP["TCP Server & Frame Codec"]
            ROUTER["Request Router<br/>(Produce / Fetch / ReplicaFetch / Group)"]
            GRP["Consumer Group & Offset Coordinator"]
        end

        subgraph ControlPlane["Control & Observability Plane"]
            ADMIN["Spring Boot Admin / Inspection API"]
            ACT["Actuator Health & Metrics"]
            META["Cluster Metadata & Controller State"]
        end

        subgraph Storage["Partition Log Engine"]
            SEG[".log Segments & .index Files"]
            STATE["LEO, HW & ISR State"]
        end
    end

    TCP --> ROUTER
    ROUTER --> STATE
    ROUTER --> GRP
    GRP --> SEG
    STATE --> SEG
    ADMIN --> META
    ADMIN --> STATE
    ACT --> STATE
    ACT --> GRP
    META --> STATE
```

### TCP Data Plane
- Handles long-lived TCP connections from producers, consumers, and peer brokers using length-prefixed binary frames.
- Routes requests by API key without HTTP/JSON overhead on record streams.
- Uses **Java 21** concurrency (virtual threads or NIO selector + bounded worker pools) with bounded per-connection/per-request queues to prevent memory exhaustion under burst load.

### Control & Observability Plane
- Exposes Spring Boot HTTP endpoints for administrative actions (such as topic creation and partition/cluster inspection), `/actuator/health`, and metrics export (Prometheus/Actuator meters).
- Stays isolated from hot-path produce/fetch I/O so metrics scrapes or admin queries do not stall record replication.

### Shared State & Thread Safety Rules
- **Per-Partition Serialization:** Appends and segment rolls on a partition are serialized per partition so offset assignment, `.log` writes, and `.index` updates stay strictly consistent.
- **Snapshot Reads:** Metadata and partition state (leader ID, `leaderEpoch`, ISR set, LEO, HW) expose immutable snapshots or atomic/volatile reads where safe so concurrent readers do not block writers unnecessarily.

---

## 4. Metadata, Leader Epochs & Fencing

When a broker pauses or crashes, stale leaders or delayed network packets can cause split-brain or divergent logs if epochs are not enforced.

```mermaid
sequenceDiagram
    participant C as Controller
    participant OldL as Old Leader (Epoch 1)
    participant NewL as New Leader (Epoch 2)
    participant F as Follower

    C->>NewL: UpdateMetadata(P0, leader=NewL, leaderEpoch=2, ISR=[NewL, F])
    C->>F: UpdateMetadata(P0, leader=NewL, leaderEpoch=2, ISR=[NewL, F])
    F->>NewL: ReplicaFetch(P0, epoch=2, fetchOffset)
    OldL-->>NewL: Stale Produce / ReplicaFetch with leaderEpoch=1
    NewL-->>OldL: Reject (FENCED_LEADER_EPOCH / NOT_LEADER)
```

### Monotonic `leaderEpoch`
- Each partition maintains a monotonically increasing integer `leaderEpoch` (`1, 2, 3, ...`) incremented every time a new leader is elected for that partition.
- Every leader-scoped operation (`Produce`, `ReplicaFetch`, and metadata updates) carries the expected `leaderEpoch`.

### Fencing Stale Leaders & Reconciling Replicas
- **Stale Leader Rejection:** If a broker receives a `Produce` or replication directive with a `leaderEpoch` lower than the current known epoch for that partition, it rejects the request rather than appending conflicting entries.
- **Follower Alignment on Failover:** When a follower switches to a new leader or a broker restarts, it aligns its local log with the leader's committed/epoch boundary—truncating any uncommitted local entries that diverged before the new leader took over—and continues pulling from the valid offset.

---

## 5. Failure Domains & Recovery Boundaries

v1 is designed for local single-host testing, where the in-process 3-broker harness makes broker
crashes, slow disks/networks, and consumer drops deterministic and repeatable.

| Failure Domain | Failure Mode | Blast Radius | v1 Recovery Behavior |
| :--- | :--- | :--- | :--- |
| **Broker Crash** | A broker process or container exits unexpectedly (`RF=3`) | Partitions led by that broker lose their leader temporarily; ISR shrinks by 1 | Controller elects a new leader from the current ISR, increments `leaderEpoch`, and updates metadata. `acks=all` continues when remaining ISR satisfies durability rules. |
| **Slow / Lagging Follower** | Follower falls behind leader LEO beyond `commitlog.replication.replica-lag-time-max-ms` | Affected partition's ISR shrinks; `acks=all` waits only on remaining ISR members | Leader drops the lagging replica from ISR to avoid blocking writes indefinitely; once caught up via `ReplicaFetch`, follower rejoins ISR. |
| **Leader Mismatch / Network Partition** | Client sends request to a non-leader or stale leader | Individual request fails with leader-mismatch or timeout | Client refreshes `Metadata`, targets the current partition leader, and retries (with producer batch sequence deduplication preventing duplicate appends). |
| **Broker Restart & Disk Recovery** | Broker restarts with existing `.log` and `.index` files on disk | Local partition logs on that broker | Startup recovery scans record CRC32 checksums, truncates any incomplete tail bytes from a crash, rebuilds/verifies sparse `.index` entries, rejoins as follower, and catches up. |
| **Consumer Crash or Disconnect** | Consumer stops heartbeating or exits | Assigned partitions pause consumption until reassignment | Group coordinator expires the member, triggers a group rebalance across active consumers, and remaining consumers resume from last committed offsets (at-least-once). |

---

## 6. Architecture Verification Checklist for v1

A `distributed-commit-log` v1 implementation satisfies this system architecture when:
- A 3-broker cluster boots cleanly with distinct broker IDs, TCP listeners, and Spring Boot health/metrics endpoints.
- Clients discover partition leaders via `Metadata` and recover cleanly from `NOT_LEADER_FOR_PARTITION` responses.
- Killing a partition leader triggers an ISR leader election with a bumped `leaderEpoch` and fences stale writes.
- Restarting a crashed broker recovers valid `.log`/`.index` state from disk and catches up without manual intervention.